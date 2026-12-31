"""Business logic for Quillotana Chat. Only explicitly enabled pilot numbers."""
import json
import logging
import os
import re
import threading
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from db import Database
from gowa import Gowa, GowaError
from catalog import Catalog, CatalogError
import erp
import checkout
import customer_care
import purchase_history
import conversation
import advisor
import identity
import luna
import sales

LOG = logging.getLogger('uvicorn.error')
PREFIX = re.compile(r'^!prueba[ \t\r\n]+',re.I)
MAX_CALLS = 20
SANTIAGO = ZoneInfo("America/Santiago")
MANUAL, COPILOT, AUTO = "manual", "copilot", "auto"


class Conflict(Exception):
    pass


def now():
    return int(time.time())


def month():
    return datetime.now(SANTIAGO).strftime('%Y-%m')


def configured():
    phone = os.environ['GOWA_TEST_PHONE'].strip()
    numbers = {phone: os.getenv('CHAT_TEST_NAME', 'Contacto de prueba').strip()}
    # Extra test phones are never discovered from GOWA or the ERP.
    extra = json.loads(os.getenv('CHAT_EXTRA_TESTS', '{}'))
    if not isinstance(extra, dict) or len(extra) > 4:
        raise ValueError('CHAT_EXTRA_TESTS admite un objeto de hasta cuatro números de prueba.')
    numbers.update(extra)
    if not all(re.fullmatch(r'569[0-9]{8}', p) and isinstance(n, str) and 0 < len(n.strip()) <= 60
               for p, n in numbers.items()):
        raise ValueError('Revisa los nombres y números de prueba (569XXXXXXXX).')
    gateway = Gowa(os.environ['GOWA_URL'].strip(), os.environ['GOWA_DEVICE_ID'].strip(),
                   os.getenv('GOWA_BASIC_AUTH', ''), os.getenv('GOWA_DEVICE_KEY', ''))
    return Chat(Database(os.getenv('CHAT_DATABASE_URL') or '/data/chat.sqlite3'),
                gateway, os.getenv('OPENAI_API_KEY', '').strip(), numbers,
                catalog=Catalog(os.getenv('CHAT_ERP_TOKEN', ''), pilot_phone=phone), demo_phone=phone)


class Chat:
    def __init__(self, db, gowa, key, contacts, catalog=None, *, demo_phone=None):
        self.db, self.gowa, self.key, self.contacts = db, gowa, key, contacts
        self.demo_phone = demo_phone if demo_phone in contacts else None
        self.catalog = catalog if catalog is not None else Catalog('')
        self.sync = {}
        # Single worker, one short-lived identifier per phone. Never write a RUT
        # to the inbox, prompt, session JSON, logs or public error messages.
        self.identifiers = {}
        # Bind an in-memory RUT to the specific accepted identification turn.
        # Neither the RUT nor raw invoices are serialized into checkout state.
        self.profiles = {}
        self.batches = {}
        self.alert = {}
        self.stop = threading.Event()
        self.outbox_lock = threading.RLock()
        self.check_lock = threading.Lock()
        self.started = now()
        with db.tx():
            # Never carry an identification or an unsent suggestion across a redeploy.
            db.run('DELETE FROM qc_checkout')
            db.run('DELETE FROM qc_quotes')
            db.run('INSERT INTO qc_settings VALUES (1,?,?) ON CONFLICT DO NOTHING', luna.DEFAULT_PROMPT, 100000)
            for phone, name in contacts.items():
                db.run('''INSERT INTO qc_contacts(phone,name,since) VALUES (?,?,?)
                          ON CONFLICT(phone) DO UPDATE SET name=excluded.name''', phone, name, self.started+1)
                # Never resume unattended automation after an operator redeploys the service.
                db.run("UPDATE qc_contacts SET mode='manual',mode_at=? WHERE phone=? AND mode='auto'",
                       self.started, phone)

    def guard(self, phone):
        if phone not in self.contacts:
            raise Conflict('Este número no está autorizado en el piloto.')

    def check_connections(self, phone):
        """Operator-initiated checks only. Never run ingest, change modes or send."""
        self.guard(phone)
        if not self.check_lock.acquire(blocking=False):
            raise Conflict('Ya hay una comprobación en curso.')
        try:
            def probe(check, success):
                try:
                    check()
                    return dict(ok=True, detail=success)
                except (GowaError, luna.LunaError, CatalogError) as exc:
                    return dict(ok=False, detail=str(exc))
                except Exception as exc:
                    LOG.error('Error de diagnóstico (%s)', type(exc).__name__)
                    return dict(ok=False, detail='No se pudo verificar esta conexión.')

            # Query the same route as the worker from the current instant. Do not
            # store, echo or mark any returned records as seen.
            return dict(
                device=probe(self.gowa.check_device, 'Sesión de WhatsApp vinculada y conectada.'),
                chat=probe(lambda: self.gowa.messages(phone, now()), 'GOWA permite leer este chat.'),
                openai=probe(lambda: luna.check_model(self.key), 'La clave permite consultar GPT-6 Luna.'),
                erp=probe(self.check_erp, 'Lista Melinka y stock de Bodega Central disponibles.'),
                checked_at=now(),
            )
        finally:
            self.check_lock.release()

    def check_erp(self):
        rows = self.catalog.load(fresh=True)['items']
        if not any(r['price'] and r['stock'] is not None for r in rows):
            raise CatalogError('Sin variantes con precio y stock vigentes. Revisa la sincronización del ERP.')

    def search(self, phone, query):
        self.guard(phone)
        return erp.search(self.catalog, query)

    def quote(self, phone, variant, quantity, unit):
        self.guard(phone)
        return erp.quote(self.catalog, variant, quantity, unit)

    def basket(self, phone, items):
        self.guard(phone)
        return erp.basket(self.catalog, items)

    def contact(self, phone):
        self.guard(phone)
        return self.db.one('SELECT * FROM qc_contacts WHERE phone=?', phone)

    def latest(self, phone, count):
        return self.db.all('''SELECT seq,body,outgoing,author,ts FROM qc_messages
                           WHERE phone=? ORDER BY ts DESC,seq DESC LIMIT ?''', phone, count)[::-1]

    def usage(self):
        row = self.db.one('''SELECT COUNT(*) AS calls, COALESCE(SUM(cost),0) AS spent,
                       COALESCE(SUM(input_tokens),0) AS inputs, COALESCE(SUM(output_tokens),0) AS outputs,
                       COALESCE(SUM(CASE WHEN state!='done' THEN cost ELSE 0 END),0) AS held
                       FROM qc_usage WHERE month=?''', month())
        latest = self.db.one("SELECT model FROM qc_usage WHERE state='done' ORDER BY ts DESC,source DESC LIMIT 1")
        return dict(row, model=latest['model'] if latest else None, limit=MAX_CALLS, reserve=luna.RESERVE_USD_MICRO)

    def snapshot(self):
        with self.db.tx(False) as db:
            items = []
            for p in self.contacts:
                c = self.contact(p)
                c['messages'] = self.latest(p, 100)
                flow = self._session(p)
                if flow:
                    c['checkout'] = dict(verified=flow['verified'],count=len(flow['cart']),stage=flow['stage'])
                    if flow['cart']:
                        c['checkout']['lines'] = conversation.summary(flow)
                    if flow.get('demo'):
                        c['checkout']['demo'] = True
                    elif flow.get('pilot') is True:
                        c['checkout']['pilot'] = True
                for message in c['messages']:
                    if not message['outgoing'] and message['body'] not in (identity.RECEIVED,identity.INVALID):
                        message['body'] = identity.protect(message['body'])[0]
                c['last_sync'] = self.sync.get(p)
                c['sync_error'] = self.alert.get(p)
                if c['messages'] and not c['messages'][-1]['outgoing']:
                    source = c['messages'][-1]['seq']
                    job = db.one('SELECT draft,state FROM qc_usage WHERE source=?', source)
                    if self.catalog.configured:
                        quote = db.one('SELECT draft FROM qc_quotes WHERE source=? AND ts>=?', source, now()-120)
                        c['erp_draft'] = bool(quote)
                        c['interpreted'] = bool(quote and job)
                        job = quote or job
                    c['draft'] = (job or {}).get('draft', '')
                    c['attempted'] = bool(job)
                items.append(c)
            return dict(contacts=items, usage=self.usage(), ai_configured=bool(self.key),
                        erp_configured=self.catalog.configured,
                        settings=db.one('SELECT prompt,budget FROM qc_settings'), model=luna.MODEL)

    def update_settings(self, prompt, cents):
        with self.db.tx() as db:
            db.run('UPDATE qc_settings SET prompt=?,budget=?', prompt, cents * 10000)
            if cents == 0:
                db.run("UPDATE qc_contacts SET mode='manual'")
                db.run('DELETE FROM qc_checkout')
                db.run('DELETE FROM qc_quotes')
                self.identifiers.clear()
                self.profiles.clear()
                self.batches.clear()

    def edit(self, phone, *, mode=None, status=None, note=None, read=False):
        self.guard(phone)
        with self.outbox_lock, self.db.tx() as db:
            if mode is not None:
                if mode not in (MANUAL, COPILOT, AUTO):
                    raise Conflict('Modo inválido.')
                if mode != MANUAL and (not self.key or not db.one('SELECT budget FROM qc_settings')['budget']):
                    raise Conflict('Configura la clave de OpenAI y un presupuesto para activar la IA.')
                db.run("UPDATE qc_contacts SET mode=?,mode_at=?,issue='' WHERE phone=?", mode, now(), phone)
            if mode == MANUAL or status=='resolved':
                db.run('DELETE FROM qc_checkout WHERE phone=?',phone)
                db.run('DELETE FROM qc_quotes WHERE phone=?',phone)
                self.identifiers.pop(phone,None)
                self.profiles.pop(phone,None)
                self.batches.pop(phone,None)
            if status is not None:
                if status not in ('open','resolved'):
                    raise Conflict('Estado inválido.')
                db.run('UPDATE qc_contacts SET status=?,unread=0 WHERE phone=?', status, phone)
            if note is not None:
                db.run('UPDATE qc_contacts SET note=? WHERE phone=?', note, phone)
            if read:
                db.run('UPDATE qc_contacts SET unread=0 WHERE phone=?', phone)

    def ingest(self, phone):
        with self.db.tx() as db:
            c = self.contact(phone)
            for group in (self.batches,self.identifiers,self.profiles):
                if phone in group and group[phone][1] < now()-checkout.TTL:
                    group.pop(phone)
            db.run('DELETE FROM qc_checkout WHERE phone=? AND ts<?',phone,now()-checkout.TTL)
            db.run('DELETE FROM qc_quotes WHERE phone=? AND ts<?',phone,now()-checkout.TTL)
        entries = self.gowa.messages(phone, max(c['since'], c['cursor_ts']-30, now()-86400))
        newest = None
        batch = []
        with self.db.tx() as db:
            for row in entries:
                if row['outgoing']:
                    batch.clear()
                if row['ts'] < c['since'] or row['ts'] > now()+30 or row['outgoing']:
                    continue
                raw = row['body']
                marker = PREFIX.match(raw)
                if not marker:
                    continue
                text = raw[marker.end():].strip()
                if not text or '\0' in text:
                    continue
                if len(text.encode()) > luna.LATEST_BYTES:
                    if not self.catalog.configured:
                        continue
                    text = customer_care._LONG
                text,rut = identity.protect(text)
                change = db.run("""INSERT INTO qc_messages(phone,remote_id,outgoing,body,ts,author)
                                VALUES (?,?,0,?,?,'contact') ON CONFLICT DO NOTHING""",
                                phone, row['id'], text, row['ts'])
                if change.rowcount:
                    newest = row
                    in_demo = False
                    if text in (identity.RECEIVED,identity.INVALID):
                        self.identifiers.pop(phone,None)
                        self.profiles.pop(phone,None)
                        before = self._session(phone)
                        in_demo = bool(before and before.get('demo'))
                        if before and before['stage']!='rut' and not in_demo:
                            db.run('DELETE FROM qc_checkout WHERE phone=?',phone)
                        db.run('DELETE FROM qc_quotes WHERE phone=?',phone)
                    if row['ts']>=now()-90 and row['ts']>c['mode_at']:
                        batch.append((row['id'],text))
                    if rut and not in_demo:
                        self.identifiers[phone] = (row['id'],now(),rut)
                        extra = identity.accompanying_order(raw[marker.end():].strip())
                        if extra and batch and batch[-1][0]==row['id'] and identity.safe_for_model(extra):
                            batch.append((row['id'],extra))
                    db.run("""UPDATE qc_contacts SET unread=unread+1,status='open',issue=''
                              WHERE phone=?""", phone)
            if newest:
                self.batches.pop(phone,None)
                if any(text.casefold()=='demo' for _,text in batch):
                    self.identifiers.pop(phone,None)
                    self.profiles.pop(phone,None)
                if len(batch)>1 and batch[-1][0]==newest['id']:
                    self.batches[phone] = (newest['id'],now(),batch)
            if entries:
                db.run('UPDATE qc_contacts SET cursor_ts=? WHERE phone=?',
                       max(c['cursor_ts'], min(now(), entries[-1]['ts'])), phone)
        self.sync[phone] = now()
        self.alert.pop(phone, None)
        if newest and newest == entries[-1] and newest['ts'] >= now()-90:
            with self.db.tx(False):
                c = self.contact(phone)
                last = self.latest(phone, 1)[0]
            if (c['mode'] == AUTO and newest['ts'] > c['mode_at'] and not last['outgoing']
                    and last['ts'] == newest['ts']):
                self.suggest(phone, last['seq'], auto=True)

    def _pending(self, phone, source, auto):
        c = self.contact(phone)
        if not self.key or c['mode'] != (AUTO if auto else COPILOT) or c['status'] != 'open':
            raise Conflict('Revisa el modo de atención y el estado de la conversación.')
        history = self.latest(phone, 6)
        if not history or history[-1]['seq'] != source or history[-1]['outgoing']:
            raise Conflict('La conversación cambió. Revisa el último mensaje.')
        return history

    def _session(self,phone):
        row = self.db.one('SELECT data FROM qc_checkout WHERE phone=? AND ts>=?',
                          phone,now()-checkout.TTL)
        return json.loads(row['data']) if row else None

    def _input(self,phone,source,history):
        remote = self.db.one('SELECT remote_id FROM qc_messages WHERE phone=? AND seq=?',phone,source)
        incoming = [(remote['remote_id'],history[-1]['body'])]
        batch = self.batches.get(phone)
        if batch and batch[0]==remote['remote_id'] and batch[1]>=now()-checkout.TTL:
            incoming = batch[2]
        entry = self.identifiers.get(phone)
        rut = None
        if entry and entry[1]>=now()-checkout.TTL and (entry[0],identity.RECEIVED) in incoming:
            rut = entry[2]
        return [body for _,body in incoming],rut

    def _can_reserve(self, settings):
        budget = self.usage()
        return budget['calls']<MAX_CALLS and budget['spent']+luna.RESERVE_USD_MICRO<=settings['budget']

    def _reserve(self, db, phone, source, settings):
        if not self._can_reserve(settings):
            return False
        db.run("""INSERT INTO qc_usage(source,month,phone,ts,state,cost)
                  VALUES (?,?,?,?,'pending',?)""",source,month(),phone,now(),luna.RESERVE_USD_MICRO)
        return True

    def _interpret(self,phone,source,auto,message):
        # One reservation per incoming event, shared with free-form replies.
        # Never put model JSON in a customer-facing draft.
        with self.db.tx() as db:
            self._pending(phone,source,auto)
            if db.one('SELECT 1 FROM qc_usage WHERE source=?',source):
                raise Conflict('Este mensaje ya fue procesado o está en curso.')
            if not self._reserve(db,phone,source,db.one('SELECT budget FROM qc_settings')):
                return None
        try:
            interpret = advisor.interpret if isinstance(message,advisor.Inquiry) else conversation.interpret
            parsed = interpret(self.key,message)
        except luna.LunaError:
            with self.db.tx() as db:
                db.run("UPDATE qc_usage SET state='unknown' WHERE source=?",source)
            return None
        with self.db.tx() as db:
            db.run("""UPDATE qc_usage SET state='done',cost=?,model=?,input_tokens=?,output_tokens=?
                      WHERE source=?""",parsed['cost_usd_micro'],parsed['model'],parsed['input_tokens'],
                   parsed['output_tokens'],source)
            self._pending(phone,source,auto)
        return parsed['body']

    def _erp_reply(self, phone, source, auto):
        with self.db.tx(False) as db:
            history = self._pending(phone, source, auto)
            prior = db.one('SELECT draft FROM qc_quotes WHERE source=? AND ts>=?', source, now()-120)
            if prior and not auto:
                return prior['draft']
            if db.one('SELECT 1 FROM qc_usage WHERE source=?', source):
                return None
            options = self._session(phone)
            original = json.dumps(options)
            texts, rut = self._input(phone,source,history)
            profile = self.profiles.get(phone)
            profile_rut = None
            if (options and checkout.has_access(options) and profile and
                    options.get('profile')==profile[0] and profile[1]>=now()-checkout.TTL):
                profile_rut = profile[2]
        # Do not hold the inbox database lock while reading the ERP.
        try:
            result = None
            if not rut and len(texts)==1:
                if not checkout.version_request(texts[0]):
                    result = sales.alias_reply(self.db,self.catalog,texts[0],options,checkout._resolve)
            elif options:
                options.pop('alias_prompt',None)
            if result is None:
                result = checkout.batch(self.catalog,phone,texts,options,rut,allow_demo=phone==self.demo_phone,
                                        profile_rut=profile_rut,
                                        interpreter=lambda msg:self._interpret(phone,source,auto,msg))
        except CatalogError as exc:
            raise Conflict(str(exc)) from None
        if result is None:
            if not options or options.get('verified') is None or options.get('demo'):
                return None
            with self.db.tx(False) as db:
                if self._can_reserve(db.one('SELECT budget FROM qc_settings')):
                    return None
            result = customer_care.when_limited(options)
        with self.db.tx() as db:
            self._pending(phone, source, auto)
            if json.dumps(self._session(phone))!=original:
                raise Conflict('La sesión cambió. Pide una nueva consulta antes de continuar.')
            if rut:
                entry = self.identifiers.pop(phone,None)
                if entry and checkout.has_access(result.options):
                    self.profiles[phone] = (source,entry[1],rut)
                    result.options['profile'] = source
            elif not checkout.has_access(result.options):
                self.profiles.pop(phone,None)
            db.run("""INSERT INTO qc_quotes(source,phone,ts,draft,options) VALUES (?,?,?,?,?)
                      ON CONFLICT(source) DO UPDATE SET ts=excluded.ts,draft=excluded.draft,
                      options=excluded.options""", source, phone, now(), result.body,
                   json.dumps(result.options, ensure_ascii=False))
        if auto:
            self._auto_reply(phone, source, history[-1], erp.PREFIX+result.body)
        return result.body

    def suggest(self, phone, source, auto=False):
        if self.catalog.configured:
            response = self._erp_reply(phone, source, auto)
            if response is not None:
                return response
        with self.db.tx() as db:
            history = self._pending(phone, source, auto)
            if not self.catalog.configured:
                texts, _ = self._input(phone,source,history)
                if any(t.casefold()=='demo' for t in texts):
                    raise Conflict('Configura el catálogo del ERP para probar la demo.')
                if any(purchase_history.wants_advice(t) or purchase_history.page_for(t) is not None for t in texts):
                    raise Conflict('Configura la conexión al ERP para consultar el historial.')
            if not conversation.safe_text(history[-1]['body']):
                raise Conflict('Recibimos datos de identificación. Revisa el chat con el equipo.')
            existing = db.one('SELECT draft FROM qc_usage WHERE source=?', source)
            if existing:
                if existing['draft'] and not auto:
                    return existing['draft']
                raise Conflict('Este mensaje ya fue procesado o está en curso.')
            settings = db.one('SELECT * FROM qc_settings')
            if self.catalog.configured:
                settings['prompt'] = customer_care.context(settings['prompt'] or luna.DEFAULT_PROMPT,
                                                           self._session(phone),luna.MAX_PROMPT)
            if not self._reserve(db,phone,source,settings):
                raise Conflict('Se alcanzó el límite de IA del mes. Puedes responder manualmente.')
        try:
            # With ERP enabled, never include earlier requests, a suggested
            # product, the RUT prompt or a manually approved quote in AI context.
            public = history[-1:] if self.catalog.configured else history
            result = luna.generate(self.key, settings['prompt'], [
                row for row in public if row['author']!='erp' and conversation.safe_text(row['body'])])
            if self.catalog.configured:
                result = dict(result,body=customer_care.checked_reply(result['body']))
        except luna.LunaError as error:
            with self.db.tx() as db:
                db.run("UPDATE qc_usage SET state='unknown' WHERE source=?", source)
                db.run('UPDATE qc_contacts SET issue=? WHERE phone=?', str(error), phone)
            raise Conflict(str(error)) from None
        with self.db.tx() as db:
            db.run("""UPDATE qc_usage SET state='done',cost=?,model=?,input_tokens=?,output_tokens=?,draft=?
                      WHERE source=?""", result['cost_usd_micro'], result['model'], result['input_tokens'],
                   result['output_tokens'], result['body'], source)
            stale = self.latest(phone, 1)[0]['seq'] != source
            if stale:
                db.run("UPDATE qc_usage SET draft='' WHERE source=?", source)
        if stale:
            raise Conflict('Hay mensajes más recientes. Revisa la conversación.')
        if auto:
            self._auto_reply(phone, source, history[-1], '[Piloto IA] ' + result['body'])
        return result['body']

    def _auto_reply(self, phone, source, incoming, body):
        # A human may have answered from the phone during generation or ERP lookup.
        recent = self.gowa.messages(phone, incoming['ts'])
        with self.db.tx(False) as db:
            original = db.one('SELECT remote_id FROM qc_messages WHERE seq=? AND phone=?', source, phone)
        if not recent or not original or recent[-1]['id'] != original['remote_id']:
            raise Conflict('El chat cambió. Se canceló el envío automático.')
        self.send(phone, body, 'auto-' + str(source), source)

    def send(self, phone, body, request_id, auto_source=None):
        self.guard(phone)
        with self.outbox_lock:
            with self.db.tx() as db:
                c = self.contact(phone)
                last = self.latest(phone,1)
                last = last[0] if last else None
                if auto_source is not None:
                    if (c['mode'] != AUTO or c['status'] != 'open' or last['seq'] != auto_source
                            or last['ts'] <= c['mode_at'] or now() - last['ts'] > 120):
                        raise Conflict('Se canceló el envío automático.')
                inserted = db.run("INSERT INTO qc_sends VALUES (?,?,'pending') ON CONFLICT DO NOTHING",
                                  request_id, phone)
                if not inserted.rowcount:
                    previous = db.one('SELECT * FROM qc_sends WHERE request_id=?', request_id)
                    if previous['stage'] == 'sent' and previous['phone'] == phone:
                        return
                    raise Conflict('Envío pendiente o sin confirmar. Revisa WhatsApp antes de repetirlo.')
            try:
                mid = self.gowa.send(phone, body, idempotency_key=request_id)
            except GowaError as error:
                with self.db.tx() as db:
                    db.run("UPDATE qc_sends SET stage='unknown' WHERE request_id=?", request_id)
                raise Conflict(str(error) + ' Envío sin confirmar. Revisa WhatsApp antes de repetirlo.') from None
            with self.db.tx() as db:
                author = ('erp' if body.startswith(erp.PREFIX) else 'ai') if auto_source else 'staff'
                db.run("""INSERT INTO qc_messages(phone,remote_id,outgoing,body,ts,author)
                          VALUES (?,?,1,?,?,?) ON CONFLICT DO NOTHING""",
                       phone, mid, body, now(), author)
                # A draft, edited menu or failed send must never advance checkout.
                session = self._session(phone)
                approved = None
                if last and not last['outgoing']:
                    quote = db.one('SELECT draft,options FROM qc_quotes WHERE phone=? AND source=? AND ts>=?',
                                   phone,last['seq'],now()-120)
                    if quote and body in (quote['draft'],erp.PREFIX+quote['draft']):
                        approved = json.loads(quote['options'])
                if (not approved and author=='staff' and body==checkout.OFFER and session
                        and session['stage'] in ('add','confirm','total') and session.get('prices')):
                    approved = dict(session,stage='confirm')
                handoff = bool(approved and approved.pop('handoff',False))
                if handoff:
                    # Only an accepted, successfully delivered handoff pauses automation.
                    if approved.get('order_draft'):
                        sales.record(db,last['seq'],phone,now(),approved['order_draft'])
                    self.profiles.pop(phone,None)
                    self.identifiers.pop(phone,None)
                    self.batches.pop(phone,None)
                    db.run('DELETE FROM qc_quotes WHERE phone=?',phone)
                    db.run('DELETE FROM qc_checkout WHERE phone=?',phone)
                    approved = (dict(verified=None,stage='handoff',cart=approved['cart'])
                                if approved.get('cart') else None)
                if approved and 'stage' in approved:
                    db.run("""INSERT INTO qc_checkout(phone,ts,data) VALUES (?,?,?)
                        ON CONFLICT(phone) DO UPDATE SET ts=excluded.ts,data=excluded.data""",
                        phone,now(),json.dumps(approved,ensure_ascii=False))
                elif author=='staff':
                    db.run('DELETE FROM qc_checkout WHERE phone=?', phone)
                    self.profiles.pop(phone,None)
                db.run("UPDATE qc_sends SET stage='sent' WHERE request_id=?", request_id)
                if handoff:
                    db.run("UPDATE qc_contacts SET unread=1,status='open',mode='manual',mode_at=?,issue=? WHERE phone=?",
                           now(),"Atención solicitada. Revisa la conversación y responde por aquí.",phone)
                else:
                    db.run("UPDATE qc_contacts SET unread=0,status='open',issue='' WHERE phone=?", phone)

    def loop(self):
        while not self.stop.is_set():
            for phone in self.contacts:
                if self.stop.is_set():
                    return
                try:
                    self.ingest(phone)
                except GowaError as exc:
                    self.alert[phone] = str(exc)
                except Conflict as exc:
                    with self.db.tx() as db:
                        db.run("UPDATE qc_contacts SET issue=?,mode='manual' WHERE phone=?", str(exc), phone)
                        db.run('DELETE FROM qc_checkout WHERE phone=?',phone)
                        db.run('DELETE FROM qc_quotes WHERE phone=?',phone)
                        self.identifiers.pop(phone,None)
                        self.profiles.pop(phone,None)
                        self.batches.pop(phone,None)
                except Exception as exc:
                    self.alert[phone] = 'No pudimos actualizar la conversación.'
                    LOG.error("Falló la actualización: %s", type(exc).__name__)
            self.stop.wait(8)
