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
import luna

LOG = logging.getLogger('uvicorn.error')
PREFIX = '!prueba '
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
                catalog=Catalog(os.getenv('CHAT_ERP_TOKEN', '')))


class Chat:
    def __init__(self, db, gowa, key, contacts, catalog=None):
        self.db, self.gowa, self.key, self.contacts = db, gowa, key, contacts
        self.catalog = catalog if catalog is not None else Catalog('')
        self.sync = {}
        self.alert = {}
        self.stop = threading.Event()
        self.outbox_lock = threading.RLock()
        self.check_lock = threading.Lock()
        self.started = now()
        with db.tx():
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
                c['last_sync'] = self.sync.get(p)
                c['sync_error'] = self.alert.get(p)
                if c['messages'] and not c['messages'][-1]['outgoing']:
                    source = c['messages'][-1]['seq']
                    job = db.one('SELECT draft,state FROM qc_usage WHERE source=?', source)
                    if not job and self.catalog.configured:
                        job = db.one('SELECT draft FROM qc_quotes WHERE source=? AND ts>=?', source, now()-120)
                        c['erp_draft'] = bool(job)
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

    def edit(self, phone, *, mode=None, status=None, note=None, read=False):
        self.guard(phone)
        with self.outbox_lock, self.db.tx() as db:
            if mode is not None:
                if mode not in (MANUAL, COPILOT, AUTO):
                    raise Conflict('Modo inválido.')
                if mode != MANUAL and (not self.key or not db.one('SELECT budget FROM qc_settings')['budget']):
                    raise Conflict('Configura la clave de OpenAI y un presupuesto para activar la IA.')
                db.run("UPDATE qc_contacts SET mode=?,mode_at=?,issue='' WHERE phone=?", mode, now(), phone)
            if status is not None:
                if status not in ('open','resolved'):
                    raise Conflict('Estado inválido.')
                db.run('UPDATE qc_contacts SET status=?,unread=0 WHERE phone=?', status, phone)
            if note is not None:
                db.run('UPDATE qc_contacts SET note=? WHERE phone=?', note, phone)
            if read:
                db.run('UPDATE qc_contacts SET unread=0 WHERE phone=?', phone)

    def ingest(self, phone):
        with self.db.tx(False):
            c = self.contact(phone)
        entries = self.gowa.messages(phone, max(c['since'], c['cursor_ts']-30, now()-86400))
        newest = None
        with self.db.tx() as db:
            for row in entries:
                if row['ts'] < c['since'] or row['ts'] > now()+30 or row['outgoing']:
                    continue
                raw = row['body']
                if not raw.lower().startswith(PREFIX):
                    continue
                text = raw[len(PREFIX):].strip()
                if not text or len(text.encode()) > luna.LATEST_BYTES or '\0' in text:
                    continue
                change = db.run("""INSERT INTO qc_messages(phone,remote_id,outgoing,body,ts,author)
                                VALUES (?,?,0,?,?,'contact') ON CONFLICT DO NOTHING""",
                                phone, row['id'], text, row['ts'])
                if change.rowcount:
                    newest = row
                    db.run("""UPDATE qc_contacts SET unread=unread+1,status='open',issue=''
                              WHERE phone=?""", phone)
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

    def _options(self, phone, history):
        # Accept only an unedited menu actually sent to this contact (never
        # choices typed by the customer or an unapproved copilot draft).
        if len(history)<3 or not history[-2]['outgoing'] or history[-3]['outgoing']:
            return None
        previous = self.db.one('SELECT * FROM qc_quotes WHERE phone=? AND source=? AND ts>=?',
                               phone, history[-3]['seq'], now()-900)
        if previous and history[-2]['body'] in (previous['draft'], erp.PREFIX + previous['draft']):
            return json.loads(previous['options'])
        return None

    def _erp_reply(self, phone, source, auto):
        with self.db.tx(False) as db:
            history = self._pending(phone, source, auto)
            if db.one('SELECT 1 FROM qc_usage WHERE source=?', source):
                return None
            prior = db.one('SELECT draft FROM qc_quotes WHERE source=? AND ts>=?', source, now()-120)
            if prior and not auto:
                return prior['draft']
            options = self._options(phone, history)
        # Do not hold the inbox database lock while reading the ERP.
        try:
            result = erp.answer(self.catalog, history[-1]['body'], options)
        except CatalogError as exc:
            raise Conflict(str(exc)) from None
        if result is None:
            return None
        with self.db.tx() as db:
            self._pending(phone, source, auto)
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
            existing = db.one('SELECT draft FROM qc_usage WHERE source=?', source)
            if existing:
                if existing['draft'] and not auto:
                    return existing['draft']
                raise Conflict('Este mensaje ya fue procesado o está en curso.')
            settings = db.one('SELECT * FROM qc_settings')
            budget = self.usage()
            if budget['calls'] >= MAX_CALLS or budget['spent'] + luna.RESERVE_USD_MICRO > settings['budget']:
                raise Conflict('Se alcanzó el límite de IA del mes. Puedes responder manualmente.')
            db.run("""INSERT INTO qc_usage(source,month,phone,ts,state,cost)
                      VALUES (?,?,?,?,'pending',?)""", source, month(), phone, now(), luna.RESERVE_USD_MICRO)
        try:
            result = luna.generate(self.key, settings['prompt'], [row for row in history if row['author']!='erp'])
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
                if auto_source is not None:
                    last = self.latest(phone, 1)[0]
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
                db.run("UPDATE qc_sends SET stage='sent' WHERE request_id=?", request_id)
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
                except Exception as exc:
                    self.alert[phone] = 'No pudimos actualizar la conversación.'
                    LOG.error("Falló la actualización: %s", type(exc).__name__)
            self.stop.wait(8)
