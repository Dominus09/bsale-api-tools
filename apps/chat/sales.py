"""Sales team tools. Local review queue, no Bsale writes or outbound messages."""
import json
import re
from decimal import Decimal
from datetime import date

from catalog import CatalogError
import closing
import conversation
import erp
import order_text
import pricing


class ReviewError(Exception):
    pass


def _int(value, minimum=0, maximum=2**53-1):
    if type(value) is not int or not minimum<=value<=maximum:
        raise ValueError
    return value


def _optional(value,minimum=0,maximum=180):
    return None if value is None else _int(value,minimum,maximum)


def _safe_name(name):
    if not isinstance(name,str) or not name.strip() or not name.isprintable() or len(name)>160:
        raise ValueError
    return name


def opportunities(catalog):
    """No contact identifiers, client history or customer information in the greeting."""
    try:
        data = catalog.opportunities()
        if data['company_id']!=3 or data['office_id']!=1 or data['days']!=180 or len(data['clients'])>500:
            raise ValueError
        day = date.fromisoformat(data['as_of'])
        snapshot = catalog.load(fresh=True)
        by_id = {r['id']:r for r in snapshot['items']}
        clients,seen = [],set()
        for c in data['clients']:
            uid = _int(c['id'],1)
            if uid in seen or c['priority'] not in ('high','medium','low','review') or len(c['products'])>3:
                raise ValueError
            seen.add(uid)
            last = date.fromisoformat(c['last_date']) if c['last_date'] is not None else None
            since = _optional(c['days_since'])
            if (since is not None and (not last or (day-last).days!=since)) or (last and since is None):
                raise ValueError
            proposed = []
            for entry in c['products']:
                row = by_id.get(_int(entry['variant_id'],1))
                if not row or not row['price'] or row['stock'] is None:
                    continue
                pack = pricing.is_pack(row)
                check = pricing.quote(row,row['step'],'pack' if pack else 'unit',snapshot['checked_at'])
                if not check['available']:
                    continue
                typical = _optional(entry['typical_quantity'],1,99999999)
                proposed.append(dict(variant_id=row['id'],name=pricing.display_name(row),
                    purchase_days=_int(entry['purchase_days'],1,180),days_since=_int(entry['days_since'],0,180),
                    cadence_days=_optional(entry['cadence_days'],1),price_label=pricing.price_label(row),
                    typical_quantity=typical,unit='packs' if pack else 'unidades'))
            draft = ("¡Hola! Soy del equipo de La Quillotana. ¿Te gustaría que revisemos qué necesitas "
                     "reponer para el próximo despacho a Melinka?")
            if c['priority'] in ('review','low'):
                draft = "¡Hola! Te escribo de La Quillotana. ¿Te puedo ayudar con alguna cotización para Melinka?"
            clients.append(dict(id=uid,name=_safe_name(c['name']),priority=c['priority'],reason=_safe_name(c['reason']),
                        last_date=last.isoformat() if last else None,days_since=since,
                        cadence_days=_optional(c['cadence_days'],1),purchase_days=_int(c['purchase_days'],0,180),
                        products=proposed,draft=draft))
        return dict(days=180,as_of=day.isoformat(),clients=clients)
    except (ValueError,KeyError,TypeError,OverflowError,AttributeError):
        raise CatalogError("No pude validar las oportunidades del ERP. Revisa el catálogo y vuelve a intentar.") from None


def _key(text):
    return re.sub(r'^(?:la|el|las|los) ', '', ' '.join(erp._tokens(text)))


def aliases(db):
    with db.tx(False):
        return [dict(id=a['id'],phrase=a['phrase'],variant=ref[0],name=pricing.display_name(dict(name=ref[1],sec=ref[2])))
                for a in db.all('SELECT * FROM qc_aliases ORDER BY id DESC') for ref in [json.loads(a['ref'])]]


def add_alias(db,catalog,phrase,variant):
    key = _key(phrase)
    if (not conversation.safe_text(phrase) or not re.fullmatch(r'[a-zA-ZáéíóúüñÁÉÍÓÚÜÑ0-9 ]{3,55}',phrase)
            or not re.search('[a-z]{3}',key) or sum(c.isdigit() for c in phrase)>=5
            or re.search(r'\b(?:pedido|total|rut|precio|dame|cotiza|necesito|hola|ayuda|vendedor|'
                         r'nombre|tel|whatsapp|orden|listo|anula|historial|suma|quita|cajas?|unidades?)\b',key)
            or closing.classify(phrase)):
        raise ReviewError("Usa solo un apodo del producto, sin datos personales, órdenes ni cantidades.")
    row = next((r for r in catalog.load(fresh=True)['items'] if r['id']==variant),None)
    if not row:
        raise ReviewError("Esa presentación ya no figura en el catálogo.")
    with db.tx():
        if db.one("SELECT COUNT(*) AS n FROM qc_aliases")['n']>=500:
            raise ReviewError("Revisa las equivalencias anteriores antes de agregar otra.")
        if not db.run('INSERT INTO qc_aliases(phrase,lookup,ref) VALUES(?,?,?) ON CONFLICT DO NOTHING',
                      phrase,key,json.dumps(erp._ref(row))).rowcount:
            raise ReviewError("Ya existe esa expresión. Revisa la presentación antes de cambiarla.")


def remove_alias(db,uid):
    with db.tx():
        if not db.run("DELETE FROM qc_aliases WHERE id=?",uid).rowcount:
            raise ReviewError("La equivalencia ya no existe.")


def alias_reply(db,catalog,text,state,resolve):
    """A human-approved shorthand proposes a SKU, never a silent substitution."""
    if (not state or state.get('verified') is None or state.get('demo') or state.get('revision')
            or state['stage'] not in ('add','total','confirm') or len(state['cart'])>=90):
        return None
    pending = state.pop('alias_prompt',None)
    approve = closing.classify(text)
    if pending and re.search(r'\b(?:confirmo|ingresa|toma|confirma|pedido|comprar)\b',_key(text)):
        state['alias_prompt'] = pending
        return erp.Reply("Aún me falta confirmar el producto que te propuse. "
                         "Responde !prueba sí para agregarlo o !prueba no para dejarlo fuera.",state)
    if pending and approve=='decline':
        return erp.Reply('Está bien, mantuve tu lista. ¿Qué marca y formato prefieres?',state)
    confirm = bool(pending and approve=='confirm')
    if confirm:
        lookup,n,unit,original,price,alias_id = pending
    else:
        if approve or len(text)>130 or not conversation.safe_text(text):
            return None
        with db.tx(False):
            if not db.one('SELECT 1 FROM qc_aliases LIMIT 1'):
                return None
        orders = order_text.extract(text)
        if not orders or len(orders)!=1 or not orders[0].quantity or not orders[0].query:
            return None
        lookup,n,unit = _key(orders[0].query),orders[0].quantity,orders[0].unit
    with db.tx(False):
        entry = db.one('SELECT * FROM qc_aliases WHERE lookup=?',lookup)
    if not entry and not confirm:
        return None
    ref = json.loads(entry['ref']) if entry else None
    data = catalog.load(fresh=True)
    row = next((r for r in data['items'] if erp._ref(r)==ref),None)
    if (not row or not row['price'] or (confirm and
            (original!=ref or alias_id!=entry['id'] or price!=row['price']))):
        return erp.Reply("Cambió la presentación o el precio. ¿Me das la marca y el formato para revisarlo?",state)
    if any(ref in item['refs'] for item in state['cart']):
        return erp.Reply("Ya tienes ese producto. Dime cuántas cajas o unidades quieres dejar en total.",state)
    if unit!='box' and pricing.is_pack(row)!=(unit=='pack'):
        return erp.Reply("¿Quieres cajas, packs o unidades? Indica el formato junto con la cantidad.",state)
    if not confirm:
        q = pricing.quote(row,n,unit,data['checked_at'])
        if not q['available']:
            return erp.Reply(q['body']+' Tu lista sigue igual.',state)
        amount = f"{n} "+({'unit':'unidad','box':'caja','pack':'pack'}[unit] if n==1 else
                            {'unit':'unidades','box':'cajas','pack':'packs'}[unit])
        prompt = f"¿Con «{entry['phrase']}» te refieres a {amount} de {pricing.display_name(row)}?"
        state['alias_prompt']=[lookup,n,unit,ref,row['price'],entry['id']]
        return erp.Reply(prompt+'\n'+pricing.price_label(row)+' con impuestos. Responde !prueba sí o !prueba no.',state)
    return resolve(data,dict(state,cart=state['cart']+[dict(refs=[ref],quantity=n,unit=unit)]))


def priced_lines(data,cart,prices):
    if not cart or len(cart)!=len(prices) or len(cart)>90:
        raise ReviewError("Falta completar y confirmar la cotización.")
    indexed = {row['id']:row for row in data['items']}
    seen = set()
    result = []
    for line,price in zip(cart,prices):
        refs = line['refs']
        row = indexed.get(refs[0][0]) if len(refs)==1 else None
        n,unit=line['quantity'],line['unit']
        if (not row or erp._ref(row)!=refs[0] or row['id'] in seen or not row['price']
                or not price or Decimal(row['price'])!=Decimal(price) or not n or not unit):
            raise ReviewError("Cambió una presentación o el precio. Solicita una nueva cotización.")
        seen.add(row['id'])
        result_line=pricing._calculate(row,n,unit,data['checked_at'])
        if not result_line['available']:
            raise ReviewError("Cambió la disponibilidad o el formato. Solicita una nueva cotización.")
        result.append(dict(name=result_line['name'],amount=result_line['count'],units=result_line['units'],
                           variant=row['id'],subtotal=result_line['total']))
    return result


def prepare(catalog,state):
    if state['stage']!='total' or not state['cart'] or state.get('demo'):
        return None
    cart = [{k:line[k] for k in ('refs','quantity','unit')} for line in state['cart']]
    prices = state.get('prices',[])
    lines = priced_lines(catalog.load(fresh=True),cart,prices)
    return dict(lines=lines,cart=cart,prices=prices,total=sum(l['subtotal'] for l in lines))


def record(db,source,phone,ts,prepared):
    db.run("""INSERT INTO qc_orders(source,phone,ts,status,payload)
              VALUES(?,?,?,'pending',?) ON CONFLICT DO NOTHING""",
           source,phone,ts,json.dumps(prepared,ensure_ascii=False))


def orders(db,contacts):
    with db.tx(False):
        records = db.all("""SELECT * FROM qc_orders ORDER BY
                     CASE WHEN status='pending' THEN 0 ELSE 1 END,source DESC LIMIT 300""")
    result=[]
    for r in records:
        if r['phone'] not in contacts:
            continue
        payload = json.loads(r['payload'])
        parts = [f"Borrador {r['source']} · {contacts[r['phone']]} · Melinka"]
        for line in payload['lines']:
            parts.append(f"{line['name']} · {line['amount']} · {_money(line['subtotal'])} · ID {line['variant']}")
        parts.append("Total con impuestos "+_money(payload['total'])+". Verificar cliente y pago antes de registrar.")
        result.append(dict(id=r['source'],ts=r['ts'],contact=contacts[r['phone']],status=r['status'],
                           summary='\n'.join(parts),total=payload['total'],lines=payload['lines']))
    return result


def _money(value):
    return pricing._clp(value)


def decide(db,contacts,catalog,uid,action):
    with db.tx(False):
        row = db.one("SELECT * FROM qc_orders WHERE source=? AND status='pending'",uid)
    if not row or row['phone'] not in contacts or action not in ('approve','reject'):
        raise ReviewError("El pedido ya fue revisado o no está disponible.")
    payload = json.loads(row['payload'])
    if action=='approve':
        lines = priced_lines(catalog.load(fresh=True),payload['cart'],payload['prices'])
        if lines!=payload['lines'] or sum(l['subtotal'] for l in lines)!=payload['total']:
            raise ReviewError("La cotización cambió. Revisa los valores con el cliente.")
    with db.tx():
        status = 'approved' if action=='approve' else 'rejected'
        if db.run("UPDATE qc_orders SET status=? WHERE source=? AND status='pending'",status,uid).rowcount!=1:
            raise ReviewError("El pedido ya fue revisado.")


def volume_hint(catalog,state):
    """Quote stays at list price. Only the ERP can authorize a volume tier."""
    cart = state.get('cart')
    if (not catalog or state.get('demo') or state.get('verified') is None or not cart or len(cart)>8
            or state.get('stage') not in ('add','confirm','total') or not state.get('prices')):
        return None
    try:
        snapshot = catalog.load(fresh=True)
        rows = priced_lines(snapshot,cart,state['prices'])
        payload = []
        boxes = 0
        for row,line in zip(rows,cart):
            sec = _int(line['refs'][0][2],1,9999)
            units = _int(row['units'],1)
            if units % sec or pricing.is_pack({'name':line['refs'][0][1]}):
                return None
            payload.append(dict(variant=row['variant'],units=units,sec=sec))
            boxes += units//sec
        info = catalog.volume(payload)
        if info['available'] is not True or _int(info['boxes'],1)!=boxes:
            return None
        rate = _int(info['rate'],0,8)
        missing = _optional(info['missing'],1,999999)
        next_rate = _optional(info['next_rate'],1,8)
        if ((missing is None)!=(next_rate is None) or (missing and next_rate!=rate+1)
                or not (rate or next_rate)):
            return None
        msg = f"Con {boxes} cajas completas" if boxes!=1 else "Con 1 caja completa"
        msg += f" podrías optar al {rate}% en factura." if rate else " todavía no alcanzas el primer tramo."
        if missing:
            more = "falta 1 caja" if missing==1 else f"faltan {missing} cajas"
            msg += f" Te {more} del mismo grupo para llegar al {next_rate}%."
        return msg+" Mantuve el precio de lista. Para confirmar con ventas, escribe !prueba vendedor."
    except (ReviewError,CatalogError,TypeError,KeyError,IndexError,OverflowError,ValueError):
        return None
