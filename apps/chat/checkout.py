"""WhatsApp quotation conversation. Session data contains no RUT or contact history."""
import re
from decimal import Decimal

import erp
import identity
import intent
import pricing
from catalog import CatalogError
from erp import Reply

TTL = 15 * 60
ASK_RUT = ("¡Hola! Soy el asistente de La Quillotana. Para cotizar y sugerirte productos, "
           "¿me compartes el RUT de tu negocio con dígito verificador? En este piloto usa !prueba seguido del RUT.")
ASK_PRODUCTS = "¿Qué te gustaría cotizar? Por ejemplo, !prueba 2 cajas de Cristal clásica 470."
FINISH = "¿Quieres que calcule el total final con impuestos? Responde !prueba sí o sigue agregando productos."
OFFER = "¿Te doy el total de la cotización o quieres agregar otro producto?"
MORE = "Puedes agregar otro producto o escribir !prueba listo cuando termines."
CONFIRM = {"si", "si por favor", "si porfa", "si gracias", "dale", "ok", "bueno", "calcula", "si quiero"}
END = {"listo","lista","termine","eso es todo","seria todo","nada mas","no mas","eso seria","finalizar","terminar","eso nomas"}
TOTAL = {"total","total final","subtotal","dame el total","dame el total final","cuanto es","cuanto es el total",
         "cuanto es en total","cuanto seria en total","cuanto seria","el total","si el total","quiero el total",
         "total porfa","total por favor","si el total final","ver total","calcular total"}
RESET = {"reiniciar","cambiar rut","otro rut","cambiar cliente","cerrar sesion"}
CLEAR = {"cancelar","vaciar","vaciar lista","borrar lista","nueva cotizacion","empezar de nuevo"}
DEMO_PRODUCTS = ("Cristal clásica 470", "Cristal Ultra lata 470", "Escudo Silver lata 470")
DEMO_LABEL = "*Demo · Compras ficticias*\n"
DEMO_EXIT = "Para volver a la atención normal, escribe !prueba salir."
_CHANGE = re.compile(r'(?:producto|cambiar|cambia)\s+([1-8])\s*(?::|a\s)\s*(.+)',re.I)
_REMOVE = re.compile(r'(?:quitar|quita|eliminar|elimina|saca|sacar)\s+(?:el\s+)?(?:producto\s+)?([1-8])',re.I)
_ADD = re.compile(r'^(?:(?:y|también|tambien|además|ademas)\s+)?(?:agr[eé]ga(?:me|le)?|agregar|suma(?:me|le)?|a[nñ]ade)\s+',re.I)
_PICK = re.compile(r'([1-9][0-9]{0,3})\s*(cajas?|cjs?|unidades?|unidad|uds?)\s+(?:de\s+)?(?:la\s+)?(?:opci[oó]n\s*)?([1-3])',re.I)


def _pending(text):
    # Preserve a first product request, never a raw introductory message or identifier.
    if not identity.safe_for_model(text):
        return []
    orders = intent.parse_many(text)
    if orders is None:
        single = intent.parse(text)
        orders = [single] if single else []
    if not orders or any(not o.query or (o.quantity or 0)>9999 for o in orders):
        return []
    return [vars(order) for order in orders]


def _start(catalog, phone, rut, state):
    customer = catalog.customer(rut,phone)
    verified = customer["verified"]
    fresh = dict(verified=verified, stage="add", cart=[])
    pending = state.get('pending',[]) if state.get('stage')=='rut' else []
    if pending:
        data = catalog.load(fresh=True)
        fresh['cart'] = [erp._pending_line(data,intent.Request(**o)) for o in pending]
        return _resolve(data, fresh)
    if verified and customer['variants']:
        menu = _suggestions(catalog.load(fresh=True),customer['variants'],fresh)
        if menu:
            return menu
    return Reply("¡Gracias! Usaremos la lista de Melinka. "+ASK_PRODUCTS, fresh)


def _suggestions(data, variants, fresh):
    items = {row['id']:row for row in data['items']}
    labels, rows = [], []
    for vid in variants:
        row = items.get(vid)
        if not row or not row['price'] or row['stock'] is None:
            continue
        size = row['sec'] or row['step']
        if row['stock']<size or size % row['step']:
            continue
        name = pricing.display_name(row)
        if len(name)>130:
            continue
        rows.append(row)
        labels.append(f"{len(rows)}. {name}\n{pricing.price_label(row)}")
    refs = erp._choices(rows)
    if refs:
        fresh.update(suggestions=refs)
        return Reply("¡Gracias! Para reponer en tu negocio te sugiero estos productos con impuestos incluidos.\n\n"
                     +"\n\n".join(labels)+"\n\n¿Te interesa alguno? Escribe !prueba 1 para elegir "
                     "o envíame el producto y la cantidad que necesitas.", fresh)


def _demo_start(catalog):
    # Simulate only the ranked variant list. Never resolve an identity for a demo.
    data = catalog.load(fresh=True)
    variants = []
    for query in DEMO_PRODUCTS:
        matches = erp.matches(data['items'],query,assisted=True)
        if len(matches)==1 and matches[0]['sec']:
            variants.append(matches[0]['id'])
    fresh = dict(verified=False,stage='add',cart=[])
    menu = _suggestions(data,variants,fresh)
    body = (menu.body if menu else "No hay sugerencias de ejemplo con presentación, precio y stock confirmados. "
            +ASK_PRODUCTS)
    return Reply("Precios de Melinka y stock de Bodega Central según el ERP.\n\n"+body+"\n\n"+DEMO_EXIT,fresh)


def _line_hint(pos):
    return (f"Para corregirlo, escribe !prueba producto {pos+1}: seguido de la cantidad y el producto "
            f"con su formato. Para quitarlo, escribe !prueba quitar {pos+1}.")


def _resolve(data, state, *, final=False):
    """Fully revalidate references and prices before preview, and again after confirmation."""
    cart = state['cart']
    state.pop('suggestions',None)
    state.pop('pos',None)
    if not cart:
        return Reply(ASK_PRODUCTS,dict(verified=state['verified'],stage='add',cart=[]))
    rows, included = [], set()
    for pos,line in enumerate(cart):
        refs = line['refs']
        state.update(stage='select',pos=pos)
        if not refs:
            return Reply(f"Necesito precisar el producto {pos+1} de {len(cart)}. "+_line_hint(pos),state)
        if len(refs)>1:
            title = f"Producto {pos+1} de {len(cart)} · ¿Qué presentación necesitas?"
            return erp._menu(refs,state,title)
        ref = refs[0]
        current = next((r for r in data['items'] if r['id']==ref[0]),None)
        if current is None or erp._ref(current)!=ref:
            line['refs'] = []
            return Reply(f"Cambió la presentación del producto {pos+1}. "+_line_hint(pos),state)
        if ref[0] in included:
            line['refs'] = []
            return Reply(f"La misma presentación aparece dos veces. Revisa el producto {pos+1}. "+_line_hint(pos),state)
        if not line['quantity'] or not line['unit']:
            prompt = (f"¿Cuántas cajas de {current['sec']} unidades necesitas? Por ejemplo, !prueba 2 cajas."
                      if current['sec'] else "¿Cuántas unidades necesitas? Por ejemplo, !prueba 2 unidades.")
            label = pricing.price_label(current) if (current['stock'] or 0)>=current['step'] else ""
            if not label:
                return Reply(f"{pricing.display_name(current)} · Precio o disponibilidad por confirmar. "
                             +_line_hint(pos),state)
            return Reply(f"*{pricing.display_name(current)}*\n{label} con impuestos.\n{prompt}",state)
        rows.append((current,line['quantity'],line['unit']))
        included.add(ref[0])
    state.pop('pos',None)
    result = pricing.preview(rows,data["checked_at"])
    if not result["available"]:
        pos = next(i for i,r in enumerate(result['lines']) if not r['available'])
        state.update(stage='review',pos=pos)
        state.pop("prices",None)
        return Reply(result['body']+f"\n\nRevisa el producto {pos+1}. "+_line_hint(pos),state)
    prices = [row['price'] for row,_,_ in rows]
    previous = state.get('prices',[])
    state.update(prices=prices,stage='add')
    if final:
        if list(map(Decimal,previous)) != list(map(Decimal,prices)):
            state['stage'] = 'confirm'
            return Reply("Los precios se actualizaron. Revisa los valores antes de continuar.\n\n"
                         +result['body']+"\n\n"+FINISH,state)
        state['stage'] = 'total'
        return Reply(pricing.basket(rows,data['checked_at'])['body'],state)
    return Reply(result['body']+"\n\n"+MORE,state)


def _count(match):
    return dict(quantity=int(match[1]),unit='box' if match[2].lower().startswith('c') else 'unit')


def _shop(catalog,text,state):
    cart = state['cart']
    key = ' '.join(erp._tokens(text))
    if key in CLEAR:
        return Reply("La lista quedó vacía. "+ASK_PRODUCTS,dict(verified=state['verified'],stage='add',cart=[]))
    change = _CHANGE.fullmatch(text)
    remove = _REMOVE.fullmatch(text)
    if change or remove:
        index = int((change or remove)[1])-1
        if index>=len(cart):
            return Reply("Revisa el número del producto en la lista.",state)
        if remove:
            cart.pop(index)
            return _resolve(catalog.load(fresh=True) if cart else None, state)
        if state['stage']=='select' and index!=state['pos']:
            return Reply(_line_hint(state['pos']),state)
        count = erp._COUNT.fullmatch(change[2])
        if count and len(cart[index]['refs'])==1:
            cart[index].update(_count(count))
            return _resolve(catalog.load(fresh=True),state)
        orders = _pending(change[2])
        if len(orders)!=1 or not orders[0]['quantity']:
            return Reply(_line_hint(index),state)
        data = catalog.load(fresh=True)
        cart[index] = erp._pending_line(data,intent.Request(**orders[0]))
        return _resolve(data,state)

    if key in TOTAL or key in END or key in CONFIRM or key in {'ver lista','mi lista','lista actual'}:
        if not cart:
            return Reply(ASK_PRODUCTS,state)
        if state['stage'] in ('select','review'):
            return _resolve(catalog.load(fresh=True),state)
        if key in END or (key in CONFIRM and state['stage']!='confirm'):
            state['stage']='confirm'
            return Reply(FINISH,state)
        return _resolve(catalog.load(fresh=True),state,final=key in TOTAL or key in CONFIRM)
    if key in {'no','todavia no','aun no','seguir','seguir agregando','agregar otro','otro producto'}:
        if state['stage']=='confirm':
            state['stage']='add'
        return Reply(MORE if cart else ASK_PRODUCTS,state)

    text = _ADD.sub('',text)
    picks = state.get('suggestions',[])
    if picks:
        pick = _PICK.fullmatch(text)
        index = int(pick[3])-1 if pick else erp._choice(picks,text)
        if index is not None and 0<=index<len(picks):
            amount = _count(pick) if pick else dict(quantity=None,unit=None)
            cart.append(dict(refs=[picks[index]],**amount))
            return _resolve(catalog.load(fresh=True),state)
    pos = state.get('pos')
    count = erp._COUNT.fullmatch(text)
    if pos is not None:
        line = cart[pos]
        refs = line['refs']
        if len(refs)>1:
            choice = erp._choice(refs,text)
            if choice is not None:
                line['refs'] = [refs[choice]]
                return _resolve(catalog.load(fresh=True),state)
        if count and len(refs)==1:
            line.update(_count(count))
            return _resolve(catalog.load(fresh=True),state)
        if erp._NUMBER.fullmatch(text) or count:
            return Reply(f"Revisa la opción del producto {pos+1}. "+_line_hint(pos),state)
    if count or erp._NUMBER.fullmatch(text):
        return Reply(erp.REPEAT,state)
    many = intent.parse_many(text)
    if many is None:
        single = intent.parse(text)
        if single is None and re.search(r'\b[0-9]{1,4}(?:\s*(?:cc|ml|l|litros?))?\b',text,re.I):
            single = intent.parse('precio '+text)
        if single is None:
            if key in {'hola','buenas','hola buenas','buenos dias','buenas tardes','buenas noches'}:
                return Reply(MORE if cart else ASK_PRODUCTS,state)
            if re.search(r'\b(?:cotiza|cotizar|caja|cajas|unidades|total|subtotal|precio|precios|rut)\b',key):
                return Reply(erp.CLARIFY,state)
            return None
        if not single.query or (single.quantity or 0)>9999:
            return Reply(erp.CLARIFY,state)
        many = [single]
    if not many:
        return Reply(erp.LIST_HELP,state)
    if len(cart)+len(many)>8:
        return Reply("Tu lista admite hasta 8 productos. Puedes quitar uno con !prueba quitar 1 "
                     "o revisar la lista con !prueba ver lista.",state)
    data = catalog.load(fresh=True)
    cart.extend(erp._pending_line(data,order) for order in many)
    return _resolve(data,state)


def answer(catalog,phone,text,state=None,rut=None):
    """Only a valid RUT opens pricing. Only a verified phone can receive suggestions."""
    state = state or {}
    key = ' '.join(erp._tokens(text))
    if key in RESET:
        result = Reply(ASK_RUT,dict(verified=None,stage='rut',cart=[]))
    elif text==identity.RECEIVED and rut:
        result = _start(catalog,phone,rut,state)
    elif text in (identity.RECEIVED,identity.INVALID):
        result = Reply("¿Me reenvías el RUT completo con su dígito verificador? Usa !prueba seguido del RUT.",
                       dict(verified=None,stage='rut',cart=[],pending=state.get('pending',[])))
    elif state.get('verified') is None:
        if key in {'sin rut','no tengo rut','no quiero dar mi rut','hablar con vendedor'}:
            return Reply('Para cotizar por aquí necesito un RUT válido. También puedes pedir atención al equipo de ventas.',
                         dict(verified=None,stage='rut',cart=[]))
        pending = state.get('pending',[])
        new = _pending(text)
        if new and len(new)+len(pending)>8:
            return Reply('Puedes cotizar hasta 8 productos. Envíame el RUT y luego la lista completa.',
                         dict(verified=None,stage='rut',cart=[]))
        result = Reply(ASK_RUT,dict(verified=None,stage='rut',cart=[],pending=pending+new))
    else:
        result = _shop(catalog,text,state)
    if result and len(result.body)>1950:
        raise CatalogError('La cotización es demasiado extensa para un mensaje. Divide la lista en dos.')
    return result


def batch(catalog, phone, texts, state=None, rut=None, *, allow_demo=False):
    commands = {text.strip().casefold() for text in texts}
    active = (state or {}).get('demo') is True
    if not active and 'demo' not in commands:
        return _batch(catalog,phone,texts,state,rut)
    reset = dict(verified=None,stage='rut',cart=[])
    if not allow_demo:
        return Reply(ASK_RUT,reset)
    if active and ('salir' in commands or any(' '.join(erp._tokens(t)) in RESET for t in texts)):
        return Reply("Demo finalizada. "+ASK_RUT,reset)
    if 'demo' in commands:
        # Do not combine a demo command with a separate RUT or pending order.
        result = _demo_start(catalog)
    elif identity.RECEIVED in texts or identity.INVALID in texts:
        result = Reply("En la demo no necesitas enviar un RUT. "+DEMO_EXIT,state)
    else:
        result = _batch(catalog,phone,texts,state)
        if result is None:
            result = Reply("Puedes practicar una cotización. "+MORE+" "+DEMO_EXIT,state)
    body = DEMO_LABEL+result.body
    if len(body)>1950:
        raise CatalogError('La cotización es demasiado extensa para un mensaje. Divide la lista en dos.')
    return Reply(body,dict(result.options,demo=True,verified=False))


def _batch(catalog, phone, texts, state=None, rut=None):
    """Several new WhatsApp messages can arrive together between two polls.
    Combine complete product lines. Never treat a rapid 'sí' as approval of an
    unseen preview or associate two submitted identities with the same basket.
    """
    if len(texts)==1:
        return answer(catalog,phone,texts[0],state,rut)
    if identity.INVALID in texts or texts.count(identity.RECEIVED)>1:
        return answer(catalog,phone,identity.INVALID)
    clean = [t for t in texts if t!=identity.RECEIVED and t.lower() not in ('hola','buenas')]
    finish = len(clean)>1 and ' '.join(erp._tokens(clean[-1])) in END|TOTAL|CONFIRM
    if finish:
        clean.pop()
    text = '\n'.join(_ADD.sub('',t) for t in clean) or 'hola'
    if identity.RECEIVED in texts:
        prior = (state or {}).get('pending',[])
        orders = prior+_pending(text)
        state = dict(verified=None,stage='rut',cart=[],pending=orders if len(orders)<=8 else [])
        result = answer(catalog,phone,identity.RECEIVED,state,rut)
    else:
        result = answer(catalog,phone,text,state)
    if finish and result and result.body.endswith(MORE):
        result.options['stage']='confirm'
        result = Reply(result.body[:-len(MORE)] + FINISH, result.options)
    return result
