"""WhatsApp quotes. Session options never contain a RUT or an invoice."""
import re
from decimal import Decimal

import erp
import conversation
import closing
import purchase_history
import order_text
import identity
import intent
import pricing
from catalog import CatalogError
from erp import Reply

TTL = 15 * 60
ASK_RUT = ("¡Hola! Soy el asistente de La Quillotana. Para cotizar y sugerirte productos, "
           "¿me compartes el RUT de tu negocio con dígito verificador? En este piloto usa !prueba seguido del RUT.")
ASK_PRODUCTS = "¿Qué te gustaría cotizar? Por ejemplo, !prueba 2 cajas de Cristal clásica 470."
FINISH = "¿Quieres el total con impuestos? Responde !prueba sí dale o agrega otro producto."
OFFER = "¿Te doy el total de la cotización o quieres agregar otro producto?"
MORE = "Puedes agregar otro producto o escribir !prueba listo cuando termines."
RESET = {"reiniciar","cambiar rut","otro rut","cambiar cliente","cerrar sesion"}
CLEAR = {"cancelar","vaciar","vaciar lista","borrar lista","nueva cotizacion","empezar de nuevo"}
DEMO_PRODUCTS = ("Cristal clásica 470", "Cristal Ultra lata 470", "Escudo Silver lata 470")
DEMO_LABEL = "*Demo · Compras ficticias*\n"
DEMO_EXIT = "Para volver a la atención normal, escribe !prueba salir."
_PAST = re.compile(r'\b(?:pedido anterior|ultima compra|ultimo pedido|compras anteriores)\b')
_CHANGE = re.compile(r'(?:producto|cambiar|cambia)\s+([1-8])\s*(?::|a\s)\s*(.+)',re.I)
_REMOVE = re.compile(r'(?:quitar|quita|eliminar|elimina|saca|sacar)\s+(?:el\s+)?(?:producto\s+)?([1-8])',re.I)
_ADD = re.compile(r'^(?:(?:y|también|tambien|además|ademas)\s+)?(?:agr[eé]ga(?:me|le)?|agregar|suma(?:me|le)?|a[nñ]ade)\s+',re.I)
_PICK = re.compile(r'([1-9][0-9]{0,3})\s*(cajas?|cjs?|packs?|unidades?|unidad|uds?)\s+(?:de\s+)?(?:la\s+)?(?:opci[oó]n\s*)?([1-3])',re.I)


def _personal_request(text):
    return purchase_history.wants_advice(text) or _PAST.search(' '.join(erp._tokens(text)))


def _pending(text):
    # Preserve a first product request, never a raw introductory message or identifier.
    if not identity.safe_for_model(text):
        return []
    orders = order_text.extract(text) if re.search(r"\bpacks?\b|\b[x×]\s*\d+|\bde (?:un )?litro\b",text,re.I) else intent.parse_many(text)
    if orders is None:
        single = intent.parse(text)
        orders = [single] if single else []
    if not orders or any(not o.query or (o.quantity or 0)>9999 for o in orders):
        return []
    return [vars(order) for order in orders]


def has_access(state):
    """A temporary operator grant is distinct from customer verification."""
    return not state.get('demo') and (state.get('verified') is True or state.get('pilot') is True)


def _start(catalog, phone, rut, state):
    customer = catalog.customer(rut,phone)
    fresh = dict(verified=customer["verified"], stage="add", cart=[])
    if customer.get('pilot') is True:
        fresh['pilot'] = True
    if has_access(fresh) and customer['variants']:
        fresh['favorites'] = customer['variants']
    pending = state.get('pending',[]) if state.get('stage')=='rut' else []
    if pending:
        data = catalog.load(fresh=True)
        fresh['cart'] = conversation.merge(data,fresh,conversation.Plan([intent.Request(**o) for o in pending]))
        if not fresh['cart']:
            fresh['cart'] = []
            return Reply(ASK_PRODUCTS,fresh)
        order = _resolve(data, fresh)
        if 'history_page' not in state:
            return order
        fresh = order.options
    if 'history_page' in state:
        return _history(catalog,phone,fresh,state['history_page'],rut,False,False)
    if state.get('advice'):
        return _recommend(catalog,fresh)
    if fresh.get('pilot'):
        # A plain RUT in the operator's pilot shows real invoices and suggestions
        # immediately. Never replace a product request already waiting for its RUT.
        return _history(catalog,phone,fresh,1,rut,True,False)
    if fresh.get('favorites'):
        menu = _suggestions(catalog.load(fresh=True),customer['variants'],fresh)
        if menu:
            return menu
    return Reply("¡Gracias! Usaremos la lista de Melinka. "+ASK_PRODUCTS, fresh)


def _suggestions(data, variants, fresh, *, keep_cart=False):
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
        marker = '•' if keep_cart else f"{len(rows)}."
        labels.append(f"{marker} {name}\n{pricing.price_label(row)}")
    refs = erp._choices(rows)
    if refs:
        if keep_cart:
            prompt = "Conservé tu lista. Para agregar otro producto, dime cuál y en qué cantidad."
        else:
            fresh.update(suggestions=refs)
            prompt = "¿Te interesa alguno? Escribe !prueba 1 para elegir o dime qué producto y cantidad necesitas."
        return Reply("*Opciones para reponer*\nTus productos habituales a precio de Melinka con impuestos incluidos.\n\n"
                     +"\n\n".join(labels)+"\n\n"+prompt, fresh)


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
    return Reply("Precios de Melinka y stock de Bodega Central según el ERP.\n"
                 "Escribe !prueba historial para ver tres compras de ejemplo.\n\n"+body+"\n\n"+DEMO_EXIT,fresh)


def _line_hint(pos):
    return (f"Para corregirlo, escribe !prueba producto {pos+1}: seguido de la cantidad y el producto "
            f"con su formato. Para quitarlo, escribe !prueba quitar {pos+1}.")


def _resolve(data, state, *, final=False):
    """Fully revalidate references and prices before preview, and again after confirmation."""
    cart = state['cart']
    state.pop('suggestions',None)
    state.pop('pos',None)
    if not cart:
        return Reply(ASK_PRODUCTS,_empty(state))
    if len(cart)>1 and all(not item['quantity'] for item in cart):
        state.update(stage='select',pos=0)
        summary = conversation.recap(state) or f"Tengo {len(cart)} productos para cotizar."
        if len(cart)==2 and cart[0]['unit'] in (None,'box') and cart[1]['unit']=='pack':
            return Reply(summary+" ¿Cuántas cajas del primero y cuántos packs del segundo necesitas?",state)
        return Reply(summary+"\n\n¿Qué cantidad necesitas de cada uno? Envíalas en el mismo orden "
                     "separadas por comas e indica si son unidades o cajas.",state)
    rows, included = [], set()
    for pos,line in enumerate(cart):
        refs = line['refs']
        state.update(stage='select',pos=pos)
        if not refs:
            if line.get('narrow') and line.get('query'):
                item = conversation.summary(state)[pos]
                requested = (item['amount']+' de ' if item['amount'] else '')+item['name']
                return Reply(f"Para {requested} hay varias opciones. ¿Qué marca y formato necesitas? "
                             "Puedes escribirlos después de !prueba sin repetir la cantidad.",state)
            name = line.get('query','')
            detail = f" ({name})" if name else ""
            return Reply(f"Necesito precisar el producto {pos+1} de {len(cart)}{detail}. "+_line_hint(pos),state)
        if len(refs)>1:
            title = f"Producto {pos+1} de {len(cart)} · ¿Qué presentación necesitas?"
            summary = conversation.recap(state) if 1<len(cart)<=3 else ''
            return erp._menu(refs,state,(summary+'\n\n' if summary else '')+title)
        ref = refs[0]
        current = next((r for r in data['items'] if r['id']==ref[0]),None)
        if current is None or erp._ref(current)!=ref:
            line['refs'] = []
            return Reply(f"Cambió la presentación del producto {pos+1}. "+_line_hint(pos),state)
        if ref[0] in included:
            line['refs'] = []
            return Reply(f"La misma presentación aparece dos veces. Revisa el producto {pos+1}. "+_line_hint(pos),state)
        pack = pricing.is_pack(current)
        if pack and line['unit']=='unit' and line['quantity']:
            n = line['quantity']
            size = pricing.pack_size(current)
            detail = f" ({n*size} unidades en total)" if size else ""
            return Reply(f"Para {pricing.display_name(current)} anoté {n} unidades. "
                         f"¿Te refieres a {n} packs{detail}? Si es así, escribe !prueba {n} packs. "
                         "Si quieres unidades sueltas, dime el formato con "+f"!prueba producto {pos+1}: "
                         "seguido de la cantidad y el producto.",state)
        if line['unit']=='pack' and not pack:
            line.update(quantity=None,unit=None)
            return Reply(f"¿Qué cantidad de {pricing.display_name(current)} necesitas en cajas o unidades?",state)
        if not line['quantity'] or not line['unit']:
            prompt = (f"¿Cuántas cajas de {current['sec']} unidades necesitas? Por ejemplo, !prueba 2 cajas."
                      if current['sec'] else "¿Cuántas unidades necesitas? Por ejemplo, !prueba 2 unidades.")
            if pack:
                prompt = "¿Cuántos packs necesitas? Por ejemplo, !prueba 2 packs."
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
    unit = {'p':'pack','c':'box'}.get(match[2].lower()[0],'unit')
    return dict(quantity=int(match[1]),unit=unit)


def _empty(state):
    fresh = dict(verified=state['verified'],stage='add',cart=[])
    if has_access(state):
        for field in ('pilot','profile','favorites'):
            if field in state:
                fresh[field] = state[field]
    return fresh


def _recommend(catalog,state):
    # The endpoint returns frequent variants only, never the customer's last invoice.
    if not state.get('demo') and not has_access(state):
        return Reply("Para recomendarte según tus compras necesito que el equipo confirme este WhatsApp. "
                     "Mientras tanto puedo cotizarte con precios de Melinka. ¿Qué productos necesitas?",state)
    state.pop('suggestions',None)
    if not state.get('demo'):
        selected = {line['refs'][0][0] for line in state['cart'] if len(line['refs'])==1}
        variants = [vid for vid in state.get('favorites',[]) if vid not in selected]
        if variants:
            menu = _suggestions(catalog.load(fresh=True),variants,state,keep_cart=bool(state['cart']))
            if menu:
                return menu
        if state['cart']:
            return Reply("Por ahora no tengo otras sugerencias con precio y stock confirmados. "
                         "Conservé tu lista. Para revisar el total, escribe !prueba total.",state)
        return Reply("Por ahora no tengo sugerencias de reposición con precio y stock confirmados. "
                     "¿Qué producto te gustaría cotizar?",state)
    menu = _demo_start(catalog)
    if not menu or not menu.options.get('suggestions'):
        return Reply("Por ahora no tengo sugerencias de reposición disponibles. "+ASK_PRODUCTS,state)
    if not state['cart']:
        state['suggestions'] = menu.options['suggestions']
        return Reply(menu.body,state)
    names = [pricing.display_name(dict(name=r[1],sec=r[2])) for r in menu.options['suggestions']]
    return Reply("Como reposición te sugiero "+", ".join(names)+". "
                 "Conservé tu lista. ¿Quieres agregar algún producto con su cantidad?",state)


def _forget_profile(state):
    state['verified'] = False
    for field in ('pilot','profile','favorites','suggestions'):
        state.pop(field,None)


def _expired(state):
    _forget_profile(state)
    return Reply("La identificación venció. Para revisar tus compras, envía de nuevo el RUT con !prueba.",state)


def _history(catalog,phone,state,page,profile_rut,recommend,allow_demo):
    demo = bool(state.get('demo') and allow_demo)
    if demo:
        invoices = purchase_history.demo_purchases()
    else:
        denied = ("Para mostrarte tus compras necesito que el equipo confirme este WhatsApp "
                  "como principal para el RUT. Puedes seguir cotizando con la lista de Melinka.")
        if allow_demo:
            denied += " Para probar con compras ficticias, escribe !prueba demo y luego !prueba historial."
        if not has_access(state):
            return Reply(denied,state)
        if not profile_rut:
            return _expired(state)
        try:
            result = catalog.history(profile_rut,phone)
        except CatalogError:
            return Reply("El historial no está disponible en este momento. Tu cotización sigue igual. "
                         "Puedes reintentar con !prueba historial.",state)
        if not has_access(result) or result.get('pilot') != state.get('pilot'):
            if state.get('pilot'):
                return _expired(state)
            _forget_profile(state)
            return Reply(denied,state)
        invoices = result['purchases']
    # A long automatic history used to bury (or entirely displace) the suggestions.
    # Explicit history requests always retain the full paginated invoice detail.
    compact = recommend and sum(len(invoice['items']) for invoice in invoices)>5
    body = purchase_history.overview(invoices) if compact else purchase_history.render(invoices,page,demo=demo)
    # The purchase list and the current quotation are separate. Do not change
    # a menu awaiting a variant or interpret an invoice number as a product.
    if state['cart']:
        body += "\n\nConservé tu lista actual."
        if state['stage']=='confirm':
            body += " "+FINISH
    elif recommend and page in (0,1):
        try:
            menu = _recommend(catalog,state.copy())
        except CatalogError:
            menu = None
        if menu and menu.options.get('suggestions'):
            state['suggestions'] = menu.options['suggestions']
        advice = menu.body if menu else "Para volver a consultar opciones de reposición, escribe !prueba sugerencias."
        if not compact and len(body)+len(advice)>800:
            body = purchase_history.overview(invoices)
        body += "\n\n"+advice
    return Reply(body,state)


def _updated(result,notice):
    cart = result.options['cart']
    if result.options.get('stage')=='select' and len(cart)>3:
        notice += '\n'+conversation.recap(result.options)
    return Reply(notice+'\n\n'+result.body,result.options)


def _shop(catalog,text,state,interpreter=None):
    cart = state['cart']
    key = ' '.join(erp._tokens(text))
    if _personal_request(text):
        return _recommend(catalog,state)
    if key in CLEAR:
        return Reply("La lista quedó vacía. "+ASK_PRODUCTS,_empty(state))
    counts = order_text.series(text)
    if counts is not None:
        needed = sum(not l['quantity'] for l in cart)
        updated = conversation.fill(cart,counts)
        if not updated:
            if not needed:
                return Reply("¿A qué productos corresponden esas cantidades? "+ASK_PRODUCTS,state)
            return Reply(f"Conservé tu lista. Me faltan {needed} cantidades. Envíalas en orden, "
                         "separadas por comas, y escribe al final «en unidades» o «en cajas».",state)
        state['cart'] = updated
        result = _resolve(catalog.load(fresh=True),state)
        return _updated(result,"Anoté las cantidades en el mismo orden.")
    corrected = conversation.correction(text,state)
    if corrected is not None:
        if not corrected:
            return Reply("¿Qué línea quieres cambiar? Por ejemplo, !prueba producto 1: 3 cajas. "
                         "Por ahora mantengo tu lista.",state)
        state['cart'] = corrected
        return _resolve(catalog.load(fresh=True),state)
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
        cart[index] = conversation.line(data,intent.Request(**orders[0]))
        return _resolve(data,state)

    action = closing.classify(text)
    if state['stage']=='select' and state.get('pos') is not None:
        current = cart[state['pos']]
        if (current['quantity'] and current['unit']=='unit' and len(current['refs'])==1
                and pricing.is_pack({'name':current['refs'][0][1]})
                and (action=='confirm' or key in ('packs','son packs','si packs'))):
            current['unit'] = 'pack'
            return _resolve(catalog.load(fresh=True),state)
    if action in ('total','confirm','finish') or key in {'ver lista','mi lista','lista actual'}:
        if not cart:
            return Reply(ASK_PRODUCTS,state)
        if state['stage'] in ('select','review'):
            return _resolve(catalog.load(fresh=True),state)
        if action=='finish' or (action=='confirm' and state['stage']!='confirm'):
            state['stage']='confirm'
            return Reply(FINISH,state)
        return _resolve(catalog.load(fresh=True),state,final=action in ('total','confirm'))
    if action=='decline':
        if state['stage']=='confirm':
            state['stage']='add'
        return Reply(MORE if cart else ASK_PRODUCTS,state)

    adding = bool(_ADD.match(text))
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
    if pos is not None and cart[pos].get('narrow') and not adding and not count:
        line = cart[pos]
        if (line.get('query') and len(text)<=72 and conversation.safe_text(text)
                and not intent._AMOUNT.search(key) and not intent._SEPARATOR.search(text)
                and not intent._OTHER.search(key) and not intent._UNSAFE.search(intent._VOLUME.sub(intent._litres,key))):
            data = catalog.load(fresh=True)
            term = intent.parse("precio "+text)
            if term and term.query and not term.unit:
                query = ' '.join(dict.fromkeys((line['query']+' '+term.query).split()))
                refined = conversation.line(data,intent.Request(query,line['quantity'],line['unit']))
                if refined['refs'] or refined.get('narrow'):
                    cart[pos] = refined
                    return _resolve(data,state)
    if count and len(cart)>1 and any(not l['quantity'] for l in cart):
        update = _count(count)
        compatible = [l for l in cart if not l['quantity'] and l['refs']
                      and l['unit'] in (None,update['unit'])
                      and all(pricing.is_pack({'name':r[1]})==(update['unit']=='pack')
                              for r in l['refs'])]
        if len(compatible)==1:
            compatible[0].update(update)
            return _resolve(catalog.load(fresh=True),state)
        return Reply("¿Para qué producto es esa cantidad? Puedes indicar el nombre y la cantidad juntos.",state)
    if pos is not None:
        line = cart[pos]
        refs = line['refs']
        if len(refs)>1:
            choice = erp._choice(refs,text)
            if choice is not None:
                line['refs'] = [refs[choice]]
                return _resolve(catalog.load(fresh=True),state)
        if count and (len(refs)==1 or not line['quantity']):
            line.update(_count(count))
            return _resolve(catalog.load(fresh=True),state)
        if erp._NUMBER.fullmatch(text) or count:
            return Reply(f"Revisa la opción del producto {pos+1}. "+_line_hint(pos),state)
    if count or erp._NUMBER.fullmatch(text):
        return Reply(erp.REPEAT,state)
    plan = conversation.plan(text,state,interpreter)
    if plan is not None:
        retry = "Conservé tu lista. ¿Me aclaras el producto, el formato y la cantidad?" if cart else erp.CLARIFY
        if not plan.orders:
            return Reply(retry,state)
        data = catalog.load(fresh=True)
        if (not adding and plan.choice is None and state['stage'] in ('select','review')
                and conversation.same_list(cart,plan.orders)):
            # The customer rewrote the pending list. Retain any SKU choices and
            # use only the most recent explicit quantities, never sum both lists.
            replacing = any(l['quantity'] for l in cart)
            state['cart'] = [dict(l,quantity=o.quantity,unit=o.unit) for l,o in zip(cart,plan.orders)]
            result = _resolve(data,state)
            if replacing:
                return _updated(result,f"Actualicé los {len(cart)} productos con las cantidades de tu última lista.")
            return result
        updated = conversation.merge(data,state,plan)
        if not updated:
            return Reply(retry,state)
        if len(updated)>8:
            return Reply("Puedes cotizar hasta 8 productos juntos. Conservé tu lista anterior.",state)
        state['cart'] = updated
        return _resolve(data,state)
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
            if state['stage']=='confirm' and not intent._OTHER.search(key):
                return Reply("Tu cotización sigue lista. ¿Te calculo el total o quieres cambiar algo?",state)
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
    cart.extend(conversation.line(data,order) for order in many)
    return _resolve(data,state)


def answer(catalog,phone,text,state=None,rut=None,interpreter=None):
    """Only a valid RUT opens pricing. Personal data requires an ERP grant."""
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
        if purchase_history.wants_advice(text):
            return Reply(ASK_RUT,dict(verified=None,stage='rut',cart=[],pending=state.get('pending',[]),advice=True))
        if key in {'sin rut','no tengo rut','no quiero dar mi rut','hablar con vendedor'}:
            return Reply('Para cotizar por aquí necesito un RUT válido. También puedes pedir atención al equipo de ventas.',
                         dict(verified=None,stage='rut',cart=[]))
        pending = state.get('pending',[])
        counts = order_text.series(text)
        if pending and counts is not None:
            return Reply(ASK_RUT,dict(state,pending=conversation.fill(pending,counts) or pending))
        new = _pending(text)
        if new and len(new)+len(pending)>8:
            return Reply('Puedes cotizar hasta 8 productos. Envíame el RUT y luego la lista completa.',
                         dict(verified=None,stage='rut',cart=[]))
        result = Reply(ASK_RUT,dict(verified=None,stage='rut',cart=[],pending=pending+new))
    else:
        result = _shop(catalog,text,state,interpreter)
    if result and len(result.body)>1950:
        raise CatalogError('La cotización es demasiado extensa para un mensaje. Divide la lista en dos.')
    return result


def batch(catalog, phone, texts, state=None, rut=None, *, allow_demo=False, interpreter=None,
          profile_rut=None):
    commands = {text.strip().casefold() for text in texts}
    active = (state or {}).get('demo') is True
    if active and not allow_demo:
        return Reply(ASK_RUT,dict(verified=None,stage='rut',cart=[]))
    page = purchase_history.page_for(texts[0]) if len(texts)==1 else None
    if page is not None:
        if not state or state.get('verified') is None:
            return Reply(ASK_RUT,dict(state or {},verified=None,stage='rut',cart=[],history_page=page))
        return _history(catalog,phone,state,page,profile_rut,False,allow_demo)
    if not active and 'demo' not in commands:
        if has_access(state or {}) and not rut:
            # Cart activity cannot prolong access to a customer's recommendations.
            wants_advice = any(_personal_request(t) for t in texts)
            picks = state.get('suggestions',[])
            selecting = picks and any(_PICK.fullmatch(t) or erp._choice(picks,t) is not None
                                      for t in (_ADD.sub('',t) for t in texts))
            if not profile_rut:
                if wants_advice:
                    return _expired(state)
                _forget_profile(state)
            elif wants_advice or selecting:
                customer = catalog.customer(profile_rut,phone)
                if not has_access(customer) or customer.get('pilot') != state.get('pilot'):
                    return _expired(state)
                state['favorites'] = customer['variants']
                if wants_advice:
                    state.pop('suggestions',None)
        return _batch(catalog,phone,texts,state,rut,interpreter)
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
        result = _batch(catalog,phone,texts,state,interpreter=interpreter)
        if result is None:
            result = Reply("Puedes practicar una cotización. "+MORE+" "+DEMO_EXIT,state)
    body = result.body if result.body.startswith(DEMO_LABEL) else DEMO_LABEL+result.body
    if len(body)>1950:
        raise CatalogError('La cotización es demasiado extensa para un mensaje. Divide la lista en dos.')
    return Reply(body,dict(result.options,demo=True,verified=False))


def _batch(catalog, phone, texts, state=None, rut=None, interpreter=None):
    """Several new WhatsApp messages can arrive together between two polls.
    Combine complete product lines. Never treat a rapid 'sí' as approval of an
    unseen preview or associate two submitted identities with the same basket.
    """
    if len(texts)==1:
        return answer(catalog,phone,texts[0],state,rut,interpreter)
    if identity.INVALID in texts or texts.count(identity.RECEIVED)>1:
        return answer(catalog,phone,identity.INVALID)
    clean = [t for t in texts if t!=identity.RECEIVED and t.lower() not in ('hola','buenas')]
    # A question about an invoice must not swallow a second WhatsApp with actual items.
    requests = [t for t in clean if not _personal_request(t)]
    asked_history = len(requests)!=len(clean) and bool(requests)
    if asked_history:
        clean = requests
    # Adjacent messages can arrive in one poll. Keep the boundary between the
    # product list and a sequence of counts, even before identification.
    if len(clean)>=2 and order_text.series(clean[-2]) is not None:
        previous = (_pending(clean[0]) if len(clean)==3 else
                    (state or {}).get('cart',[]) if len(clean)==2 else [])
        if not _ADD.match(clean[-1]) and conversation.same_list(previous,order_text.extract(clean[-1]) or []):
            clean = [clean[-1]]
    if len(clean)==2 and order_text.series(clean[1]) is not None:
        names = _pending(clean[0])
        if len(names)>1 and all(not item['quantity'] for item in names):
            filled = conversation.fill(names,order_text.series(clean[1]))
            if not filled:
                # Keep every item and ask for counts again, never assign a prefix.
                clean = clean[:1]
            elif identity.RECEIVED in texts:
                waiting = dict(verified=None,stage='rut',cart=[],pending=filled)
                return answer(catalog,phone,identity.RECEIVED,waiting,rut)
            elif (state or {}).get('verified') is None:
                return Reply(ASK_RUT,dict(verified=None,stage='rut',cart=[],pending=filled))
            else:
                data = catalog.load(fresh=True)
                orders = [intent.Request(**item) for item in filled]
                cart = conversation.merge(data,state,conversation.Plan(orders))
                if not cart or len(cart)>8:
                    return Reply("Conservé tu lista. Revisa los productos y sus cantidades.",state)
                return _resolve(data,dict(state,cart=cart))
    finish = len(clean)>1 and closing.classify(clean[-1]) in ('finish','total','confirm')
    if finish:
        clean.pop()
    text = '\n'.join(_ADD.sub('',t) for t in clean) or 'hola'
    if identity.RECEIVED in texts:
        prior = (state or {}).get('pending',[])
        advice = purchase_history.wants_advice(text)
        orders = prior if advice else prior+_pending(text)
        state = dict(verified=None,stage='rut',cart=[],pending=orders if len(orders)<=8 else [])
        if advice:
            state['advice'] = True
        result = answer(catalog,phone,identity.RECEIVED,state,rut)
    else:
        result = answer(catalog,phone,text,state,interpreter=interpreter)
    if finish and result and result.body.endswith(MORE):
        result.options['stage']='confirm'
        result = Reply(result.body[:-len(MORE)] + FINISH, result.options)
    if (asked_history and result and result.options.get('verified') is False
            and not result.options.get('pilot') and not (state or {}).get('demo')):
        result = Reply("Para consultar compras anteriores hay que confirmar este WhatsApp. "+result.body,result.options)
    if result and len(result.body)>1950:
        raise CatalogError('La cotización es demasiado extensa para un mensaje. Divide la lista en dos.')
    return result
