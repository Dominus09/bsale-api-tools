"""WhatsApp quotes. Session options never contain a RUT or an invoice."""
import re
from decimal import Decimal

import erp
import conversation
import closing
import purchase_history
import order_text
import mixed_orders
import identity
import intent
import luna
import pricing
import product_options
import cart_edits
import quote_pages
import route_order
import customer_care
import restock
import offer_choices
import advisor
from catalog import CatalogError
from erp import Reply

TTL = 15 * 60
ASK_RUT = ("¡Hola! Soy Luna, la asistente virtual de La Quillotana. Para cotizar en Melinka, "
           "envíame !prueba y el RUT de tu negocio con dígito verificador.")
ASK_PRODUCTS = ("¿Qué necesitas para tu negocio? Puedes mandarme varios productos juntos. "
                "Por ejemplo, !prueba 2 cajas de Vital sin gas 600 cc.")
FINISH = "¿Quieres que te calcule el total con impuestos?"
OFFER = "¿Te doy el total de la cotización o quieres agregar otro producto?"
MORE = "¿Agregamos algo más? Si ya está todo, escribe !prueba listo."
RESET = {"reiniciar","cambiar rut","otro rut","cambiar cliente","cerrar sesion"}
CLEAR = {"cancelar","vaciar","vaciar lista","borrar lista","nueva cotizacion","empezar de nuevo"}
DEMO_PRODUCTS = ("Cristal clásica 470", "Cristal Ultra lata 470", "Escudo Silver lata 470")
DEMO_LABEL = "*Demo · Compras ficticias*\n"
DEMO_EXIT = "Para volver a la atención normal, escribe !prueba salir."
_PAST = re.compile(r'\b(?:pedido anterior|ultima compra|ultimo pedido|compras anteriores)\b')
_CHANGE = re.compile(r'(?:producto|cambiar|cambia)\s+([1-9][0-9]?)\s*(?::|a\s)\s*(.+)',re.I)
_REMOVE = re.compile(r'(?:quitar|quita|eliminar|elimina|saca|sacar)\s+(?:el\s+)?(?:producto\s+)?([1-9][0-9]?)',re.I)
_ADD = re.compile(r'^(?:(?:y|también|tambien|además|ademas)\s+)?(?:agr[eé]ga(?:me|le)?|agregar|suma(?:me|le)?|a[nñ]ade)\s+',re.I)


def _personal_request(text):
    if restock.is_offer_pick(' '.join(erp._tokens(text))):
        return False
    return purchase_history.wants_advice(text) or _PAST.search(' '.join(erp._tokens(text)))


def _pending(text):
    # Preserve a first product request, never a raw introductory message or identifier.
    if not identity.safe_for_model(text) or mixed_orders.variant_reply(text):
        return []
    text = product_options.list_text(conversation.unaddress(route_order.normalize(text)))
    spoken = conversation.spoken_plan(text)
    if spoken is not None:
        return [vars(o) for o in spoken.orders]
    large = route_order.bulk(text)
    if large is not None:
        return [vars(o) for o in large]
    if order_text.colloquial(text):
        return [vars(o) for o in (order_text.extract(text) or []) if o.query]
    orders = order_text.extract(text) if re.search(r"\bpacks?\b|\b[x×]\s*\d+|\bde (?:un )?litro\b",text,re.I) else intent.parse_many(text)
    if orders is None:
        single = intent.parse(text)
        orders = [single] if single else []
    if not orders or any(not o.query or (o.quantity or 0)>9999 for o in orders):
        return []
    return [vars(order) for order in orders]


def _waiting(state,text):
    """Keep a single product inquiry while waiting for identification."""
    prior = state.get('pending',[])
    question = product_options.inquiry(conversation.unaddress(route_order.normalize(text)))
    if question and len(prior)==1 and prior[0]['query']==question.query and not question.unit:
        return dict(pending=prior,asking_options=True)
    orders = prior+([vars(question)] if question else _pending(text))
    if len(orders)==1 and (question or (prior and state.get('asking_options'))):
        return dict(pending=orders,asking_options=True)
    return dict(pending=orders)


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
        if state.get('asking_options') and len(pending)==1 and 'history_page' not in state:
            return product_options.browse(data,fresh,intent.Request(**pending[0]),_resolve)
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
    if state.get('restock'):
        return _personal_shop(catalog,phone,fresh,rut,state['restock'])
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


def _suggestions(data, variants, fresh, *, keep_cart=False, reasons=None, latest=False, heading=None,
                 alongside=False):
    items = {row['id']:row for row in data['items']}
    labels, rows = [], []
    for vid in variants:
        row = items.get(vid)
        if not row or not row['price'] or row['stock'] is None:
            continue
        size = row['sec'] or row['step']
        if (row['stock']<size or size % row['step'] or size>9999 or
                not pricing.quote(row,size,'pack' if pricing.is_pack(row) else 'unit',data['checked_at'])['available']):
            continue
        name = pricing.display_name(row)
        if len(name)>130:
            continue
        rows.append(row)
        marker = ('•' if not alongside else f"Opción {len(rows)} ·") if keep_cart else f"{len(rows)}."
        why = ('\n'+reasons[vid]) if reasons and vid in reasons else ''
        labels.append(f"{marker} {name}\n{pricing.price_label(row)}"+why)
        if len(rows)==3:
            break
    refs = erp._choices(rows)
    if refs:
        if keep_cart and not alongside:
            prompt = "Conservé tu lista. Para agregar otro producto, dime cuál y en qué cantidad."
        else:
            fresh.update(suggestions=refs,suggestion_prices=[row['price'] for row in rows])
            prompt = "¿Te cotizo alguno? Puedes decirme «del primero dos cajas»."
            if keep_cart:
                fresh['alongside_cart'] = True
                prompt = "Conservé tu lista. Si quieres sumar algo, dime por ejemplo «agrega dos cajas de la opción 1»."
        title = "Según tu última factura" if latest else ("Yo revisaría estos productos" if reasons else "Opciones para reponer")
        intro = (heading+"\n" if heading else f"*{title}* · ")+"Melinka con impuestos\n"
        return Reply(intro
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


def _pack_review(rows, checked_at, state):
    """Suggest sellable neighbours without silently rounding the requested amount."""
    pos = state['pos']
    item, n, unit = rows[pos]
    step = item['step']
    if unit!='pack' or n%step==0:
        return None
    lower = n-n%step
    choices = {}
    for qty in (lower,lower+step):
        if 1<=qty<=9999:
            line = pricing._calculate(item,qty,'pack',checked_at)
            if line['available']:
                choices[qty] = line['count']
    state['pack_choice'] = dict(values=list(choices),price=item['price'] if choices else None)
    body = f"*{pricing.display_name(item)}*\nMe pediste {pricing._unit_count(n,True)}. "
    body += f"Este formato se vende en múltiplos de {step} packs.\n"
    if choices:
        body += pricing.price_label(item)+" con impuestos.\n"
        body += "\n¿Te sirven "+" o ".join(choices.values())+"?"
        if len(rows)>1:
            body += " El resto queda igual."
    else:
        body += ("No pude confirmar precio y stock para las cantidades más cercanas. "
                 f"Puedes indicar otra cantidad en packs o quitarlo con !prueba quitar {pos+1}.")
    return Reply(body,state)


def _answer_pack_choice(catalog,state,text):
    offer = state.get('pack_choice')
    if not offer or state.get('stage')!='review':
        return None
    key = ' '.join(text.lower().translate(intent._ACCENTS).split()).strip(' ¡!').removesuffix('.')
    choice = re.fullmatch(
        rf'(?:(?:si|dale|mejor|dejame|dame|la de|que sean|ponme|quiero|prefiero)[, ]+)*'
        rf'({order_text._NUMBER})(\s*(?:packs?|pks?))?(?:,? (?:nomas|porfa|por favor|gracias))?',key)
    if not choice and not re.fullmatch(r'[¿?+.,\d\s-]+(?:packs?)?\??',key):
        return None
    qty = order_text._count(choice[1]) if choice else None
    data = catalog.load(fresh=True)
    if not qty or (qty not in offer['values'] and not choice[2]):
        return _resolve(data,state)
    line = state['cart'][state['pos']]
    item = next((r for r in data['items'] if [erp._ref(r)]==line['refs']),None)
    if (not item or not pricing.quote(item,qty,'pack',data['checked_at'])['available']
            or (offer['price'] and Decimal(item['price'])!=Decimal(offer['price']))):
        result = _resolve(data,state)
        return Reply("No pude confirmar esa cantidad al mismo precio y con stock. "
                     "Mantuve tu lista.\n\n"+result.body,result.options)
    line.update(quantity=qty)
    return _resolve(data,state)


def _resolve(data, state, *, final=False, page=None):
    """Fully revalidate references and prices before preview, and again after confirmation."""
    cart = state['cart']
    keep_confirmation = page is not None and state.get('stage')=='confirm'
    advisor.forget(state)
    state.pop('options_menu',None)
    state.pop('pack_choice',None)
    state.pop('extra_offer',None)
    state.pop('pos',None)
    if page is None:
        state.pop('quote_page',None)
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
                return product_options.initial(data,state)
            name = line.get('query','')
            detail = f" ({name})" if name else ""
            return Reply(f"Necesito precisar el producto {pos+1} de {len(cart)}{detail}. "+_line_hint(pos),state)
        if len(refs)>1:
            together = mixed_orders.paired_prompt(state)
            if together:
                return together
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
            prompt = ("¿Cuántas cajas necesitas? Por ejemplo, !prueba 2 cajas."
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
    if len(rows)>8 or sum(len(r['name'])+160+len(pricing.case_suffix(r)) for r,_,_ in rows)>1650:
        rendered = quote_pages.render(rows,data['checked_at'],state,final,FINISH,MORE,_line_hint,page,keep_confirmation)
        if page is None and state['stage']=='review':
            return _pack_review(rows,data['checked_at'],state) or rendered
        return rendered
    result = pricing.preview(rows,data["checked_at"])
    if not result["available"]:
        pos = next(i for i,r in enumerate(result['lines']) if not r['available'])
        state.update(stage='review',pos=pos)
        state.pop("prices",None)
        packs = _pack_review(rows,data['checked_at'],state)
        if packs:
            return packs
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
        return quote_pages.total_reply(pricing.basket(rows,data['checked_at'])['body'],state)
    body = result['body']
    if not state.get('offered') and not state.get('demo') and len(cart)==1:
        suggestion = restock.complement(data,state)
        if suggestion and len(body)+len(suggestion)<1550:
            body += '\n\n'+suggestion
            state['offered']=True
        else:
            state.pop('extra_offer',None)
    return Reply(body+"\n\n"+MORE,state)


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


def _recommend(catalog,state,data=None):
    # The endpoint returns frequent variants only, never the customer's last invoice.
    if not state.get('demo') and not has_access(state):
        return Reply("Para recomendarte según tus compras necesito que el equipo confirme este WhatsApp. "
                     "Mientras tanto puedo cotizarte con precios de Melinka. ¿Qué productos necesitas?",state)
    advisor.forget(state)
    if not state.get('demo'):
        selected = {line['refs'][0][0] for line in state['cart'] if len(line['refs'])==1}
        variants = [vid for vid in state.get('favorites',[]) if vid not in selected]
        if variants:
            heading = "*Opciones para reponer* · Los llevaste en al menos dos días distintos."
            menu = _suggestions(data or catalog.load(fresh=True),variants,state,keep_cart=bool(state['cart']),
                                heading=heading,alongside=state.get('stage') in ('add','confirm','total'))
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
        state['suggestion_prices'] = menu.options['suggestion_prices']
        return Reply(menu.body,state)
    names = [pricing.display_name(dict(name=r[1],sec=r[2])) for r in menu.options['suggestions']]
    return Reply("Como reposición te sugiero "+", ".join(names)+". "
                 "Conservé tu lista. ¿Quieres agregar algún producto con su cantidad?",state)


def _forget_profile(state):
    state['verified'] = False
    advisor.forget(state)
    for field in ('pilot','profile','favorites'):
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
            state['suggestion_prices'] = menu.options['suggestion_prices']
        advice = menu.body if menu else "Para volver a consultar opciones de reposición, escribe !prueba sugerencias."
        if not compact and len(body)+len(advice)>800:
            body = purchase_history.overview(invoices)
        body += "\n\n"+advice
    return Reply(body,state)


def _compare_dates(catalog,invoices,state):
    advisor.forget(state)
    days, missing = restock.lapsed(invoices,state)
    if len(days)<2:
        detail = f"Solo veo compras del {days[0]}." if days else "No veo compras facturadas."
        return Reply(detail+" Para comparar necesito compras de dos días distintos.",state)
    scope = f"Revisé tus últimas {min(3,len(invoices))} facturas."
    if not missing:
        note = ("El resto ya está en tu lista o figura en las compras" if state['cart'] else
                "Todo lo que compraste antes también aparece en las compras")
        return Reply(f"{scope} {note} del {days[0]}.",state)
    title = f"{scope} Esto lo compraste antes y no aparece el {days[0]}."
    try:
        data = catalog.load(fresh=True)
    except CatalogError:
        data = None
    reasons = restock.price_lapsed(data,missing) if data else {}
    if reasons:
        if len(missing)>min(3,len(reasons)):
            title += f" Te muestro {min(3,len(reasons))} de {len(missing)} productos."
        menu = _suggestions(data,reasons,state,keep_cart=bool(state['cart']),reasons=reasons,heading=title)
        if menu:
            return menu
    lines = [f"• {purchase_history.product_label(dict(name=name))} · {stamp}"
             for name,stamp in list(missing.items())[:3]]
    return Reply(title+"\n"+"\n".join(lines)+
                 "\nPara confirmar precio y stock con ventas, escribe !prueba vendedor.",state)


def _personal_shop(catalog,phone,state,rut,action):
    if not has_access(state):
        return Reply("Para usar tus compras necesito que ventas confirme este WhatsApp. "
                     "Podemos seguir con la lista de Melinka. ¿Qué quieres cotizar?",state)
    if not rut:
        return _expired(state)
    try:
        report = catalog.history(rut,phone)
        if not has_access(report) or report.get('pilot')!=state.get('pilot'):
            return _expired(state)
        invoices = report['purchases']
        if action=='repeat':
            return restock.repeat(catalog.load(fresh=True),invoices,state,_resolve)
        if action=='lapsed':
            return _compare_dates(catalog,invoices,state)
        customer = catalog.customer(rut,phone)
        if not has_access(customer) or customer.get('pilot')!=state.get('pilot'):
            return _expired(state)
        state['favorites'] = customer['variants']
        data = catalog.load(fresh=True)
        if action=='review':
            action = advisor.Plan(habitual_only=True)
        if isinstance(action,advisor.Plan):
            return advisor.show(data,invoices,state,action,_suggestions)
        advisor.forget(state)
        latest = action=='latest'
        reasons = restock.review(data,invoices,state,latest=latest)
        menu = _suggestions(data,reasons,state,keep_cart=bool(state['cart']),reasons=reasons,latest=latest)
        if latest and not menu:
            fallback = _recommend(catalog,state,data)
            return Reply("No encontré otras opciones de la última factura que pueda cotizar ahora. "
                         "Revisé también tus productos frecuentes.\n\n"+fallback.body,fallback.options)
        return menu or Reply("No veo otros productos habituales con precio y stock confirmados. "
                             "¿Qué más necesitas cotizar?",state)
    except CatalogError:
        return Reply("No pude revisar tus compras ahora. Mantuve tu lista. Puedes volver a intentarlo "
                     "o escribir !prueba vendedor.",state)


def _updated(result,notice):
    cart = result.options['cart']
    if result.options.get('stage')=='select' and 3<len(cart)<=8:
        recap = conversation.recap(result.options)
        if len(notice)+len(recap)+len(result.body)+3<=1900:
            notice += '\n'+recap
    return Reply(notice+'\n\n'+result.body,result.options)


def _clarification(state):
    if not state['cart']:
        return Reply(erp.CLARIFY,state)
    pos = state.get('pos')
    if pos is not None:
        line = conversation.summary(state)[pos]
        name = line['name']
        if line['amount']:
            name = line['amount']+' de '+name
        if state.get('options_menu') or len(state['cart'][pos]['refs'])>1:
            missing = "¿Qué opción prefieres? Puedes decirme la marca o el número que te mostré."
        elif not line['amount']:
            missing = "¿Cuántas cajas, packs o unidades necesitas?"
        else:
            missing = "¿Qué marca y formato prefieres?"
        return Reply(f"Me falta definir {name}. {missing}",state)
    count = len(state['cart'])
    description = 'un producto' if count==1 else f'{count} productos'
    return Reply(f"Tienes {description} en la cotización. ¿Agregamos algo o ajustamos una cantidad?",state)


def _shop(catalog,text,state,interpreter=None):
    cart = state['cart']
    key = ' '.join(erp._tokens(text))
    if restock.advice_for_cart(key) and cart:
        if state['stage'] in ('select','review'):
            return Reply("Primero aclaremos el producto "+str(state['pos']+1)+". Tu lista sigue igual.",state)
        state.pop('extra_offer',None)
        offer = restock.complement(catalog.load(fresh=True),state)
        if offer:
            return Reply(offer,state)
    offer = restock.take_offer(catalog,state,text,_resolve)
    if offer:
        return offer
    if _personal_request(text) or restock.advice_for_cart(key):
        return _recommend(catalog,state)
    if state.get('suggestions'):
        picked = offer_choices.answer(catalog,state,text,_resolve)
        if picked is not None:
            return picked
    if customer_care.recap(key):
        if state.get('alongside_cart'):
            advisor.forget(state)
        if not cart:
            return Reply("Tu lista está vacía. "+ASK_PRODUCTS,state)
        body = conversation.recap(state)
        if len(body)>1500 or len(cart)>8:
            return _resolve(catalog.load(fresh=True),state,page=1)
        tail = "Para calcular el total, escribe !prueba total." if state.get('stage') not in ('select','review') else (
            "Nos queda revisar el producto "+str(state['pos']+1)+".")
        return Reply(body+'\n\n'+tail,state)
    if key in CLEAR:
        return Reply("La lista quedó vacía. "+ASK_PRODUCTS,_empty(state))
    page = quote_pages.request(key,state)
    if page is not None:
        if not cart:
            return Reply(ASK_PRODUCTS,state)
        if not state.get('quote_page'):
            return _resolve(catalog.load(fresh=True),state)
        return _resolve(catalog.load(fresh=True),state,final=state['stage']=='total',page=page)
    text = conversation.unaddress(route_order.normalize(text))
    packs = _answer_pack_choice(catalog,state,text)
    if packs:
        return packs
    question = product_options.inquiry(text)
    if question:
        return product_options.browse(catalog.load(fresh=True),state,question,_resolve)
    text = product_options.list_text(text)
    proposed = mixed_orders.propose_changes(catalog,state,text)
    if proposed is not None:
        return proposed
    mixed = mixed_orders.answer(catalog,state,text,_resolve)
    if mixed is not None:
        return mixed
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
    edited = cart_edits.parse_edit(text,state)
    if isinstance(edited,str):
        return Reply(edited,state)
    if edited is not None:
        state['cart'] = edited
        return _resolve(catalog.load(fresh=True) if edited else None,state)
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
    pos = state.get('pos')
    count = erp._COUNT.fullmatch(text)
    if count and not adding and pos is not None and state.get('options_menu'):
        # A quantity with a selling unit is not the number of a menu option.
        update = _count(count)
        if update['unit']==cart[pos]['unit'] or (not cart[pos]['unit'] and update['unit']!='pack'):
            cart[pos].update(update)
            return product_options.initial(catalog.load(fresh=True),state,terms=state['options_menu']['terms'])
    if not adding and not count and product_options.handles(state,text):
        data = catalog.load(fresh=True)
        return product_options.answer(data,state,text) or _resolve(data,state)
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
    if mixed_orders.variant_reply(text):
        # A delayed clarification (or a retried message) is never a new SKU.
        if state.get('pack_choice'):
            return _resolve(catalog.load(fresh=True),state)
        if pos is not None:
            return _clarification(state)
        if cart:
            note = conversation.recap(state)+"\n" if len(cart)<=3 else ""
            return Reply(note+"¿A qué producto de tu lista corresponde ese formato?",state)
        return Reply("¿De qué producto hablamos? Dime la marca y cuántas cajas o packs necesitas.",state)
    large = route_order.bulk(text)
    if large==[]:
        return Reply("Conservé tu lista. Para una lista larga envíame un producto por línea, "
                     "cada uno con cantidad, unidad y formato.",state)
    plan = conversation.Plan(large) if large else conversation.plan(text,state,interpreter)
    if plan is not None:
        if not plan.orders:
            return _clarification(state)
        data = catalog.load(fresh=True)
        if plan.spoken:
            plan = conversation.refine_spoken(text,state,interpreter,data,plan)
            if plan is None:
                return Reply("No pude identificar todos los productos. ¿Me repites la marca y el formato? "
                             "Dejé tu lista igual.",state)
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
            return _clarification(state)
        if _unmatched_question(cart,updated[len(cart):]):
            return Reply(UNKNOWN_PRODUCT,state)
        if len(updated)>quote_pages.MAX_LINES:
            return Reply("Puedes cotizar hasta 90 productos juntos. Conservé tu lista anterior.",state)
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
    if len(cart)+len(many)>quote_pages.MAX_LINES:
        return Reply("Tu lista admite hasta 90 productos. Puedes quitar uno con !prueba quitar 1 "
                     "o revisar la lista con !prueba ver lista.",state)
    data = catalog.load(fresh=True)
    extra = [conversation.line(data,order) for order in many]
    if _unmatched_question(cart,extra):
        return Reply(UNKNOWN_PRODUCT,state)
    cart.extend(extra)
    return _resolve(data,state)


UNKNOWN_PRODUCT = ("No identifiqué esa presentación. Conservé tu lista. ¿Me dices la marca y el formato? "
                   "También puedes escribir !prueba vendedor.")


def _unmatched_question(cart,extra):
    # A side question with no matching SKU, explicit amount or menu must
    # never block an existing quote. Retain all rows of a real multi-item order.
    return bool(cart and len(extra)==1 and not extra[0]['quantity'] and
                not extra[0]['refs'] and not extra[0].get('narrow'))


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
        waiting = _waiting(state,text)
        if len(waiting['pending'])>quote_pages.MAX_LINES:
            return Reply('Puedes cotizar hasta 90 productos. Envíame el RUT y luego la lista completa.',
                         dict(verified=None,stage='rut',cart=[]))
        result = Reply(ASK_RUT,dict(verified=None,stage='rut',cart=[],**waiting))
    else:
        result = _shop(catalog,text,state,interpreter)
    if result and len(result.body)>1950:
        raise CatalogError('La cotización es demasiado extensa para un mensaje. Divide la lista en dos.')
    return result


def version_request(text):
    return ' '.join(erp._tokens(text)) in ('version','version luna','version de luna')


def batch(catalog, phone, texts, state=None, rut=None, *, allow_demo=False, interpreter=None,
          profile_rut=None):
    commands = {text.strip().casefold() for text in texts}
    active = (state or {}).get('demo') is True
    if active and not allow_demo:
        return Reply(ASK_RUT,dict(verified=None,stage='rut',cart=[]))
    if len(texts)==1 and not rut and version_request(texts[0]):
        return Reply(luna.RELEASE,state or dict(verified=None,stage='rut',cart=[]))
    if state and state.get('revision'):
        if not active and len(texts)==1 and not rut:
            decision = mixed_orders.decide_changes(catalog,state,texts[0],_resolve)
            if decision:
                return decision
        else:
            state.pop('revision',None)
    if len(texts)>1 and not active and 'demo' not in commands:
        transfer = customer_care.batched_handoff(texts)
        if transfer:
            current = None if rut or identity.INVALID in texts or identity.RECEIVED in texts else state
            core = customer_care.without_courtesies(texts)
            if len(core)==1:
                return customer_care.reply(core[0],current or dict(verified=None,stage='rut',cart=[]),catalog)
            return customer_care.reply(transfer,current or dict(verified=None,stage='rut',cart=[]))
        texts = customer_care.without_courtesies(texts)
    if not active and customer_care._LONG in texts:
        return customer_care.reply(customer_care._LONG,state or dict(verified=None,stage='rut',cart=[]))
    if len(texts)==1 and not active and not rut:
        text = texts[0]
        action = restock.request(' '.join(erp._tokens(text)))
        if not action and purchase_history.page_for(text) is None:
            action = advisor.detect(text,state or {})
        # A question about the second suggestion must not become a selection
        # or a request for a new product called "segunda".
        if not isinstance(action,advisor.Plan) or action.detail is None:
            care = customer_care.reply(text,state or dict(verified=None,stage='rut',cart=[]),catalog)
            if care:
                return care
        if action:
            if action=='which':
                state.pop('suggestion_pointed',None)
                return Reply("¿De cuál opción hablamos? Dime el número que aparece junto al producto.",state)
            if not state or state.get('verified') is None:
                # Retain just the broad intent until identification, never raw advice text.
                pending = 'review' if action=='interpret' or isinstance(action,advisor.Plan) else action
                return Reply(ASK_RUT,dict(state or {},verified=None,stage='rut',cart=[],restock=pending))
            if action=='interpret' and has_access(state) and profile_rut:
                action = advisor.understand(text,state,interpreter)
                if isinstance(action,str):
                    return advisor.clarify(state,text,action)
            return _personal_shop(catalog,phone,state,profile_rut,action)
    page = purchase_history.page_for(texts[0]) if len(texts)==1 else None
    if page is not None:
        if not state or state.get('verified') is None:
            return Reply(ASK_RUT,dict(state or {},verified=None,stage='rut',cart=[],history_page=page))
        return _history(catalog,phone,state,page,profile_rut,False,allow_demo)
    if not active and 'demo' not in commands:
        if has_access(state or {}) and not rut:
            # Cart activity cannot prolong access to a customer's recommendations.
            wants_advice = any(_personal_request(t) or restock.advice_for_cart(' '.join(erp._tokens(t))) for t in texts)
            selecting = bool(state.get('suggestions')) and (
                len(texts)>1 or offer_choices.handles(state,texts[0]))
            if not profile_rut:
                if wants_advice or selecting:
                    return _expired(state)
                _forget_profile(state)
            elif wants_advice or selecting:
                customer = catalog.customer(profile_rut,phone)
                if not has_access(customer) or customer.get('pilot') != state.get('pilot'):
                    return _expired(state)
                state['favorites'] = customer['variants']
                if wants_advice:
                    advisor.forget(state)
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
    # A product request and its written clarification can land in one poll.
    # Only accept explicit format descriptions, never approval, an unseen
    # menu number, a new identity or an amount as a follow-up here.
    if (not rut and identity.RECEIVED not in texts and state and state.get('verified') is not None
            and 2<=len(clean)<=3 and mixed_orders.variant_reply(' y '.join(clean[1:]))
            and not mixed_orders.variant_reply(clean[0])):
        first = mixed_orders.answer(catalog,state,route_order.normalize(clean[0]),_resolve)
        if first and first.options.get('stage')=='select':
            return mixed_orders.answer(catalog,first.options,' y '.join(clean[1:]),_resolve) or first
        if first:
            return first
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
                if not cart or len(cart)>quote_pages.MAX_LINES:
                    return Reply("Conservé tu lista. Revisa los productos y sus cantidades.",state)
                return _resolve(data,dict(state,cart=cart))
    finish = len(clean)>1 and closing.classify(clean[-1]) in ('finish','total','confirm')
    if finish:
        clean.pop()
    text = '\n'.join(_ADD.sub('',t) for t in clean) or 'hola'
    if identity.RECEIVED in texts:
        prior = (state or {}).get('pending',[])
        action = restock.request(' '.join(erp._tokens(text)))
        advice = purchase_history.wants_advice(text)
        waiting = dict(pending=prior) if advice or action else _waiting(state or {},text)
        state = dict(verified=None,stage='rut',cart=[])
        if len(waiting['pending'])<=quote_pages.MAX_LINES:
            state.update(waiting)
        if action:
            state['restock']=action
        elif advice:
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
