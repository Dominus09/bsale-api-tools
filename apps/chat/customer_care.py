"""High-confidence customer service intents. No model, money or order writes."""
import re

import cart_edits
import conversation
import erp
import pricing
import sales
from catalog import CatalogError


_LEAD = r'(?:(?:hola|buenas|wena+|oye|ya|por favor|luna|disculpa|perdon|consulta|una consulta) ){0,2}'
_TAIL = r'(?: por favor| porfa(?:vor)?| porfis?| gracias| xfa| poh?| luna){0,2}'
_AGENT = re.compile(
    _LEAD + r'(?:(?:me )?(?:puedo|puedes?|podrias?|quiero|necesito|quisiera|prefiero|pueden|me gustaria) )?'
    r'(?:(?:hablar|conversar|comunicarme) con |(?:me )?(?:pasame|derivame|comunicame|contactame|'
    r'pasar|derivar|comunicar|pasas|pasai|derivai|comunicai|derivas|comunicas|pasarme) (?:con |a )?|'
    r'(?:que )?me (?:atienda|atiende|llame) )?(?:(?:un|el|una|la|al|algun|alguna) )?'
    r'(?:(?:asesora?|ejecutiv[oa])(?: de ventas)?|persona(?: real| de verdad)?|human[oa]|vendedora?|equipo de ventas|'
    r'alguien de ventas|ventas)' + _TAIL)
_BUY = re.compile(r'(?:(?:ya|si|ok|dale) )?(?:confirmo (?:el |mi )?pedido|'
                  r'(?:quiero |puedes )?(?:confirmar|cerrar|hacer|enviar|ingresar|tomar) (?:el |mi )?pedido|'
                  r'(?:confirma|toma|ingresa|cierra|envia) (?:el |mi )?pedido|'
                  r'me lo llevo|quiero comprar todo|dejalo pedido)(?: porfa| por favor)?')
_CONFIRM = re.compile(r'(?:(?:ya|si|ok|dale) )?(?:confirmo (?:el |mi )?pedido|'
                      r'(?:ingresa|toma|confirma) (?:el |mi )?pedido|me lo llevo|quiero comprar todo|'
                      r'dejalo pedido)(?: porfa| por favor)?')
_DISCOUNT = re.compile(r'\b(?:descuentos?|ofertas?|promos?|promociones|promocion|mejor precio|'
                       r'mejorar (?:el )?precio|me (?:haces|hacen) precio|rebajas?)\b')
_DELIVERY = re.compile(
    _LEAD + r'(?:y )?(?:(?:me puedes decir|quisiera saber|sabes|sabi) )?'
    r'(?:cuando|que dias?|para cuando|en que dias?) '
    r'(?:despachan|reparten|entregan|(?:van|vienen|pasan)(?= (?:pa |a |para )?melinka)|'
    r'hacen (?:el |los )?(?:despachos?|repartos?)|'
    r'(?:(?:es|son|sale|salen|seria|tienen|hay) )?(?:el |los )?(?:proximos? )?(?:despachos?|repartos?|viajes?))'
    r'(?: (?:para |pa |a |en |hacia )?melinka)?(?: esta semana)?' + _TAIL)
_CLAIM = re.compile(
    r'(?:(?:hola|oye|disculpa|buenas) )?(?:tengo (?:un )?(?:reclamo|problema con mi pedido)|'
    r'quiero (?:hacer un reclamo|reclamar)|(?:no me llego|me llego mal|me llego incompleto) (?:el |mi )?pedido|'
    r'(?:el |mi )?pedido (?:llego mal|llego incompleto|no llego)|me faltaron (?:\d+ )?(?:cajas?|productos?))')
_HELP = re.compile(
    _LEAD + r'(?:ayuda|necesito ayuda|me ayudas|me ayudai|que puedes hacer|como (?:hago un pedido|'
    r'funciona|te pido|puedo cotizar|cotizo|sigo|seguimos|retomo(?: la cotizacion| mi pedido)?)|'
    r'(?:me perdi|me confundi|me enrede|estoy confundid[oa]|no (?:te |lo )?(?:entiendo|entendi|cache|cacho))'
    r'(?: bien| nada| como sigo| como seguimos| que hago ahora)?|'
    r'no se cual|me (?:repites|repetis|explicas|explicai)(?: de nuevo)?|en que (?:ibamos|quedamos|estabamos)|'
    r'(?:quiero )?retomar (?:mi |la )?(?:cotizacion|pedido)|retomemos|que sigue|que hago ahora)' + _TAIL)
_PACK_HELP = re.compile(
    _LEAD + r'(?:como es lo de los packs|por que|(?:por que )?no (?:se )?(?:puedo |puede |pueden )?'
    r'(?:pedir |llevar |ser )?(\d+) packs?)' + _TAIL)
_THANKS = re.compile(
    r'(?:(?:ya|vale|wena+|buena+|bacan|genial) )?(?:(?:muchas |mil )?gracias+(?: por (?:todo|la ayuda))?'
    r'|te pasaste|se agradece|vale)' + _TAIL)
_BYE = re.compile(
    r'(?:(?:ya|vale|gracias|muchas gracias) ){0,2}(?:cha[ou]+|adios|hasta (?:luego|manana|pronto)|'
    r'que (?:te vaya bien|tengas (?:buen dia|buena tarde))|nos vemos|despues (?:te escribo|seguimos))' + _TAIL)
_STATUS = {'que llevo','que llevo anotado','que tengo','que tengo anotado','como va mi pedido','que llevamos',
           'que tengo en la lista','que me anotaste','resumen','resumen del pedido','como va la lista','mi pedido',
           'mi lista','ver lista','lista actual','muestrame mi pedido','muestrame la lista','ver pedido'}
_LONG = '[Mensaje demasiado largo]'
_COURTESY = {'hola','buenas','buenos dias','buenas tardes','buenas noches','porfa','gracias','por favor','muchas gracias'}
_BOX = re.compile(r'(?:cuantas (?:unidades |latas |botellas |packs )?(?:trae|vienen|entran)(?: en| por)?'
                  r'(?: la| una)?(?: caja)?|de cuantas son)(?: (?:de |del )?(.+))?')


def recap(key):
    return key in _STATUS


def handoff(key):
    return bool(_AGENT.fullmatch(key) or _BUY.fullmatch(key) or _CLAIM.fullmatch(key))


def without_courtesies(texts):
    core = [t for t in texts if ' '.join(erp._tokens(t)) not in _COURTESY]
    return core or texts


def batched_handoff(texts):
    # Courtesy messages often arrive in the same poll. Avoid interpreting
    # separate negatives, amounts or questions as an affirmative handoff.
    core = [' '.join(erp._tokens(t)) for t in without_courtesies(texts)]
    if not any(re.search(r'\b(?:no|nunca|todavia|espera|mejor no|despues)\b',t) for t in core):
        for t in core:
            if _AGENT.fullmatch(t):
                return t
    if len(core)==1 and handoff(core[0]):
        return core[0]
    joined = ' '.join(core)
    return joined if handoff(joined) else None


def when_limited(state):
    hint = " Tu lista sigue igual. Puedes verla con !prueba qué llevo." if state.get('cart') else ""
    return erp.Reply("Para revisar esa duda con el equipo, escribe !prueba vendedor."+hint,state)


def _pending_step(state):
    """Explain the current question using only the choices already shown in this chat."""
    pos = state['pos']
    cart = state['cart']
    line = cart[pos]
    label = conversation.summary(state)[pos]
    name = label['name'][:75]
    refs = line['refs']
    if state.get('pack_choice'):
        options = state['pack_choice']['values']
        if options:
            amounts = ' o '.join(pricing._unit_count(q,True) for q in options)
            extra = " El resto queda igual." if len(cart)>1 else ""
            item = dict(name=refs[0][1],sec=refs[0][2])
            return (f"{name}{pricing.case_suffix(item)}. En este formato no puedo cotizar {label['amount']}. "
                    f"¿Te sirven {amounts}?"+extra)
        return f"Necesito revisar la cantidad de {name}. Dime otra cantidad en packs o escribe !prueba vendedor."
    if state['stage']=='review':
        return (f"Hay que revisar el producto {pos+1}, {name}. "
                f"Puedes quitarlo con !prueba quitar {pos+1} o escribir !prueba vendedor.")
    if len(cart)>1 and all(not item['quantity'] for item in cart):
        return (f"Ya tengo los {len(cart)} productos. Dime las cantidades en ese orden, separadas por comas, "
                "y al final si son cajas o unidades. Para ver el orden, escribe !prueba qué llevo.")
    if 'options_menu' in state:
        # Never infer numbers from the full catalog, which can change between turns.
        refs = [ref for ref,_ in state['options_menu']['choices']]
    if not refs:
        if line.get('narrow'):
            return f"Nos falta elegir {name}. Para revisar las opciones, escribe !prueba qué marcas tienes."
        return (f"Me falta identificar el producto {pos+1}. Escribe «!prueba producto {pos+1}:» "
                "y agrega la cantidad, la marca y el formato.")
    if len(refs)>1 or 'options_menu' in state:
        requested = (label['amount']+' de ' if label['amount'] else '')+name
        intro = f"Vamos con el producto {pos+1}, {requested}."
        labels = [f"{i}. {erp._menu_label(ref)}" for i,ref in enumerate(refs,1)]
        if sum(map(len,labels))<=210:
            return '\n'.join([intro,*labels,"¿Cuál prefieres? Dime el número o el formato."])
        return intro+" ¿Qué marca y formato prefieres? Puedes ver las opciones con !prueba qué marcas tienes."
    ref = refs[0]
    if pricing.is_pack({'name':ref[1]}):
        if line['unit']=='unit' and line['quantity']:
            packs = pricing._unit_count(line['quantity'],True)
            return f"Me pediste {label['amount']} de {name}. Este formato se vende por pack. ¿Te referías a {packs}?"
        return f"Ya tengo {name}. ¿Cuántos packs necesitas?"
    units = "cajas o unidades" if ref[2] else "unidades"
    return f"Ya tengo {name}. ¿Cuántas {units} necesitas?"


def _guide(state):
    """Local resumption. Never sends the cart, suggestions or profile to the model."""
    if state.get('verified') is None:
        prefix = "Ya tengo tu lista. " if state.get('pending') else ""
        return prefix+"Para cotizar en Melinka, envíame !prueba y el RUT de tu negocio con dígito verificador."
    if state.get('box_question'):
        return "¿De qué producto quieres saber cuántas unidades trae la caja? Dime su nombre."
    if state.get('pos') is not None:
        return _pending_step(state)
    count = len(state.get('cart',[]))
    if not count:
        if state.get('suggestions'):
            return ("Puedes elegir una sugerencia con su número y cantidad, por ejemplo "
                    "«!prueba 2 cajas de la opción 1». También puedes pedirme otro producto.")
        return ("Dime qué necesitas y cuánto. Por ejemplo, «!prueba 2 cajas de Vital sin gas 600 cc». "
                "Puedes enviar varios productos juntos.")
    if state.get('stage')=='total':
        return ("Ya tienes el total. Puedes cambiar tu lista o escribir "
                "«!prueba confirmo el pedido» para que ventas lo revise.")
    amount = "un producto" if count==1 else f"{count} productos"
    if state.get('stage')=='confirm':
        return f"Tienes {amount}. ¿Te calculo el total con impuestos? Puedes responder «!prueba dale» o seguir agregando."
    return f"Tienes {amount}. Puedes agregar algo más, revisar tu lista con !prueba qué llevo o pedirme el total."


def _box_answer(ref):
    item = dict(name=ref[1],sec=ref[2])
    count = ref[2]
    label = pricing.display_name(item)
    if not count:
        return f"Necesito que ventas confirme el formato de {label}. Escribe !prueba vendedor."
    content = pricing.case_contents(item)
    inside = pricing.pack_size(item)
    if inside:
        content += f" ({pricing._unit_count(count * inside)} en total)"
    return f"La caja de {label} trae {content}."



def _box_reply(key,state,catalog):
    pending = state.pop('box_question',False)
    ask = _BOX.fullmatch(key)
    if not ask and not pending:
        return None
    cart = state['cart']
    target = (ask[1] or '') if ask else key
    target = re.sub(r'^(?:la de |el de |la |el )','',target)
    if not ask and (not target or len(target)>82 or re.search(
            r'\b(?:agrega|quita|suma|cambia|quiero|necesito|cajas?|packs|unidades|precio|cuanto)\b',target)):
        return None
    if target.isdigit() and state.get('stage') in ('add','confirm','total') and not state.get('suggestions'):
        target = 'producto '+target
    hits = cart_edits._targets(cart,target,None,'lookup') if cart and target else list(range(len(cart)))
    if len(hits)==1 and len(cart[hits[0]]['refs'])==1:
        return erp.Reply(_box_answer(cart[hits[0]]['refs'][0]),state)
    if not hits and target and catalog and not target.isdigit() and len(target)<=82:
        try:
            matches = erp.matches(catalog.load()['items'],target,assisted=True)
        except CatalogError:
            return erp.Reply("No pude revisar ese formato ahora. Tu lista sigue igual. Escribe !prueba vendedor.",state)
        if len(matches)==1:
            return erp.Reply(_box_answer(erp._ref(matches[0])),state)
        if not matches and not ask and not target.startswith(('que tiene','que viene','que no','esa','aquella')):
            return None
    if not ask and not hits and not target.startswith(('que tiene','que viene','que no','esa','aquella')):
        return None
    hint = ' Dime el nombre o la línea de tu lista.' if len(cart)>1 else ' Dime la marca y el formato.'
    return erp.Reply("¿De qué producto necesitas saber cuántas unidades trae la caja?"+hint,
                     dict(state,box_question=True))


def reply(text,state,catalog=None):
    key = ' '.join(erp._tokens(text))
    cart = state.get('cart',[])
    if text==_LONG:
        return erp.Reply("El mensaje es muy largo y no lo incorporé. Envíalo en partes, un producto por línea. "
                         "Tu lista anterior sigue igual.",state)
    if handoff(key):
        note = "Dejo la conversación pendiente para que te atienda el equipo de ventas por aquí."
        if (catalog is not None and _CONFIRM.fullmatch(key) and re.fullmatch(r'[a-záéíóúüñA-ZÁÉÍÓÚÜÑ ,.!¡]+',text)
                and state.get('stage')=='total' and not state.get('demo') and not state.get('alias_prompt')):
            try:
                prepared = sales.prepare(catalog,state)
            except (CatalogError,sales.ReviewError):
                return erp.Reply("Necesito que ventas revise el precio y el stock de tu lista. "
                                 "El pedido queda por confirmar.",dict(state,handoff=True))
            if prepared:
                return erp.Reply("Dejo tu cotización para revisión de ventas. "
                                 "El pedido y el despacho quedan por confirmar.",
                                 dict(state,handoff=True,order_draft=prepared))
        if _CLAIM.fullmatch(key):
            note = "Lamento el inconveniente. "+note+" Cuéntanos qué ocurrió para que podamos revisarlo."
        elif _BUY.fullmatch(key) or cart:
            note += " El pedido y el despacho quedan por confirmar con ventas."
        return erp.Reply(note,dict(state,handoff=True))
    if state.get('pack_choice'):
        question = _PACK_HELP.fullmatch(key)
        if question and (not question[1] or question[1]==str(cart[state['pos']]['quantity'])):
            return erp.Reply(_guide(state),state)
    if _HELP.fullmatch(key):
        intro = ("Te ayudo a cotizar, cambiar cantidades y revisar tu lista. "
                 if key in ('ayuda','que puedes hacer') else "")
        return erp.Reply(intro+_guide(state),state)
    if _BYE.fullmatch(key):
        return erp.Reply("¡Que te vaya bien!"+(" Tu cotización sigue sin confirmar." if cart else ""),state)
    if _THANKS.fullmatch(key):
        return erp.Reply("¡De nada! "+("Si quieres, seguimos con tu cotización." if cart else
                                      "Aquí estoy por si necesitas algo más."),state)
    if _DISCOUNT.search(key):
        hint = sales.volume_hint(catalog,state)
        if hint:
            return erp.Reply(hint,state)
        return erp.Reply("Uso los precios de Melinka. Para consultar descuentos por volumen, "
                         "escribe !prueba vendedor."+(" Tu lista sigue igual." if cart else ""),state)
    if (re.search(r'\b(?:flete|despacho|envio|reparto)\b',key) and
            re.search(r'\b(?:precio|valor|costo|cuanto|cobran|cuesta|gratis)\b',key)):
        return erp.Reply('Ventas confirma el valor del despacho a Melinka. '
                         'Escribe !prueba vendedor para revisarlo con el equipo.',state)
    if state.get('verified') is None:
        return None
    if _DELIVERY.fullmatch(key):
        return erp.Reply("Solemos despachar a Melinka los jueves o viernes. Para confirmar la próxima fecha, "
                         "escribe !prueba vendedor."+(" Tu lista sigue igual." if cart else ""),state)
    if key in ('como pago','como puedo pagar','a que cuenta transfiero','datos de transferencia','me das la cuenta',
               'como se paga','puedo pagar a credito','cuanto cuesta el despacho','cuanto sale el flete',
               'cuando llega mi pedido','donde esta mi pedido','cuando me llega','cuando llega el camion'):
        return erp.Reply("Ese dato debe confirmarlo ventas. Escribe !prueba vendedor para que te atiendan por aquí."+
                         (" Tu lista queda guardada mientras seguimos conversando." if cart else ""),state)
    if key in ('es con iva','los precios incluyen iva','incluye iva','con iva','incluye impuestos','es precio final'):
        return erp.Reply('Los precios de Melinka que te muestro incluyen impuestos. '
                         'El equipo confirma el despacho y la cotización no reserva stock.',state)
    return _box_reply(key,state,catalog)


def context(prompt,flow,max_length):
    """A small operational hint, never contacts, catalog, cart contents or purchases."""
    if not flow:
        return prompt
    stages = {
        'rut':'Falta identificar el negocio.',
        'select':'Ya hay una lista. Falta aclarar una presentación o cantidad.',
        'review':'Hay una línea pendiente de revisar.',
        'add':'Hay una lista editable.' if flow.get('cart') else 'El cliente ya se identificó para cotizar.',
        'confirm':'Se ofreció el total. Falta que lo solicite.',
        'total':'Ya vio una cotización. El pedido sigue sin confirmar.',
    }
    stage = stages.get(flow.get('stage'),'')
    if flow.get('pack_choice'):
        stage = 'Falta ajustar la cantidad de packs.'
    elif flow.get('options_menu'):
        stage = 'El cliente está eligiendo una presentación.'
    hint = (stage+' Responde su duda sin reiniciar la cotización. No pidas el RUT ni digas que hiciste cambios. '
            'Si requiere una persona, ofrece !prueba vendedor.')
    return prompt+'\n'+hint if len(prompt)+len(hint)<max_length else prompt


def checked_reply(body):
    """Only the ERP or a human may give commercial commitments."""
    value = body.casefold().translate(str.maketrans('áéíóú','aeiou'))
    if (re.search(r'[$%]|\b(?:clp|pesos|descuento|te reserve|reservado|pagado)\b|\d',value)
            or re.search(r'\b(?:confirmad[oa]s?|reservam\w*|reservad[ao]s?|ya reserv\w*|'
                         r'(?:te |se |lo )?(?:entregamos|despachamos|despacha|despacho|entregara|llegara|llega) '
                         r'(?:hoy|el|este|ma[ñn]ana|pasado)|hay stock|tenemos stock|tenemos disponible|en stock|sin stock|'
                         r'pedido (?:listo|registrado|ingresado|confirmado)|te confirmo|te derive|'
                         r'(?:anote|agregue|registre|ingrese|reserve|cambie|quite|sume|actualice|derivamos)|'
                         r'vendedor te|sale el|llega el|llegamos el|se entrega el)\b',value)):
        return 'No puedo confirmar eso desde aquí. Para revisarlo con ventas, escribe !prueba vendedor.'
    return body
