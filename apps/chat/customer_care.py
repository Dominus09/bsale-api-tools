"""High-confidence customer service intents. No model, money or order writes."""
import re

import cart_edits
import erp
import pricing
import sales
from catalog import CatalogError


_AGENT = re.compile(
    r'(?:(?:hola|buenas|oye|ya|por favor) )?(?:(?:me )?(?:puedes?|podria|podrias?|quiero|'
    r'necesito|quisiera|prefiero|pueden|me gustaria) )?'
    r'(?:(?:hablar|conversar) con |(?:pasame|derivame|pasar|comunicar|comunicarme|pasas|pasar con) (?:con |a )?|'
    r'(?:que )?me (?:atienda|llame) )?(?:(?:un|el|una|la|al|algun) )?'
    r'(?:asesor[a]?|persona|persona real|humano|vendedor[a]?|ejecutiv[oa]|equipo de ventas|ventas)'
    r'(?: por favor| porfa| gracias)?')
_BUY = re.compile(r'(?:(?:ya|si|ok|dale) )?(?:confirmo (?:el |mi )?pedido|'
                  r'(?:quiero |puedes )?(?:confirmar|cerrar|hacer|enviar|ingresar|tomar) (?:el |mi )?pedido|'
                  r'(?:confirma|toma|ingresa|cierra|envia) (?:el |mi )?pedido|'
                  r'me lo llevo|quiero comprar todo|dejalo pedido)(?: porfa| por favor)?')
_CONFIRM = re.compile(r'(?:(?:ya|si|ok|dale) )?(?:confirmo (?:el |mi )?pedido|'
                      r'(?:ingresa|toma|confirma) (?:el |mi )?pedido|me lo llevo|quiero comprar todo|'
                      r'dejalo pedido)(?: porfa| por favor)?')
_DISCOUNT = re.compile(r'\b(?:descuentos?|ofertas?|promociones|promocion|mejor precio|rebaja)\b')
_DELIVERY = re.compile(
    r'(?:(?:hola|buenas|oye|consulta|una consulta) )?(?:(?:me puedes decir|quisiera saber|sabes) )?'
    r'(?:cuando|que dias?|para cuando|en que dias?) '
    r'(?:despachan|reparten|entregan|hacen (?:el |los )?(?:despachos?|repartos?)|'
    r'(?:(?:es|son|sale|salen|seria|tienen|hay) )?(?:el |los )?(?:proximos? )?(?:despachos?|repartos?))'
    r'(?: (?:para |a |en |hacia )?melinka)?(?: esta semana| porfa| por favor)?')
_CLAIM = re.compile(
    r'(?:(?:hola|oye|disculpa|buenas) )?(?:tengo (?:un )?(?:reclamo|problema con mi pedido)|'
    r'quiero (?:hacer un reclamo|reclamar)|(?:no me llego|me llego mal|me llego incompleto) (?:el |mi )?pedido|'
    r'(?:el |mi )?pedido (?:llego mal|llego incompleto|no llego)|me faltaron (?:\d+ )?(?:cajas?|productos?))')
_HELP = {'ayuda','que puedes hacer','como hago un pedido','como funciona','como te pido','como puedo cotizar'}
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
    return bool(_AGENT.fullmatch(key) or _BUY.fullmatch(key) or _CLAIM.fullmatch(key)
                or key=='quiero que me atienda una persona')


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
    return erp.Reply(("Tu lista sigue aquí. Puedes revisarla con !prueba qué llevo. " if state['cart'] else
                      "Puedo ayudarte a cotizar productos con la lista de Melinka. ")+
                     "Para revisar esa consulta con el equipo, escribe !prueba vendedor.",state)


def _box_answer(ref):
    item = dict(name=ref[1],sec=ref[2])
    count = ref[2]
    label = pricing.display_name(item)
    if not count:
        return f"Necesito que ventas confirme el formato de {label}. Escribe !prueba vendedor."
    if pricing.is_pack(item):
        unit = 'pack' if count==1 else 'packs'
        inside = pricing.pack_size(item)
        if inside:
            unit += f" de {inside} unidades ({count*inside} unidades en total)"
    else:
        unit = 'unidad' if count==1 else 'unidades'
    return f"La caja de {label} trae {count} {unit}."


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
    if key in _HELP:
        return erp.Reply("Puedo cotizar, revisar tus compras y armar una lista contigo. "
                         "Para empezar, envía !prueba y el RUT de tu negocio. "
                         "Si prefieres hablar con el equipo, escribe !prueba vendedor." if
                         state.get('verified') is None else
                         "Puedes agregar productos, cambiar cantidades o revisar tu lista. "
                         "Prueba con !prueba qué llevo, !prueba qué me falta reponer o !prueba vendedor.",state)
    if _DISCOUNT.search(key):
        hint = sales.volume_hint(catalog,state)
        if hint:
            return erp.Reply(hint,state)
        return erp.Reply("Puedo cotizarte con la lista de Melinka. Para revisar una oferta o un descuento por volumen, "
                         "escribe !prueba vendedor. "+("Mantuve tu lista." if cart else
                         "Para cotizar, envíame el RUT de tu negocio." if state.get('verified') is None else
                         "¿Qué productos necesitas?"),state)
    if (re.search(r'\b(?:flete|despacho|envio|reparto)\b',key) and
            re.search(r'\b(?:precio|valor|costo|cuanto|cobran|cuesta|gratis)\b',key)):
        return erp.Reply('Ventas confirma el valor del despacho a Melinka. '
                         'Escribe !prueba vendedor para revisarlo con el equipo.',state)
    if state.get('verified') is None:
        return None
    if _DELIVERY.fullmatch(key):
        return erp.Reply("Los despachos a Melinka suelen ser jueves o viernes. Para confirmar la próxima fecha, "
                         "escribe !prueba vendedor."+(" Tu lista sigue guardada." if cart else ""),state)
    if key in ('no entiendo','no entendi','me perdi','estoy confundido','no se cual','no te entiendo'):
        if state.get('pos') is not None:
            pos = state['pos']
            line = cart[pos]
            if line.get('narrow') or len(line['refs'])>1:
                hint = "Puedes ver opciones con !prueba qué marcas tienes."
            elif not line['quantity']:
                hint = "Dime la cantidad y si son cajas, unidades o packs."
            else:
                hint = "Indícame el formato y la cantidad que prefieres."
            return erp.Reply(f"Vamos de a uno. Nos queda revisar el producto {pos+1}. {hint} "
                             f"Puedes seguir sin él con !prueba quitar {pos+1} o pedir ayuda con !prueba vendedor.",state)
        return erp.Reply(("Revisa tu lista con !prueba qué llevo o pide el total con !prueba total." if cart else
                          "Envíame un producto, por ejemplo !prueba 1 caja de Vital sin gas 600 cc.")+
                         " Si prefieres hablar con alguien, escribe !prueba vendedor.",state)
    if key in ('gracias','muchas gracias','ya gracias','vale gracias','te pasaste','muchas gracias por todo'):
        if state['stage']=='total':
            return erp.Reply("¡De nada! Para revisar el pedido con el equipo, escribe !prueba vendedor.",state)
        return erp.Reply("¡De nada! "+("Tengo tu lista aquí por si quieres seguir." if cart else
                                      "Cuando quieras, mándame los productos que necesitas."),state)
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
    hint = (stage+' Responde solo su duda. No reinicies la cotización ni pidas el RUT otra vez. '
            'Si requiere una persona, ofrece !prueba vendedor.')
    return prompt+'\n'+hint if len(prompt)+len(hint)<max_length else prompt


def checked_reply(body):
    """Only the ERP or a human may give commercial commitments."""
    value = body.casefold().translate(str.maketrans('áéíóú','aeiou'))
    if (re.search(r'[$%]|\b(?:clp|pesos|descuento|te reserve|reservado|pagado)\b|\d',value)
            or re.search(r'\b(?:confirmad[oa]s?|reservam\w*|reservad[ao]s?|ya reserv\w*|'
                         r'(?:te |se |lo )?(?:entregamos|despachamos|despacha|despacho|entregara|llegara|llega) '
                         r'(?:hoy|el|este|ma[ñn]ana|pasado)|hay stock|tenemos stock|tenemos disponible|en stock|sin stock|'
                         r'pedido (?:listo|registrado|ingresado|confirmado)|te confirmo|te deriv[eé]|'
                         r'vendedor te|sale el|llega el|llegamos el|se entrega el)\b',value)):
        return ('Para confirmar esos datos, escribe !prueba vendedor y el equipo lo revisará por aquí. '
                'Si quieres cotizar, dime el producto y su formato.')
    return body
