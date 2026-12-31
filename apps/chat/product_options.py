"""WhatsApp choices for the product currently being clarified. No model calls."""
from collections import Counter
from decimal import Decimal
import re

import conversation
import erp
import intent
import pricing
import quote_pages


_PAGE = 5
_CHEAP = re.compile(r'\b(?:mas (?:barat[ao]s?|economic[ao]s?)|menor precio|mas conveniente)\b')
_LIST = re.compile(r'\b(?:marcas?|opciones?|alternativas?|variedades?|formatos?|presentaciones|precios?|disponibles?)\b')
_MORE = re.compile(r'(?:mas|ver mas|siguiente|siguientes|otra|otras|otras mas|que mas|mas opciones|'
                   r'(?:que )?(?:otras|mas) (?:marcas|opciones|alternativas)(?: (?:hay|tienes|tienen))?)(?: porfa)?')
_BACK = {'anterior','anteriores','volver','atras','pagina anterior'}
_PICK = re.compile(r'(?:(?:dame|quiero|prefiero|elijo|me quedo con) )?(?:la |el )?'
                   r'(?:opcion |numero )?([1-9])(?: porfa| por favor| nomas)?')
_VOLUME = re.compile(r'(?:(?:quiero|dame) )?(?:la |el )?(?:de )?([1-9]\d{2,4})(?: cc| ml)?(?: porfa)?')
_ASK_VOLUME = re.compile(r'\b([1-9]\d{2,4}) (?:cc|ml)\b')
_BRAND = re.compile(r'(?:(?:quiero|dame|prefiero|elijo|tienes?|tienen|hay) )?(?:de )?(?:la )?marca (.+)')
_ASK = re.compile(r'\b(?:hay|tienes?|tienen|disponible|cuales|que)\b')
_AVAILABILITY = r'(?:(?:te|les) )?(?:tienes?|tienen|tenis|hay|quedan?|manejas?|manejan|vendes?|venden)'
_KIND = r'(?:marcas?|opcion(?:es)?|alternativas?|tipos?|variedad(?:es)?|formatos?|presentacion(?:es)?)'
_WHICH = rf'(?:de )?(?:cual(?:es)?|que)(?: {_KIND})?'
_SUFFIX = rf'\b{_WHICH} {_AVAILABILITY}(?: disponibles?)?'
_TAIL = re.compile(_SUFFIX+'$')
_IN_LIST = re.compile(rf'[ ,¿]+{_SUFFIX}[ ?]*(?=$|[,;\n]|\by\b)')
_FRONT = re.compile(rf'^(?:{_WHICH} )?{_AVAILABILITY}(?: disponibles?)? (?:de )?(.+)$')
_AROUND = re.compile(rf'^{_WHICH} (?:de )?(.+?) {_AVAILABILITY}(?: disponibles?)?$')
_COURTESY = re.compile(r'^(?:(?:hola+|buenas|oye|ya|luna|lunita|wena|disculpa|consulta)[ ,!:.]+)+')
_THAT_ONE = re.compile(r'(?:ya )?(?:(?:dame|quiero|me quedo con|anotame|dejame) )?'
                       r'(?:ese|esa|esa opcion)(?: porfa| por favor| nomas| po)?')


def _question(text):
    s = ' '.join(re.sub(r'[¿?¡!]', ' ',text.casefold().translate(intent._ACCENTS)).split())
    s = _COURTESY.sub('',s).removeprefix('y ').rstrip(' .')
    s = re.sub(r'(?:[ ,]+(?:por ?fa(?:vor)?|porfi|po|poh|gracias))+$','',s)
    if _CHEAP.search(s) or _MORE.fullmatch(s) or intent._OTHER.search(s):
        return None
    # Test the framing before splitting on a comma. A second real product
    # or conflicting counts must still go through the ordinary list parser.
    if tail := _TAIL.search(s):
        product = s[:tail.start()].rstrip(' ,.:')
    elif match := _FRONT.fullmatch(s) or _AROUND.fullmatch(s):
        product = match[1]
    else:
        return None
    product = re.sub(r'^(?:la )?marca (?:de )?','',product)
    product = re.sub(r'\baceites\b','aceite',product)
    if not product or re.search(r'\b(?:cual(?:es)?|que|opcion(?:es)?|producto|linea|agrega\w*|suma\w*)\b',product):
        return None
    order = intent.parse('precio '+product)
    if order and order.query and len(order.query)<=96 and (order.quantity or 0)<=9999:
        return order
    return None


def inquiry(text):
    """Only coalesce questions about the very same item in a single poll."""
    if len(text)>540 or not conversation.safe_text(text):
        return None
    parts = [t.strip() for t in text.splitlines() if t.strip()]
    if not 1<=len(parts)<=3 or any(len(t)>180 for t in parts):
        return None
    first = _question(parts[0])
    if len(parts)==1:
        return first
    first = first or intent.parse(parts[0])
    if not first or not first.query or (first.quantity or 0)>9999 or len(first.query)>96:
        return None
    for part in parts[1:]:
        if _TAIL.fullmatch(' '.join(erp._tokens(part))):
            continue
        other = _question(part)
        if not other or other.unit or other.query!=first.query:
            return None
    return first


def list_text(text):
    """Remove a trailing availability question between explicitly counted items."""
    folded = text.lower().translate(intent._ACCENTS)
    if len(intent._AMOUNT.findall(folded))<2 or not conversation.safe_text(text):
        return text
    return _IN_LIST.sub(' ',folded) if _IN_LIST.search(folded) else text


def _listing(key):
    return (_LIST.search(key) or _CHEAP.search(key) or key.startswith(('que tienes de ','que tienen de ')) or key in ('que hay','que tienes','que tienen','cuales','cuales tienes','cuales hay')
            or re.fullmatch(r'(?:y )?(?:que|cuales) .+ (?:hay|tienes?|tienen|manejan|venden)(?: porfa)?',key))


def handles(state,text):
    pos = state.get('pos')
    if pos is None or state.get('stage')!='select':
        return False
    line = state['cart'][pos]
    if not line.get('query') or not (line.get('narrow') or len(line['refs'])>1):
        return False
    if len(text)>120 or not conversation.safe_text(text):
        return False
    key = ' '.join(erp._tokens(text))
    if intent._OTHER.search(key) or intent._AMOUNT.search(key) or '\n' in text:
        return False
    if _listing(key) or _MORE.fullmatch(key) or key in _BACK:
        return True
    # A full new order still belongs to the order parser. A short brand, a
    # number or a question is scoped to the open menu, never a new cart row.
    return bool((line.get('narrow') or state.get('options_menu')) and
                not intent._SEPARATOR.search(intent._VOLUME.sub(intent._litres,text.casefold()).removeprefix('y ')))


def _candidates(data,line):
    query = line['query']
    if line['unit']=='pack' and not erp._PACK.search(query):
        query = 'pack '+query
    candidates = erp.matches(data['items'],query,assisted=True)
    if line['refs']:
        candidates = [r for r in candidates if erp._ref(r) in line['refs']]
    return candidates


def _available(data,state,candidates):
    pos = state['pos']
    line = state['cart'][pos]
    taken = {l['refs'][0][0] for i,l in enumerate(state['cart']) if i!=pos and len(l['refs'])==1}
    # Do not let stock or a display-name collision decide between two different SKUs.
    labels = Counter(pricing.display_name(r).casefold() for r in candidates)
    rows = []
    for row in candidates:
        name = pricing.display_name(row)
        if row['id'] in taken or labels[name.casefold()]!=1 or len(name)>130:
            continue
        pack = pricing.is_pack(row)
        unit = line['unit'] or ('pack' if pack else 'unit')
        if unit=='pack' and not pack:
            continue
        n = line['quantity'] or (1 if unit=='box' else row['step'])
        if n>9999 or not pricing.quote(row,n,unit,data['checked_at'])['available']:
            continue
        rows.append(row)
    return rows


def _filter(rows,terms):
    if not terms:
        return rows
    def matches(row):
        words = set(erp._tokens(row['name']))
        if erp._classic(row):
            words.update(('clasica','clasico','normal','tradicional'))
        return words.issuperset(terms)
    return [row for row in rows if matches(row)]


def _show(state,rows,*,offset=0,notice='',terms=()):
    pos = state['pos']
    item = conversation.summary(state)[pos]
    name = item['name']
    requested = (item['amount']+' de ' if item['amount'] else '')+name
    rows = _filter(rows,terms)
    offset = max(0,offset) if offset<len(rows) else 0
    shown = rows[offset:offset+_PAGE]
    # Keep the mapping actually shown, not indexes into a changing catalog.
    state['options_menu'] = dict(offset=offset,terms=list(terms),
                                 choices=[[erp._ref(r),r['price']] for r in shown])
    if not shown:
        return erp.Reply(notice+f"No pude confirmar precio y stock para {requested}. "
                         "¿Revisamos otra marca? Para seguir sin este producto, "
                         f"escribe !prueba quitar {pos+1}.",state)
    if item['amount']:
        heading = f"Para *{requested}* tengo " + ("esta opción" if len(shown)==1 else "estas opciones")
    else:
        heading = f"Estas son las opciones de *{name}*" if len(shown)>1 else f"Tengo esta opción de *{name}*"
    lines = [notice+heading+". Precios de Melinka con impuestos."]
    for i,row in enumerate(shown,1):
        lines.append(f"{i}. {pricing.display_name(row)}\n{pricing.price_label(row)}")
    hint = ("¿Qué marca y formato prefieres? Puedes decirme el número." if item['amount'] else
            "¿Cuál te sirve y cuánto necesitas?")
    if len(shown)==1 and item['amount'] and not offset:
        hint = "¿Te sirve? Puedes decirme «dame esa»."
    if offset+len(shown)<len(rows):
        hint += " Para ver otras opciones, escribe !prueba más."
    if offset:
        hint += " Para volver, escribe !prueba anterior."
    return erp.Reply('\n\n'.join(lines+[hint]),state)


def initial(data,state,*,terms=()):
    candidates = _candidates(data,state['cart'][state['pos']])
    return _show(state,_available(data,state,candidates),terms=terms)


def _aside(data,state,order):
    # A different category asked about in passing must not take over the
    # numbered choices of a pending line or block an otherwise complete quote.
    inquiry_line = dict(query=order.query,quantity=order.quantity,unit=order.unit,refs=[])
    rows = _available(data,dict(cart=[inquiry_line],pos=0),_candidates(data,inquiry_line))
    details = [f"{pricing.display_name(row)}\n{pricing.price_label(row)}" for row in rows[:_PAGE]]
    body = ("Precios de Melinka con impuestos.\n\n"+'\n\n'.join(details) if rows else
            "No encontré esa presentación disponible.")
    tail = "Tu lista sigue igual. Si quieres agregar algo, dime la marca y la cantidad."
    if state['stage']=='select':
        pos = state['pos']
        if state.get('options_menu') or len(state['cart'][pos]['refs'])>1:
            # A number after an aside must never select an old menu entry.
            state['options_menu'] = dict(offset=0,terms=[],choices=[])
        name = conversation.summary(state)[pos]['name']
        tail = f"Tu lista sigue igual. Primero nos queda elegir el formato de {name}. ¿Cuál prefieres?"
    return erp.Reply(body+"\n\n"+tail,state)


def browse(data,state,order,resolve):
    """A product question opens or refreshes a priced choice, never picks a SKU."""
    cart = list(state['cart'])
    pos = state.get('pos') if state['stage']=='select' else None
    current = cart[pos] if pos is not None else None
    if current:
        query = current.get('query','')
        # Old sessions may have the trailing question word stored as part of
        # an unmatched name, followed by the same question as an empty row.
        repair = (not current['refs'] and not current.get('narrow') and
                  query in (order.query+' cual',order.query+' cuales'))
        if not repair and (query!=order.query or len(current['refs'])==1):
            if current.get('narrow') or len(current['refs'])>1:
                candidates = _candidates(data,current)
                terms = erp._tokens(order.query)
                if _filter(candidates,terms):
                    if order.quantity:
                        cart[pos] = dict(current,quantity=order.quantity,unit=order.unit)
                        state = dict(state,cart=cart)
                    return _show(state,_available(data,state,candidates),terms=terms)
            return _aside(data,state,order)
        if not order.quantity and current['unit']:
            order = intent.Request(order.query,current['quantity'],current['unit'])
        if repair and pos+1<len(cart):
            other = cart[pos+1]
            if (other.get('query')==order.query and not other['quantity'] and not other['unit']
                    and (other.get('narrow') or len(other['refs'])>1)):
                cart.pop(pos+1)
    elif cart and (not order.quantity or state['stage']=='review'):
        return _aside(data,state,order)
    elif len(cart)>=quote_pages.MAX_LINES:
        return erp.Reply("Tu lista admite hasta 90 productos. Conservé tu lista anterior.",state)

    line = conversation.line(data,order)
    if not line.get('query') or not (line['refs'] or line.get('narrow')):
        return erp.Reply("No encontré esa presentación en la lista de Melinka. "
                         "¿Me dices la marca o el formato?",state)
    if pos is None and cart:
        chosen = [entry['refs'][0] for entry in cart if len(entry['refs'])==1]
        if any(erp._ref(row) in chosen for row in _candidates(data,line)):
            return _aside(data,state,order)
    # Even a short catalog needs a price and stock check before presenting
    # choices. A number must resolve against the exact menu the customer saw.
    line.update(refs=[],narrow=True)
    if pos is None:
        cart.append(line)
    else:
        cart[pos] = line
    return resolve(data,dict(state,cart=cart))


def answer(data,state,text):
    """Return a reply or resolve one validated SKU in place and let checkout reprice."""
    line = state['cart'][state['pos']]
    menu = state.get('options_menu',{})
    candidates = _candidates(data,line)
    rows = _available(data,state,candidates)
    key = ' '.join(erp._tokens(text))
    if _CHEAP.search(key):
        # Compare the same content size. A cheaper small bottle or a smaller
        # pack is not necessarily a better price for the requested product.
        sizes = _ASK_VOLUME.findall(key)
        terms = sizes if len(sizes)==1 else menu.get('terms',[])
        subset = _filter(rows,terms)
        def format_of(row):
            words = erp._tokens(row['name'])
            volume = [n for n,u in zip(words,words[1:]) if n.isdigit() and u in ('cc','ml')]
            return ((volume[0] if len(volume)==1 else None),pricing.pack_size(row) if pricing.is_pack(row) else 1)
        formats = {format_of(r) for r in subset}
        if not subset:
            return _show(state,rows,notice="No encontré opciones para ese formato. ")
        if len(formats)!=1 or None in next(iter(formats)):
            return _show(state,rows,notice="¿Qué tamaño quieres comparar? Por ejemplo, !prueba la más barata de 900 cc. ")
        best = min(Decimal(r['price']) for r in subset)
        options = [r for r in subset if Decimal(r['price'])==best]
        return _show(state,options[:_PAGE],terms=terms,notice="Menor precio por "+(
            "pack" if pricing.is_pack(options[0]) else "unidad")+" para ese formato. ")
    if _MORE.fullmatch(key) or key in _BACK:
        offset = menu.get('offset',0)+(_PAGE if _MORE.fullmatch(key) else -_PAGE)
        terms = menu.get('terms',[])
        count = len(_filter(rows,terms))
        if offset>=count and count:
            return _show(state,rows,notice="No hay más opciones para esa selección. ",terms=terms)
        return _show(state,rows,offset=offset,terms=terms)
    brand = _BRAND.fullmatch(key)
    if _listing(key) and (not brand or _ASK.search(brand[1])):
        volumes = _ASK_VOLUME.findall(key)
        if len(volumes)==1:
            if _filter(rows,volumes):
                return _show(state,rows,terms=volumes)
            return _show(state,rows,notice="No encontré ese formato disponible. ")
        return _show(state,rows)
    pick = _PICK.fullmatch(key)
    choices = menu.get('choices',[])
    if pick or _THAT_ONE.fullmatch(key):
        if not pick and len(choices)!=1:
            return _show(state,rows,notice="¿A cuál te refieres? ")
        index = int(pick[1])-1 if pick else 0
        if index>=len(choices) or '?' in text or re.search(r'[-+−–—]|[.,]\d',text):
            return _show(state,rows,notice="Revisa el número de la opción. ")
        ref,price = choices[index]
    else:
        # Search all available formats, including ones on later pages. A named
        # brand with several formats must narrow the list rather than pick one.
        volume = _VOLUME.fullmatch(key)
        if volume:
            terms = [*menu.get('terms',[]),volume[1]]
        else:
            name = re.sub(r'^(?:ya[ ,]+)?(?:me quedo con|prefiero|elijo|dame|quiero)\s+','',text,flags=re.I)
            name = re.sub(r'\s+(?:nom[aá]s|po|poh|porfi)[.! ]*$','',name,flags=re.I)
            term = intent.parse('precio '+(brand[1] if brand else name))
            if not term or not term.query or term.unit:
                return _show(state,rows)
            terms = ['1000' if w=='litro' else w for w in erp._tokens(term.query) if w not in ('cc','ml','porfa')]
            previous = menu.get('terms',[])
            # "El vegetal" refers first to the brand and volume just shown.
            # A brand alone after a volume question must not switch sizes.
            if previous and (terms==['1000'] or _filter(candidates,previous+terms)):
                terms = list(dict.fromkeys(previous+terms))
            elif not any(w.isdigit() for w in terms):
                terms += [w for w in previous if w.isdigit()]
        matches = _filter(rows,terms)
        if not terms or not matches:
            return _show(state,rows,notice="No encontré esa presentación disponible. ")
        if len(_filter(candidates,terms))!=1 or '?' in text or _ASK.search(key):
            return _show(state,rows,terms=terms)
        ref = erp._ref(matches[0])
        price = next((value for shown,value in choices if shown==ref),matches[0]['price'])
    if not any(erp._ref(r)==ref and Decimal(r['price'])==Decimal(price) for r in rows):
        return _show(state,rows,notice="Cambió el precio o la disponibilidad. Vuelve a elegir. ")
    line['refs'] = [ref]
    line.pop('narrow',None)
    return None
