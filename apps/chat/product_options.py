"""WhatsApp choices for the product currently being clarified. No model calls."""
from collections import Counter
from decimal import Decimal
import re

import conversation
import erp
import intent
import pricing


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


def _show(state,rows,*,offset=0,notice='',intro=False,terms=()):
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
                         "Conservé tu lista. Puedes indicar otra marca o cambiar la cantidad "
                         f"con !prueba producto {pos+1}: seguido de la cantidad y el producto. "
                         f"Para seguir sin este producto, escribe !prueba quitar {pos+1}.",state)
    heading = (f"Para {requested}, ¿qué marca y formato prefieres?" if intro else
               f"Tengo estas opciones para {requested}.")
    lines = [notice+heading+" Precios de Melinka con impuestos."]
    for i,row in enumerate(shown,1):
        lines.append(f"{i}. {pricing.display_name(row)}\n{pricing.price_label(row)}")
    hint = "Elige con !prueba 1 o escribe la marca y el formato."
    if offset+len(shown)<len(rows):
        hint += " Para ver otras opciones, escribe !prueba más."
    if offset:
        hint += " Para volver, escribe !prueba anterior."
    return erp.Reply('\n\n'.join(lines+[hint]),state)


def initial(data,state):
    candidates = _candidates(data,state['cart'][state['pos']])
    return _show(state,_available(data,state,candidates),intro=True)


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
    if pick:
        index = int(pick[1])-1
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
            term = intent.parse('precio '+(brand[1] if brand else text))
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
