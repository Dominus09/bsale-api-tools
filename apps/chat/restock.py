"""Local recommendations. Source sales stay out of the model and session."""
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal
import re

import erp
import intent
import pricing
import quote_pages


_REPEAT = re.compile(r'(?:me )?(?:repite|repiteme|repetir|quiero repetir|cotiza|cotizame|vuelve a cotizar|'
                     r'me cotizas|quiero cotizar|arma|armame) (?:lo mismo (?:que |de )?(?:en )?)?'
                     r'(?:mi |el |la |del )?(?:ultima factura|ultima compra|ultimo pedido)(?: porfa| por favor)?')
_BEFORE = (r'(?:antes )?(?:te |les )?(?:compraba|comprabamos|pedia|pediamos|llevaba)(?: antes)? '
           r'(?:y|pero|que) ')
_LAPSED = re.compile(
    r'(?:(?:hola|oye|y|ya|luna) )?(?:(?:dime|muestrame|quiero saber|me dices|'
    r'(?:me )?(?:puedes|podrias) (?:decir|decirme|mostrar|mostrarme)) )?'
    r'(?:(?:que|q|cuales|cuales son los)(?: (?:productos|cosas|articulos|marcas)(?: que)?)?|'
    r'(?:los )?productos que|lo que|(?:hay )?algun producto que) '
    r'(?:(?:he dejado|deje|hemos dejado|dejamos) de (?:comprar|pedir|llevar|reponer|encargar)(?:te|les)?|'
    rf'{_BEFORE}(?:ya no|ahora no)|'
    rf'(?:{_BEFORE})?(?:ahora )?(?:ya )?no (?:te |les )?(?:'
    r'compro|compramos|pido|pedimos|llevo|repongo|'
    r'(?:volvi a |he vuelto a )(?:comprar|pedir|llevar)|'
    r'(?:he |haya )(?:comprado|pedido|llevado|repetido)|compre|pedi|lleve|repuse|repeti)(?: mas)?)'
    r'(?: ultimamente| la ultima vez| en (?:mi |la |el )?(?:ultima compra|ultima factura|ultimo pedido))?'
    r'(?: porfa| por favor| gracias| po)?')
_REVIEW = re.compile(r'(?:que (?:me )?(?:falta|faltaria)(?: por| para| de)?(?: reponer| pedir| comprar| agregar)?|'
                     r'que (?:productos )?(?:repito|suelo comprar|compro siempre|compro mas|pido siempre|'
                     r'repongo|(?:me )?recomiendas (?:para )?reponer)|'
                     r'(?:mis )?(?:productos habituales|mas comprados|favoritos|lo de siempre|reposicion)|'
                     r'que (?:me )?(?:sugieres|recomiendas) (?:para |de )?(?:reposicion|reponer|lo de siempre))'
                     r'(?: porfa| por favor)?')
_MORE = re.compile(r'(?:que (?:mas (?:me )?(?:sugieres|recomiendas|agrego|le pongo|podria agregar)|'
                   r'(?:me )?(?:sugieres|recomiendas) para (?:acompanar|completar)(?: el pedido| mi pedido)?)|'
                   r'(?:ver |dame un )?complementos?)(?: porfa)?')
_QTY = rf'([1-9]\d{{0,3}}|{"|".join(intent._NUMBERS)}) (cajas?|unidades|unidad|packs?)'
_ADD = re.compile(r'(?:si )?(?:agrega(?:me)?|suma(?:me)?|dame|quiero|ponme) '+_QTY+
                  r' (?:de )?(?:la |esa |el |ese )?(?:sugerencia|complemento)(?: porfa| por favor)?')
_FOLLOWUP = re.compile(r'(?:si )?(?:agregala|agregalo|de esa|de ese) '+_QTY+r'(?: porfa| por favor)?')


_LAST_ADVICE = re.compile(
    r'(?:(?:hola|oye) )?(?:que )?(?:(?:me |nos )?(?:puedes |podrias )?)?'
    r'(?:recomiendas|recomendar(?:me)?|sugieres|sugerir(?:me)?|recomiendame algo|sugiereme algo) '
    r'(?:de |segun |en base a |del )?(?:mi |el |la )?'
    r'(?:pedido anterior|compra anterior|ultima factura|ultimo pedido|ultima compra)(?: porfa)?')


_ASK_RESTOCK = re.compile(
    r'(?:(?:hola|oye|ya|y|luna) )?(?:'
    r'(?:(?:hay |tienes |tendras )?(?:alguna |una )?reposicion|algo (?:mas )?para reponer)'
    r'(?: que (?:me |nos )?(?:recomiendes|recomendarias|aconsejes|sugieras|sugieres|recomiendas))?|'
    r'que (?:me |nos )?(?:aconsejas|recomendarias|conviene|sugieres|deberia|debo|recomiendas) '
    r'(?:volver a )?(?:pedir|comprar|reponer|encargar)|'
    r'(?:me )?(?:aconsejas|sugieres|recomiendas) (?:alguna reposicion|algo para reponer))'
    r'(?: porfa| por favor| gracias| po)?')


def request(key):
    if _LAPSED.fullmatch(key):
        return 'lapsed'
    if _LAST_ADVICE.fullmatch(key):
        return 'latest'
    if _REPEAT.fullmatch(key):
        return 'repeat'
    if _REVIEW.fullmatch(key) or _ASK_RESTOCK.fullmatch(key):
        return 'review'
    return None


def is_offer_pick(key):
    return bool(_ADD.fullmatch(key) or 'de la sugerencia' in key or 'del complemento' in key)


def advice_for_cart(key):
    return bool(_MORE.fullmatch(key))


def _exact(name):
    return ' '.join(name.casefold().split())


def lapsed(invoices,state):
    """Compare billed dates. Rows from separate invoices on the same day count together.

    The caller reauthorizes the lookup. Do not persist the dates or send them to a model.
    The result is historical even when a product has left the catalog.
    """
    if state.get('demo') or not (state.get('verified') is True or state.get('pilot') is True):
        return (), {}
    by_day = defaultdict(dict)
    for invoice in sorted(invoices,key=lambda bill:bill['date'],reverse=True)[:3]:
        for line in invoice['items']:
            by_day[invoice['date']][_exact(line['name'])] = line['name']
    days = sorted(by_day,reverse=True)
    scope = tuple(date.fromisoformat(day).strftime('%d/%m/%Y') for day in days)
    if len(days)<2:
        return scope, {}
    selected = {_exact(ref[1]) for line in state['cart'] for ref in line['refs']}
    earlier = set().union(*(by_day[d] for d in days[1:]))
    ranked = []
    for name in earlier.difference(by_day[days[0]],selected):
        previous = [i for i in range(1,len(days)) if name in by_day[days[i]]]
        ranked.append((-len(previous),previous[0],name))
    return scope, {by_day[days[i]][name]:scope[i] for _,i,name in sorted(ranked)}


def _offerable(row,checked_at):
    # Check one complete case, or the ERP minimum if no case size is known.
    size = row['sec'] or row['step']
    if size>9999 or len(pricing.display_name(row))>130:
        return False
    unit = 'pack' if pricing.is_pack(row) else 'unit'
    return pricing.quote(row,size,unit,checked_at)['available']


def price_lapsed(data,missing):
    # Invoices have no variant ID. Never break ties by stock or by removing SEC.
    matches = defaultdict(list)
    for row in data['items']:
        matches[_exact(row['name'])].append(row)
    reasons = {}
    for label,stamp in missing.items():
        rows = matches[_exact(label)]
        if len(rows)==1 and _offerable(rows[0],data['checked_at']):
            reasons[rows[0]['id']] = f"Lo compraste el {stamp}."
    return reasons


# These labels narrow *already matched* products. Never use them to map a
# purchase to a different brand, variant, case size or pack.
_CATEGORIES = {
    'cerveza': {'cerveza','cristal','escudo','budweiser','heineken','corona','austral'},
    'bebida': {'bebida','bebidas','gaseosa','gaseosas','fanta','sprite','pepsi','bilz','pap'},
    'agua': {'agua','aguas','vital','benedictino','cachantun'},
    'aceite': {'aceite','aceites'},
    'jugo': {'jugo','jugos','nectar','nectares','watts'},
    'vino': {'vino','vinos'},
    'otros_alcoholes': {'sidra','sidras','espumante','espumantes','champagne'},
    'licor': {'licor','licores','destilado','destilados','pisco','piscos','mistral','ron',
              'whisky','whiskey','tequila','vodka','gin'},
}
_FOCUS_WORDS = {'chela':'cerveza','chelas':'cerveza','bebidas':'bebida','aguas':'agua',
                'aceites':'aceite','licores':'licor','packs':'pack','latas':'lata',
                'copetes':'copete','vinos':'vino','jugos':'jugo','litro':'1000'}


def _category(words):
    if not words:
        return None
    # "Atún en aceite" is not an oil. Never classify by a substring.
    if words[0] in _CATEGORIES['aceite']:
        return 'aceite'
    if words[0] in _CATEGORIES['agua']:
        return 'agua'
    pairs = set(zip(words,words[1:]))
    if ('coca','cola') in pairs:
        return 'bebida'
    if pairs & {('royal','guard'),('stella','artois')}:
        return 'cerveza'
    if ('alcoholicas' in words or 'alcoholica' in words) and 'no' not in words:
        return 'otros_alcoholes'
    for kind,terms in _CATEGORIES.items():
        if kind!='aceite' and terms.intersection(words):
            return kind


def _focus_words(focus):
    return {_FOCUS_WORDS.get(w,w) for w in erp._tokens(focus) if w not in ('de','la','el','los','las')}


def matches_focus(row,focus):
    """Use the exact same product or category filter for prices and suggestions."""
    return not focus.strip() or _matches_focus(row,_focus_words(focus))


def _matches_focus(row,wanted):
    if not wanted or '+' in row['name']:  # don't offer liquor-and-mixer bundles as soft drinks
        return False
    words = erp._label_words(row['name'])
    kind = _category(words) or _category(erp._label_words(row['type']))
    terms = set(words)
    if kind in ('cerveza','vino','licor','otros_alcoholes') and not re.search(
            r'\b(?:sin alcohol|sin grado|no alcoh[oó]licas?|0[.,]0)\b',row['name'],re.I):
        terms.add('copete')
    if 'mistral' in terms and 'apple' in terms:
        terms.add('manzana')
    if wanted & {'normal','clasica','original'} and (erp._regular_cola(words) or erp._classic(row)):
        terms.update(('normal','clasica','original'))
    if 'cc' in terms or 'ml' in terms:
        terms.update(('ml','cc'))
    return all(kind==word if word in _CATEGORIES else word in terms for word in wanted)


def _reason(row,days,latest,favorite):
    # A billed amount is not a forecast, a net purchase or a proposed order.
    if not days:
        return ("Es habitual y no figura en la última factura." if latest else
                "Es uno de tus productos habituales.")
    last = max(days)
    amount = days[last]
    frequency = "Es uno de tus habituales. " if favorite else ''
    if len(days)>1:
        frequency = f"Lo llevaste en {len(days)} fechas distintas. "
    if last!=latest:
        return (frequency or "Lo compraste antes. ")+"No figura en tu compra más reciente."
    if amount!=int(amount):
        return frequency+"Figura en tu compra más reciente."
    count = pricing._unit_count(int(amount),pricing.is_pack(row))
    verb = "se facturó" if amount==1 else "se facturaron"
    return frequency+f"En tu última compra {verb} {count}."


def ranked_offers(data,invoices,state,*,focus='',exclude=(),habitual_only=False):
    """Return variant IDs and short reasons in display order, without changing the cart.

    The caller checks current access with the ERP. Invoice lines carry no ID, so
    compare full labels (including SEC) against the *entire* catalog before any
    filtering. Neither a failed stock check nor a filter can resolve ambiguity.
    """
    if state.get('demo') or not (state.get('verified') is True or state.get('pilot') is True):
        return {}
    bills = sorted(invoices,key=lambda bill:bill['date'],reverse=True)[:3]
    latest = bills[0]['date'] if bills else None
    billed = defaultdict(lambda:defaultdict(Decimal))
    for bill in bills:
        for line in bill['items']:
            billed[_exact(line['name'])][bill['date']] += Decimal(line['quantity'])

    blocked = set(exclude)
    blocked.update(ref[0] for line in state['cart'] for ref in line['refs'])
    # The ERP returns IDs bought on >=2 separate dates in 180 days, net of returns.
    favorites = {vid:i for i,vid in enumerate(state.get('favorites',()))}
    words = _focus_words(focus)
    if focus.strip() and not words:
        return {}
    counts = Counter(_exact(row['name']) for row in data['items'])
    rank = []
    for row in data['items']:
        vid, name = row['id'], _exact(row['name'])
        if vid in blocked or counts[name]!=1 or (name not in billed and vid not in favorites):
            continue
        if (words and not _matches_focus(row,words)) or not _offerable(row,data['checked_at']):
            continue
        days = billed.get(name,{})
        if habitual_only and vid not in favorites and len(days)<2:
            continue
        # Prioritize repeated dates and omissions, never compare pack and bottle volumes.
        # A longer-term favorite may be absent from all three invoices.
        frequency = len(days) if len(days)>1 else int(vid in favorites)
        recent = date.fromisoformat(max(days)).toordinal() if days else 0
        key = (-frequency,latest in days,favorites.get(vid,len(favorites)),-recent,vid)
        rank.append((key,row,_reason(row,days,latest,vid in favorites)))

    # The numbered menu must remain unambiguous even after display formatting.
    seen, result = set(), {}
    for _,row,reason in sorted(rank,key=lambda entry:entry[0]):
        label = _exact(pricing.display_name(row))
        if label not in seen:
            seen.add(label)
            result[row['id']] = reason
    return result


def review(data,invoices,state,*,latest=False):
    """Rank repeated purchase dates, not duplicated invoices or total volume."""
    dates = defaultdict(set)
    last = max((bill['date'] for bill in invoices),default=None)
    newest = {_exact(item['name']) for item in invoices[0]['items']} if invoices else set()
    names = Counter(_exact(item['name']) for item in data['items'])
    for bill in invoices:
        for line in bill['items']:
            dates[_exact(line['name'])].add(bill['date'])
    selected = {l['refs'][0][0] for l in state['cart'] if len(l['refs'])==1}
    favorites = state.get('favorites',[])
    rank = []
    for row in data['items']:
        vid = row['id']
        name = _exact(row['name'])
        if names[name]!=1 or vid in selected:
            continue
        days = dates.get(name,set())
        if latest:
            if name not in newest:
                continue
        elif vid not in favorites and len(days)<2:
            continue
        habitual = vid in favorites
        if len(days)>=2:
            why = f"Lo llevaste en {len(days)} fechas distintas."
        elif latest:
            why = 'Figura en tu última factura.'
        elif habitual and last and name not in newest:
            why = "Es habitual y no figura en la última factura."
        elif last and last in days:
            why = "Es habitual y también figura en tu última factura."
        else:
            why = "Lo has comprado en distintas fechas."
        rank.append(((not habitual, -len(days), favorites.index(vid) if habitual else 99,vid),vid,why))
    return {vid:why for _,vid,why in sorted(rank)}


def repeat(data,invoices,state,resolve):
    """Only an explicit repeat request can start a separate, editable quotation."""
    if state['cart']:
        return erp.Reply('Ya tienes una lista abierta. La mantuve para no duplicar productos. '
                         'Para empezar otra, escribe !prueba vaciar y luego !prueba cotiza mi última factura.',state)
    if not invoices:
        return erp.Reply('No encontré una factura para volver a cotizar. ¿Qué necesitas esta vez?',state)
    by_name = defaultdict(list)
    for row in data['items']:
        by_name[_exact(row['name'])].append(row)
    cart, by_id = [], {}
    for item in invoices[0]['items']:
        matches = by_name.get(_exact(item['name']),[])
        amount = Decimal(item['quantity'])
        if len(matches)!=1 or amount!=int(amount) or not 1<=amount<=9999:
            return erp.Reply('No pude identificar todas las presentaciones y cantidades de la última factura. '
                             'Para evitar una cotización incompleta, escribe !prueba historial o !prueba vendedor.',state)
        row = matches[0]
        if row['id'] in by_id:
            by_id[row['id']]['quantity']+=int(amount)
        else:
            entry = dict(refs=[erp._ref(row)],reordered=True,quantity=int(amount),unit='pack' if pricing.is_pack(row) else 'unit')
            by_id[row['id']]=entry
            cart.append(entry)
    if not cart or len(cart)>quote_pages.MAX_LINES or any(l['quantity']>9999 for l in cart):
        return erp.Reply('La factura necesita revisión del equipo. Escribe !prueba vendedor.',state)
    result = resolve(data,dict(state,cart=cart))
    note = 'Tomé solo la última factura, con cantidades facturadas antes de devoluciones. '
    if len(invoices)>1 and invoices[1]['date']==invoices[0]['date']:
        note += 'Hay más de una factura de ese día. '
    note += 'Puedes ajustar esta cotización. No se ha enviado ningún pedido.'
    return erp.Reply(note+'\n\n'+result.body,result.options)


# Optional same-format pairings. These are suggestions, never substitutions.
# Match the whole label and case size. No prices, volumes sold or client identifiers.
_PAIRS = [
    ('vital singas desechable 600 cc','vital congas desechable 600 cc',12),
    ('vital singas desechable 1600 ml','vital congas desechable 1600 ml',6),
    ('watts pina desechable 1500 ml','watts naranja desechable 1500 ml',6),
    ('sprite desechable 1500 ml','coca cola desechable 1500 ml',6),
    ('fanta full sugar desechable 1500 ml','coca cola desechable 1500 ml',6),
    ('escudo lata 470 cc','cristal lata 470 cc',24),
]


def _label(name):
    return ' '.join(erp._label_words(name))


def complement(data,state):
    """Never mix up bottle size, packs, regular, sugar-free or returnable variants."""
    if not state['cart'] or any(l.get('reordered') for l in state['cart']) or state['stage'] not in ('add','confirm','total') or len(state['cart'])>=quote_pages.MAX_LINES:
        return None
    selected = {(_label(line['refs'][0][1]),line['refs'][0][2]) for line in state['cart'] if len(line['refs'])==1}
    for a,b,size in _PAIRS:
        if ((a,size) in selected)==((b,size) in selected):
            continue
        target = b if (a,size) in selected else a
        matches = [r for r in data['items'] if r['sec']==size and _label(r['name'])==target]
        if len(matches)!=1 or not pricing.quote(matches[0],1,'box',data['checked_at'])['available']:
            continue
        row=matches[0]
        state['extra_offer']=[erp._ref(row),row['price']]
        return (f"*Opcional* · {pricing.display_name(row)}\n"
                f"{pricing.price_label(row)} con impuestos.\n"
                "Si te sirve, puedes decirme «agrega 1 caja de la sugerencia».")
    return None


def take_offer(catalog,state,text,resolve):
    key = ' '.join(text.casefold().translate(intent._ACCENTS).strip(' .!¡').split())
    pick = _ADD.fullmatch(key)
    if state.get('extra_offer') and not pick:
        pick = _FOLLOWUP.fullmatch(key)
    if not pick:
        if is_offer_pick(' '.join(erp._tokens(text))):
            return erp.Reply('Mantuve tu lista. Si quieres incluir la sugerencia, dime una cantidad positiva, '
                             'por ejemplo !prueba agrega 2 cajas de la sugerencia.',state)
        return None
    if not state.get('extra_offer') or state['stage'] not in ('add','confirm','total'):
        return erp.Reply("¿Qué producto quieres agregar? Indícame también su formato y cantidad.",state)
    ref,price = state['extra_offer']
    data = catalog.load(fresh=True)
    row = next((r for r in data['items'] if erp._ref(r)==ref),None)
    n = int(pick[1]) if pick[1].isdigit() else intent._NUMBERS[pick[1]]
    unit = 'box' if pick[2].startswith('caja') else 'unit'
    if pick[2].startswith('pack'):
        return erp.Reply("Esa sugerencia viene en unidades o cajas. ¿Cuántas necesitas?",state)
    if (not row or not pricing.quote(row,n,unit,data['checked_at'])['available']
            or Decimal(row['price'])!=Decimal(price)):
        return erp.Reply("Necesito revisar esa cantidad o el precio. Conservé tu lista. "
                         "Escribe !prueba complemento para ver las opciones vigentes.",state)
    new=dict(refs=[ref],quantity=n,unit=unit)
    return resolve(data,dict(state,cart=state['cart']+[new]))
