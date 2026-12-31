"""Local order fallback. A pack is a sellable SKU, not a number of loose cans."""
import re

import identity
import intent
from intent import Request


_NUMBER = rf'(?:[0-9]+|{"|".join(intent._NUMBERS)})'
_ONLY_COUNT = re.compile(rf'({_NUMBER})\s*({intent._UNIT}|packs?)')
_PACK = re.compile(r'\bpacks?\b')
_SIZE = re.compile(r'(?<!\w)[x×]\s*([1-9][0-9]?)(?:\s*(?:unid(?:ades)?|u))?\b'
                   r'(?!\s*(?:cajas?|cjs?|cjas?)\b)')
_ADD = re.compile(r'^(?:agrega(?:me|le)?|agregar|suma(?:me|le)?|anade)\s+')
_SHARED_UNIT = r'(?:unidades?|unidad|uds?|unds?|unid|cajas?|cjs?|cjas?|cajitas?|packs?|pks?)'
_SERIES = re.compile(
    rf'(?:(?:en\s+)?(?P<before>{_SHARED_UNIT})\s*[:\-]?\s+)?'
    r'(?P<values>[0-9]+(?:(?:\s*[,;]\s*|\s*\n\s*|\s+y\s+)[0-9]+){1,7})'
    r'(?:\s*,?\s*(?:ojo[ ,]+)?(?:(?:te (?:lo|las|los) (?:di|pase)|todas?|todos?|son)\s+)?'
    rf'(?:en\s+)?(?P<after>{_SHARED_UNIT}))?(?:\s+(?:porfa|porfi|por favor))?[.!]?'
)
# Limit conversational substitutions to request framing. Product labels and
# numerical specifications still have to come from the customer's message.
_HELLO = re.compile(r'^(?:(?:wena+s?|buenas (?:tardes|noches)|buena+s?|hola+|buen(?:os)? dias?|'
                    r'como (?:estas|estai|andan|estan))\b(?:[\s:]|[,.](?!\d))*)+')
_REQUEST = re.compile(
    r'^(?:(?:me|nos) )?(?:(?:puedes?|podrias?|podis) )?'
    r'(?:cotizai|mandai|dai|anotai|agregai|echai|anota(?:me|le|s)?|ponme|ponle|echame|'
    r'tirame|dejame|pasame|regalame|encargame|ocupo|llevare|manda[rs]?|envia(?:me|r)?|cotizar|dar|'
    r'voy a necesitar|voy a llevar|necesito que me (?:mandes|anotes))\b[ :]*')
_END = re.compile(r'(?:\s+(?:poh?|nomas|porfis?|porfa+|por favor|xfa+|xfavor|gracias))+$')
_ABBREV = re.compile(rf'\b({_NUMBER})[ \t]*(cajitas?|cjas?|cjs?|latitas?|botellitas?|bots?|'
                     r'unds?|uds?|unid|u)\b\.?(?!\d)')
_HALF = re.compile(r'\b(?:(?:1|un) )?litro y medio\b')
_VOLUME_ALIAS = re.compile(r'(?<=\d)[ \t]*(c\.c\.?|mls|ltrs?\.?|lts?\.)(?!\w)')
_ACCIDENTAL_QUOTE = re.compile(r"(?<=\d)['‘’´\x60](?=[ \t]*(?:cajas?|cjs?|cjas?|packs?|pks?|unidades?)\b)")
_AFTER_BRAND = re.compile(r'(?<=\s)([1-9]\d{2,3})\s+(lata|botella)\b')
_CASE_OR_PACK = re.compile(rf'\b{_NUMBER}\s*(?:cajas?|packs?)\b')
_TAIL_PACKS = re.compile(rf'\s+({_NUMBER})\s+pack$')
_ELLIPSIS = re.compile(r'^una de (?=[a-zñ])')
_CONNECTORS = re.compile(r'(?:,[ \t]*|[ \t]+)(?:y|e)[ \t]+(?:ademas|tambien)\b')
_WEIGHTED = re.compile(r'(?<![a-zñ])(?:sacos?|kgs?|kilos?)\b')
_FLOUR = re.compile(rf'\b({_NUMBER}) *sacos? (?:de )?(harina(?: [a-zñ]+){{0,6}}?) '
                    r'(?:de )?([1-9]\d?) *(?:kgs?|kilos?)$')
_NOT_AN_ORDER = re.compile(
    r'\b(?:sin\s+(?:packs?|cajas?)|saca\w*|borra\w*|elimina\w*|'
    r'reemplaza\w*|reduce\w*|en lugar de|pedido anterior|recomienda\w*|'
    r'cuando|como|donde|quien|consulta|pregunta|problema|informacion)\b'
)


def _count(token):
    if token.isdigit():
        return int(token) if len(token) <= 4 and not token.startswith('0') else None
    return intent._NUMBERS.get(token)


def series(text):
    """Only a standalone list with one explicit shared unit can fill pending rows.

    None is ordinary text. An empty list is a sequence requiring clarification.
    Do not reinterpret comma decimals or quietly omit malformed counts.
    """
    match = _SERIES.fullmatch(text.strip().lower().translate(intent._ACCENTS))
    if not match:
        return None
    numbers = re.findall(r'[0-9]+',match['values'])
    if bool(match['before'])==bool(match['after']) or not all(_count(n) for n in numbers):
        return []
    if re.search(r'\d,\d',match['values']) and not (
            len(numbers)>=3 and re.fullmatch(r'[0-9]+(?:,[0-9]+)+',match['values'])):
        return []
    code = (match['before'] or match['after'])[0]
    unit = {'p':'pack','c':'box'}.get(code,'unit')
    return [Request('',int(n),unit) for n in numbers]


def _framing(text):
    return not intent._FILLER.sub('', intent._BUY.sub('', intent._QUOTE.sub('', text))).strip()


def _expand_unit(match):
    n, marker = match.groups()
    unit = {'c':'cajas','u':'unid','b':'botellas','l':'latas'}[marker[0]]
    return n+' '+unit


def _prepare(text):
    text = re.sub(r'[¿?¡!]+', ' ', text)
    # Blank paragraphs and a stray phone keyboard quote before a unit are
    # common in lists. Never connect two digits or discard a minus sign.
    text = re.sub(r'\n(?:[ \t]*\n)+','\n',text)
    text = _ACCIDENTAL_QUOTE.sub(' ',text)
    text = re.sub(r'[ \t]+',' ',text).strip().rstrip('.')
    text = _HELLO.sub('',text)
    text = _VOLUME_ALIAS.sub(lambda m: ' '+{'c':'cc','l':'lt','m':'ml'}[m[1][0]],text)
    text = _HALF.sub('1.5 litros',text)
    text = re.sub(r'\bde (?:un )?litro\b', 'de 1 litro', text)
    text = intent._VOLUME.sub(intent._litres,text)
    text = _ABBREV.sub(_expand_unit,text)
    text = _CONNECTORS.sub(' y ',text)
    return text


def colloquial(text):
    """Use the richer local parser for everyday phrasing outside the basic grammar."""
    s = text.lower().translate(intent._ACCENTS)
    if _WEIGHTED.search(s) and re.search(r'\bharina\b',s):
        return True
    if not (intent._AMOUNT.search(s) or _ABBREV.search(s) or intent._QUOTE.search(s)
            or _PACK.search(s) or re.search(r'\b\d{3,4}(?:cc|ml)?\b',s)):
        return False
    return bool(_ABBREV.search(s) or _HALF.search(s) or _VOLUME_ALIAS.search(s)
                or re.search(r'\b(?:una de|wena+s?|porfis?|xfavor|xfa+|cotizai|mandai|dai|anotai|'
                             r'agregai|echai|podis|ocupo|llevare|anotame|anotas|pasame|dejame|mandas)\b',s)
                or _CONNECTORS.search(s))


def _flour_order(part):
    # The customer counts sacks. The explicitly stated weight identifies a
    # format in the catalogue and must never multiply the requested count.
    match = _FLOUR.search(part)
    if not match or not _framing(part[:match.start()]):
        return None
    amount = _count(match[1])
    name = intent.parse('precio '+match[2])
    if (not amount or not name or not name.query or name.unit
            or any(word in intent._NUMBERS for word in name.query.split())):
        return None
    return Request(f'{name.query} {match[3]} kg',amount,'unit')


def _pack_order(part):
    # Strip the SKU size *before* looking for quantities. In "x 12 lata 350"
    # the 12 does not mean the customer wants twelve individual cans.
    explicit_pack = bool(_PACK.search(part))
    before, after = _PACK.split(part) if explicit_pack else ('', part)
    sizes = _SIZE.findall(after)
    if len(sizes) > 1 or _SIZE.search(before):
        return None
    after = _SIZE.sub(' ', after)
    amount = re.search(rf'\b({_NUMBER})\s*$', before)
    quantity = None
    if amount:
        lead = before[:amount.start()]
        # Only an explicit count followed by "packs" is a sale quantity.
        # A format like "Cristal 470 pack x12" must never become 470 packs.
        if _framing(lead):
            quantity = _count(amount[1])
            if quantity is None:
                return None
            before = lead
        elif not re.fullmatch(r'[1-9][0-9]{2,3}', amount[1]):
            return None
    product = before + ' ' + after
    case_count = intent._AMOUNT.search(product)
    if case_count and not (_framing(product[:case_count.start()]) or _framing(product[case_count.end():])):
        # Two product names around a count need a separator to avoid mixing SKUs.
        return None
    item = intent.parse('precio ' + product)
    if not item or not item.query or re.search(r'\b(?:cc|ml|x|[0-9]{1,2})\b', item.query):
        return None
    # A pack size identifies the product. Its order unit can still be a
    # case. Never reinterpret a count of loose cans as packs or boxes.
    unit = 'pack' if explicit_pack else None
    if item.unit is not None:
        if item.unit != 'box' or quantity is not None or not item.quantity or item.quantity > 9999:
            return None
        quantity, unit = item.quantity, 'box'
    words = item.query.split()
    words[1:1] = ['pack'] + (['x' + sizes[0]] if sizes else [])
    return Request(' '.join(words), quantity, unit)


def _line(part):
    part = _ADD.sub('', part)
    if _WEIGHTED.search(part):
        return _flour_order(part)
    count = _ONLY_COUNT.fullmatch(part)
    if count:
        amount = _count(count[1])
        unit = 'pack' if count[2].startswith('p') else 'box' if count[2].startswith('c') else 'unit'
        return Request('', amount, unit) if amount else None
    # In "Cristal 470 lata 10 cajas" the only counted sale unit is cajas.
    # Keep "470 latas" (plural) or a leading count intact.
    volume = _AFTER_BRAND.search(part)
    if volume and _CASE_OR_PACK.search(part) and not _framing(part[:volume.start()]):
        part = _AFTER_BRAND.sub(r'\2 \1',part,count=1)
    # "Pack x12 lata 350 5 packs" has both a package descriptor and the
    # number ordered. Parse the descriptor separately so x12 cannot become
    # the number of packs and conflicting counts are rejected.
    tail = _TAIL_PACKS.search(part)
    if tail:
        head = part[:tail.start()]
        if _PACK.search(head) or _SIZE.search(head):
            if len(_PACK.findall(head))>1 or re.search(r'\b[x×]\s*$',head):
                return None
            product = _pack_order(head)
            amount = _count(tail[1])
            if amount and product and not product.quantity:
                return Request(product.query,amount,'pack')
            return None
    if _PACK.search(part) or _SIZE.search(part):
        if len(_PACK.findall(part)) > 1:
            return None
        return _pack_order(part)
    if re.match(rf'^{_NUMBER}\s+[a-zñ]', part) and not intent._AMOUNT.match(part):
        return None
    amount = intent._AMOUNT.search(part)
    if amount and amount['unit'].startswith(('lata','botella')) and not _framing(part[:amount.start()]):
        return None
    item = intent.parse('precio ' + part)
    if item and item.query and (item.quantity is None or item.quantity <= 9999):
        return item
    return None


def extract(text: str) -> list[Request] | None:
    """Return all requested lines, possibly awaiting quantities, or none.

    A list of counts alone can fill a pending list in the caller. Never pair
    unnamed counts with named items, or assume a unit for a bare number.
    """
    if not text or not identity.safe_for_model(text):
        return None
    s = _prepare(text.lower().translate(intent._ACCENTS).replace('\r\n', '\n'))
    s = re.sub(r'(?<=\d)(?=(?:pks?|pcks?|packs?)\b)', ' ', s)
    s = re.sub(r'\b(?:pks?|pcks?|packs?)(?=\b|x\s*\d)', 'pack ', s)
    if (intent._OTHER.search(s) or _NOT_AN_ORDER.search(s)
            or not (_WEIGHTED.search(s) or _PACK.search(s) or _SIZE.search(s) or intent._AMOUNT.search(s)
                    or intent._QUOTE.search(s) or intent._BUY.search(s) or re.search(r'\b\d{3,4}(?:ml|cc)?\b', s))):
        return None
    s = intent._PRICE_AND_STOCK.sub('', s)
    # "..., y aceite" is a single separator. Keep empty or trailing lines
    # invalid rather than skipping ambiguous portions of the order.
    s = re.sub(r',[ \t]*(?:y|e)\b', ', ', s)
    s = re.sub(r',[ \t]*\n','\n',s)
    parts = [p.strip() for p in intent._SEPARATOR.split(s)]
    if len(parts) > 1 and parts[0]:
        intro = _REQUEST.sub('',parts[0]).rstrip(':')
        rest = intent._FILLER.sub('',intent._BUY.sub('',intent._QUOTE.sub('',intro))).strip()
        if not rest or intent._HEADING.fullmatch(rest):
            parts.pop(0)
    if len(parts) > 1 and (intent._THANKS.fullmatch(parts[-1]) or _END.fullmatch(' '+parts[-1])):
        parts.pop()
    if not 1 <= len(parts) <= 8 or not all(parts):
        return None
    if len(parts)>1 and all(p.startswith('- ') for p in parts) and len(re.findall(
            r'(?m)^[ \t]*-\s+',s))==len(parts):
        parts = [p[1:].lstrip() for p in parts]
    orders = []
    for index,part in enumerate(parts,1):
        marker = intent._MARKER.match(part)
        if marker:
            if marker[1] and int(marker[1])!=index:
                return None
            part = part[marker.end():]
        part = _END.sub('',_REQUEST.sub('',part)).strip()
        # A singular "y una de Escudo" can refer to the immediately preceding
        # explicit case. Bare numbers, mixed units and unnamed formats remain
        # ambiguous, so never carry a quantity, brand, pack size or volume.
        if _ELLIPSIS.match(part):
            if (not orders or not all(r.quantity and r.query and r.unit=='box' for r in orders)
                    or re.match(r'una de (?:las?|esas?|est[ao]s?|ellas?|cada|litros?|medio|otra)\b',part)
                    or _PACK.search(part) or _SIZE.search(part)):
                return None
            part = _ELLIPSIS.sub('una caja de ',part)
        order = _line(part)
        if not order or (orders and bool(order.query) != bool(orders[0].query)):
            return None
        orders.append(order)
    return orders
