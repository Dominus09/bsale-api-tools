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
_SHARED_UNIT = r'(?:unidades?|unidad|uds?|unid|cajas?|cjs?|packs?)'
_SERIES = re.compile(
    rf'(?:(?:en\s+)?(?P<before>{_SHARED_UNIT})\s*[:\-]?\s+)?'
    r'(?P<values>[0-9]+(?:(?:\s*[,;]\s*|\s*\n\s*|\s+y\s+)[0-9]+){1,7})'
    r'(?:\s*,?\s*(?:ojo[ ,]+)?(?:(?:te (?:lo|las|los) (?:di|pase)|todas?|todos?|son)\s+)?'
    rf'(?:en\s+)?(?P<after>{_SHARED_UNIT}))?(?:\s+porfa)?[.!]?'
)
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
    count = _ONLY_COUNT.fullmatch(part)
    if count:
        amount = _count(count[1])
        unit = 'pack' if count[2].startswith('p') else 'box' if count[2].startswith('c') else 'unit'
        return Request('', amount, unit) if amount else None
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
    s = text.lower().translate(intent._ACCENTS).replace('\r\n', '\n').strip()
    s = re.sub(r'\bde[ \t]+(?:un[ \t]+)?litro\b', 'de 1 litro', s)
    s = intent._VOLUME.sub(intent._litres, s)
    s = re.sub(r'(?<=\d)(?=(?:pks?|pcks?|packs?)\b)', ' ', s)
    s = re.sub(r'\b(?:pks?|pcks?|packs?)(?=\b|x\s*\d)', 'pack ', s)
    s = re.sub(r'[¿?¡!]+', ' ', s).strip().rstrip('.')
    if (intent._OTHER.search(s) or _NOT_AN_ORDER.search(s)
            or not (_PACK.search(s) or _SIZE.search(s) or intent._AMOUNT.search(s) or intent._QUOTE.search(s)
                    or intent._BUY.search(s) or re.search(r'\b\d{3,4}(?:ml|cc)?\b', s))):
        return None
    s = intent._PRICE_AND_STOCK.sub('', s)
    # "..., y aceite" is a single separator. Keep empty or trailing lines
    # invalid rather than skipping ambiguous portions of the order.
    s = re.sub(r',[ \t]*(?:y|e)\b', ', ', s)
    parts = [p.strip() for p in intent._SEPARATOR.split(s)]
    if len(parts) > 1 and parts[0] and not intent._FILLER.sub('', parts[0]).strip():
        parts.pop(0)
    if len(parts) > 1 and intent._THANKS.fullmatch(parts[-1]):
        parts.pop()
    if not 1 <= len(parts) <= 8 or not all(parts):
        return None
    orders = []
    for part in parts:
        order = _line(part)
        if not order or (orders and bool(order.query) != bool(orders[0].query)):
            return None
        orders.append(order)
    return orders
