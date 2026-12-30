"""Local order fallback. A pack is a sellable SKU, not a number of loose cans."""
import re

import identity
import intent
from intent import Request


_NUMBER = rf'(?:[0-9]+|{"|".join(intent._NUMBERS)})'
_ONLY_COUNT = re.compile(rf'({_NUMBER})\s*({intent._UNIT}|packs?)')
_PACK = re.compile(r'\bpacks?\b')
_SIZE = re.compile(r'(?<!\w)[x×]\s*([1-9][0-9]?)(?:\s*(?:unid(?:ades)?|u))?\b')
_ADD = re.compile(r'^(?:agrega(?:me|le)?|agregar|suma(?:me|le)?|anade)\s+')
_NOT_AN_ORDER = re.compile(
    r'\b(?:sin\s+(?:packs?|cajas?)|saca\w*|borra\w*|elimina\w*|'
    r'reemplaza\w*|reduce\w*|en lugar de|pedido anterior|recomienda\w*|'
    r'cuando|como|donde|quien|consulta|pregunta|problema|informacion)\b'
)


def _count(token):
    if token.isdigit():
        return int(token) if len(token) <= 4 and not token.startswith('0') else None
    return intent._NUMBERS.get(token)


def _framing(text):
    return not intent._FILLER.sub('', intent._BUY.sub('', intent._QUOTE.sub('', text))).strip()


def _pack_order(part):
    # Strip the SKU size *before* looking for quantities. In "x 12 lata 350"
    # the 12 does not mean the customer wants twelve individual cans.
    before, after = _PACK.split(part)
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
    if intent._AMOUNT.search(product) or re.search(r'\b[0-9]{1,2}\b', product):
        return None
    item = intent.parse('precio ' + product)
    if not item or not item.query or item.unit is not None or re.search(r'\b(?:cc|ml|x)\b', item.query):
        return None
    words = item.query.split()
    words[1:1] = ['pack'] + (['x' + sizes[0]] if sizes else [])
    return Request(' '.join(words), quantity, 'pack')


def _line(part):
    part = _ADD.sub('', part)
    count = _ONLY_COUNT.fullmatch(part)
    if count:
        amount = _count(count[1])
        unit = 'pack' if count[2].startswith('p') else 'box' if count[2].startswith('c') else 'unit'
        return Request('', amount, unit) if amount else None
    if _PACK.search(part):
        if len(_PACK.findall(part)) != 1:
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
    s = intent._VOLUME.sub(intent._litres, s)
    s = re.sub(r'(?<=\d)(?=(?:pks?|pcks?|packs?)\b)', ' ', s)
    s = re.sub(r'\b(?:pks?|pcks?|packs?)(?=\b|x\s*\d)', 'pack ', s)
    s = re.sub(r'[¿?¡!]+', ' ', s).strip().rstrip('.')
    if (intent._OTHER.search(s) or _NOT_AN_ORDER.search(s)
            or not (_PACK.search(s) or intent._AMOUNT.search(s) or intent._QUOTE.search(s)
                    or intent._BUY.search(s) or re.search(r'\b\d{3,4}(?:ml|cc)?\b', s))):
        return None
    s = intent._PRICE_AND_STOCK.sub('', s)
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
