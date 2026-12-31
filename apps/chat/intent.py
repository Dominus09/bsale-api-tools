"""Conservative, local extraction of Spanish quotation requests."""
from dataclasses import dataclass
import re
from typing import Literal


@dataclass(frozen=True)
class Request:
    query: str
    quantity: int | None
    unit: Literal['box', 'unit', 'pack'] | None


_CLARIFY = Request('', None, None)
_ACCENTS = str.maketrans('áéíóúü', 'aeiouu')
_NUMBERS = dict(zip(
    'uno dos tres cuatro cinco seis siete ocho nueve diez once doce trece catorce quince '
    'dieciseis diecisiete dieciocho diecinueve veinte'.split(), range(1, 21)
))
_NUMBERS.update(un=1, una=1)
_SINGULAR = {
    'cervezas': 'cerveza', 'latas': 'lata', 'botellas': 'botella',
    'clasicas': 'clasica', 'clasicos': 'clasico', 'retornables': 'retornable',
    'bebidas': 'bebida', 'vinos': 'vino', 'jugos': 'jugo', 'aguas': 'agua',
}
_QUOTE = re.compile(
    r'\b(?:cotiza(?:r|me|s|cion|ciones|rme|n)?|precios?|valor(?:es)?|stock|'
    r'disponibilidad|disponibles?|cuantos?(?:\s+me)?\s+'
    r'(?:valen?|cuestan?|salen?|estan?|saldrian?)|a cuanto)\b'
)
_BUY = re.compile(r'\b(?:quiero|quisiera|necesito|comprar|llevar|dame|mandame|pedir|tienes?|tienen|hay|quedan?)\b')
_UNIT = r'cajas?|cjs?|cjas?|unidad(?:es)?|uds?|unds?|unid'
_AMOUNT = re.compile(
    rf'\b(?P<n>[0-9]+|{"|".join(_NUMBERS)})\s*(?P<unit>{_UNIT}|un?|latas?|botellas?)\b'
)
_OTHER = re.compile(
    r'\b(?:despachos?|repartos?|entregas?|envios?|horarios?|hablar|ayuda|facturas?|'
    r'ejecutiv[oa]|vendedor|devolucion|reclamo|contacto|direccion|atencion|telefono|flete|'
    r'sucursal(?:es)?|ubicacion|credito|formas? de pago|medios? de pago|transferencias?|pago[s]?)\b'
)
_UNSAFE = re.compile(
    r'\b(?:no(?! retornables?\b)|nunca|tampoco|ni|pero|excepto|menos|cancela\w*|'
    r'mejor|en vez|cambia\w*|anula\w*|quita\w*|entre|hasta|desde|aprox\w*|medi[oa]s?|mitad|'
    r'par|docenas?|packs?|paquetes?|pallets?|palets?|fardos?|sacos?|kilos?|kg|'
    r'cero|mil|cien\w*|veinti\w*|treinta|cuarenta|cincuenta|sesenta|setenta|ochenta|noventa)\b'
    r'|[+&/;=½¼¾$%]|[-−–—]\s*\d|\d\s*[-−–—]|[.,]\d|\d(?:packs?|kg|docenas?)\b'
)
_FILLER = re.compile(
    r'\b(?:hola+|buen[oa]s?(?: dias?| tardes?| noches?)?|por fa(?:vor)?|porfa(?:vor)?|gracias|'
    r'me|nos|te|pued[eo]s?|pueden|podrias?|podrian|gustaria|favor|saber|dar|das|decir|'
    r'mandar|enviar|envias|mandas|pasas|pasar|de|del|el|las?|los?|un|una|por|en|para|a|'
    r'estan?|que|tendran|valen?|cuestan?|salen?|si|pedido)\b'
)


def _litres(match: re.Match) -> str:
    # Keep a suffix until after quantity parsing, so "470 ml caja" isn't 470 boxes.
    whole, fraction = match.groups()
    return str(1000 * int(whole) + int((fraction or '').ljust(3, '0'))) + 'ml'


_VOLUME = re.compile(r'\b([0-9]{1,3})(?:[.,]([0-9]{1,3}))?\s*(?:l|lts?|litros?)\b')
_PRICE_AND_STOCK = re.compile(
    r'\b(?:precio|valor|stock|disponibilidad) y (?=precio|valor|stock|disponibilidad)'
)


def parse(text: str) -> Request | None:
    """None routes non-sales chat elsewhere. An empty request asks for clarification."""
    s = text.lower().translate(_ACCENTS).strip()
    s = re.sub(r'[¿?¡!]+', ' ', s)
    s = _VOLUME.sub(_litres, s)
    matches = list(_AMOUNT.finditer(s))
    explicit = _QUOTE.search(s) or matches
    if not (explicit or _BUY.search(s)) or _OTHER.search(s):
        return None
    if not explicit and re.search(
            r'\b(?:cuando|como|donde|quien|saber|consulta|pregunta|problema|informacion)\b', s):
        return None

    s = _PRICE_AND_STOCK.sub('', s)
    if _UNSAFE.search(s) or re.search(r'\b(?:y|o|ademas|tambien|mas)\b', s):
        return _CLARIFY

    quantity = unit = None
    if len(matches) > 1:
        return _CLARIFY
    if matches:
        match = matches[0]
        n, name = match.groups()
        if n.isdigit() and (len(n) > 6 or n.startswith('0')):
            return _CLARIFY
        quantity = int(n) if n.isdigit() else _NUMBERS[n]
        unit = 'box' if name.startswith('c') else 'unit'
        # A counted bottle or can is both a unit and a format constraint.
        keep = name if name.startswith(('lata', 'botella')) else ''
        before = re.sub(r'(?:\bx|×)\s*$', ' ', s[:match.start()])
        s = before + ' ' + keep + ' ' + s[match.end():]
    plain = list(re.finditer(rf'\b({_UNIT})\b', s))
    if plain:
        if len(plain) > 1 or matches:
            return _CLARIFY
        marker = plain[0]
        unit = 'box' if marker[0].startswith('c') else 'unit'
        if re.search(r'\b(?:la|por)\s+$', s[:marker.start()]) and not marker[0].endswith('s'):
            quantity = 1
        s = s[:marker.start()] + ' ' + s[marker.end():]

    s = re.sub(r'(?<=\d)\s*(?:cc|ml)\b', '', s)
    s = re.sub(r'\b(?:para|en|a) melinka\b', ' ', s)
    for pattern in (_QUOTE, _BUY, _FILLER):
        s = pattern.sub(' ', s)
    s = s.strip(' \t\r\n,.:')
    if re.search(r'[,.:\n\r×]|\bx\s*\d|\d\s*x', s):
        return _CLARIFY
    words = re.findall(r'[a-zñ0-9]+', s)
    if not any(w.isalpha() for w in words) or sum(w.isdigit() for w in words) > 1:
        return _CLARIFY
    query = ' '.join(_SINGULAR.get(w, w) for w in words)
    return Request(query, quantity, unit)


# Keep commas between digits intact. Volumes have already been normalized, so
# a remaining decimal quantity must fail validation, never turn into two items.
_SEPARATOR = re.compile(r'(?<!\d),|,(?!\d)|[+;\n]|\b(?:y|e|mas|ademas|tambien)\b')
_MARKER = re.compile(r'^(?:([1-8])(?:\.-?|\))|[•*])\s+')
_HEADING = re.compile(r'(?:esto|siguiente|estos productos|siguientes productos|lista)')
_THANKS = re.compile(r'(?:por fa(?:vor)?|porfa(?:vor)?|gracias|muchas gracias)')


def parse_many(text: str) -> list[Request] | None:
    """Return None for single/non-sales input, [] for an incomplete list.

    Every item requires its own explicit count and selling unit. Never infer
    quantities from volume, inherit units, or silently drop a failed line.
    """
    s = text.lower().translate(_ACCENTS).replace('\r', '\n').strip()
    if _OTHER.search(s) or not (_QUOTE.search(s) or _AMOUNT.search(s)):
        return None
    s = _PRICE_AND_STOCK.sub('', _VOLUME.sub(_litres, s))
    if not _SEPARATOR.search(s):
        return [] if len(_AMOUNT.findall(s)) > 1 else None
    if len(_AMOUNT.findall(s)) < 2:
        single = parse(text)
        return [] if single == _CLARIFY else None

    parts = [part.strip(' \t¿?¡!:').rstrip('.') for part in _SEPARATOR.split(s) if part.strip()]
    # A greeting, a separate quote heading, or a thank-you can have a line
    # of its own. Only remove recognized framing at the edges of the list.
    while parts:
        intro = _FILLER.sub('', _BUY.sub('', _QUOTE.sub('', parts[0]))).strip()
        if intro and not _HEADING.fullmatch(intro):
            break
        parts.pop(0)
    while parts and _THANKS.fullmatch(parts[-1]):
        parts.pop()
    if not 2 <= len(parts) <= 8 or re.search(r'(?:\+|\by|\bmas)\s*$', s):
        return []
    # A hyphen can be a minus sign. Only treat it as a bullet in a full list.
    if all(re.match(r'-\s+', p) for p in parts) and len(re.findall(r'(?m)^[ \t]*-\s+', s)) == len(parts):
        parts = [p[1:].strip() for p in parts]
    orders = []
    for index, part in enumerate(parts, 1):
        marker = _MARKER.match(part)
        if marker:
            if marker[1] and int(marker[1]) != index:
                return []
            part = part[marker.end():]
        order = parse(part)
        if (not order or not order.query or not order.unit or not order.quantity
                or order.quantity > 9999 or not _AMOUNT.search(part)):
            return []
        orders.append(order)
    return orders
