"""Local Melinka search and deterministic answers. Never send a catalog to the model."""
from dataclasses import dataclass
from decimal import Decimal
import re
import unicodedata

import intent
import pricing
from catalog import CatalogError

PREFIX = '[Piloto ERP] '
CLARIFY = ('¿Me indicas un producto por mensaje, con su formato y cantidad? '
           'Por ejemplo, “2 cajas de Cristal lata 470 cc”.')
REPEAT = 'Para revisar la cotización, envíame de nuevo el producto, su formato y la cantidad.'
_NUMBER = re.compile(r'(?:opci[oó]n\s*|la\s+)?([1-9])(?:[.)])?', re.I)
_COUNT = re.compile(r'([1-9][0-9]{0,3})\s*(cajas?|cjs?|unidades?|unidad|unid|uds?)', re.I)
_PACK = re.compile(r'\b(?:packs?|sixpack|multipack)\b|\bx\s*\d+\b', re.I)


@dataclass(frozen=True)
class Reply:
    body: str
    options: dict | None = None


def _litres(match):
    return str(int(Decimal(match[1].replace(',', '.')) * 1000)) + ' ml'


def _tokens(text):
    text = ''.join(c for c in unicodedata.normalize('NFD', text.lower()) if not unicodedata.combining(c))
    text = re.sub(r'\b(\d{1,3}(?:[.,]\d{1,3})?)\s*(?:litros?|lts?|l)\b', _litres, text)
    text = re.sub(r'\bsec[\s:.-]*[0-9]+\b', ' ', text)
    return re.findall(r'[a-z]+|[0-9]+', text.replace('cervezas', 'cerveza').replace('botellas', 'botella'))


def _classic(item):
    name = re.sub(r'\bsec[\s:.-]*\d+\b', ' ', item['name'], flags=re.I)
    return set(_tokens(name)) in (set('cristal lata 470 cc'.split()),set('cristal lata 470 ml'.split()))


def matches(items, query, *, assisted=False):
    """Require complete words in assisted mode. Never drop an ambiguous out-of-stock item."""
    words = [w for w in _tokens(query) if w not in {'ml', 'cc'}]
    if not words or len(words)>18:
        return []
    def match(item):
        if query.strip().isdigit() and item['barcode'] == query.strip():
            return True
        tokens = _tokens(item['name'])
        if assisted and _PACK.search(item['name']) and 'pack' not in words:
            return False
        if _classic(item):
            tokens += ['clasica','clasico','tradicional']
        category = _tokens(item['type'])
        if assisted and not any(w in tokens and not w.isdigit() and w not in ('lata','botella') for w in words):
            return False
        for word in words:
            if word in tokens or (not word.isdigit() and word in category):
                continue
            if assisted or word.isdigit() or len(word)<2 or not any(t.startswith(word) for t in tokens + category):
                return False
        return True
    found = [row for row in items if match(row)]
    return sorted(found, key=lambda r:(r['barcode']!=query.strip(),bool(_PACK.search(r['name'])),
                                        len(r['name']),r['name'],r['id']))


def search(catalog, query):
    data = catalog.load()
    results = matches(data['items'], query)
    return dict(checked_at=data['checked_at'], items=results[:30], count=len(results))


def _item(data, variant):
    for item in data['items']:
        if item['id']==variant:
            return item
    raise CatalogError('La variante ya no figura en el catálogo. Vuelve a buscarla.')


def quote(catalog, variant, quantity, unit):
    data = catalog.load(fresh=True)
    item = _item(data, variant)
    # Only the message body is inserted in WhatsApp. The fresh quantity is
    # solely for staff and may differ from the older search result.
    return {**pricing.quote(item, quantity, unit, data['checked_at']), 'stock':item['stock']}


def _ref(item):
    return [item['id'], item['name'], item['sec'], item['barcode']]


def _one(data, item, quantity, unit):
    if quantity is None or unit is None:
        prompt = "¿Cuántas unidades necesitas? Ejemplo: !prueba 2 unidades"
        if item['sec']:
            prompt = f"¿Cuántas cajas necesitas? Cada caja trae {item['sec']} unidades. Ejemplo: !prueba 2 cajas"
        status = ('Disponibilidad por confirmar.' if item['stock'] is None else
                  'Hay stock en Bodega Central.' if item['stock']>=item['step'] else
                  'Sin stock suficiente en Bodega Central.')
        return Reply(f"{item['name']}\n{status}\n{prompt}",
                     dict(refs=[_ref(item)], quantity=None, unit=None))
    if not 1 <= quantity <= 9999:
        return Reply(CLARIFY)
    return Reply(pricing.quote(item, quantity, unit, data['checked_at'])['body'])


def answer(catalog, text, options=None):
    """Re-validate a selection against its original variant and current ERP values."""
    number = _NUMBER.fullmatch(text.strip())
    count = _COUNT.fullmatch(text.strip())
    if options and (number or count):
        refs = options['refs']
        if len(refs)>1 and number:
            position = int(number[1])-1
            if not 0<=position<len(refs):
                return Reply(REPEAT)
            amount, unit = options['quantity'], options['unit']
        elif len(refs)==1 and count:
            position=0
            amount=int(count[1])
            unit='box' if count[2].lower().startswith('c') else 'unit'
        else:
            return Reply(REPEAT)
        expected = refs[position]
        data = catalog.load(fresh=True)
        item = _item(data,expected[0])
        if _ref(item)!=expected:
            return Reply(REPEAT)
        return _one(data, item, amount, unit)
    if number or count:
        return Reply(REPEAT)
    order = intent.parse(text)
    if order is None:
        return None
    if not order.query or (order.quantity is not None and order.quantity>9999):
        return Reply(CLARIFY)
    data = catalog.load(fresh=True)
    rows = matches(data['items'], order.query, assisted=True)
    if not rows:
        return Reply('No pude identificar ese producto con seguridad. ¿Me confirmas marca, formato y cantidad?')
    if len(rows)==1:
        return _one(data, rows[0], order.quantity, order.unit)
    if len(rows)>6 or len({r['name'].casefold() for r in rows})!=len(rows):
        return Reply('Hay varias presentaciones. ¿Me indicas el producto, la variedad, el tamaño y la cantidad?')
    labels = [f"{index}. {row['name']}" for index,row in enumerate(rows,1)]
    body = '¿Qué presentación necesitas?\n'+'\n'.join(labels)+'\nResponde con el número de la opción, por ejemplo !prueba 1.'
    if len(body)>1500:
        return Reply(CLARIFY)
    return Reply(body, dict(refs=[_ref(r) for r in rows],quantity=order.quantity,unit=order.unit))
