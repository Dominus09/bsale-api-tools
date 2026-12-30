"""Local Melinka search and deterministic answers. Never send a catalog to the model."""
from dataclasses import dataclass
from decimal import Decimal
import re
import unicodedata

import pricing
from catalog import CatalogError

PREFIX = '[Cotizador automático] '
CLARIFY = ('¿Me indicas el producto, su formato y la cantidad? '
           'Por ejemplo, “2 cajas de Cristal lata 470 cc”.')
LIST_HELP = ('Para cotizar juntos hasta 8 productos, escribe la cantidad y el formato de cada uno. '
             'Por ejemplo, “!prueba 2 cajas de Cristal clásica 470 y 1 caja de Cristal Ultra 470”.')
REPEAT = 'Para revisar la cotización, envíame de nuevo el producto, su formato y la cantidad.'
_NUMBER = re.compile(r'(?:opci[oó]n\s*|la\s+)?([1-9])(?:[.)])?', re.I)
_COUNT = re.compile(r'([1-9][0-9]{0,3})\s*(cajas?|cjs?|packs?|unidades?|unidad|unid|uds?)', re.I)
_PACK = re.compile(r'\b(?:packs?|sixpack|multipack)\b|(?:\bx|×)\s*\d+', re.I)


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
    tokens = set(_tokens(name))
    return (len(tokens & {'cristal','escudo'})==1
            and tokens-{'ml','cc','cristal','escudo'}=={'lata','470'})


def matches(items, query, *, assisted=False):
    """Require complete words in assisted mode. Never drop an ambiguous out-of-stock item."""
    want_pack = assisted and bool(_PACK.search(query))
    barcode = query.strip() if query.strip().isdigit() else None
    if want_pack:
        # Compare the count inside a pack separately from volume and SEC.
        inner = pricing.pack_size({'name':'pack '+query})
        if pricing._PACK_COUNT.search(query) and inner is None:
            return []
        query = pricing._PACK_COUNT.sub(' ',query)
    words = [w for w in _tokens(query) if w not in {'ml', 'cc'}]
    if assisted and 'litro' in words and not any(w.isdigit() for w in words):
        words = ['1000' if w=='litro' else w for w in words]
    if want_pack:
        words = [w for w in words if w not in ('pack','packs','de','sixpack','multipack')]
    if not words or len(words)>18:
        return []
    def match(item):
        if barcode and item['barcode'] == barcode:
            return True
        # A combo with mixers or ice is a different SKU from the bottle.
        if assisted and '+' in item['name'] and '+' not in query:
            return False
        if want_pack:
            if not pricing.is_pack(item) or (inner is not None and pricing.pack_size(item)!=inner):
                return False
        elif assisted and _PACK.search(item['name']):
            return False
        tokens = _tokens(item['name'])
        if assisted and words[0]=='aceite' and tokens[:1]!=['aceite']:
            return False  # e.g. atún en aceite
        if 'mistral' in words and 'mistral' in tokens and 'apple' in tokens:
            tokens.append('manzana')
        if ('cristal' in tokens or 'escudo' in tokens) and _classic(item):
            tokens += ['clasica','clasico','tradicional','normal']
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
    return sorted(found, key=lambda r:(r['barcode']!=barcode,bool(_PACK.search(r['name'])),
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
    result = pricing.quote(item,quantity,unit,data['checked_at'])
    return _preview({**result,'stock':item['stock']},[(item,quantity,unit)])


def _preview(result,rows):
    if result['available']:
        result['preview_body'] = (pricing.preview(rows,result['checked_at'])['body']+
                                  "\n\n¿Quieres el total final con impuestos o agregamos algo más?")
    return result


def _ref(item):
    return [item['id'], item['name'], item['sec'], item['barcode']]


def _summary(data, items):
    rows = [(_item(data, i["variant"]), i["quantity"], i["unit"]) for i in items]
    result = pricing.basket(rows, data['checked_at'])
    if len(result['body']) > 1950:
        raise CatalogError('La cotización es demasiado extensa para un mensaje. Divide la lista en dos.')
    return _preview(result,rows)


def basket(catalog, items):
    """Verify a complete operator selection against one new ERP snapshot."""
    if not 1 <= len(items) <= 8 or len({r['variant'] for r in items}) != len(items):
        raise CatalogError('Revisa la lista. Se admiten hasta 8 presentaciones distintas.')
    return _summary(catalog.load(fresh=True), items)


def _choices(rows):
    labels = [pricing.display_name(row) for row in rows]
    if len(rows)>6 or len({v.casefold() for v in labels}) != len(rows):
        return []
    return [_ref(row) for row in rows]


def _choice(refs, text):
    number = _NUMBER.fullmatch(text.strip())
    if number:
        pos = int(number[1])-1
        return pos if 0 <= pos < len(refs) else None
    volume = re.fullmatch(r'(?:la\s+)?(?:de\s+)?([1-9]\d{2,3})\s*(?:ml|cc)?[.!]?',text.strip(),re.I)
    if volume:
        matches = [i for i,r in enumerate(refs) if volume[1] in _tokens(r[1])]
        return matches[0] if len(matches)==1 else None
    # Short variety answers are only valid when unique in this exact menu.
    answer = _tokens(text.strip())
    if answer[:1] in (['la'], ['el']):
        answer = answer[1:]
    if answer[-1:] in (['nomas'], ['porfa']):
        answer.pop()
    if not answer or len(answer)>5 or not all(w.isalpha() for w in answer):
        return None
    if answer in (['normal'], ['tradicional'], ['clasico']):
        answer = ['clasica']
    options = []
    for pos, ref in enumerate(refs):
        tokens = _tokens(ref[1])
        if _classic({'name':ref[1]}):
            tokens.append('clasica')
        if all(w in tokens for w in answer):
            options.append(pos)
    return options[0] if len(options) == 1 else None


def _menu(refs, options, title):
    labels = []
    for index, ref in enumerate(refs, 1):
        name = pricing.display_name(dict(name=ref[1], sec=ref[2]))
        unit = " packs" if pricing.is_pack({'name':ref[1]}) else ""
        labels.append(f"{index}. {name}" + (f" · caja de {ref[2]}{unit}" if ref[2] else ""))
    body = title+'\n'+'\n'.join(labels)+'\nResponde con la opción, por ejemplo !prueba 1.'
    return Reply(body, options) if len(body)<=1800 else Reply(REPEAT, options)


def _pending_line(data, order):
    query = order.query
    if order.unit=='pack' and not _PACK.search(query):
        query = 'pack '+query
    rows = matches(data['items'], query, assisted=True)
    if order.unit=='pack':
        rows = [row for row in rows if pricing.is_pack(row)]
    line = dict(refs=_choices(rows), quantity=order.quantity, unit=order.unit)
    if rows and not line['refs']:
        line['narrow'] = True
    return line
