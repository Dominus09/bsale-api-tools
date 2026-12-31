"""Local Melinka search and deterministic answers. Never send a catalog to the model."""
from dataclasses import dataclass
from functools import lru_cache
from decimal import Decimal
import re
import unicodedata

import pricing
import route_order
from catalog import CatalogError

PREFIX = '[Luna] '
CLARIFY = ('¿Me indicas el producto, su formato y la cantidad? '
           'Por ejemplo, “2 cajas de Cristal lata 470 cc”.')
LIST_HELP = ('Puedes pedir hasta 8 productos en una frase con sus cantidades y formatos. '
             'Por ejemplo, “!prueba 2 cajas de Cristal clásica 470 y 1 caja de Cristal Ultra 470”. '
             'Si son más, envía un producto por línea con su cantidad, unidad y formato.')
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
    if 'gas' in text or 'coca' in text or 'azucar' in text:
        text = route_order.normalize(text)
    text = re.sub(r'\b(\d{1,3}(?:[.,]\d{1,3})?)\s*(?:litros?|lts?|l)\b', _litres, text)
    text = re.sub(r'\bsec[\s:.-]*[0-9]+\b', ' ', text)
    return re.findall(r'[a-z]+|[0-9]+', text.replace('cervezas', 'cerveza').replace('botellas', 'botella'))


# Product labels only. Do not cache customer messages, prices, or inventory.
@lru_cache(maxsize=16384)
def _label_words(text):
    return tuple(_tokens(text))


def _regular_cola(tokens):
    return ('coca' in tokens and 'cola' in tokens and
            all(t.isdigit() or t in ('coca','cola','desechable','lata','lt','ml','cc','botella','retornable')
                for t in tokens))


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
        tokens = list(_label_words(item['name']))
        if assisted and 'harina' in words and 'kg' in words:
            weights = {a for a,b in zip(tokens,tokens[1:]) if b=='kg'}
            if not all(w in weights for w in words if w.isdigit()):
                return False
        if assisted and 'coca' in words and 'cola' in tokens and 'coca' in tokens:
            if _regular_cola(tokens):
                tokens += ['normal','original','clasica']
        if assisted and words[0]=='aceite' and tokens[:1]!=['aceite']:
            return False  # e.g. atún en aceite
        if 'mistral' in words and 'mistral' in tokens and 'apple' in tokens:
            tokens.append('manzana')
        if ('cristal' in tokens or 'escudo' in tokens) and _classic(item):
            tokens += ['clasica','clasico','tradicional','normal']
        category = _label_words(item['type'])
        if assisted and not any(w in tokens and not w.isdigit() and w not in ('lata','botella') for w in words):
            return False
        for word in words:
            if word in tokens or (not word.isdigit() and word in category):
                continue
            if assisted or word.isdigit() or len(word)<2 or not any(t.startswith(word) for t in (*tokens,*category)):
                return False
        return True
    found = [row for row in items if match(row)]
    if assisted and not found and not barcode:
        from typo_match import transposed

        corrected = transposed(words, items, _label_words)
        if corrected:
            # Reuse every exact filter, including pack size and loose units.
            words = corrected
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


_PACK_ANSWER = re.compile(
    r'(?:(?:el|la|los|las)\s+)?(?:packs?\s+)?(?:de\s+)?[x×]\s*([1-9]\d{0,3})'
    r'(?:\s+(lata|botella)s?)?(?:\s+(?:de\s+)?([1-9]\d{2,3})\s*(?:ml|cc)?)?'
    r'(?:\s+porfa)?[.!]?', re.I)


def _choice(refs, text):
    number = _NUMBER.fullmatch(text.strip())
    if number:
        pos = int(number[1])-1
        return pos if 0 <= pos < len(refs) else None
    # "x12 lata 350" describes a format in this menu. The number ordered
    # and the number of packs per case play no part in identifying it.
    pack = _PACK_ANSWER.fullmatch(text.strip())
    if pack:
        size, container, ml = pack.groups()
        options = []
        for i, ref in enumerate(refs):
            if pricing.pack_size({'name':ref[1]}) != int(size):
                continue
            words = _tokens(pricing._PACK_COUNT.sub(' ',ref[1]))
            volumes = {n for n,u in zip(words,words[1:]) if u in ('cc','ml') and n.isdigit()}
            if (not container or container.lower() in words) and (not ml or volumes=={ml}):
                options.append(i)
        return options[0] if len(options)==1 else None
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
    if answer in (['normal'], ['tradicional'], ['clasico'], ['original']):
        answer = ['clasica']
    options = []
    for pos, ref in enumerate(refs):
        tokens = _tokens(ref[1])
        if _classic({'name':ref[1]}) or _regular_cola(tokens):
            tokens.append('clasica')
        if all(w in tokens for w in answer):
            options.append(pos)
    return options[0] if len(options) == 1 else None


def _menu_label(ref):
    item = dict(name=ref[1],sec=ref[2])
    return pricing.display_name(item) + pricing.case_suffix(item)


def _menu(refs, options, title):
    labels = [f"{index}. {_menu_label(ref)}" for index,ref in enumerate(refs,1)]
    body = title+'\n'+'\n'.join(labels)+'\nPuedes decirme el número o el formato.'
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
