"""Local edits to the customer's current quotation. No pricing or external I/O."""
from copy import deepcopy
import re
import unicodedata

import closing
import erp
import identity
import intent
import order_text
import pricing


_VERB = re.compile(
    r'\b(?:(?P<drop>(?:ya )?no (?:quiero|necesito|llevo|voy a llevar))|'
    r'(?P<remove>(?:saca|quita|borra|elimina)(?:me|le|lo|la|los|las|r)?)|'
    r'(?P<minus>(?:resta|baja|reduce|disminuye)(?:me|le|r)?)|'
    r'(?P<plus>(?:suma|agrega|añade|sube|aumenta)(?:me|le|r)?)|'
    r'(?P<set>cambia(?:me|le|r)?|deja(?:me|le|lo|la|los|las)?|corrige(?:me)?|'
    r'(?:que )?(?:sean|queden)))\b'
)
_AMOUNT = re.compile(
    rf'\b({order_text._NUMBER})\s*({intent._UNIT}|cajitas?|packs?|pks?|pcks?)\b'
)
_ORDINALS = ('primer','segund','tercer','cuart','quint','sext','septim','octav')
_POSITION = re.compile(r'(?:producto|linea|item|numero|#)\s*#?\s*([1-9][0-9]?)')
_EXISTING = re.compile(r'(?:producto|cambiar|cambia)\s+[1-9][0-9]?\s*(?::|a\s).+|'
                       r'(?:quitar|quita|eliminar|elimina|saca|sacar)\s+(?:el\s+)?(?:producto\s+)?[1-9][0-9]?')
_BLOCK = re.compile(r'\b(?:no|ni|nunca|tampoco|pero|si|salvo|excepto|tal vez|quizas|'
                    r'cuando|tod[ao]s?|cada|mejor precio|gratis|descuentos?|mitad|'
                    r'medi[oa]|doble|aprox\w*|hasta|desde|y|o|mas o menos|en vez|en lugar)\b|'
                    r'[^a-zñ0-9 #°×]')
_POLITE = re.compile(r'\b(?:por fa(?:vor)?|porfa(?:vor)?|porfi[s]?|gracias|po[h]?|nomas)\b')
_NEGATIVE = re.compile(r'\bno (?:me |le )?(?:saques|quites|borres|elimines|cambies|sumes|agregues|restes)\b')
_ASK = ('Mantuve tu lista. ¿Qué producto y cantidad quieres cambiar? '
        'Por ejemplo, «!prueba deja el producto 1 en 3 cajas».')
_ASK_REMOVE = ('Mantuve tu lista. ¿Qué producto quieres retirar? '
               'Indica su nombre y formato o el número de línea, por ejemplo «!prueba quitar 1».')
_UNITS = {'unit':'unidades', 'pack':'packs', 'box':'cajas'}


def _matches(name, words):
    """Whole words only. A broad name must match *all* relevant rows, including packs."""
    item = {'name':name}
    tokens = set(erp._tokens(name))
    if erp._classic(item):
        tokens.update(('clasica','clasico','normal','tradicional'))
    if 'mistral' in tokens and 'apple' in tokens:
        tokens.add('manzana')
    if pricing.is_pack(item):
        tokens.add('pack')
    if 'aceite' in words and erp._tokens(name)[:1]!=['aceite']:
        return False
    return tokens.issuperset(words)


def _targets(cart, target, unit, operation):
    position = _POSITION.fullmatch(target)
    if position:
        idx = int(position[1])-1
        return [idx] if idx < len(cart) else []
    ordinal = re.sub(r' ?(?:producto|linea|item)$','',target)
    if ordinal in ('ultimo','ultima'):
        return [len(cart)-1]
    for i,stem in enumerate(_ORDINALS):
        if ordinal in (stem,stem+'o',stem+'a'):
            return [i] if i<len(cart) else []
    if not target:
        # Preserve "mejor que sean 6 packs" if just one row is counted in packs.
        return [i for i,row in enumerate(cart) if row.get('unit')==unit] if unit else []
    words = {intent._SINGULAR.get(t,t) for t in erp._tokens(target)
             if t not in ('cc','ml','de','del','la','las','el','los','un')}
    if not words or not any(w.isalpha() for w in words):
        return []
    if 'litro' in words:
        words.remove('litro')
        words.add('1000')
    if 'packs' in words:
        words.remove('packs')
        words.add('pack')
    if unit=='pack' and (operation!='set' or any(
            row.get('unit')=='pack' and any(_matches(r[1],words) for r in row['refs'])
            for row in cart)):
        words.add('pack')
    hits = []
    for i,row in enumerate(cart):
        names = [r[1] for r in row['refs']] or [row.get('query','')]
        if any(_matches(name,words) for name in names):
            hits.append(i)
    return hits


def _clarify(cart, hits):
    if len(hits)<2:
        return _ASK
    lines = []
    for i in hits[:5]:
        row = cart[i]
        if len(row['refs'])==1:
            ref = row['refs'][0]
            name = pricing.display_name(dict(name=ref[1],sec=ref[2]))[:80]
        else:
            name = 'Presentación pendiente'
        lines.append(f"{i+1}. {name}")
    if len(hits)>5:
        lines.append(f'Hay {len(hits)-5} coincidencias más.')
    return ("¿Cuál quieres cambiar? Mantuve tu lista.\n"+'\n'.join(lines)+
            f"\nPuedes indicar «producto {hits[0]+1}» junto con el cambio.")


def parse_edit(text, state):
    """Return a fresh cart, a clarification, or None for existing checkout handlers.

    An edit needs a single unambiguous target. Relative amounts are always in
    the line's current unit. A full removal is never inferred from a subtraction.
    """
    cart = state.get('cart',[])
    if not cart or not text or closing.classify(text):
        return None
    s = unicodedata.normalize('NFC',text).casefold().translate(intent._ACCENTS).strip()
    if _EXISTING.fullmatch(s) or intent._OTHER.search(s):
        return None
    if _NEGATIVE.search(s):
        return "Está bien, mantuve tu lista tal como estaba."
    s = intent._VOLUME.sub(intent._litres,s)
    s = re.sub(r'(?:\bx|×)\s*(?=\d)', 'x', s)
    s = re.sub(r'(?<=\d)(?=(?:cajas?|pks?|packs?)\b)', ' ', s)
    s = re.sub(r'\botr[oa] (?=caja\b|unidad\b|pack\b)', 'una ',s)
    s = re.sub(r'^(?:oye|ya|porfa|por favor)[ ,]+','',s)
    s = re.sub(r'^no,\s+(?=mejor\b)','',s)
    s = re.sub(r' +',' ',_POLITE.sub(' ',s).strip(' .,¡!'))
    amounts = list(_AMOUNT.finditer(s))
    relative = re.search(r'\b(mas|menos)\b',s) if amounts else None
    verbs = list(_VERB.finditer(s))
    better = re.search(r'\bmejor\b',s)
    if not verbs and not relative and not (better and amounts):
        return None
    verb = verbs[0] if verbs else None
    operation = verb.lastgroup if verb else 'plus' if relative else 'set'
    add = verb and operation=='plus' and verb[0].startswith(('agrega','añade','suma'))
    if add and len(verbs)==1 and not relative and (len(amounts)>1 or re.search(r'\b(?:opcion|y)\b|[\n,]',s)):
        return None  # New product lists and menu selections belong to checkout.
    if len(s)>200 or len(verbs)>1 or len(amounts)>1 or not identity.safe_for_model(text):
        return _ASK
    if relative:
        if (verb and operation not in ('plus','minus')) or (verb and
                ((operation=='plus') != (relative[1]=='mas'))):
            return _ASK
        operation = 'plus' if relative[1]=='mas' else 'minus'
    amount = amounts[0] if amounts else None
    plain_order = verb and verb[0] in ('deja','dejame') and not better and not re.search(r'\ben\b',s)
    if verb and amount and operation in ('plus','minus') and re.search(r'\ba\s*$',s[:amount.start()]):
        if not verb[0].startswith(('sube','aumenta','baja','reduce','disminuye')):
            return _ASK
        operation = 'set'
    if operation=='drop' and amount:
        return _ASK  # "No quiero 3 cajas" does not mean remove the product.
    if operation=='remove' and amount:
        operation = 'minus'
    if not amount and operation not in ('drop','remove'):
        return None if add else _ASK
    if not amount and (verb[0].endswith('le') or re.search(r'\b(?:mas|menos)\b',s)):
        return _ASK_REMOVE
    unit = None
    if amount:
        n = order_text._count(amount[1])
        if not n:
            return _ASK
        unit = {'c':'box','p':'pack'}.get(amount[2][0],'unit')
    # Remove only recognized command parts. Don't discard conditions, negatives
    # or unusual punctuation that could reverse the customer's intention.
    target = _AMOUNT.sub(' ', _VERB.sub(' ',s))
    if _BLOCK.search(target):
        return _ASK
    target = re.sub(r'\b(?:del|de mi|de la) (?:pedido|lista|cotizacion)\b',' ',target)
    target = re.sub(r'\b(?:mejor|mas|menos|a|al|en|de|del|la|las|el|los)\b',' ',target)
    target = ' '.join(target.split())
    if not amount and not _POSITION.fullmatch(target):
        # "La de 12" may be a pack, never a position. Likewise a partial
        # quantity ("no quiero 12 latas") does not mean delete the whole SKU.
        if (not target or re.search(r'\b\d{1,2}\b(?!°)|\b\d+\s*(?:latas|botellas)\b',target)
                or re.match(r'\d+(?!\d)(?!ml|cc)',target)):
            return _ASK_REMOVE
    if not target and add and not relative and not verb[0].endswith('le'):
        return _ASK
    hits = _targets(cart,target,unit,operation)
    if not hits and not amount:
        return _ASK_REMOVE
    if (not hits and (add or plain_order) and target and not relative
            and not verb[0].endswith('le') and not _POSITION.fullmatch(target)):
        return None  # "Déjame 2 cajas de ..." can start a new order.
    if len(hits)!=1:
        return _clarify(cart,hits)
    idx = hits[0]
    result = deepcopy(cart)
    row = result[idx]
    if operation in ('drop','remove'):
        result.pop(idx)
        return result
    if operation!='set':
        if not row.get('quantity') or not row.get('unit'):
            return _ASK
        if unit!=row['unit']:
            return (f"El producto {idx+1} está en {_UNITS[row['unit']]}. "
                    "¿Qué cantidad final quieres y en qué formato? Mantuve tu lista.")
        n = row['quantity'] + (n if operation=='plus' else -n)
        if n<=0:
            return (f"La resta dejaría el producto {idx+1} sin una cantidad válida. "
                    f"Para retirarlo, escribe !prueba quitar {idx+1}. Mantuve tu lista.")
    if n>9999:
        return _ASK
    if unit=='pack' and not any(pricing.is_pack({'name':r[1]}) for r in row['refs']):
        return _ASK
    row.update(quantity=n,unit=unit)
    return result
