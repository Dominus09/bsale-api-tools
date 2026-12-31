"""Interpret replies to the last numbered restock menu, never to a cart or an invoice."""
import re

import erp
import intent
import order_text
import pricing
import quote_pages
import route_order


_ORDINALS = {
    'primer': 0, 'primero': 0, 'primera': 0, 'segundo': 1, 'segunda': 1,
    'tercer': 2, 'tercero': 2, 'tercera': 2,
}
_MENU = re.compile(rf'\b(?:{"|".join(_ORDINALS)}|opcion\s*\d*|cada un[oa]|(?:del|el|la) [1-9])\b')
_EDIT = re.compile(r'\b(?:cambia|quita|borra|saca|elimina|reemplaza|corrige|baja|sube|resta|reduce|deja)\w*\b')
_VERB = r'(?:dame|quiero|necesito|mandame|agrega(?:me|le|r)?|suma(?:me|le)?|anotame|ponme|cotizame|a[nñ]ade) '
_AMOUNT = rf'({order_text._NUMBER}) *({order_text._SHARED_UNIT})'
_BEFORE = re.compile(_AMOUNT + r' (.+)')
_AFTER = re.compile(rf'(.+?) (?:{_VERB})?{_AMOUNT}')
_FOLLOW = re.compile(rf'((?:del |de la |el |la ).+?) (?:{_VERB})?({order_text._NUMBER})')
_THAT = re.compile(rf'(?:(?:de )?es[ao] )?(?:{_VERB})?{_AMOUNT}(?: de es[ao])?')
_CLARIFY = ('¿Qué opción y cantidad te cotizo? Por ejemplo, «del primero 2 cajas». '
            'Dejé tu lista igual.')
_REFRESH = ('Cambió el precio o la presentación. Dejé tu lista igual. '
            'Pídeme las sugerencias de nuevo para ver los valores vigentes.')


def _target(refs, phrase, has_count):
    """Plain orders such as '2 cajas de Cristal' belong to the full catalog."""
    name = re.sub(r'^(?:del |de (?:la |el )?|el |la )', '', phrase)
    if name in ('cada uno', 'cada una'):
        return range(len(refs)) if has_count else []
    if name in _ORDINALS:
        return [_ORDINALS[name]]
    if match := re.fullmatch(r'(?:opcion *)?([1-9])', name):
        return [int(match[1])-1]
    if has_count and not phrase.startswith(('de la ', 'del ', 'la ', 'el ')):
        return None
    if re.fullmatch(r'[a-zñ0-9 ]+', name):
        index = erp._choice(refs, name)
        if index is not None:
            return [index]
        # Two suggestions may share a brand. Ask for its number, never take the first.
        if sum(erp._choice([ref], name) == 0 for ref in refs) > 1:
            return []
    return None


def _split_amount(phrase, previous_unit):
    if found := _BEFORE.fullmatch(phrase):
        value, marker, phrase = found.groups()
    elif found := _AFTER.fullmatch(phrase):
        phrase, value, marker = found.groups()
    elif previous_unit and (found := _FOLLOW.fullmatch(phrase)):
        # Only an explicit earlier unit can complete 'y del tercero una'.
        return found[1], order_text._count(found[2]), previous_unit
    else:
        return phrase, None, None
    return phrase, order_text._count(value), {'c': 'box', 'p': 'pack'}.get(marker[0], 'unit')


def _parse(state, text):
    """None hands off to ordinary ordering, [] asks for clarification without edits."""
    refs = state.get('suggestions')
    if not refs or (state.get('cart') and not state.get('alongside_cart')) or len(text) > 600:
        return None
    key = text.lower().translate(intent._ACCENTS).strip().lstrip('¡').rstrip(' .!')
    if _EDIT.search(key):
        return None
    key = route_order.normalize(key).replace('×', 'x')
    key = order_text._ACCIDENTAL_QUOTE.sub(' ', key)
    key = order_text._END.sub('', re.sub(r'[ \t]+', ' ', key))
    # After "¿por qué la segunda?" a direct count answers that specific
    # question. With a basket, otherwise insist on an explicit option.
    if state.get('suggestion_pointed') and (match := _THAT.fullmatch(key)):
        key = f"{match[1]} {match[2]} de la opcion {state['suggestion_pointed']}"
    if state.get('cart') and not re.search(r'\bopcion\b', key):
        return None
    if numbered := erp._NUMBER.fullmatch(key):
        key = numbered[1]
    explicit = _MENU.search(key) or any(erp._NUMBER.fullmatch(t.strip()) for t in key.splitlines())
    if re.search(r'[^a-zñ0-9 ,;\n]|\d,\d|\b(?:no|ni|si|sin|pero|excepto|menos|quizas|o)\b', key):
        return [] if explicit else None
    selected = []
    previous_unit = None
    for clause in re.split(r'\s*(?:[,;\n](?:\s*y\b)?|\by\b)\s*', key):
        phrase = re.sub('^' + _VERB, '', clause)
        phrase, n, unit = _split_amount(phrase, previous_unit)
        indexes = _target(refs, phrase, bool(unit))
        if indexes is None:
            return [] if explicit else None
        if not indexes or (unit and not n):
            return []
        selected.extend((i, n, unit) for i in indexes)
        previous_unit = unit
    if any(i >= len(refs) for i, _, _ in selected):
        return []
    if len({refs[i][0] for i, _, _ in selected}) != len(selected):
        return []
    if len({bool(n) for _, n, _ in selected}) > 1:
        return []
    return selected


def handles(state, text):
    """Checkout checks the customer's grant before resolving a menu reply."""
    return _parse(state, text) is not None


def answer(catalog, state, text, resolve):
    selected = _parse(state, text)
    if selected is None:
        return None
    if not selected:
        return erp.Reply(_CLARIFY, state)
    refs = state['suggestions']
    prices = state.get('suggestion_prices')
    data = catalog.load(fresh=True)
    cart = list(state.get('cart',[]))
    if len(cart)+len(selected)>quote_pages.MAX_LINES:
        return erp.Reply("Tu lista admite hasta 90 productos. La dejé igual.",state)
    for i, n, unit in selected:
        ref = refs[i]
        if any(ref in line['refs'] for line in cart):
            return erp.Reply("Ya tienes ese producto en tu lista. ¿Cuánto quieres dejar en total?",state)
        rows = [row for row in data['items'] if row['id'] == ref[0]]
        if len(rows) != 1 or erp._ref(rows[0]) != ref:
            return erp.Reply(_REFRESH, state)
        row = rows[0]
        if prices is not None and (len(prices) != len(refs) or
                                   pricing._price(row['price']) != pricing._price(prices[i])):
            return erp.Reply(_REFRESH, state)
        retail = 'pack' if pricing.is_pack(row) else 'unit'
        if unit and unit not in (retail, 'box'):
            return erp.Reply(f"¿Cuántas {'unidades' if retail == 'unit' else 'packs'} de "
                             f"{pricing.display_name(row)} necesitas? Dejé tu lista igual.", state)
        # Before asking for a missing count, recheck the minimum offered presentation.
        check = pricing.preview([(row, n or row['sec'] or row['step'], unit or retail)], data['checked_at'])
        if not check['available']:
            return erp.Reply(check['body'] + '\n\nDejé tu lista igual. ¿Revisamos las cantidades?', state)
        cart.append(dict(refs=[ref], quantity=n, unit=unit))
    updated = dict(state, cart=cart)
    updated.pop('suggestions', None)
    updated.pop('suggestion_prices', None)
    return resolve(data, updated)
