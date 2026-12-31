"""Attach an explicit order to a pending menu without losing the rest of the list."""
from decimal import Decimal
import re

import conversation
import erp
import intent
import order_text
import pricing
import product_options
import quote_pages


_SIZE = re.compile(r'\b(lata|botella) (chica|pequena|pequeña|grande)\b')
_FORMAT = re.compile(r'\b([1-9]\d{2,3})\s*(?:cc|ml)\b',re.I)
_TRAILING = re.compile(r'\b(?:pack|x\s*\d+)\b.*\s'+order_text._NUMBER+r'\s*(?:packs?|pks?)\b')
_NUMBER = re.compile(r'(?:opcion|numero) ([1-9])')
_QUANTITY = rf'{order_text._NUMBER}\s*(?:{intent._UNIT}|packs?)\b'


def _parse_menu(text):
    # The option number is its own field. Enforce "la 1" or "opción 1",
    # never turn a comma fraction into an option and an amount.
    text = re.sub(rf'\b(?:la|el) ([1-9])(?:,\s+|\s+)(?={_QUANTITY})',r'opcion \1 ',text)
    text = re.sub(rf'\b({_QUANTITY}) de (?:la|el) ([1-9])\b',r'\1 de opcion \2',text)
    text = re.sub(rf'(?<=[a-zñ]),\s+(?=(?:necesito |quiero )?{_QUANTITY}\s*(?:$|[,;\n]|y\b))',' ',text,count=1)
    return order_text.extract(text)


def _volume(ref):
    match = _FORMAT.search(ref[1])
    return int(match[1]) if match else 0


def _line(data,order):
    # Chica/grande only affects the ordering of the choices. The customer
    # confirms the actual size. Never assume that "chica" always means 350.
    size = _SIZE.search(order.query)
    if not size:
        return conversation.line(data,order)
    broad = _SIZE.sub(r'\1',order.query)
    line = conversation.line(data,intent.Request(broad,order.quantity,order.unit))
    line['relative_size'] = size[2]
    refs = line['refs']
    if len(refs)>1 and all(_volume(r) for r in refs):
        refs.sort(key=_volume,reverse=size[2]=='grande')
    elif len(refs)==1:
        # A single reference with a relative size is not a confirmed choice.
        line.update(refs=[],narrow=True)
    return line


def _restate(cart,added):
    """A reply restating the entire pending block may narrow, never broaden it."""
    if len(added)<2 or len(cart)<len(added):
        return None
    revised = []
    for old,new in zip(cart[-len(added):],added):
        common = [ref for ref in old['refs'] if ref in new['refs']]
        if not common:
            return None
        revised.append(dict(old,refs=common,quantity=new['quantity'],unit=new['unit']))
    return cart[:-len(added)]+revised


def _match(old,menu,candidates,query):
    number = _NUMBER.fullmatch(query)
    if number:
        index = int(number[1])-1
        refs = [ref for ref,_ in menu['choices']] if menu else old['refs']
        if index>=len(refs):
            return []
        return [r for r in candidates if erp._ref(r)==refs[index]]
    terms = ['1000' if w=='litro' else w for w in erp._tokens(query) if w not in ('cc','ml','marca')]
    if not terms:
        return []
    # A direct reply to a priced menu refers to the entries the customer
    # actually saw. Do not replace a removed SKU with another same-name SKU.
    # The keyboard can split one word of a visible brand ("smart price").
    # Only combine whole words into an exact token, never fuzzy-match a SKU.
    if 2<=len(terms)<=3 and all(w.isalpha() for w in terms):
        joined = ''.join(terms)
        if any(joined in erp._tokens(ref[1]) for ref,_ in menu.get('choices',[])):
            terms = [joined]
    visible = [ref for ref,_ in menu.get('choices',[])
               if product_options._filter([dict(name=ref[1])],terms)]
    if len(visible)==1:
        return [r for r in candidates if erp._ref(r)==visible[0]]
    previous = menu.get('terms',[])
    return product_options._filter(candidates,previous+terms)


_CLARIFY = re.compile(
    r'(?:(?:si|ya|dale|dame|quiero|prefiero|mejor|seria|dejame) )*'
    r'(?:(?:la|el|las|los) )?(?:(packs?|latas?|botellas?) )?(?:de )?'
    r'(normal|tradicional|clasica|clasico|original|ultra|silver|[1-9]\d{2,3}(?: cc| ml)?)'
    r'(?: porfa| por favor| po| nomas| no mas| gracias)*')


def _resolve_variants(catalog,state,text,resolve):
    """Match spoken variant answers to the pending lines, even in reverse order.

    Every clause must identify exactly one distinct presentation among the
    pending items. A number alone never indexes a menu not yet shown.
    """
    if state.get('options_menu') or len(text)>130 or re.search(r'[?¿+/%$\-]|\d[.,]\d',text):
        return None
    pending = [(i,line) for i,line in enumerate(state['cart']) if len(line['refs'])>1]
    if not pending or pending[0][0]!=state['pos']:
        return None
    parts = re.split(r'\s*(?:,\s*(?:y\s+)?|\by\b|\n)\s*',text)
    if not 1<=len(parts)<=min(len(pending),6):
        return None
    chosen = {}
    for part in parts:
        match = _CLARIFY.fullmatch(' '.join(erp._tokens(part)))
        if not match:
            return None
        kind,answer = match.groups()
        rows = pending if len(parts)>1 else pending[:1]
        matches = []
        for i,line in rows:
            refs = line['refs']
            if kind:
                root = kind.removesuffix('s')
                refs = [r for r in refs if (pricing.is_pack({'name':r[1]}) if root=='pack'
                                             else root in erp._tokens(r[1]))]
            if answer[0].isdigit():
                vol = int(answer.split()[0])
                refs = [r for r in refs if _volume(r)==vol]
                if len(refs)==1:
                    matches.append((i,refs[0]))
            else:
                index = erp._choice(refs,answer)
                if index is not None:
                    matches.append((i,refs[index]))
        if len(matches)!=1 or matches[0][0] in chosen:
            return None
        i,ref = matches[0]
        chosen[i] = ref
    if state['pos'] not in chosen:
        return None
    cart = [dict(line,refs=[chosen[i]]) if i in chosen else line
            for i,line in enumerate(state['cart'])]
    return resolve(catalog.load(fresh=True),dict(state,cart=cart))


def answer(catalog,state,text,resolve):
    """None defers edits, counts, ordinary additions and free conversation."""
    pos = state.get('pos')
    cart = state['cart']
    menu = state.get('options_menu',{})
    selecting = pos is not None and state['stage']=='select' and (menu or len(cart[pos]['refs'])>1)
    s = text.casefold().translate(intent._ACCENTS).strip()
    special = (_SIZE.search(s) or _TRAILING.search(s) or order_text._ACCIDENTAL_QUOTE.search(s)
               or order_text._AFTER_BRAND.search(s) or re.search(r'\n[ \t]*\n',s))
    if not (selecting or special) or not conversation.safe_text(text):
        return None
    if selecting:
        matched = _resolve_variants(catalog,state,s,resolve)
        if matched:
            return matched
        parts = re.split(r'\s*(?:,\s*(?:y\s+)?|\by\b|\n)\s*',s)
        if (not menu and len(s)<=130 and 1<len(parts)<=6 and
                all(_CLARIFY.fullmatch(' '.join(erp._tokens(t))) or _NUMBER.fullmatch(t)
                    or re.fullmatch(r'[1-9]',t) for t in parts)):
            name = conversation.summary(state)[pos]['name']
            return erp._menu(cart[pos]['refs'],state,
                f"Mantuve tus cantidades. Para {name}, ¿qué opción prefieres?")
    if (re.search(r'\b(?:producto|linea) \d+|\b(?:quita|saca|resta|cambia|deja|reduce|aumenta|baja|sube)\w*\b',s)
            or order_text.series(text) is not None):
        return None
    orders = _parse_menu(s) if selecting else order_text.extract(s)
    if not orders or not all(o.query and o.quantity and o.unit for o in orders):
        return None
    # Leave exact restatements to checkout, which preserves pending quantities.
    if not special and (conversation.same_list(cart,orders)
                        or (not menu and len(cart)>1 and all(not l['quantity'] for l in cart))):
        return None
    data = catalog.load(fresh=True)
    added = [_line(data,o) for o in orders]
    if not menu and not order_text._ADD.match(s):
        revised = _restate(cart,added)
        if revised and (state['stage'] in ('select','review') or revised==cart):
            return resolve(data,dict(state,cart=revised))
    if selecting:
        old = cart[pos]
        candidates = product_options._candidates(data,old)
        first = orders[0]
        if (menu and re.fullmatch(r'(?:barat[oa]|economic[oa])(?: [1-9]\d{2,3})?',first.query)
                and product_options._CHEAP.search(s) and not re.search(r'\b(?:no|sin|excepto)\b',s)):
            # Refresh the comparison at the requested quantity and leave a
            # priced choice pending. Do not silently select the cheapest SKU.
            if len(cart)+len(added)-1>quote_pages.MAX_LINES:
                return erp.Reply("Puedo cotizar hasta 90 productos. Conservé tu lista.",state)
            revised = list(cart)+added[1:]
            revised[pos] = dict(old,quantity=first.quantity,unit=first.unit)
            current = dict(state,cart=revised)
            size = first.query.split()[1:]
            prompt = "la más barata"+(" de "+size[0]+" cc" if size else "")
            reply = product_options.answer(data,current,prompt)
            if reply:
                if len(added)>1:
                    return erp.Reply("Guardé también los demás productos. "+reply.body,reply.options)
                return reply
        matches = _match(old,menu,candidates,first.query)
        if matches or _NUMBER.fullmatch(first.query) or menu:
            if not matches:
                return erp.Reply("No identifiqué esa opción. Conservé tu lista. "
                                 "¿Me indicas el número que apareció en el menú y la cantidad?",state)
            # Additional named or numbered choices from this same menu must
            # use that exact category and price, even for cross-category brands.
            if menu:
                for i,order in enumerate(orders[1:],1):
                    other = _match(old,menu,candidates,order.query)
                    if len(other)==1:
                        row = other[0]
                        ref = erp._ref(row)
                        price = next((p for r,p in menu['choices'] if r==ref),None)
                        if price is not None and (not row['price'] or Decimal(row['price'])!=Decimal(price)):
                            return product_options._show(state,product_options._available(data,state,candidates),
                                notice="Cambió el precio de otra opción. Revisa el menú y vuelve a enviar tu lista. ")
                        if order.unit=='pack' and not pricing.is_pack(row):
                            return erp.Reply("Esa opción no viene en packs. Conservé tu lista.",state)
                        added[i].update(refs=[ref])
                        added[i].pop('narrow',None)
                    elif _NUMBER.fullmatch(order.query):
                        return erp.Reply("Revisa el número de la opción. Conservé tu lista.",state)
            if len(cart)+len(added)-1>quote_pages.MAX_LINES:
                return erp.Reply("Puedo cotizar hasta 90 productos. Conservé tu lista.",state)
            # Keep every other line, even when refreshing price or asking
            # the customer to disambiguate a brand with multiple formats.
            revised = list(cart)+added[1:]
            entry = dict(old,quantity=first.quantity,unit=first.unit)
            revised[pos] = entry
            new = dict(state,cart=revised)
            if len(matches)>1:
                available = product_options._available(data,new,matches)
                return product_options._show(new,available,notice="Me falta el formato exacto. ",
                                             terms=list(erp._tokens(first.query)))
            item = matches[0]
            ref = erp._ref(item)
            shown = next((p for r,p in menu.get('choices',[]) if r==ref),None)
            if menu and (not item['price'] or (shown is not None and Decimal(shown)!=Decimal(item['price']))
                         or not product_options._available(data,new,matches)):
                available = product_options._available(data,new,candidates)
                return product_options._show(new,available,notice="Cambió el precio o la disponibilidad. "
                                             "Revisa estas opciones antes de seguir. ")
            if first.unit=='pack' and not pricing.is_pack(item):
                return erp.Reply("Esa presentación no corresponde a un pack. ¿Cuántas cajas o unidades necesitas?",state)
            entry.update(refs=[ref])
            entry.pop('narrow',None)
            return resolve(data,new)
    if not special:
        return None
    if len(cart)+len(added)>quote_pages.MAX_LINES:
        return erp.Reply("Puedo cotizar hasta 90 productos. Conservé tu lista.",state)
    return resolve(data,dict(state,cart=cart+added))


def paired_prompt(state):
    """Offer a one-turn reply when only variety and relative pack size are pending."""
    cart = state['cart']
    pending = [i for i,line in enumerate(cart) if len(line['refs'])!=1]
    if len(cart)>3 or len(pending)!=2 or pending[0]!=state['pos']:
        return None
    current,following = (cart[i] for i in pending)
    pack = following['refs']
    if (len(current['refs'])!=2 or len(pack)!=2 or not following.get('relative_size')
            or following['unit']!='pack' or not all(l['quantity'] for l in cart)
            or not all('lata' in erp._tokens(ref[1]) for ref in current['refs'])
            or not all(pricing.is_pack({'name':ref[1]}) for ref in pack)):
        return None
    sizes = [_volume(ref) for ref in pack]
    if not all(sizes) or len(set(sizes))!=2:
        # The example must have a unique meaning in the two menus together.
        return None
    if erp._choice(current['refs'],'normal') is None or erp._choice(pack,'normal') is not None:
        return None
    if any(erp._choice([r],str(sizes[0])) is not None for r in current['refs']):
        return None
    labels = [f"{i}. {erp._menu_label(ref)}" for i,ref in enumerate(current['refs'],1)]
    contents = {pricing.case_contents(dict(name=r[1],sec=r[2])) for r in pack}
    if len(contents)!=1:
        return None  # Different cases require separate, fully labelled options.
    content = contents.pop()
    box = f"Cada caja trae {content}. " if content else ""
    if any(len(label)>95 for label in labels):
        return None
    return erp.Reply(conversation.recap(state)+"\n\n¿Qué variedad prefieres para las latas?\n"
        +"\n".join(labels)+f"\n\n¿Y los packs, de {sizes[0]} o {sizes[1]} cc? "
        +box+f"Puedes responder las dos de una, por ejemplo «!prueba la normal y los packs de {sizes[0]}».",state)
