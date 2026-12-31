"""WhatsApp cart pages. Recompute the whole quote, even when displaying a single page."""
from decimal import Decimal
import re

import erp
import pricing


MAX_LINES = 90
PAGE_SIZE = 6
_DETAIL = re.compile(r'(?:(?:ver|mostrar|dame|muestrame) )?(?:detalle|pagina|lista|mi lista)(?: pagina)? ([1-9]\d?)')


def request(key, state):
    explicit = _DETAIL.fullmatch(key)
    if explicit:
        return int(explicit[1])
    if state.get('quote_page'):
        if key in ('siguiente','pagina siguiente','ver mas','mas'):
            return state['quote_page']+1
        if key in ('anterior','pagina anterior','atras'):
            return state['quote_page']-1
    return None


def render(rows,checked,state,final,finish,more,hint,page=None,keep_confirmation=False):
    """Keep each item intact. A single unavailable item blocks the whole total."""
    details = [pricing._calculate(row,n,unit,checked) for row,n,unit in rows]
    bad = [i for i,r in enumerate(details) if not r['available']]
    prices = [row['price'] for row,n,unit in rows]
    before = state.get('prices',[])
    changes = [i for i,p in enumerate(prices) if not bad and i<len(before) and Decimal(p)!=Decimal(before[i])]
    confirming = final and not bad and (changes or len(before)!=len(prices))
    show_total = bool(final and not bad and not confirming)
    text = []
    if bad:
        state.update(stage='review',pos=bad[0])
        state.pop('prices',None)
        text.append(f"Necesito revisar {len(bad)} de {len(rows)} productos antes de calcular el total.")
    else:
        state.update(prices=prices, stage='total' if show_total else 'confirm' if confirming or keep_confirmation else 'add')
        if confirming:
            text.append('Los precios se actualizaron. Revisa los valores antes de continuar.')
        if changes and (confirming or page is not None):
            affected = ', '.join(str(i+1) for i in changes[:12])
            if len(changes)>12:
                affected += f" y {len(changes)-12} más"
            text.append('Cambió el precio en las líneas '+affected+'.')
    blocks = []
    for i,d in enumerate(details,1):
        label = d['label'] if d['available'] else d['detail']
        line = f"{i}. {d['name']}\n{label}\n{d['count']}"
        if show_total:
            line += ' · Subtotal '+pricing._clp(d['total'])
        blocks.append(line)
    # Bound WhatsApp replies even for unusually long ERP labels. Never shorten
    # a product name in a way that changes which variant is being quoted.
    pages = [[]]
    for i,block in enumerate(blocks):
        if len(block)>1350:
            state.update(stage='review',pos=i)
            state.pop('prices',None)
            return erp.Reply(f"El nombre del producto {i+1} es muy largo para mostrarlo completo. "
                             "Escribe !prueba vendedor para revisarlo con el equipo.",state)
        if len(pages[-1])>=PAGE_SIZE or sum(len(blocks[j])+2 for j in pages[-1])+len(block)>1350:
            pages.append([])
        pages[-1].append(i)
    focus = bad[0] if bad else changes[0] if confirming and changes else 0 if show_total else len(rows)-1
    if page is None or confirming or (bad and state.get('quote_page') is None):
        page = next(j for j,group in enumerate(pages,1) if focus in group)
    if not 1<=page<=len(pages):
        text.append(f"Hay {len(pages)} páginas. Te muestro la primera.")
        page = 1
    state['quote_page'] = page
    group = pages[page-1]
    text.append(f"*Melinka · {len(rows)} productos · Página {page} de {len(pages)}*")
    text.extend(blocks[i] for i in group)
    if show_total:
        total = sum(d['total'] for d in details)
        text.append(f"*Total con impuestos {pricing._clp(total)}* por los {len(rows)} productos. "
                    "La cotización no reserva stock.")
    if not bad:
        oldest = pricing._time(min(r['stock_at'] for r,n,u in rows))
        text.append(f"Precios con impuestos. Hay stock en Bodega Central ({oldest}).")
    if len(pages)>1:
        other = page+1 if page<len(pages) else 1
        text.append(f"Para ver otra página escribe !prueba detalle {other}.")
    if bad:
        text.append(f"Revisa el producto {bad[0]+1}. "+hint(bad[0]))
    elif not show_total:
        text.append(finish if confirming or keep_confirmation else more)
    body = '\n\n'.join(text)
    return total_reply(body,state) if show_total else erp.Reply(body,state)


def total_reply(body,state):
    invitation = "\n\nSi está todo bien, escribe !prueba confirmo el pedido para que ventas lo revise."
    if not state.get('demo') and len(body)+len(invitation)<=1900:
        body += invitation
    return erp.Reply(body,state)
