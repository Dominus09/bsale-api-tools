"""Explicit history requests and WhatsApp pages of already authorized invoice lines."""
from datetime import date, datetime, timedelta
from decimal import Decimal
import re
import unicodedata
from zoneinfo import ZoneInfo

import pricing


_PAGING = re.compile(r'historial(?: de (?:mis )?(?:compras|pedidos|facturas))?(?: pagina)? ([1-9]\d{0,3})')
_RECENT = re.compile(
    r'historial(?: de (?:mis )?(?:compras|pedidos|facturas))?|'
    r'(?:(?:3|tres) )?(?:ultimas (?:3 |tres )?(?:compras|facturas)|ultimos (?:3 |tres )?pedidos)|'
    r'(?:compras|facturas|pedidos) anteriores|(?:pedido|compra) anterior|'
    r'que (?:he comprado|compre|pedi)(?: antes| ultimamente)?|'
    r'(?:compras|facturas|pedidos) recientes|mis (?:compras|pedidos|facturas)'
)
_LAST = re.compile(
    r'ultimo pedido|ultima (?:compra|factura)|ultimo que (?:compre|pedi|lleve)|'
    r'que (?:fue lo que )?(?:compre|pedi|lleve) (?:la ultima vez|en (?:mi |el |la )?(?:ultimo pedido|ultima compra))'
)
# Recognize framing, not arbitrary text around a keyword. Never consume a new order
# just because the customer also referred to an earlier one.
_INTRO = set("""
    hola buenas buenos dias tardes noches favor por porfa porfis quiero quisiera necesito
    saber ver revisar consultar recordar dame dime pasame muestrame enviame mandame recuerdame
    me nos puedes podrias pueden podrian mostrar mostrarme muestras das dai dar darme pasar pasarme enviar
    enviarme mandar mandarme recordar recordarme decir decirme recomendar recomendarme
    recomiendas sugerir sugerirme sugieres que cual cuales fue fueron lo segun sobre de del en
    el la las los mi mis detalle resumen
""".split())
_SEC = re.compile(r'\bSEC[\s:.-]*([1-9]\d{0,3})\b\s*\)?\s*$', re.I)
_SANTIAGO = ZoneInfo('America/Santiago')
_ADVICE = re.compile(
    r'\b(?:recom(?:iend|end)\w*|sug(?:ier|er)\w*|que (?:me conviene |deberia |puedo )?reponer|'
    r'que repongo|lo de siempre|compro siempre)\b'
)


def wants_advice(text: str) -> bool:
    """In 'qué me recomiendas de mis compras anteriores', the purchases are context."""
    if not isinstance(text, str) or len(text)>4096:
        return False
    normalized = ''.join(c for c in unicodedata.normalize('NFD',text.casefold())
                         if not unicodedata.combining(c))
    return bool(_ADVICE.search(' '.join(normalized.split())))


def page_for(text: str) -> int | None:
    """0 requests just the last purchase; positive numbers are history pages."""
    if not isinstance(text, str) or len(text)>4096 or wants_advice(text):
        return None
    s = ''.join(c for c in unicodedata.normalize('NFD', text.casefold()) if not unicodedata.combining(c))
    s = ' '.join(re.sub(r'[¿?¡!,.:;]', ' ', s).split()).removeprefix('prueba ')
    s = re.sub(r' (?:por favor|porfa|porfis|gracias|por favor gracias|porfa gracias)$', '', s)
    s = re.sub(r'\b(compras|pedidos) facturad[ao]s$', r'\1', s)
    # Limit introductory words so a long message cannot act as a history request.
    for _ in range(16):
        page = _PAGING.fullmatch(s)
        if page:
            return int(page[1])
        if _LAST.fullmatch(s):
            return 0
        if _RECENT.fullmatch(s):
            return 1
        word, _, s = s.partition(' ')
        if word not in _INTRO:
            break
    return None


def demo_purchases():
    """Synthetic dates, products and quantities, separate from ERP results."""
    today = datetime.now(_SANTIAGO).date()
    def purchase(days, *lines):
        return dict(date=(today-timedelta(days=days)).isoformat(),
                    items=[dict(name=name, quantity=str(quantity)) for name,quantity in lines])

    cristal = 'CRISTAL LATA 470 CC (SEC 24)'
    packs = 'CRISTAL PACK LATA 350 CC X 12 UNID (SEC 2)'
    escudo = 'ESCUDO SILVER LATA 470 CC (SEC 24)'
    return [purchase(6,(cristal,144),(packs,8)), purchase(13,(escudo,72),(cristal,96)),
            purchase(20,(packs,4),(escudo,48))]


def overview(purchases):
    """Keep automatic greetings short. Offer the explicit history for line details."""
    if not purchases:
        return 'No encontré compras facturadas para mostrar.'
    lines = ['*Compras facturadas*']
    for purchase in sorted(purchases, key=lambda p:p['date'], reverse=True)[:3]:
        stamp = date.fromisoformat(purchase['date']).strftime('%d/%m/%Y')
        count = len(purchase['items'])
        lines.append(f"• {stamp} · {count} {'línea' if count == 1 else 'líneas'}")
    lines.append('Detalle con !prueba historial.')
    return '\n'.join(lines)


def _line(item):
    quantity = Decimal(item['quantity'])
    n = format(quantity, ',f')
    if '.' in n:
        n = n.rstrip('0').rstrip('.')
    n = n.translate(str.maketrans(',.','.,'))
    if pricing.is_pack(item):
        unit = 'pack' if quantity==1 else 'packs'
    else:
        unit = 'unidad' if quantity==1 else 'unidades'
    return f'• {product_label(item)} · {n} {unit}'


def product_label(item):
    # Only remove the technical SEC suffix. No conversion from billed units to cases.
    sec = _SEC.search(item['name'])
    name = pricing.display_name(dict(name=item['name'], sec=int(sec[1]) if sec else None))
    name = ' '.join(name.translate(str.maketrans('*~_\x60@', ' - \u2019＠')).split())
    return name


# Keep explicit pages short even when each label happens to be tiny. Check
# UTF-16 size as well so long names never have to be cut in the middle.
_PAGE_LINES = 8
_PAGE_UNITS = 720
_PREVIEW_LINES = 5


def _size(text):
    return len(text.encode('utf-16-le')) // 2


def _invoice_parts(index, purchase):
    items = purchase['items']
    stamp = date.fromisoformat(purchase['date']).strftime('%d/%m/%Y')
    start = 0
    while start < len(items):
        # When the first invoice spans pages, its first page is also the
        # preview. Both routes can then continue directly at 'historial 2'.
        limit = _PREVIEW_LINES if index == 1 and not start and len(items) > _PAGE_LINES else _PAGE_LINES
        suffix = ' (continuación)' if start else ''
        heading = f'*Factura {index} · {stamp}{suffix}*'
        lines = []
        units = _size(heading)
        for item in items[start:start+limit]:
            line = _line(item)
            width = _size(line) + 1
            if lines and units + width > _PAGE_UNITS:
                break
            lines.append(line)
            units += width
        start += len(lines)
        yield heading, lines


def _pages(purchases):
    """Share a page only between short invoices that fit in full."""
    body, count = '', 0
    for index, purchase in enumerate(purchases, 1):
        parts = [(heading + '\n' + '\n'.join(lines), len(lines))
                 for heading, lines in _invoice_parts(index, purchase)]
        if len(parts) != 1:
            if body:
                yield body
                body, count = '', 0
            for block, _ in parts:
                yield block
            continue
        block, length = parts[0]
        if body and (count + length > _PAGE_LINES or _size(body) + _size(block) + 2 > _PAGE_UNITS):
            yield body
            body, count = '', 0
        body = body + '\n\n' + block if body else block
        count += length
    if body:
        yield body


def _preview(recent, demo):
    """Show the latest invoice, not all invoices with the same date."""
    invoice = recent[0]
    count = len(invoice['items'])
    _, lines = next(_invoice_parts(1, invoice))
    next_page = len(lines) < count
    if count > 6 and len(lines) > _PREVIEW_LINES:
        # A seven- or eight-line invoice fits on a full history page.
        # Link to its beginning, not to a page that skips its final lines.
        lines = lines[:_PREVIEW_LINES]
        next_page = False
    title = '*Demo · Compras ficticias*' if demo else '*Tu última factura*'
    stamp = date.fromisoformat(invoice['date']).strftime('%d/%m/%Y')
    body = f'{title} · {stamp}\nCantidades facturadas, sin descontar devoluciones.\n\n' + '\n'.join(lines)
    if len(recent) > 1 and recent[1]['date'] == invoice['date']:
        body += '\n\nHay más de una factura de ese día. Aquí va solo la última.'
    remaining = count - len(lines)
    if remaining:
        body += '\n\n' + ('Queda 1 línea.' if remaining == 1 else f'Quedan {remaining} líneas.')
        body += ' Sigue con !prueba historial 2.' if next_page else ' Para verla completa, escribe !prueba historial.'
    elif len(recent) > 1:
        body += '\n\nPara ver las demás facturas, escribe !prueba historial.'
    return body


def render(purchases, page, *, demo=False):
    """Render up to the last three invoices without a model call or raw IDs."""
    title = '*Demo · Compras ficticias*' if demo else '*Compras facturadas*'
    if not purchases:
        return title+'\nNo encontré compras facturadas para mostrar.'
    recent = sorted(purchases, key=lambda p:p['date'], reverse=True)[:3]
    if page == 0:
        return _preview(recent, demo)
    pages = list(_pages(recent))
    if page < 1 or page > len(pages):
        return title+'\nEsa página no está disponible. Escribe !prueba historial para volver al inicio.'
    if len(pages) > 1:
        title += f' · Página {page} de {len(pages)}'
    body = title+'\nCantidades facturadas, sin descontar devoluciones.\n\n'+pages[page-1]
    if page < len(pages):
        body += f'\n\nSigue con !prueba historial {page+1}.'
    return body
