"""Compute a Melinka quote from one ERP snapshot. No hidden discounts or inventory writes."""
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP, localcontext
import re
from typing import Literal
from zoneinfo import ZoneInfo


_SANTIAGO = ZoneInfo("America/Santiago")
_PACK_NAME = re.compile(r"\b(?:packs?|sixpack|multipack)\b", re.I)
_PACK_COUNT = re.compile(r"(?:\bx|×)\s*([1-9]\d{0,3})(?:\s*(?:unid(?:ad(?:es)?)?|uds?))?\b", re.I)
_INNER_SIZE = re.compile(
    r"\bpacks?\s+(?:de\s+)?([1-9]\d{0,3})\s*(?:unid(?:ad(?:es)?)?|uds?|latas?|botellas?)\b",
    re.I,
)


def is_pack(item):
    """Only an explicit commercial pack, never a can with SEC 12."""
    return bool(_PACK_NAME.search(item.get("name", "")))


def pack_size(item):
    """Number inside the retail pack, used for matching and display. Never a case factor."""
    if not is_pack(item):
        return None
    sizes = {int(m[1]) for pattern in (_PACK_COUNT, _INNER_SIZE) for m in pattern.finditer(item["name"])}
    if re.search(r"\bsixpack\b", item["name"], re.I):
        sizes.add(6)
    return next(iter(sizes)) if len(sizes) == 1 else None


def _time(stamp: int) -> str:
    if type(stamp) is not int or stamp <= 0:
        raise ValueError("Fecha de consulta inválida.")
    try:
        return datetime.fromtimestamp(stamp, _SANTIAGO).strftime("%d/%m a las %H:%M")
    except (ValueError, OSError, OverflowError):
        raise ValueError("Fecha de consulta inválida.") from None


def _clp(amount: int) -> str:
    return "$" + f"{amount:,}".replace(",", ".")


def _price(raw):
    if raw is None:
        return None
    if (not isinstance(raw, str) or len(raw) > 64
            or not re.fullmatch(r"(?:0|[1-9][0-9]*)(?:\.[0-9]+)?", raw) or Decimal(raw) <= 0):
        raise ValueError("Precio inválido.")
    return Decimal(raw)


def _display(value: Decimal) -> str:
    rounded = int(value.to_integral_value(rounding=ROUND_HALF_UP))
    if not rounded:
        return "$" + format(value, "f").replace(".", ",")
    return _clp(rounded) + (" aprox." if rounded != value else "")


def case_contents(item):
    """The ERP case factor counts sale units, not the minimum order or loose cans."""
    sec = item.get("sec")
    if sec is None:
        return ""
    if type(sec) is not int or sec < 1:
        raise ValueError("Formato de venta inválido.")
    content = _unit_count(sec, is_pack(item))
    inside = pack_size(item)
    if inside:
        content += " de " + _unit_count(inside)
    return content


def case_suffix(item):
    content = case_contents(item)
    return " · caja de " + content if content else ""


def _label(price: Decimal, item: dict, *, ordered_boxes=False) -> str:
    sec = item.get("sec")
    label = f"{_display(price)} por {'pack' if is_pack(item) else 'unidad'}"
    content = case_contents(item)
    if content:
        # A box order already gives the case size in its quantity line.
        if ordered_boxes and (inside := pack_size(item)):
            label += " de " + _unit_count(inside)
        with localcontext() as ctx:
            ctx.prec = max(28, len(price.as_tuple().digits) + len(str(sec)))
            label += f" · {_display(price * sec)} por caja"
        if not ordered_boxes:
            label += " de " + content
    return label


def price_label(item):
    """A price reference from the age-filtered catalog, independent of order size."""
    price = _price(item.get("price"))
    return _label(price, item) if price is not None else ""


def _unit_count(n: int, pack=False) -> str:
    if pack:
        return "1 pack" if n == 1 else f"{n} packs"
    return f"{n} unidad" if n == 1 else f"{n} unidades"


def display_name(item):
    """Use the actual variant. Strip a matching internal case code, never a pack size."""
    name = item['name'].strip()
    sec = item.get('sec')
    if sec:
        name = re.sub(rf"(?i)\s*(?:\(\s*)?\bSEC[\s:.-]*{sec}\b\s*\)?\s*$", "", name).strip() or name
    if name.isupper():
        name = re.sub(r"\b(Cc|Ml|Kg|Gr)\b", lambda m: m[0].lower(), name.title())
        name = re.sub(r"\b(Lata|Botella|Pack)\b", lambda m: m[0].lower(), name)
        name = name[:1].upper() + name[1:]
    if is_pack(item):
        name = _PACK_COUNT.sub(r"x\1", name)
    # ERP descriptions may have a decorative star, or a genuine size multiplier.
    # Keep stored identifiers and variant matching unchanged.
    name = re.sub(r'(?<=\d)\s*\*\s*(?=\d)', '×', name)
    name = re.sub(r'\b(pack)\s*\*\s*(?=\d)', r'\1 x', name, flags=re.I)
    return ' '.join(name.replace('*',' ').split()) or name


def _calculate(item: dict, quantity: int, unit: Literal["box", "unit", "pack"], checked_at: int) -> dict:
    """Return a quote or a clarification. Unknown case size maps to zero known units."""
    if type(quantity) is not int or not 1 <= quantity <= 9999 or unit not in ("box", "unit", "pack"):
        raise ValueError("Indica entre 1 y 9999 cajas, packs o unidades.")
    _time(checked_at)
    if not isinstance(item, dict) or not isinstance(item.get("name"), str) or not item["name"].strip():
        raise ValueError("Falta el nombre del producto.")
    pack = is_pack(item)
    if unit == "pack" and not pack:
        raise ValueError("La presentación elegida no corresponde a un pack.")
    step, sec = item.get("step"), item.get("sec")
    stock, raw = item.get("stock"), item.get("price")
    if type(step) is not int or step < 1 or (sec is not None and (type(sec) is not int or sec < 1)):
        raise ValueError("Formato de venta inválido.")
    if stock is not None and (type(stock) is not int or stock < 0):
        raise ValueError("Stock inválido.")
    price = _price(raw)
    price_at = item.get("price_at")
    if type(price_at) is not int or not 0 <= checked_at - price_at <= 24 * 3600:
        price = None

    # A missing SEC cannot become a one-unit case. Never infer SEC from pack labels.
    size = (sec or 0) if unit == "box" else 1
    units = quantity * size
    count = _unit_count(quantity, pack)
    if unit == "box":
        count = f"{quantity} caja" + ("s" if quantity > 1 else "")
        if size:
            count += f" de {_unit_count(size, pack)}"
            if quantity > 1:
                count += f" ({_unit_count(units, pack)})"
    elif pack and sec and quantity % sec == 0:
        boxes = quantity // sec
        count += f" ({boxes} {'caja' if boxes == 1 else 'cajas'})"
    name = display_name(item)

    def result(text: str, total: int | None = None, label: str = "", prompt: str = "") -> dict:
        body = "\n".join(filter(None, [f"*{name}*", label, count, text + prompt]))
        return dict(body=body, available=total is not None,
                    total=total, units=units, checked_at=checked_at, name=name,
                    detail=text, count=count, label=label)

    if not size:
        return result("El equipo debe confirmar cuántas unidades trae cada caja.")
    if units % step:
        multiple = "packs" if unit == "pack" else "unidades"
        return result(f"Este producto se vende en múltiplos de {step} {multiple}.",
                      prompt=" ¿Qué cantidad te sirve?")

    # Only disclose coverage of this request and the time of the inventory reading.
    at = item.get("stock_at")
    if at is not None:
        stamp = _time(at)
    if stock is None or at is None or not 0 <= checked_at - at <= 7200:
        missing = "el precio y la disponibilidad" if price is None else "la disponibilidad"
        return result(f"El equipo debe confirmar {missing} en Bodega Central.")
    location = f"en Bodega Central ({stamp})."
    if stock < units:
        return result(f"No hay stock suficiente para esa cantidad {location}")
    status = f"Hay stock {location}"
    if price is None:
        return result(f"{status}\nEl equipo debe confirmar el precio.")

    # The list price already includes taxes. Round each displayed value independently,
    # never deriving the total from a rounded unit price or an assumed discount.
    with localcontext() as ctx:
        ctx.prec = max(28, len(raw) + len(str(units)))
        total = int((price * units).to_integral_value(rounding=ROUND_HALF_UP))
    if not total:
        return result(f"{status}\nEl equipo debe confirmar el precio.")
    return result(f"*Total con impuestos {_clp(total)}*\n{status}\nEsta cotización no reserva stock.",
                  total, _label(price, item, ordered_boxes=unit=="box"))


def quote(item, quantity, unit, checked_at):
    line = _calculate(item, quantity, unit, checked_at)
    return {key: line[key] for key in ("body", "available", "total", "units", "checked_at")}


def _lines(selections, checked_at):
    """Each entry is a validated (ERP item, quantity, sale unit) tuple."""
    if not 1 <= len(selections) <= 8 or len({r[0]["id"] for r in selections}) != len(selections):
        raise ValueError("Usa de uno a ocho productos distintos.")
    details = []
    lines = []
    for row, qty, unit in selections:
        line = _calculate(row, qty, unit, checked_at)
        details.append(line)
        lines.append(dict(variant=row["id"], quantity=qty, unit=unit, name=line["name"],
                          stock=row["stock"], units=line["units"], available=line["available"],
                          total=line["total"]))
    return details, lines, all(line["available"] for line in lines)


def preview(selections, checked_at):
    """Customer-facing unit prices only. Use a fresh basket for the confirmed total."""
    details, lines, complete = _lines(selections, checked_at)
    blocks = []
    for n, line in enumerate(details, 1):
        title = f"{n}. {line['name']}" if len(lines) > 1 else f"*{line['name']}*"
        info = (f"{line['label']}\n{line['count']}" if line['available']
                else f"{line['count']} · {line['detail']}")
        blocks.append(f"{title}\n{info}")
    if complete:
        oldest = _time(min(item['stock_at'] for item, _, _ in selections))
        blocks.append(f"Precios con impuestos. Hay stock en Bodega Central ({oldest}).")
    elif any(line['available'] for line in lines):
        blocks.append("Precios con impuestos.")
    return dict(lines=lines, available=complete, body="\n\n".join(blocks))


def basket(selections, checked_at):
    details, lines, complete = _lines(selections, checked_at)
    # Sum displayed CLP line totals, never multiply a rounded unit price.
    total = sum(line["total"] for line in lines) if complete else None
    blocks = ["*Cotización · Melinka*" if complete else "*Melinka · Productos por revisar*"]
    for n, line in enumerate(details, 1):
        title = f"{n}. {line['name']}"
        if complete:
            amounts = f"{line['label']}\n{line['count']} · Subtotal {_clp(line['total'])}"
        else:
            note = "Disponible." if line['available'] else line['detail']
            amounts = f"{line['count']} · {note}"
        blocks.append(f"{title}\n{amounts}")
    if complete:
        oldest = _time(min(item['stock_at'] for item, _, _ in selections))
        blocks.append(f"*Total con impuestos {_clp(total)}*\n"
                      f"Hay stock en Bodega Central ({oldest}). Esta cotización no reserva stock.")
    else:
        blocks.append("La cotización queda pendiente hasta revisar los productos indicados.")
    body = "\n\n".join(blocks) if len(lines)>1 else details[0]['body']
    return dict(lines=lines, available=complete, total=total, checked_at=checked_at, body=body)
