"""One line of a Melinka quotation, using only the validated ERP snapshot."""
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP, localcontext
import re
from typing import Literal
from zoneinfo import ZoneInfo


_SANTIAGO = ZoneInfo("America/Santiago")


def _time(stamp: int) -> str:
    if type(stamp) is not int or stamp <= 0:
        raise ValueError("Fecha de consulta inválida.")
    try:
        return datetime.fromtimestamp(stamp, _SANTIAGO).strftime("%d/%m a las %H:%M")
    except (ValueError, OSError, OverflowError):
        raise ValueError("Fecha de consulta inválida.") from None


def _clp(amount: int) -> str:
    return "$" + f"{amount:,}".replace(",", ".")


def _unit_count(n: int) -> str:
    return f"{n} unidad" if n == 1 else f"{n} unidades"


def quote(item: dict, quantity: int, unit: Literal["box", "unit"], checked_at: int) -> dict:
    """Return a quote or a clarification. Unknown case size maps to zero known units."""
    if type(quantity) is not int or not 1 <= quantity <= 9999 or unit not in ("box", "unit"):
        raise ValueError("Indica entre 1 y 9999 cajas o unidades.")
    _time(checked_at)
    if not isinstance(item, dict) or not isinstance(item.get("name"), str) or not item["name"].strip():
        raise ValueError("Falta el nombre del producto.")
    step, sec = item.get("step"), item.get("sec")
    stock, raw = item.get("stock"), item.get("price")
    if type(step) is not int or step < 1 or (sec is not None and (type(sec) is not int or sec < 1)):
        raise ValueError("Formato de venta inválido.")
    if stock is not None and (type(stock) is not int or stock < 0):
        raise ValueError("Stock inválido.")
    if raw is not None and (not isinstance(raw, str) or len(raw) > 64
                            or not re.fullmatch(r"(?:0|[1-9][0-9]*)(?:\.[0-9]+)?", raw) or Decimal(raw) <= 0):
        raise ValueError("Precio inválido.")

    # A missing SEC cannot become a one-unit case. Never infer SEC from pack labels.
    size = (sec or 0) if unit == "box" else 1
    units = quantity * size
    count = _unit_count(quantity)
    if unit == "box":
        count = f"{quantity} caja" + ("s" if quantity > 1 else "")
        if size:
            count += f" de {_unit_count(size)}"
            if quantity > 1:
                count += f" ({_unit_count(units)})"
    header = f"*{item['name'].strip()}*\n{count}"

    def result(text: str, total: int | None = None) -> dict:
        return dict(body=header + "\n" + text, available=total is not None,
                    total=total, units=units, checked_at=checked_at)

    if not size:
        return result("El equipo debe confirmar cuántas unidades trae cada caja.")
    if units % step:
        return result(f"Este producto se vende en múltiplos de {step} unidades. ¿Qué cantidad te sirve?")

    # Only disclose coverage of this request and the time of the inventory reading.
    at = item.get("stock_at")
    if at is not None:
        stamp = _time(at)
    if stock is None or at is None or not 0 <= checked_at - at <= 7200:
        missing = "el precio y la disponibilidad" if raw is None else "la disponibilidad"
        return result(f"El equipo debe confirmar {missing} en Bodega Central.")
    location = f"en Bodega Central ({stamp}, hora de Santiago)."
    if stock < units:
        return result(f"No hay stock suficiente para esa cantidad {location}")
    status = f"Hay stock {location}"
    if raw is None:
        return result(f"{status}\nEl equipo debe confirmar el precio.")

    # The list price already includes taxes. Round each displayed value independently,
    # never deriving the total from a rounded unit price or an assumed discount.
    with localcontext() as ctx:
        ctx.prec = max(28, len(raw) + len(str(units)))
        price = Decimal(raw)
        each = price * size
        rounded = int(each.to_integral_value(rounding=ROUND_HALF_UP))
        total = int((price * units).to_integral_value(rounding=ROUND_HALF_UP))
    if not total:
        return result(f"{status}\nEl equipo debe confirmar el precio.")
    label = "caja" if unit == "box" else "unidad"
    display = _clp(rounded) + (" aprox." if rounded != each else "")
    if not rounded:
        display = "$" + format(each, "f").replace(".", ",")
    return result(f"{display} por {label}\n*Total con impuestos {_clp(total)}*\n"
                  f"{status}\nEsta cotización no reserva stock.", total)
