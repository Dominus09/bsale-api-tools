"""Restricted, read-only Melinka snapshot. No seller identity or public fallback."""

import hmac
import json
import os
import re
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from fastapi import APIRouter, HTTPException, Request, Response
from starlette.concurrency import run_in_threadpool

from backend.db import get_connection
from backend.utils.sale_quantity import build_commercial_rules


router = APIRouter(tags=["Quillotana Chat"])
HEADERS = {"Cache-Control": "private, no-store"}
_SEC = re.compile(r"\bSEC[\s:.-]*([1-9][0-9]{0,3})\b", re.IGNORECASE)

# Use a single statement snapshot. A missing scope returns no rows, while an
# active scope with no variants returns just its timestamp and a null ID.
# Separate equality joins avoid a per-variant scan of products_master.
CATALOG_SQL = """
WITH scope AS (
    SELECT EXTRACT(EPOCH FROM now()) AS checked_at
    FROM bsale_raw.price_lists pl
    JOIN bsale_raw.offices o ON o.company_id = pl.company_id
    WHERE pl.company_id = 3 AND pl.bsale_id = 16 AND o.bsale_id = 1
      AND pl.state = 0 AND pl.missing_since IS NULL
      AND o.state = 0 AND o.missing_since IS NULL
), active AS (
    SELECT v.bsale_id AS id, p.name AS product, v.description, t.name AS category,
           NULLIF(BTRIM(v.bar_code), '') AS barcode, lv.units_per_box AS source_sec,
           count(*) OVER (PARTITION BY BTRIM(v.bar_code)) AS copies
    FROM bsale_raw.variants v
    JOIN bsale_raw.products p ON p.company_id = v.company_id AND p.bsale_id = v.product_id
    LEFT JOIN bsale_raw.product_types t ON t.company_id = p.company_id AND t.bsale_id = p.product_type_id
    LEFT JOIN bsale.variants lv ON lv.company_id = v.company_id AND lv.bsale_id = v.bsale_id
    WHERE v.company_id = 3 AND v.state = 0 AND v.missing_since IS NULL
      AND p.state = 0 AND p.missing_since IS NULL AND NULLIF(BTRIM(p.name), '') IS NOT NULL
), master AS (
    SELECT id, variant_id, NULLIF(BTRIM(barcode), '') AS barcode, updated_at,
           units_per_box, sale_type, quantity_step
    FROM bsale.products_master WHERE is_active
), candidates AS (
    SELECT a.id AS item, 0 AS priority, m.*
    FROM active a JOIN master m ON m.variant_id = a.id
    WHERE a.barcode IS NULL OR m.barcode IS NULL OR m.barcode = a.barcode
    UNION ALL
    SELECT a.id AS item, 1 AS priority, m.*
    FROM active a JOIN master m ON m.barcode = a.barcode
    WHERE a.copies = 1 AND m.variant_id IS NULL
), chosen AS (
    SELECT DISTINCT ON (item) item, units_per_box, sale_type, quantity_step
    FROM candidates ORDER BY item, priority, updated_at DESC NULLS LAST, id DESC
)
SELECT scope.checked_at, a.id, a.product, a.description, a.category, a.barcode,
       a.source_sec, m.units_per_box, m.sale_type, m.quantity_step,
       vp.variant_value_with_taxes, EXTRACT(EPOCH FROM vp.api_fetched_at) AS price_at,
       st.quantity_available, EXTRACT(EPOCH FROM st.api_fetched_at) AS stock_at
FROM scope
LEFT JOIN active a ON TRUE
LEFT JOIN chosen m ON m.item = a.id
LEFT JOIN bsale_raw.variant_prices vp
       ON vp.company_id = 3 AND vp.price_list_id = 16 AND vp.variant_id = a.id
      AND vp.missing_since IS NULL
LEFT JOIN bsale_raw.stocks st
       ON st.company_id = 3 AND st.office_id = 1 AND st.variant_id = a.id
ORDER BY a.id
"""

# Both access paths recheck the unique active Melinka RUT on each read.
_CANDIDATE_SQL = """
WITH candidate AS (
    SELECT min(r.bsale_id) AS id
    FROM bsale.rutero r
    WHERE r.company_id = 3 AND r.activo IS TRUE AND upper(trim(replace(r.rut_clean, '.', ''))) = %s
    HAVING count(*) = 1
       AND bool_and(lower(trim(COALESCE(NULLIF(BTRIM(r.city), ''), r.municipality))) = 'melinka')
)
"""

# A pilot operator may read a candidate, but never verifies the customer's phone.
_PILOT_SQL = _CANDIDATE_SQL + ", authorized AS (SELECT id FROM candidate WHERE id IS NOT NULL)\n"

# Normally require the latest seller-confirmed primary WhatsApp number. Neither
# rutero.phone nor alternate is proof of verification (see sales_contacts).
_VERIFIED_SQL = _CANDIDATE_SQL + """, authorized AS (
    SELECT c.id
    FROM candidate c
    CROSS JOIN LATERAL (
        SELECT x.after_data, x.overrides FROM sales.contact_edits x
        WHERE x.company_id = 3 AND x.client_id = c.id
        ORDER BY x.version DESC LIMIT 1
    ) e
    WHERE e.after_data->'verified' = 'true'::jsonb
      AND e.after_data->>'whatsapp' = 'phone' AND e.overrides->>'whatsapp' = 'phone'
      AND e.after_data->>'phone' = %s AND e.overrides->>'phone' = e.after_data->>'phone'
)
"""

_FREQUENT_SQL = """
SELECT ARRAY(
    WITH lines AS (
        SELECT d.emission_date AS sold, d.document_type_id AS kind, l.variant_id,
               l.quantity, d.details_complete, d.details_count,
               count(l.document_id) OVER (PARTITION BY d.bsale_id) AS line_count,
               n.price_adjustment OR n.edit_texts AS correction
        FROM bsale_raw.documents d
        LEFT JOIN bsale_raw.document_details l
               ON l.company_id = d.company_id AND l.document_id = d.bsale_id
              AND l.document_version_hash = d.version_hash
        LEFT JOIN bsale_raw.sales_nc_flags n
               ON d.document_type_id = 9 AND n.company_id = 3 AND n.office_id = 1
              AND n.document_id = d.bsale_id AND n.version_hash = d.version_hash
        WHERE d.company_id = 3 AND d.office_id = 1 AND d.client_id = v.id
          AND d.state = 0 AND d.missing_since IS NULL AND d.document_type_id IN (1, 6, 9)
          AND d.emission_date >= (now() AT TIME ZONE 'America/Santiago')::date - 180
          AND d.emission_date < (now() AT TIME ZONE 'America/Santiago')::date
    )
    SELECT variant_id FROM lines
    WHERE NOT (kind = 9 AND correction IS TRUE)
      AND details_complete IS TRUE AND details_count = line_count AND variant_id > 0
      AND NOT EXISTS (
          SELECT 1 FROM lines WHERE kind = 9 AND correction IS NOT TRUE
          AND (correction IS NULL OR details_complete IS NOT TRUE
               OR details_count IS DISTINCT FROM line_count OR variant_id IS NULL OR quantity IS NULL)
      )
    GROUP BY variant_id
    HAVING sum(CASE WHEN kind = 9 THEN -abs(quantity) ELSE quantity END) > 0
       AND count(DISTINCT sold) FILTER (WHERE kind <> 9 AND quantity > 0) >= 2
    ORDER BY count(DISTINCT sold) FILTER (WHERE kind <> 9 AND quantity > 0) DESC,
             max(sold) FILTER (WHERE kind <> 9 AND quantity > 0) DESC, variant_id
    LIMIT 3
) AS variants FROM authorized v
"""

# Only the last three active invoices, even when two share a date. Select
# the invoices before checking completeness so a failed sync cannot silently
# substitute an older purchase. Quantities are as billed, before credit notes.
_INVOICES_SQL = """
SELECT d.bsale_id, d.emission_date, d.details_complete, d.details_count,
       l.bsale_id, p.name, v.description, l.quantity
FROM authorized customer
LEFT JOIN LATERAL (
    SELECT x.bsale_id, x.emission_date, x.generation_date, x.version_hash,
           x.details_complete, x.details_count
    FROM bsale_raw.documents x
    WHERE x.company_id = 3 AND x.office_id = 1 AND x.client_id = customer.id
      AND x.document_type_id = 6 AND x.state = 0 AND x.missing_since IS NULL
      AND x.emission_date <= (now() AT TIME ZONE 'America/Santiago')::date
    ORDER BY x.emission_date DESC, x.generation_date DESC NULLS LAST, x.bsale_id DESC
    LIMIT 3
) d ON TRUE
LEFT JOIN bsale_raw.document_details l
       ON l.company_id = 3 AND l.document_id = d.bsale_id
      AND l.document_version_hash = d.version_hash
LEFT JOIN bsale_raw.variants v
       ON v.company_id = 3 AND v.bsale_id = l.variant_id
LEFT JOIN bsale_raw.products p
       ON p.company_id = 3 AND p.bsale_id = v.product_id
ORDER BY d.emission_date DESC, d.generation_date DESC NULLS LAST,
         d.bsale_id DESC, l.line_number, l.bsale_id
LIMIT 1501
"""

CUSTOMER_SQL = _VERIFIED_SQL + _FREQUENT_SQL
HISTORY_SQL = _VERIFIED_SQL + _INVOICES_SQL
PILOT_CUSTOMER_SQL = _PILOT_SQL + _FREQUENT_SQL
PILOT_HISTORY_SQL = _PILOT_SQL + _INVOICES_SQL


def _fresh(value, stamp, checked, max_age):
    if value is None or stamp is None or not 0 <= checked - stamp <= max_age:
        return None
    amount = Decimal(str(value))
    return amount if amount.is_finite() else None


def _item(row):
    (checked, vid, product, description, category, barcode, source_sec, master_sec,
     sale, step, gross, price_at, available, stock_at) = row
    name = " ".join(f"{product} {description or ''}".split())
    # A pack count is not the number of sellable units in a shipping case.
    # Conflicting SEC evidence must never produce a case quotation.
    sizes = {int(n) for n in _SEC.findall(name)}
    sizes.update(n for n in (source_sec, master_sec) if n is not None and n > 0)
    sec = next(iter(sizes)) if len(sizes) == 1 else None
    rules = build_commercial_rules(variant_id=vid, product_name=name, units_per_box=sec,
                                   pm_sale_type=sale, pm_quantity_step=step)
    price = _fresh(gross, price_at, checked, 86400)
    stock = _fresh(available, stock_at, checked, 7200)
    return {
        "id": vid, "name": name, "type": (category or "").strip(), "barcode": barcode or "",
        "price": format(price, "f") if price is not None and price > 0 else None,
        "stock": max(0, int(stock)) if stock is not None else None,
        "sec": sec, "step": rules.quantity_step,
        "price_at": int(price_at) if price_at is not None else None,
        "stock_at": int(stock_at) if stock_at is not None else None,
    }


def _read(sql, params=None):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            cur.execute("SET LOCAL statement_timeout = '8s'")
            if params is None:
                cur.execute(sql)
            else:
                cur.execute(sql, params)
            return cur.fetchall()
    finally:
        try:
            conn.rollback()
        finally:
            conn.close()


def _snapshot():
    rows = _read(CATALOG_SQL)
    if not rows:
        raise ValueError("Catálogo inactivo")
    return {
        "company_id": 3, "price_list_id": 16, "office_id": 1,
        "checked_at": int(rows[0][0]),
        "items": [_item(row) for row in rows if row[1] is not None],
    }


def _authorize(request: Request, response: Response):
    token = os.getenv("CHAT_ERP_TOKEN", "")
    keys = request.headers.getlist("X-Quillotana-Chat-Key")
    if (not re.fullmatch(r"[!-~]{32,}", token) or len(keys) != 1 or
            not keys[0].isascii() or not hmac.compare_digest(token, keys[0])):
        raise HTTPException(403, "Acceso denegado.", headers=HEADERS)
    if request.scope.get("query_string"):
        raise HTTPException(400, "Esta consulta no admite parámetros.", headers=HEADERS)
    response.headers.update(HEADERS)


@router.get("/chat/melinka/catalog", include_in_schema=False)
def catalog(request: Request, response: Response):
    _authorize(request, response)
    try:
        return _snapshot()
    except Exception:
        raise HTTPException(503, "Catálogo de Melinka no disponible.", headers=HEADERS) from None


def _valid_rut(rut):
    if not isinstance(rut, str) or not re.fullmatch(r"[1-9][0-9]{0,7}-[0-9K]", rut):
        return False
    total = sum(int(d) * (2 + i % 6) for i, d in enumerate(reversed(rut[:-2])))
    return rut[-1] == "0123456789K"[-total % 11]


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Campo duplicado")
    return fields


def _pilot_allowed(request: Request, phone: str):
    """Explicit temporary opt-in from both services, evaluated after machine auth."""
    if request.headers.getlist("X-Quillotana-Pilot") != ["rut"]:
        return False
    if os.getenv("CHAT_PILOT_RUT_PHONE") != phone:
        return False
    until = os.getenv("CHAT_PILOT_RUT_UNTIL", "")
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", until):
        return False
    try:
        return datetime.now(ZoneInfo("America/Santiago")).date() <= date.fromisoformat(until)
    except (ValueError, ZoneInfoNotFoundError):
        return False


async def _identity(request: Request, response: Response):
    _authorize(request, response)
    # Authenticate before parsing. Avoid echoing sensitive input in a FastAPI 422.
    if request.headers.get("content-type", "").partition(";")[0].strip().lower() != "application/json":
        return None
    raw = bytearray()
    async for chunk in request.stream():
        if len(raw) + len(chunk) > 512:
            return None
        raw.extend(chunk)
    try:
        data = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_fields)
    except (ValueError, RecursionError):
        return None
    if not isinstance(data, dict) or data.keys() != {"rut", "phone"}:
        return None
    rut, phone = data["rut"], data["phone"]
    if not _valid_rut(rut) or not isinstance(phone, str) or not re.fullmatch(r"569[0-9]{8}", phone):
        return None
    if _pilot_allowed(request, phone):
        return (rut,), {"verified": False, "pilot": True}
    return (rut, phone[2:]), {"verified": True}


@router.post("/chat/melinka/customer", include_in_schema=False)
async def customer(request: Request, response: Response):
    unknown = {"verified": False, "variants": []}
    access = await _identity(request, response)
    if access is None:
        return unknown
    params, flags = access
    try:
        sql = PILOT_CUSTOMER_SQL if flags.get("pilot") else CUSTOMER_SQL
        rows = await run_in_threadpool(_read, sql, params)
        if len(rows) != 1:
            return unknown
        variants, = rows[0]
        if (not isinstance(variants, list) or len(variants) > 3 or
                any(type(v) is not int or v <= 0 for v in variants)):
            return unknown
        return {**flags, "variants": variants}
    except Exception:
        response.status_code = 503
        return unknown


def _purchases(rows):
    if len(rows) == 1 and all(field is None for field in rows[0]):
        return []
    purchases, expected, seen = {}, {}, set()
    for invoice, day, complete, count, detail, product, variant, qty in rows:
        if (type(invoice) is not int or invoice <= 0 or type(day) is not date
                or complete is not True or type(count) is not int or not 1 <= count <= 500
                or type(detail) is not int or detail <= 0 or detail in seen
                or not isinstance(product, str) or not product.strip()
                or (variant is not None and not isinstance(variant, str))):
            raise ValueError
        seen.add(detail)
        name = " ".join(f"{product} {variant or ''}".split())
        if len(name) > 256 or not name.isprintable():
            raise ValueError
        amount = Decimal(qty)
        if not amount.is_finite() or not 0 < amount < 10**12:
            raise ValueError
        quantity = format(amount, "f")
        if "." in quantity:
            quantity = quantity.rstrip("0").rstrip(".")
        if len(quantity.partition(".")[2]) > 6:
            raise ValueError
        entry = purchases.setdefault(invoice, {"date": day.isoformat(), "items": []})
        if (len(purchases) > 3 or expected.setdefault(invoice, count) != count
                or entry["date"] != day.isoformat()):
            raise ValueError
        entry["items"].append({"name": name, "quantity": quantity})
    if any(len(p["items"]) != expected[k] for k, p in purchases.items()):
        raise ValueError
    return list(purchases.values())


@router.post("/chat/melinka/history", include_in_schema=False)
async def history(request: Request, response: Response):
    unknown = {"verified": False, "purchases": []}
    access = await _identity(request, response)
    if access is None:
        return unknown
    params, flags = access
    try:
        sql = PILOT_HISTORY_SQL if flags.get("pilot") else HISTORY_SQL
        rows = await run_in_threadpool(_read, sql, params)
        if not rows:
            return unknown
        return {**flags, "purchases": _purchases(rows)}
    except Exception:
        response.status_code = 503
        return unknown
