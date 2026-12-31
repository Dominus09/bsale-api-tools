"""Restricted, read-only Melinka snapshot. No seller identity or public fallback."""

import hmac
import json
import math
import os
import re
from datetime import date, datetime
from decimal import Decimal
from statistics import median, median_low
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


# Team-only overview for the Melinka inbox. Do not reuse it as a customer-facing
# source of history or send its contents to the assistant. No contact columns.
# One row per net variant and purchase date. Two invoices issued on the same
# day count once. Each return adjusts the original sale, not the credit date.
OPPORTUNITIES_SQL = """
WITH clock AS (
    SELECT (now() AT TIME ZONE 'America/Santiago')::date AS today
), route AS (
    SELECT r.bsale_id AS id, min(NULLIF(trim(r.nombre_fantasia), '')) AS shop
    FROM bsale.rutero r
    WHERE r.company_id = 3 AND r.activo IS TRUE AND r.bsale_id > 0
      AND lower(trim(COALESCE(NULLIF(trim(r.city), ''), r.municipality))) = 'melinka'
    GROUP BY r.bsale_id
), coverage AS (
    SELECT count(DISTINCT (w.emission_date, w.document_type_id)) = 180 * 3 AS ready
    FROM bsale_raw.sales_sync_windows w CROSS JOIN clock
    WHERE w.company_id = 3 AND w.office_id = 1 AND w.document_type_id IN (1, 6, 9)
      AND w.emission_date >= clock.today - 180 AND w.emission_date < clock.today
      AND w.status = 'complete'
), lines AS (
    SELECT d.client_id, d.document_type_id AS kind, d.emission_date AS sold,
           d.details_complete, d.details_count, l.bsale_id AS detail_id,
           count(l.document_id) OVER (PARTITION BY d.bsale_id) AS found,
           l.variant_id, l.quantity, l.related_detail_id,
           n.price_adjustment OR n.edit_texts AS correction
    FROM route r
    JOIN bsale_raw.documents d ON d.client_id = r.id
    CROSS JOIN clock
    LEFT JOIN bsale_raw.document_details l
           ON l.company_id = d.company_id AND l.document_id = d.bsale_id
          AND l.document_version_hash = d.version_hash
    LEFT JOIN bsale_raw.sales_nc_flags n
           ON d.document_type_id = 9 AND n.company_id = 3 AND n.office_id = 1
          AND n.document_id = d.bsale_id AND n.version_hash = d.version_hash
    WHERE d.company_id = 3 AND d.office_id = 1 AND d.document_type_id IN (1, 6, 9)
      AND d.state = 0 AND d.missing_since IS NULL
      AND d.emission_date >= clock.today - 180 AND d.emission_date < clock.today
), credits AS (
    SELECT client_id, related_detail_id, variant_id,
           min(sold) AS first_credit, sum(abs(quantity)) AS returned
    FROM lines WHERE kind = 9 AND correction IS FALSE
    GROUP BY client_id, related_detail_id, variant_id
), needs_review AS (
    SELECT client_id FROM lines
    WHERE NOT (kind = 9 AND correction IS TRUE)
      AND ((kind = 9 AND correction IS NULL) OR details_complete IS NOT TRUE
           OR details_count IS DISTINCT FROM found OR detail_id IS NULL
           OR coalesce(variant_id, 0) <= 0 OR quantity IS NULL OR (kind <> 9 AND quantity < 0))
    UNION
    SELECT c.client_id FROM credits c LEFT JOIN lines l
           ON l.kind IN (1, 6) AND l.client_id = c.client_id
          AND l.detail_id = c.related_detail_id AND l.variant_id = c.variant_id
    WHERE l.detail_id IS NULL OR l.sold > c.first_credit OR l.quantity < c.returned
), daily AS (
    SELECT l.client_id, l.sold, l.variant_id,
           sum(l.quantity - coalesce(c.returned, 0)) AS units
    FROM lines l LEFT JOIN credits c
           ON c.client_id = l.client_id AND c.related_detail_id = l.detail_id
          AND c.variant_id = l.variant_id
    WHERE l.kind IN (1, 6)
    GROUP BY l.client_id, l.sold, l.variant_id
    HAVING sum(l.quantity - coalesce(c.returned, 0)) > 0
)
SELECT clock.today, coverage.ready, r.id, r.shop, x.client_id IS NOT NULL,
       d.sold, d.variant_id, d.units
FROM clock CROSS JOIN coverage LEFT JOIN route r ON TRUE
LEFT JOIN needs_review x ON x.client_id = r.id
LEFT JOIN daily d ON d.client_id = r.id AND x.client_id IS NULL
ORDER BY r.id, d.sold, d.variant_id
LIMIT 50001
"""


def _cadence(days):
    if len(days) < 3:
        return None
    return math.ceil(median((b - a).days for a, b in zip(days, days[1:])))


def _shop_name(name, client):
    name = " ".join((name or "").split())
    # Free-text shop names can have phone numbers, a RUT or an email appended.
    if (not name or not name.isprintable() or "@" in name
            or sum(c.isdigit() for c in name) >= 7):
        return f"Cliente {client}"
    return name[:80]


def _opportunity(today, client, name, uncertain, variants):
    days = [] if uncertain else sorted({d for series in variants.values() for d in series})
    cadence = _cadence(days)
    elapsed = (today - days[-1]).days if days else None
    priority = "review"
    if uncertain:
        reason = "Revisar documentos o devoluciones antes de sugerir una reposición."
    elif not days:
        reason = "Sin compras netas en los últimos 180 días."
    elif not cadence:
        reason = "Aún faltan compras en fechas distintas para estimar la frecuencia."
    elif elapsed > cadence:
        priority = "high"
        reason = f"Pasó su intervalo habitual de {cadence} días. Revisar reposición."
    elif elapsed + 2 >= cadence:
        priority = "medium"
        reason = "Se acerca su fecha habitual de compra."
    else:
        priority = "low"
        reason = "Compra reciente. Conviene esperar."
    ranked = []
    if not uncertain:
        for variant, series in variants.items():
            if len(series) < 2:
                continue
            dates = sorted(series)
            age = (today - dates[-1]).days
            interval = _cadence(dates)
            # The lower median is an observed sale, never a rounded pack count.
            # Counts are hints only. The inbox must validate today's sale step.
            qty = median_low(list(series.values()))
            typical = int(qty) if qty == int(qty) and qty <= 9999 else None
            product = dict(variant_id=variant, purchase_days=len(dates), days_since=age,
                           cadence_days=interval, typical_quantity=typical)
            # Prefer products near their own cycle, then frequency and recency.
            due = interval is not None and age + 2 >= interval
            ranked.append(((not due, -len(dates), age, variant), product))
    return dict(id=client, name=_shop_name(name, client),
                last_date=days[-1].isoformat() if days else None, days_since=elapsed,
                purchase_days=len(days), cadence_days=cadence, priority=priority,
                reason=reason, products=[p for _, p in sorted(ranked)[:3]])


def _opportunities(rows):
    if not rows or len(rows) > 50000:
        raise ValueError
    today = rows[0][0]
    clients = {}
    for day, ready, client, shop, uncertain, sold, variant, units in rows:
        if type(day) is not date or day != today or ready is not True:
            raise ValueError
        if client is None and len(rows) == 1 and shop is sold is variant is units is None:
            continue
        if type(client) is not int or client < 1 or type(uncertain) is not bool:
            raise ValueError
        name, review, variants = clients.setdefault(client, (shop, uncertain, {}))
        if review != uncertain or name != shop:
            raise ValueError
        if sold is variant is units is None:
            continue
        if (type(sold) is not date or not 1 <= (today - sold).days <= 180
                or type(variant) is not int or variant < 1 or uncertain):
            raise ValueError
        amount = Decimal(str(units))
        series = variants.setdefault(variant, {})
        if sold in series or not amount.is_finite() or not 0 < amount < 10**12:
            raise ValueError
        series[sold] = amount
    results = [_opportunity(today, client, *data) for client, data in clients.items()]
    priority = {"high": 0, "medium": 1, "low": 2, "review": 3}
    results.sort(key=lambda c: (priority[c["priority"]], -(c["days_since"] or 0), c["id"]))
    return dict(company_id=3, office_id=1, days=180, as_of=today.isoformat(), clients=results)


@router.get("/chat/melinka/opportunities", include_in_schema=False)
def opportunities(request: Request, response: Response):
    _authorize(request, response)
    try:
        return _opportunities(_read(OPPORTUNITIES_SQL))
    except Exception:
        raise HTTPException(503, "Oportunidades de Melinka no disponibles.", headers=HEADERS) from None


# An administrator must explicitly approve a specific published matrix for
# Melinka. A seller route or a general publication alone never grants access.
# Resolve the whole cart in one snapshot. If a row is excluded, the caller
# discards the entire simulation. No approval, order, reservation or write.
VOLUME_SQL = """
WITH scope AS (
    SELECT (now() AT TIME ZONE 'America/Santiago')::date AS today,
           %s::bigint AS approved, %s::bigint[] AS variants
), active AS (
    SELECT s.id, s.seller_codes, s.policy
    FROM sales.strategies s CROSS JOIN scope x
    WHERE s.status = 'published' AND x.today BETWEEN s.starts_on AND s.ends_on
      AND s.policy IS NOT NULL
), matrix AS (
    SELECT s.policy, x.variants FROM active s CROSS JOIN scope x
    WHERE s.id = x.approved AND cardinality(s.seller_codes) = 0
      AND NOT EXISTS (
          SELECT 1 FROM active other
          WHERE other.id <> s.id AND (
              CASE WHEN jsonb_typeof(other.policy->'action'->'variant') = 'number'
                     AND (other.policy->'action'->>'variant') ~ '^[1-9][0-9]{0,15}$'
                     AND other.policy - 'action' = '{}'::jsonb
                   THEN (other.policy->'action'->>'variant')::bigint = ANY(x.variants)
                   ELSE TRUE END
          )
      )
)
SELECT m.policy, v.id, v.sec, r.confirmed_sec, p.name, rv.description, st.quantity_available
FROM matrix m
JOIN sales.route_variants v ON v.id = ANY(m.variants)
JOIN sales.route_rules r ON r.variant_id = v.id
JOIN bsale_raw.variants rv ON rv.company_id = 3 AND rv.bsale_id = v.id
JOIN bsale_raw.products p ON p.company_id = 3 AND p.bsale_id = rv.product_id
JOIN bsale_raw.offices o ON o.company_id = 3 AND o.bsale_id = 1
JOIN bsale_raw.price_lists pl ON pl.company_id = 3 AND pl.bsale_id = 16
JOIN bsale_raw.variant_prices vp ON vp.company_id = 3 AND vp.variant_id = v.id
                               AND vp.price_list_id = 16
JOIN bsale_raw.stocks st ON st.company_id = 3 AND st.office_id = 1 AND st.variant_id = v.id
WHERE v.conflict IS FALSE AND v.sec = r.confirmed_sec AND r.mode = 'boxes'
  AND v.barcode = NULLIF(trim(rv.bar_code), '') AND v.product_id = rv.product_id
  AND v.name = p.name AND v.description IS NOT DISTINCT FROM rv.description
  AND r.restriction IS NULL AND r.special_min IS NULL AND r.special_box IS NULL
  AND r.special_rate IS NULL AND r.joker_from IS NULL AND r.joker_to IS NULL
  AND rv.state = 0 AND rv.missing_since IS NULL AND p.state = 0 AND p.missing_since IS NULL
  AND o.state = 0 AND o.missing_since IS NULL AND pl.state = 0 AND pl.missing_since IS NULL
  AND vp.missing_since IS NULL AND vp.variant_value_with_taxes > 0
  AND vp.variant_value_with_taxes::text NOT IN ('NaN', 'Infinity', '-Infinity')
  AND vp.api_fetched_at BETWEEN now() - interval '24 hours' AND now()
  AND st.api_fetched_at BETWEEN now() - interval '2 hours' AND now()
LIMIT 9
"""


def _volume_lines(data):
    if not isinstance(data, dict) or data.keys() != {"lines"}:
        raise ValueError
    lines = data["lines"]
    if not isinstance(lines, list) or not 1 <= len(lines) <= 8:
        raise ValueError
    items = {}
    for entry in lines:
        if not isinstance(entry, dict) or entry.keys() != {"variant", "units", "sec"}:
            raise ValueError
        variant, units, sec = entry["variant"], entry["units"], entry["sec"]
        if (type(variant) is not int or not 1 <= variant < 2**53 or variant in items
                or type(sec) is not int or not 2 <= sec <= 9999
                or type(units) is not int or not 1 <= units <= sec * 9999 or units % sec):
            raise ValueError
        items[variant] = (units, sec)
    return items


def _volume_thresholds(policy):
    # The ERP stores one percentage point per successive threshold. This
    # endpoint only supports ordinary boxes, without boosts or campaigns.
    fields = {"boxes", "bottles", "flour", "bonus", "bonus_label", "bonus_cap",
              "pack_cap", "seller_cap", "volume_label", "volume_min", "volume_rate",
              "volume_enabled", "recovery_days", "recovery_rate", "recovery_enabled"}
    if (not isinstance(policy, dict) or policy.keys() != fields or policy["volume_enabled"] is not False
            or policy["recovery_enabled"] is not False):
        raise ValueError
    for field in ("boxes", "bottles", "flour", "bonus"):
        values = policy[field]
        if (not isinstance(values, list) or not 1 <= len(values) <= 10
                or any(type(v) is not int or not 1 <= v <= 100000 for v in values)
                or (field != "bonus" and sorted(set(values)) != values)):
            raise ValueError
    boxes, cap = policy["boxes"], policy["seller_cap"]
    if len(boxes) != len(policy["bottles"]) or len(policy["bonus"]) + 1 != len(boxes):
        raise ValueError
    for field, limit in (("seller_cap", min(len(boxes), 8)), ("pack_cap", min(len(boxes), 8)),
                         ("bonus_cap", cap), ("volume_min", 100000), ("volume_rate", 99),
                         ("recovery_days", 180), ("recovery_rate", 99)):
        if type(policy[field]) is not int or not 1 <= policy[field] <= limit:
            raise ValueError
    for field in ("bonus_label", "volume_label"):
        if not isinstance(policy[field], str) or not 1 <= len(policy[field].strip()) <= 100:
            raise ValueError
    return boxes, cap


def _volume_hint(items, rows):
    if not rows or len(items) != len(rows):
        raise ValueError
    policy = rows[0][0]
    thresholds, cap = _volume_thresholds(policy)
    seen = set()
    boxes = 0
    for matrix, sku, sec, confirmed, name, description, stock in rows:
        if (matrix != policy or type(sku) is not int or sku not in items or sku in seen
                or type(sec) is not int or type(confirmed) is not int or sec != confirmed
                or not isinstance(name, str) or not name.strip()
                or (description is not None and not isinstance(description, str))):
            raise ValueError
        seen.add(sku)
        units, expected = items[sku]
        label = f"{name} {description or ''}"
        inventory = Decimal(str(stock))
        if (sec != expected or any(int(n) != sec for n in _SEC.findall(label))
                or re.search(r"\bSEC\b", _SEC.sub("", label), re.I)
                or not inventory.is_finite() or inventory < units
                or re.search(r"\b(?:packs?|multi[ -]?packs?|six[ -]?packs?|maletas?|promos?|promoci[oó]n|"
                             r"promociones|ofertas?|regalos?|combos?|bonificad[oa]s?|gratis|especial(?:es)?)\b"
                             r"|\+|(?:\bx|×)\s*\d+|\d+\s*[x×]\s*\d+", label, re.I)):
            raise ValueError
        boxes += units // sec
    rate = sum(boxes >= threshold for threshold in thresholds)
    if rate > cap:
        raise ValueError  # This tier needs management approval.
    next_tier = thresholds[rate] if rate < cap else None
    if next_tier is not None and next_tier > 99999:
        next_tier = None
    return dict(available=True, boxes=boxes, rate=rate,
                missing=next_tier - boxes if next_tier else None, next_rate=rate+1 if next_tier else None)


@router.post("/chat/melinka/volume", include_in_schema=False)
async def volume(request: Request, response: Response):
    _authorize(request, response)
    unavailable = {"available": False}
    policy = os.getenv("CHAT_MELINKA_POLICY_ID", "")
    if not re.fullmatch(r"[1-9][0-9]{0,18}", policy) or int(policy) >= 2**63:
        return unavailable
    if request.headers.get("content-type", "").partition(";")[0].strip().lower() != "application/json":
        return unavailable
    try:
        raw = bytearray()
        async for chunk in request.stream():
            if len(raw) + len(chunk) > 2048:
                return unavailable
            raw.extend(chunk)
        data = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_fields)
        items = _volume_lines(data)
        rows = await run_in_threadpool(_read, VOLUME_SQL, (int(policy), list(items)))
        return _volume_hint(items, rows)
    except Exception:
        return unavailable
