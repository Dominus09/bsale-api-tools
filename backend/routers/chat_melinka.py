"""Restricted, read-only Melinka snapshot. No seller identity or public fallback."""

import hmac
import os
import re
from decimal import Decimal

from fastapi import APIRouter, HTTPException, Request, Response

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


def _snapshot():
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            cur.execute("SET LOCAL statement_timeout = '8s'")
            cur.execute(CATALOG_SQL)
            rows = cur.fetchall()
    finally:
        try:
            conn.rollback()
        finally:
            conn.close()
    if not rows:
        raise ValueError("Catálogo inactivo")
    return {
        "company_id": 3, "price_list_id": 16, "office_id": 1,
        "checked_at": int(rows[0][0]),
        "items": [_item(row) for row in rows if row[1] is not None],
    }


@router.get("/chat/melinka/catalog", include_in_schema=False)
def catalog(request: Request, response: Response):
    token = os.getenv("CHAT_ERP_TOKEN", "")
    keys = request.headers.getlist("X-Quillotana-Chat-Key")
    if (not re.fullmatch(r"[!-~]{32,}", token) or len(keys) != 1 or
            not keys[0].isascii() or not hmac.compare_digest(token, keys[0])):
        raise HTTPException(403, "Acceso denegado.", headers=HEADERS)
    if request.scope.get("query_string"):
        raise HTTPException(400, "Esta consulta no admite parámetros.", headers=HEADERS)
    response.headers.update(HEADERS)
    try:
        return _snapshot()
    except Exception:
        raise HTTPException(503, "Catálogo de Melinka no disponible.", headers=HEADERS) from None
