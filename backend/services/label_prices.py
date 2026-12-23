"""Precios de venta de sucursales. Todas las rutas leen la misma lista y solo importes brutos."""

from __future__ import annotations

import logging
import math
import os
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from threading import Lock
from typing import Any

from fastapi import HTTPException

from backend.db import get_connection
from backend.services.bsale.companies import BsaleCompany
from backend.services.bsale.managed_price_lists import MANAGED_PRICE_LISTS
from backend.services.bsale.prices_costs_sync import LIST_OK, fetch_company_prices
from backend.services.bsale_raw.core.client import build_company_client
from backend.services.bsale_raw.core.rate_limit import CompanyRateLimiters, RequestPriority
from backend.services.bsale_raw.core.registry import price_list_scope
from backend.services.bsale_raw.resources.pricing import VARIANT_PRICES

logger = logging.getLogger(__name__)

# Solo la empresa 3 tiene barrido RAW de precios. No usar el snapshot legacy de octubre.
_RAW_MAX_AGE = timedelta(seconds=VARIANT_PRICES.freshness_sla_seconds)
_DIRECT_TTL = timedelta(minutes=10)
_LIMITERS = CompanyRateLimiters()
_LOCKS = {cid: Lock() for cid in (1, 2)}


@dataclass(frozen=True)
class PriceBook:
    company_id: int
    list_id: int
    name: str
    updated_at: datetime | None
    message: str | None = None
    direct: dict[int, float | None] | None = None

    def status(self) -> dict[str, Any]:
        return {
            "source": "bsale_raw" if self.company_id == 3 else "bsale_api",
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
            "ready": self.updated_at is not None and self.message is None,
            "message": self.message,
        }


_cache: dict[tuple[int, int], PriceBook] = {}


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _gross(value: Any) -> float | None:
    try:
        amount = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return amount if math.isfinite(amount) and amount >= 0.5 else None


_RAW_STATUS = """
SELECT pl.name, ss.last_success_at, ss.status
FROM bsale_raw.price_lists pl
JOIN bsale.companies co ON co.company_id = pl.company_id AND co.active
LEFT JOIN bsale_raw.sync_state ss
  ON ss.company_id = pl.company_id AND ss.resource = 'variant_prices' AND ss.scope = %s
WHERE pl.company_id = %s AND pl.bsale_id = %s AND pl.state = 0 AND pl.missing_since IS NULL
"""


def _raw_book(company: int, lid: int) -> PriceBook:
    with closing(get_connection()) as conn, conn.cursor() as cur:
        cur.execute(_RAW_STATUS, (price_list_scope(lid), company, lid))
        row = cur.fetchone()
    if not row:
        return PriceBook(company, lid, "", None, "Lista inexistente o inactiva en Bsale.")
    name, updated, status = row
    message = None
    if not updated or status not in ("SUCCESS", "RUNNING"):
        message = "No se pudo confirmar la sincronización de la lista. Reintente antes de imprimir."
    elif not timedelta(0) <= _now() - updated <= _RAW_MAX_AGE:
        message = "Lista desactualizada. La sincronización debe tener menos de dos horas."
    return PriceBook(company, lid, name, updated, message)


def _fetch_direct(company: int, lid: int) -> PriceBook:
    # Liberar la conexión antes de descargar. No escribir precios ni tocar costos.
    with closing(get_connection()) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT name, bsale_token FROM bsale.companies WHERE company_id = %s AND active",
            (company,),
        )
        config = cur.fetchone()
    if not config:
        raise ValueError("Empresa inactiva")
    name, key = config
    company_config = BsaleCompany(company, name, key, os.environ[key].strip())
    client = build_company_client(
        company_config, _LIMITERS, RequestPriority.P3_PRICES,
        connect_timeout=4, read_timeout=10, max_attempts=2, retry_after_max=5,
    )
    with closing(client.session):
        result = fetch_company_prices(client, company, managed=[lid]).lists[lid]
    if result.status != LIST_OK or not result.rows:
        raise ValueError("Lista incompleta o inactiva")
    prices = {row[1]: _gross(row[4]) for row in result.rows}
    if not any(prices.values()):
        raise ValueError("Lista sin precios brutos")
    return PriceBook(company, lid, result.name, _now(), direct=prices)


def price_book(company: int, lid: int) -> PriceBook:
    if lid not in MANAGED_PRICE_LISTS.get(company, ()):
        raise HTTPException(403, "Lista no habilitada para esta empresa.")
    try:
        if company == 3:
            return _raw_book(company, lid)
        # Una sola descarga simultánea por empresa y proceso. Nunca rescatar caché vencida.
        with _LOCKS[company]:
            key = (company, lid)
            book = _cache.get(key)
            if book and book.updated_at and timedelta(0) <= _now() - book.updated_at < _DIRECT_TTL:
                return book
            book = _fetch_direct(company, lid)
            _cache[key] = book
            return book
    except Exception as exc:
        logger.error("Error de precios etiquetas empresa=%s lista=%s tipo=%s", company, lid, type(exc).__name__)
        return PriceBook(company, lid, "", None, "No se pudo verificar la lista en Bsale. Reintente en unos minutos.")


_RAW_PRODUCTS = """
SELECT v.bsale_id, BTRIM(v.bar_code), v.code, p.name, v.description, pt.name,
       vp.variant_value_with_taxes
FROM bsale_raw.variants v
JOIN bsale_raw.products p ON p.company_id = v.company_id AND p.bsale_id = v.product_id
  AND p.state = 0 AND p.missing_since IS NULL
LEFT JOIN bsale_raw.product_types pt ON pt.company_id = p.company_id
  AND pt.bsale_id = p.product_type_id AND pt.missing_since IS NULL
JOIN bsale_raw.variant_prices vp ON vp.company_id = v.company_id AND vp.variant_id = v.bsale_id
  AND vp.price_list_id = %s AND vp.missing_since IS NULL AND vp.api_fetched_at >= %s
WHERE v.company_id = %s AND v.state = 0 AND v.missing_since IS NULL
"""

_DIRECT_PRODUCTS = """
SELECT v.bsale_id, BTRIM(v.bar_code), v.code, p.name, v.description, pt.name, NULL
FROM bsale.variants v
JOIN bsale.products p ON p.company_id = v.company_id AND p.bsale_id = v.product_id
LEFT JOIN bsale.product_types pt ON pt.company_id = p.company_id AND pt.bsale_id = p.product_type_id
WHERE v.company_id = %s AND v.bsale_id = ANY(%s)
"""


def load_rows(
    company: int, lid: int, *, codes: list[str] | None = None, term: str | None = None,
) -> list[tuple]:
    """Una sola consulta de catálogo por lote, incluidos los códigos con ceros iniciales."""
    book = price_book(company, lid)
    if book.message or not book.updated_at:
        raise HTTPException(503, book.message or "Lista sin verificar.")
    if book.direct is None:
        sql = _RAW_PRODUCTS
        params: list[Any] = [lid, _now() - _RAW_MAX_AGE, company]
    else:
        sql = _DIRECT_PRODUCTS
        params = [company, list(book.direct)]
    if codes is not None:
        sql += " AND BTRIM(v.bar_code) = ANY(%s)"
        params.append(codes)
    if term is not None:
        sql += """
        AND NULLIF(BTRIM(v.bar_code), '') IS NOT NULL
        AND strpos(lower(concat_ws(' ', p.name, v.description, v.bar_code, v.code)), lower(%s)) > 0
        """
        params.append(term)
    sql += " ORDER BY p.name, v.description, v.bsale_id"
    if term is not None:
        sql += " LIMIT 8"
    with closing(get_connection()) as conn, conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        rows = cur.fetchall()
    return [
        (*row[:6], book.direct[row[0]] if book.direct is not None else _gross(row[6]), lid, book.name)
        for row in rows
    ]
