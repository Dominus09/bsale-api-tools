import logging
from time import perf_counter
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Dict, List, Literal, Optional, Tuple

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field

from backend.db import get_connection
from backend.services.product_master_company import MEMBERSHIP, check_company
from backend.auth.multiapp import require_erp_app
from backend.auth.permissions import require_management_access
from backend.services import catalog_photo_inventory as photo_inventory
from backend.services import product_master_stock as master_stock
from psycopg2 import Error as DatabaseError
from backend.utils.product_logistics import (
    calc_volume_m3,
    calc_weight_unit_kg,
    fetch_logistics_stats,
)

logger = logging.getLogger(__name__)
router = APIRouter()

_DEFAULT_PAGE_SIZE = 500
_MAX_PAGE_SIZE = 1000

_LOGISTICS_PATCH_FIELDS = frozenset(
    {
        "supplier_id",
        "is_active",
        "units_per_box",
        "sale_type",
        "quantity_step",
        "weight_box_kg",
        "height_cm",
        "width_cm",
        "length_cm",
        "logistics_completed",
    }
)

_WEIGHT_CACHE_INVALIDATION_FIELDS = frozenset(
    {
        "units_per_box",
        "weight_box_kg",
        "height_cm",
        "width_cm",
        "length_cm",
        "logistics_completed",
    }
)

_PM_SELECT = """
    id,
    barcode,
    sku,
    product_id,
    variant_id,
    product_name,
    variant_name,
    product_type,
    companies,
    supplier_id,
    units_per_box,
    sale_type,
    quantity_step,
    weight_box_kg,
    height_cm,
    width_cm,
    length_cm,
    logistics_completed,
    last_bsale_sync_at,
    is_active,
    created_at,
    updated_at
"""


class ProductMasterLogisticsPatch(BaseModel):
    supplier_id: Optional[int] = None
    is_active: Optional[bool] = None
    units_per_box: Optional[int] = Field(None, ge=1)
    sale_type: Optional[str] = Field(None, pattern=r"^(ENTERA|PARCIAL|UNITARIO)$")
    quantity_step: Optional[int] = Field(None, ge=1)
    weight_box_kg: Optional[float] = Field(None, ge=0)
    height_cm: Optional[float] = Field(None, ge=0)
    width_cm: Optional[float] = Field(None, ge=0)
    length_cm: Optional[float] = Field(None, ge=0)
    logistics_completed: Optional[bool] = None


def _parse_supplier_id_query(supplier_id: Optional[str]) -> tuple[bool, Optional[int]]:
    if supplier_id is None:
        return False, None
    raw = supplier_id.strip()
    if raw == "":
        return False, None
    if raw.lower() in ("null", "none"):
        return True, None
    try:
        n = int(raw)
    except ValueError:
        raise HTTPException(status_code=400, detail="supplier_id inválido")
    return False, n


def _products_master_where(
    supplier_id: Optional[str],
    without_supplier: bool,
    product_type: Optional[str],
    search: Optional[str],
    logistics_incomplete: bool,
) -> Tuple[str, List[Any]]:
    where_parts: list[str] = []
    params: list[Any] = []

    filter_null, filter_sid = _parse_supplier_id_query(supplier_id)
    if filter_null:
        where_parts.append("supplier_id IS NULL")
    elif filter_sid is not None:
        where_parts.append("supplier_id = %s")
        params.append(filter_sid)

    if without_supplier:
        where_parts.append("supplier_id IS NULL")

    if product_type is not None and product_type.strip():
        where_parts.append("BTRIM(product_type) = %s")
        params.append(product_type.strip())

    if search is not None and search.strip():
        term = f"%{search.strip()}%"
        where_parts.append(
            "(product_name ILIKE %s OR variant_name ILIKE %s OR barcode ILIKE %s "
            "OR sku ILIKE %s OR variant_id::text = %s)"
        )
        params.extend([term, term, term, term, search.strip()])

    if logistics_incomplete:
        where_parts.append("logistics_completed = FALSE")

    where_sql = " WHERE " + " AND ".join(where_parts) if where_parts else ""
    return where_sql, params


def _serialize_pm_row(row: Dict[str, Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for k, v in row.items():
        if isinstance(v, Decimal):
            out[k] = float(v)
        elif isinstance(v, (datetime, date)):
            out[k] = v.isoformat()
        else:
            out[k] = v
    out["weight_unit_kg"] = calc_weight_unit_kg(
        out.get("weight_box_kg"),
        out.get("units_per_box"),
    )
    out["volume_m3"] = calc_volume_m3(
        out.get("height_cm"),
        out.get("width_cm"),
        out.get("length_cm"),
    )
    return out


def _apply_patch(
    row_id: int | None,
    barcode: str | None,
    body: ProductMasterLogisticsPatch,
) -> Dict[str, Any]:
    payload = body.model_dump(exclude_unset=True)
    if not payload:
        raise HTTPException(status_code=400, detail="Sin campos para actualizar")

    updates: list[str] = []
    params: list[Any] = []
    for key, value in payload.items():
        if key not in _LOGISTICS_PATCH_FIELDS:
            raise HTTPException(status_code=400, detail=f"Campo no permitido: {key}")
        updates.append(f"{key} = %s")
        params.append(value)

    updates.append("updated_at = NOW()")

    if row_id is not None:
        where_clause = "id = %s"
        params.append(row_id)
    elif barcode:
        where_clause = "barcode = %s"
        params.append(barcode.strip())
    else:
        raise HTTPException(status_code=400, detail="id o barcode requerido")

    sql = f"""
        UPDATE bsale.products_master
        SET {", ".join(updates)}
        WHERE {where_clause}
        RETURNING {_PM_SELECT}
    """

    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute(sql, tuple(params))
        row = cur.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Producto no encontrado")
        conn.commit()
        columns = [desc[0] for desc in cur.description]
        result = _serialize_pm_row(dict(zip(columns, row)))
        if row_id is not None and any(k in payload for k in _WEIGHT_CACHE_INVALIDATION_FIELDS):
            try:
                from backend.services.order_weight_service import (
                    invalidate_order_weight_cache_for_products_master,
                )

                invalidate_order_weight_cache_for_products_master(int(row_id))
            except Exception:
                pass
        return result
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise HTTPException(status_code=500, detail="Error actualizando producto")
    finally:
        cur.close()
        conn.close()


@router.get("/products-master/logistics-stats")
def products_master_logistics_stats(company_id: Optional[int] = None, user: dict = Depends(require_erp_app)) -> Dict[str, Any]:
    """KPIs del maestro logístico para dashboard Distribuidora."""
    check_company(user, company_id)
    conn = get_connection()
    try:
        cur = conn.cursor()
        stats = fetch_logistics_stats(cur, company_id)
        cur.close()
    finally:
        conn.close()
    return stats


@router.get("/products-master")
def list_products_master(
    supplier_id: Optional[str] = Query(None),
    without_supplier: bool = Query(False),
    product_type: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
    logistics_incomplete: bool = Query(False),
    limit: int = Query(_DEFAULT_PAGE_SIZE, ge=1, le=_MAX_PAGE_SIZE),
    offset: int = Query(0, ge=0),
    company_id: Optional[int] = None,
    user: dict = Depends(require_erp_app),
) -> Dict[str, Any]:
    check_company(user, company_id)
    return _list_master_page(supplier_id, without_supplier, product_type, search,
                             logistics_incomplete, limit, offset, company_id=company_id)


def _list_master_page(supplier_id, without_supplier, product_type, search,
                      logistics_incomplete, limit, offset, *,
                      inventory=None, photo_status="all", include_stock=False,
                      stock_status="all", stock_company_ids=None, company_id=None) -> Dict[str, Any]:
    where_sql, params = _products_master_where(
        supplier_id, without_supplier, product_type, search, logistics_incomplete
    )
    if company_id is not None:
        where_sql += (" AND " if where_sql else " WHERE ") + MEMBERSHIP
        params.append(company_id)
    if photo_status != "all":
        if inventory is None:
            raise HTTPException(503, "No se pudo verificar el inventario de fotografías. Intenta nuevamente.")
        predicate = "BTRIM(COALESCE(barcode, '')) = ANY(%s::text[])"
        if photo_status == "without":
            predicate = "NOT (" + predicate + ")"
        where_sql += (" AND " if where_sql else " WHERE ") + predicate
        params.append(sorted(inventory.barcodes))
    conn = get_connection()
    stock_meta = None
    try:
        if include_stock:
            # Coverage, count and page observe the same committed stock snapshot.
            conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
        cur = conn.cursor()
        base = "FROM bsale.products_master"
        cte = ""
        select = _PM_SELECT
        if include_stock:
            stock_meta = master_stock.stock_coverage(cur, stock_company_ids, company_id)
            if stock_status != "all" and not stock_meta["available"]:
                raise HTTPException(503, "No hay datos de stock sincronizados para filtrar.")
            base += master_stock.STOCK_JOIN
            cte = master_stock.stock_cte(company_id)
            if company_id is not None:
                params.insert(0, company_id)
            select += master_stock.STOCK_SELECT
            clause = master_stock.stock_filter_sql(stock_status)
            if clause:
                where_sql += (" AND " if where_sql else " WHERE ") + clause
        if include_stock:
            select += ", COUNT(*) OVER () AS page_total"
        count_sql = f"{cte} SELECT COUNT(*)::bigint {base}{where_sql}"
        data_sql = f"""
            {cte}
            SELECT {select}
            {base}{where_sql}
            ORDER BY product_name ASC NULLS LAST, barcode ASC, id ASC
            LIMIT %s OFFSET %s
        """
        data_params = list(params) + [limit, offset]
        def count_matching():
            cur.execute(count_sql, tuple(params))
            return int(cur.fetchone()[0])

        if not include_stock:
            total = count_matching()
        cur.execute(data_sql, tuple(data_params))
        rows = cur.fetchall()
        columns = [desc[0] for desc in cur.description]
        if include_stock:
            # An out-of-range offset still needs the correct total for navigation.
            total = int(rows[0][-1]) if rows else (count_matching() if offset else 0)
            columns.pop()
        result = [_serialize_pm_row(dict(zip(columns, row))) for row in rows]
        if inventory is not None:
            for item in result:
                item["has_catalog_photo"] = str(item.get("barcode") or "").strip(" ") in inventory.barcodes
        cur.close()
    finally:
        conn.close()

    response = {
        "items": result,
        "total": total,
        "limit": limit,
        "offset": offset,
    }
    if company_id is not None:
        response["company_id"] = company_id
    if stock_meta is not None:
        response["stock_inventory"] = stock_meta
    return response


@router.get("/products-master/types")
def list_product_master_types(user: dict = Depends(require_erp_app), company_id: Optional[int] = None) -> Dict[str, Any]:
    check_company(user, company_id)
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT DISTINCT BTRIM(product_type) AS product_type
                FROM bsale.products_master
                WHERE NULLIF(BTRIM(product_type), '') IS NOT NULL
            """ + (" AND " + MEMBERSHIP if company_id is not None else "") +
                        " ORDER BY product_type", (company_id,) if company_id is not None else ())
            return {"items": [r[0] for r in cur.fetchall()]}
    finally:
        conn.close()


@router.get("/products-master/management-page")
def list_products_master_management(
    supplier_id: Optional[str] = Query(None),
    without_supplier: bool = Query(False),
    product_type: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
    logistics_incomplete: bool = Query(False),
    photo_status: Literal["all", "with", "without"] = Query("all"),
    include_stock: bool = Query(False),
    stock_status: Literal["all", "with", "without", "unknown"] = Query("all"),
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0),
    user: dict = Depends(require_management_access),
    company_id: Optional[int] = None,
) -> Dict[str, Any]:
    """Management-only photo inventory; legacy list consumers never call GitHub."""
    check_company(user, company_id)
    started = perf_counter()
    inventory = None
    try:
        inventory = photo_inventory.get_inventory(allow_stale=True)
    except HTTPException:
        logger.warning("master_page photos_unavailable photos_ms=%.1f photo=%s",
                       (perf_counter()-started)*1000, photo_status)
        if photo_status != "all":
            raise HTTPException(503, "No se pudo verificar el inventario de fotos. Reintenta o selecciona Todas.") from None
    photos_done = perf_counter()
    wants_stock = include_stock or stock_status != "all"
    kwargs = {"inventory": inventory, "photo_status": photo_status}
    if company_id is not None:
        kwargs["company_id"] = company_id
    if wants_stock:
        kwargs.update(include_stock=True, stock_status=stock_status,
                      stock_company_ids=user.get("company_ids"))
    try:
        result = _list_master_page(supplier_id, without_supplier, product_type, search,
                                   logistics_incomplete, limit, offset, **kwargs)
    except (HTTPException, DatabaseError) as exc:
        logger.warning("master_page list_error list_ms=%.1f stock=%s cause=%s",
                       (perf_counter()-photos_done)*1000, stock_status, type(exc).__name__)
        if not wants_stock:
            raise
        if stock_status != "all":
            if isinstance(exc, HTTPException):
                raise
            raise HTTPException(503, "No se pudo verificar el stock consolidado.") from None
        # Stock source or permissions must not break ordinary logistics work.
        result = _list_master_page(supplier_id, without_supplier, product_type, search,
                                   logistics_incomplete, limit, offset,
                                   inventory=inventory, photo_status=photo_status, company_id=company_id)
        result["stock_inventory"] = {"available": False, "companies_total": None,
                                     "companies_with_data": None, "latest_sync_at": None,
                                     "source": "bsale_raw.stocks.quantity_available",
                                     "scope": "raw_v2_all_offices",
                                     "reason": str(exc.detail) if isinstance(exc, HTTPException) else "No se pudo verificar el stock consolidado."}
    result["photo_inventory"] = inventory.status() if inventory else {
        "available": False, "checked_at": None, "file_count": None, "source": "github_webp",
    }
    logger.info("master_page photos_ms=%.1f list_ms=%.1f stock=%s photo=%s rows=%d",
                (photos_done-started)*1000, (perf_counter()-photos_done)*1000,
                stock_status, photo_status, len(result["items"]))
    return result


@router.get("/products-master/count-without-supplier")
def count_products_master_without_supplier() -> Dict[str, Any]:
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT COUNT(*)::bigint
            FROM bsale.products_master
            WHERE supplier_id IS NULL
            """
        )
        row = cur.fetchone()
        cur.close()
    finally:
        conn.close()

    total = int(row[0]) if row and row[0] is not None else 0
    return {"count": total}


@router.patch("/products-master/id/{row_id}")
def patch_product_master_by_id(row_id: int, body: ProductMasterLogisticsPatch):
    if row_id < 1:
        raise HTTPException(status_code=400, detail="id inválido")
    return _apply_patch(row_id=row_id, barcode=None, body=body)


@router.patch("/products-master/{barcode}")
def patch_product_master(barcode: str, body: ProductMasterLogisticsPatch):
    clean = (barcode or "").strip()
    if not clean:
        raise HTTPException(status_code=400, detail="barcode es obligatorio")
    return _apply_patch(row_id=None, barcode=clean, body=body)
