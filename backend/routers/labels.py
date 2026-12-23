"""Generador de etiquetas sucursales: lookup por barcode + empresa + lista de precios."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field, field_validator

from backend.auth.labels import check_label_list
from backend.auth.multiapp import require_erp_app
from backend.services.label_prices import load_rows, price_book
from backend.utils.label_barcode_variants import (
    barcode_lookup_candidates,
    normalize_barcode_read,
)

router = APIRouter(tags=["labels"])


def _normalize_barcode_value(value: Any) -> str:
    return normalize_barcode_read(value)


def _serialize_label_row(row: tuple) -> dict[str, Any]:
    (
        variant_id,
        barcode,
        sku,
        product_name,
        variant_name,
        product_type,
        price,
        price_list_id,
        price_list_name,
    ) = row
    pname = (product_name or "").strip()
    vname = (variant_name or "").strip()
    display = pname
    if vname and vname.lower() not in pname.lower():
        display = f"{pname} {vname}".strip()
    return {
        "variant_id": int(variant_id),
        "barcode": (barcode or "").strip(),
        "sku": (sku or "").strip() or None,
        "product_name": pname,
        "variant_name": vname or None,
        "product_type": (product_type or "").strip() or None,
        "display_name": display or pname or vname,
        "price": price,
        "price_list_id": int(price_list_id) if price_list_id is not None else None,
        "price_list_name": (price_list_name or "").strip() or None,
    }


def _index(company: int, lid: int, codes: list[str]) -> dict[str, list[dict[str, Any]]]:
    index: dict[str, list[dict[str, Any]]] = {}
    for row in load_rows(company, lid, codes=codes):
        product = _serialize_label_row(row)
        index.setdefault(product["barcode"], []).append(product)
    return index


def _match(index: dict[str, list[dict[str, Any]]], codes: list[str]) -> dict[str, Any] | None:
    for code in codes:
        hits = index.get(code, [])
        if len(hits) > 1:
            raise HTTPException(409, f"El código {code} pertenece a varias variantes. Revise Bsale.")
        if hits:
            return hits[0]
    return None


class LabelResolveItemIn(BaseModel):
    barcode: str = Field(..., min_length=1, max_length=50)
    quantity: int = Field(1, ge=1, le=9999)

    @field_validator("barcode", mode="before")
    @classmethod
    def coerce_barcode(cls, value: Any) -> str:
        return _normalize_barcode_value(value)

    @field_validator("quantity", mode="before")
    @classmethod
    def coerce_quantity(cls, value: Any) -> int:
        if value is None or value == "":
            return 1
        if isinstance(value, bool):
            return 1
        if isinstance(value, int):
            return value
        if isinstance(value, float):
            return int(value)
        text = str(value).strip().replace(",", ".")
        if not text:
            return 1
        return int(float(text))


class LabelResolveBody(BaseModel):
    company_id: int = Field(..., ge=1)
    price_list_id: int = Field(..., ge=1)
    items: list[LabelResolveItemIn] = Field(..., min_length=1, max_length=500)


@router.get("/labels/price-status")
def label_price_status(
    company_id: int = Query(..., ge=1),
    price_list_id: int = Query(..., ge=1),
    user: dict = Depends(require_erp_app),
) -> dict[str, Any]:
    check_label_list(user, company_id, price_list_id)
    return price_book(company_id, price_list_id).status()


@router.get("/labels/search")
def search_label_products(
    company_id: int = Query(..., ge=1),
    price_list_id: int = Query(..., ge=1),
    term: str = Query(..., min_length=2, max_length=120),
    user: dict = Depends(require_erp_app),
) -> dict[str, Any]:
    """Búsqueda limitada a la lista elegida, sin acceso al maestro logístico."""
    check_label_list(user, company_id, price_list_id)
    if len(term.strip()) < 2:
        return {"items": []}
    rows = load_rows(company_id, price_list_id, term=term.strip())
    return {"items": [{"barcode": r[1], "product_name": r[3], "variant_name": r[4]} for r in rows]}


@router.get("/labels/product")
def get_label_product(
    company_id: int = Query(..., ge=1),
    price_list_id: int = Query(..., ge=1),
    barcode: str = Query(..., min_length=1, max_length=50),
    user: dict = Depends(require_erp_app),
) -> dict[str, Any]:
    check_label_list(user, company_id, price_list_id)
    codes = barcode_lookup_candidates(barcode)
    product = _match(_index(company_id, price_list_id, codes), codes)
    if product is None:
        raise HTTPException(404, "Producto sin precio vigente en esta lista.")
    return product


@router.get("/labels/price-list-export")
def export_price_list(
    company_id: int = Query(..., ge=1),
    price_list_id: int = Query(..., ge=1),
    user: dict = Depends(require_erp_app),
) -> dict[str, Any]:
    check_label_list(user, company_id, price_list_id, export=True)
    rows = []
    for raw in load_rows(company_id, price_list_id):
        row = _serialize_label_row(raw)
        row["price_gross"] = row.pop("price")
        row.pop("price_list_id")
        row.pop("display_name")
        rows.append(row)
    return {"company_id": company_id, "price_list_id": price_list_id, "rows": rows}


@router.post("/labels/resolve")
def resolve_label_products(
    body: LabelResolveBody, user: dict = Depends(require_erp_app),
) -> dict[str, Any]:
    """Resuelve el lote con una única lectura de la lista, sin bloquear el ciclo async."""
    check_label_list(user, body.company_id, body.price_list_id)
    items = [(item, barcode_lookup_candidates(item.barcode)) for item in body.items]
    codes = list(dict.fromkeys(code for _, candidates in items for code in candidates))
    index = _index(body.company_id, body.price_list_id, codes)
    resolved: dict[int, dict[str, Any]] = {}
    errors: list[dict[str, Any]] = []
    for idx, (item, candidates) in enumerate(items):
        read = item.barcode.strip()
        error = "Producto sin precio vigente en esta lista."
        try:
            product = _match(index, candidates)
        except HTTPException as exc:
            if exc.status_code != 409:
                raise
            product, error = None, exc.detail
        if product is None:
            errors.append({"line": idx, "barcode": read, "read_barcode": read,
                           "tried_barcodes": candidates, "error": error})
            continue
        vid = product["variant_id"]
        if vid in resolved:
            existing = resolved[vid]
            existing["quantity"] += item.quantity
            extra = existing.setdefault("extra_read_barcodes", [])
            if read != existing["read_barcode"] and read not in extra:
                extra.append(read)
            continue
        matched = product["barcode"] != read
        resolved[vid] = {
            **product, "quantity": item.quantity, "read_barcode": read,
            "matched_barcode": product["barcode"] if matched else None,
            "tried_barcodes": candidates if matched else None,
        }
    return {"resolved": list(resolved.values()), "errors": errors}
