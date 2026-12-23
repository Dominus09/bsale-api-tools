"""Acceso exclusivo de etiquetas para Supermercado. No habilita el resto del ERP."""

from __future__ import annotations

from typing import Any

from fastapi import HTTPException, Request

from backend.auth.hierarchy import ETIQUETAS_COMPANY_ID, ETIQUETAS_OFFICE_ID, ROLE_ETIQUETAS
from backend.auth.jwt import decode_staff_token
from backend.auth.multiapp import APP_ERP, MultiAppScope, assert_company, get_scope
from backend.auth.permissions import normalized_role
from backend.auth.staff_session import fetch_staff_session_state

ETIQUETAS_LIST_ID = 12
_ALLOWED = frozenset({
    ("GET", "/auth/me"),
    ("GET", "/labels/price-status"),
    ("GET", "/labels/product"),
    ("GET", "/labels/search"),
    ("POST", "/labels/resolve"),
})


async def enforce_labels_only(request: Request) -> None:
    """Política global para el rol firmado, incluso en routers ERP sin Depends propio.

    Las demás sesiones y las rutas públicas mantienen su autenticación existente.
    Las rutas permitidas verifican además usuario, versión, aplicaciones y oficina.
    """
    header = request.headers.get("authorization")
    if not header:
        return
    try:
        payload = decode_staff_token(header)
    except HTTPException:
        # Algunos routers públicos y móviles usan autenticación propia.
        return
    if normalized_role(payload) == ROLE_ETIQUETAS:
        route = request.scope["route"]
        if (request.method, route.path) not in _ALLOWED:
            raise HTTPException(403, "Esta cuenta solo tiene acceso a Etiquetas de precios.")


def validate_labels_session(payload: dict[str, Any], scope: MultiAppScope) -> None:
    """Siempre comprobar el estado y la revocación, incluso con los flags legacy apagados."""
    uid = payload.get("uid") or payload.get("id")
    state = fetch_staff_session_state(uid, payload["email"]) if uid else None
    if (
        not state or not state["active"] or state["id"] != uid
        or normalized_role(state) != ROLE_ETIQUETAS
        or not state["has_token_version_column"] or state["token_version"] != payload.get("tv")
    ):
        raise HTTPException(401, "Sesión de etiquetas desactivada o revocada.")
    if (
        scope.load_failed or not scope.tables_ready or not scope.apps_rows_present
        or scope.apps != {APP_ERP} or scope.profiles or scope.erp_capabilities
        or scope.companies_unverified or scope.offices_unverified
        or scope.company_ids != (ETIQUETAS_COMPANY_ID,)
        or scope.offices != {(ETIQUETAS_COMPANY_ID, ETIQUETAS_OFFICE_ID)}
    ):
        raise HTTPException(403, "Revise la asignación de empresa y sucursal de Etiquetas.")


def check_label_list(user: dict[str, Any], company_id: int, price_list_id: int, *, export: bool = False) -> None:
    scope = get_scope(user)
    assert_company(scope, company_id)
    if normalized_role(user) == ROLE_ETIQUETAS and (
        export or company_id != ETIQUETAS_COMPANY_ID or price_list_id != ETIQUETAS_LIST_ID
    ):
        raise HTTPException(403, "Solo se permite imprimir etiquetas de Supermercado.")
