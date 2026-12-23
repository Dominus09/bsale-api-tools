"""Permisos efectivos del usuario de etiquetas con la aplicación ASGI y sesiones de prueba."""
from dataclasses import replace
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from backend.auth import labels as access
from backend.auth import multiapp
from backend.auth.jwt import create_staff_token
from backend.main import app
from backend.routers import labels
from backend.services.label_prices import PriceBook

SCOPE = multiapp.MultiAppScope(
    apps=frozenset({"erp"}), company_ids=(3,), offices=frozenset({(3, 3)}),
    tables_ready=True, apps_rows_present=True,
)
STATE = dict(id=42, role="etiquetas", active=True, has_token_version_column=True, token_version=1)
PARAMS = {"company_id": 3, "price_list_id": 12}


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(multiapp, "enrich_staff_payload", lambda payload: payload)
    monkeypatch.setattr(multiapp, "load_multiapp_scope", lambda uid, *, always_load_companies: SCOPE)
    monkeypatch.setattr(access, "fetch_staff_session_state", lambda *_: STATE)
    monkeypatch.setattr(labels, "price_book", lambda c, l: PriceBook(c, l, "S", datetime.now(timezone.utc)))
    monkeypatch.setattr(labels, "load_rows", lambda *a, **kw: [(11, "000123", "AZ", "Azúcar", "1 kg", "Abarrotes", 1500, 12, "S")])
    token = create_staff_token(email="caja@example.invalid", role="etiquetas", user_id=42, token_version=1)
    return TestClient(app, headers={"Authorization": "Bearer " + token})


def test_restricted_can_only_read_label_information(client):
    me = client.get("/auth/me")
    assert me.status_code == 200
    assert me.json()["company_ids"] == [3]
    assert me.json()["office_scopes"] == [{"company_id": 3, "office_id": 3}]
    assert me.json()["role"] == "etiquetas"
    assert client.get("/labels/price-status", params=PARAMS).json()["ready"]
    assert client.get("/labels/search", params={**PARAMS, "term": "Az"}).json()["items"] == [
        {"barcode": "000123", "product_name": "Azúcar", "variant_name": "1 kg"},
    ]
    assert client.get("/labels/product", params={**PARAMS, "barcode": "000123"}).json()["price"] == 1500
    batch = client.post("/labels/resolve", json={**PARAMS, "items": [{"barcode": "000123"}]})
    assert batch.json()["resolved"][0]["variant_id"] == 11


@pytest.mark.parametrize("path", ["/companies", "/price-lists", "/admin/users", "/labels/price-list-export"])
def test_no_other_modules_or_full_list(client, path):
    assert client.get(path, params=PARAMS).status_code == 403


@pytest.mark.parametrize("company, lid", [(1, 2), (2, 3), (3, 13), (3, 16)])
def test_reject_foreign_company_or_list_in_query_and_body(client, company, lid):
    params = dict(company_id=company, price_list_id=lid)
    assert client.get("/labels/price-status", params=params).status_code == 403
    assert client.get("/labels/product", params={**params, "barcode": "000123"}).status_code == 403
    assert client.get("/labels/search", params={**params, "term": "az"}).status_code == 403
    assert client.post("/labels/resolve", json={**params, "items": [{"barcode":"000123"}]}).status_code == 403


@pytest.mark.parametrize("bad", [
    {"offices": frozenset()}, {"offices": frozenset({(3, 4)})}, {"company_ids": None},
    {"company_ids": (2, 3)}, {"apps": frozenset({"erp", "pwa"})}, {"offices_unverified": True},
    {"apps_rows_present": False}, {"load_failed": True}, {"profiles": frozenset({"vendedor"})},
])
def test_no_default_erp_if_scope_not_explicit(client, monkeypatch, bad):
    monkeypatch.setattr(multiapp, "load_multiapp_scope", lambda *a, **kw: replace(SCOPE, **bad))
    assert client.get("/labels/price-status", params=PARAMS).status_code == 403


@pytest.mark.parametrize("bad", [{"active": False}, {"token_version": 2}, {"role": "operativo"}])
def test_revocation_even_without_legacy_flags(client, monkeypatch, bad):
    monkeypatch.setattr(access, "fetch_staff_session_state", lambda *_: {**STATE, **bad})
    assert client.get("/auth/me").status_code == 401
    assert client.get("/labels/price-status", params=PARAMS).status_code == 401


def test_unauthenticated_blocked():
    assert TestClient(app).get("/labels/price-status", params=PARAMS).status_code == 401


def test_regular_erp_keeps_its_own_scoped_export(client, monkeypatch):
    monkeypatch.setattr(multiapp, "load_multiapp_scope", lambda *a, **kw: SCOPE)
    token = create_staff_token(email="staff@example.invalid", role="operativo", user_id=7)
    client.headers["Authorization"] = "Bearer " + token
    assert client.get("/labels/price-list-export", params=PARAMS).status_code == 200
    assert client.get("/labels/price-status", params={"company_id": 1, "price_list_id": 2}).status_code == 403
