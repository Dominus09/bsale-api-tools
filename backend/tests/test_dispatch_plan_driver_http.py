"""HTTP: asignación de chofer a despacho."""

from __future__ import annotations

from datetime import date

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.auth.jwt import create_staff_token
from backend.auth.multiapp import MultiAppScope
from backend.routers import distribuidora_dispatch_plan
from backend.services.distribuidora.dispatch_plan_driver_service import DriverAssignError


def _stub(monkeypatch):
    def _enrich(p):
        return {
            **p,
            "id": p.get("uid") or 1,
            "uid": p.get("uid") or 1,
            "email": p.get("email"),
            "role": p.get("role"),
        }

    monkeypatch.setattr("backend.auth.multiapp.enrich_staff_payload", _enrich)
    monkeypatch.setattr(
        "backend.auth.multiapp.load_multiapp_scope",
        lambda _uid: MultiAppScope(tables_ready=True, apps_rows_present=False),
    )


@pytest.fixture()
def client(monkeypatch):
    monkeypatch.setenv("ENVIRONMENT", "development")
    monkeypatch.delenv("AUTH_OWNER_USER_IDS", raising=False)
    _stub(monkeypatch)
    app = FastAPI()
    app.include_router(distribuidora_dispatch_plan.router)
    return TestClient(app)


def _auth(role: str = "gerencia", user_id: int = 10) -> dict:
    token = create_staff_token(
        email="boss@test.local",
        role=role,
        user_id=user_id,
        token_version=0,
    )
    return {"Authorization": f"Bearer {token}"}


def test_assign_driver_ok(client, monkeypatch):
    monkeypatch.setattr(
        "backend.services.distribuidora.dispatch_plan_driver_service.assign_driver_to_plan",
        lambda **_k: {
            "status": "assigned",
            "plan_id": 5,
            "driver_user_id": 9,
            "same_day_conflicts": [],
        },
    )
    res = client.post(
        "/distribuidora/dispatch-plans/5/assign-driver",
        headers=_auth("gerencia"),
        json={"driver_user_id": 9, "reason": "Asignación ruta"},
    )
    assert res.status_code == 200
    assert res.json()["status"] == "assigned"


def test_assign_maps_business_error(client, monkeypatch):
    def _boom(**_k):
        raise DriverAssignError("sin perfil", code="chofer_profile_required", http_status=409)

    monkeypatch.setattr(
        "backend.services.distribuidora.dispatch_plan_driver_service.assign_driver_to_plan",
        _boom,
    )
    res = client.post(
        "/distribuidora/dispatch-plans/5/assign-driver",
        headers=_auth(),
        json={"driver_user_id": 9, "reason": "Asignación ruta"},
    )
    assert res.status_code == 409


def test_available_drivers_forbidden_for_random_role(client):
    res = client.get(
        "/distribuidora/dispatch-plans/available-drivers",
        headers=_auth("vendedor"),
    )
    assert res.status_code == 403


CONFIRM = "/distribuidora/dispatch-plans/confirm"
ORS = {
    "plan_session_id": "ors-sesion-1",
    "truck_id": 2,
    "route_name": "Sur",
    "planning_date": "2026-12-23",
    "driver_count": 1,
    "diesel_price_per_liter": 1600,
    "orders": [{"oc_document_id": 901}],
}


@pytest.mark.parametrize("extra", [
    {}, {"driver_name": "Chofer del resumen"}, {"driver_user_id": None},
    {"driver_user_id": 0}, {"driver_user_id": -1}, {"driver_user_id": True},
    {"driver_user_id": 10, "driver_count": 0},
])
def test_ors_requires_positive_driver_account(client, monkeypatch, extra):
    monkeypatch.setattr(
        distribuidora_dispatch_plan.svc,
        "confirm_dispatch_plan",
        lambda **kw: pytest.fail("No se puede crear un plan sin responsable"),
    )
    res = client.post(CONFIRM, headers=_auth(), json={**ORS, **extra})
    assert res.status_code == 422
    assert any(e["loc"][-1] in ("driver_user_id", "driver_count") for e in res.json()["detail"])


def test_ors_requires_explicit_departure_date(client, monkeypatch):
    monkeypatch.setattr(
        distribuidora_dispatch_plan.svc,
        "confirm_dispatch_plan",
        lambda **kw: pytest.fail("No se debe inferir la fecha del viaje"),
    )
    payload = {**ORS, "driver_user_id": 9}
    payload.pop("planning_date")
    res = client.post(CONFIRM, headers=_auth(), json=payload)
    assert res.status_code == 422
    assert any(e["loc"][-1] == "planning_date" for e in res.json()["detail"])


def test_ors_passes_selected_driver_date_and_authenticated_actor(client, monkeypatch):
    def confirm(**kw):
        assert kw["actor"]["id"] == 5
        assert kw["driver_user_id"] == 9
        assert kw["planning_date"] == date(2026, 12, 23)
        assert kw["planning_origin"] == "ors"
        assert kw["ors_metrics_calculated"] is True
        return {"plan": {"id": 77}, "same_day_conflicts": [{"id": 76}]}

    monkeypatch.setattr(distribuidora_dispatch_plan.svc, "confirm_dispatch_plan", confirm)
    res = client.post(
        CONFIRM, headers=_auth("operativo", 5),
        json={**ORS, "driver_user_id": 9, "actor": {"id": 55}},
    )
    assert res.status_code == 200
    assert res.json()["same_day_conflicts"] == [{"id": 76}]


@pytest.mark.parametrize("extra", [
    {"ors_metrics_calculated": "false"},
    {"ors_metrics_calculated": 0},
    {"km_total": None},
    {"ors_metrics_calculated": False, "duration_min": 12},
    {"ors_metrics_calculated": False, "fuel_cost_clp": 1000},
    {"ors_metrics_calculated": False, "total_route_cost_clp": 2000},
    {"ors_metrics_calculated": False, "route_geometry": {"type": "LineString"}},
    {"ors_metrics_calculated": False, "driver_user_id": None},
    {"ors_metrics_calculated": False, "planning_date": None},
])
def test_ors_requires_explicit_consistent_fallback(client, monkeypatch, extra):
    monkeypatch.setattr(
        distribuidora_dispatch_plan.svc,
        "confirm_dispatch_plan",
        lambda **kw: pytest.fail("No debe guardar datos de ruta inconsistentes"),
    )
    res = client.post(CONFIRM, headers=_auth(), json={**ORS, "driver_user_id": 9, **extra})
    assert res.status_code == 422


@pytest.mark.parametrize("calculated", [True, False])
def test_ors_cannot_assign_without_permission(client, monkeypatch, calculated):
    monkeypatch.setattr(
        distribuidora_dispatch_plan.svc,
        "get_connection",
        lambda: pytest.fail("Se debe rechazar antes de bloquear OC"),
    )
    res = client.post(
        CONFIRM, headers=_auth("vendedor"),
        json={**ORS, "driver_user_id": 9, "ors_metrics_calculated": calculated},
    )
    assert res.status_code == 403
    assert res.json()["detail"]["code"] == "forbidden"


@pytest.mark.parametrize(("scope", "expected"), [
    (MultiAppScope(tables_ready=True, company_ids=(2,)), 403),
    (MultiAppScope(tables_ready=True, offices=frozenset({(3, 4)})), 403),
    (MultiAppScope(tables_ready=True, offices_unverified=True), 503),
])
def test_ors_planner_scope_before_locking_orders(client, monkeypatch, scope, expected):
    monkeypatch.setattr("backend.auth.multiapp.load_multiapp_scope", lambda _uid: scope)
    monkeypatch.setattr(
        distribuidora_dispatch_plan.svc,
        "get_connection",
        lambda: pytest.fail("No se permite consultar órdenes fuera del alcance"),
    )
    res = client.post(CONFIRM, headers=_auth(), json={**ORS, "driver_user_id": 9})
    assert res.status_code == expected


def test_ors_rejects_duplicate_orders_before_writing(client, monkeypatch):
    monkeypatch.setattr(
        distribuidora_dispatch_plan.svc,
        "get_connection",
        lambda: pytest.fail("No crear un plan con OC repetidas"),
    )
    res = client.post(
        CONFIRM, headers=_auth(),
        json={**ORS, "driver_user_id": 9, "orders": ORS["orders"] * 2},
    )
    assert res.status_code == 409


@pytest.mark.parametrize(("code", "status"), [
    ("scope_unavailable", 503), ("office_not_allowed", 403), ("pwa_required", 409),
])
def test_ors_maps_driver_eligibility_errors(client, monkeypatch, code, status):
    def reject(**kw):
        raise DriverAssignError("Chofer no habilitado", code=code, http_status=status)

    monkeypatch.setattr(distribuidora_dispatch_plan.svc, "confirm_dispatch_plan", reject)
    res = client.post(CONFIRM, headers=_auth(), json={**ORS, "driver_user_id": 9})
    assert res.status_code == status
    assert res.json()["detail"] == {"message": "Chofer no habilitado", "code": code}


def test_stop_order_management_scope_and_version(client, monkeypatch):
    def publish(plan_id, keys, revision, actor):
        assert keys == ["id:2", "id:1"] and revision == 0 and plan_id == 5
        assert int(actor["id"]) == 10
        return {"revision": 1, "customers": 2}

    monkeypatch.setattr("backend.services.distribuidora.driver_stop_order.save_order", publish)
    url = "/distribuidora/dispatch-plans/5/driver-stop-order"
    data = {"customer_keys": ["id:2", "id:1"], "revision": 0, "actor": {"id": 999}}
    assert client.post(url, headers=_auth("vendedor"), json=data).status_code == 403
    assert client.post(url, headers=_auth(), json={**data, "revision": -1}).status_code == 422
    assert client.post(url, headers=_auth(), json=data).json() == {"revision": 1, "customers": 2}
