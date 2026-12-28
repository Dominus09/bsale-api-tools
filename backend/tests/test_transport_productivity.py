"""Contrato de la simulación. Todos los tramos, personas y montos son ficticios."""
from fractions import Fraction

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from backend.routers import transport_productivity as api
from backend.services.distribuidora import transport_productivity as svc

POLICY = dict(routes=[dict(min=80, amount=3), dict(min=100,amount=6)],
              boxes=[dict(min=1,amount=1),dict(min=2,amount=5)])


def _trip(status="met", qty=0, uncertain=False):
    return dict(crew=[dict(key="u:7", name="Operador QA", status=status)],
                boxes=Fraction(qty), boxes_pending=uncertain)


def test_thresholds_no_rounding_or_cumulation():
    assert svc._tier(POLICY["routes"], Fraction(79999999, 1000000)) == 0
    assert svc._tier(POLICY["routes"], Fraction(80)) == 3
    assert svc._tier(POLICY["routes"], Fraction(100)) == 6
    person, = svc.summarize([_trip(qty=Fraction(1,3)) for _ in range(6)], POLICY)
    assert person["boxes"] == 2 and person["total"] == 11


def test_no_route_percent_is_not_zero_and_no_double_punishment():
    p, = svc.summarize([_trip("pending",1), _trip("excluded",10)], POLICY)
    assert p["percent"] is None and p["route_bonus"] is None and p["total"] is None
    assert p["pending"] == p["excluded"] == p["box_bonus"] == 1
    p, = svc.summarize([_trip("failed",2)], POLICY)
    assert p["route_bonus"] == 0 and p["total"] == 5
    p, = svc.summarize([_trip(uncertain=True)], POLICY)
    assert p["route_bonus"] == 6 and p["box_bonus"] is None and p["total"] is None


def test_unconfirmed_crew_never_auto_closes_or_pays_twice():
    r = dict(plan_id=3, code="QA", driver_user_id=7, driver_name="A",
             assistant_count=1, flags=[], boxes=0, boxes_pending=False,
             status="met", _source_revision="a")
    problems = []
    svc._prepare(r, {("crew",3,None):{"data":{"helpers":[dict(key="u:7",name="A")]}}}, problems)
    assert problems and len(r["crew"]) == 1


def test_permissions_for_dashboard_and_worker(monkeypatch):
    app = FastAPI()
    app.include_router(api.router)
    client = TestClient(app)
    base = "/distribuidora/bonos-transporte"
    mine = "/distribuidora/pwa/mi-productividad"
    for path in (base, mine):
        assert client.get(path, params={"month":"2027-01"}).status_code == 401
    for action in ("crew","review","boxes","close","reopen","workers"):
        assert client.post(base + "/" + action, json={}).status_code == 401
    app.dependency_overrides[api.participant.dependency] = lambda: {"id":22}
    monkeypatch.setattr(api, "run", lambda user, month, own=False: {"uid":user["id"],"own":own})
    response = client.get(mine, params={"month":"2027-01","user_id":7})
    assert response.json() == {"uid":22, "own":True}
    assert "no-store" in response.headers["cache-control"]
    assert client.get(base, params={"month":"2027-01"}).status_code == 401


@pytest.mark.parametrize("action,extra", [
    ("review",dict(key="p:1", status="arbitrary")),
    ("boxes",dict(boxes=-1)), ("boxes",dict(boxes="0.00001")),
    ("crew",dict(keys=["x"]*11)), ("crew",dict(keys=[],actor=8)),
])
def test_validation_before_modification(action,extra):
    app = FastAPI()
    app.include_router(api.router)
    app.dependency_overrides[api.management.dependency] = lambda: {"id":9}
    response = TestClient(app).post("/distribuidora/bonos-transporte/"+action,
        json=dict(month="2027-01", revision="a"*64, plan_id=1, reason="Prueba", **extra))
    assert response.status_code == 422
