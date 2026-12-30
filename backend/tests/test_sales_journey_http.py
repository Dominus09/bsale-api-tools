from unittest.mock import Mock
from fastapi import FastAPI,HTTPException
from fastapi.testclient import TestClient
from backend.routers import sales_journey as r


def test_seller_routes_use_own_identity_and_reject_extra_fields(monkeypatch):
    app=FastAPI()
    app.include_router(r.router)
    get=Mock(return_value={"date":"2026-12-01","seller":None,"items":[]})
    start=Mock(return_value={"date":"2026-12-01","journey":{"id":42}})
    monkeypatch.setattr(r.service,"get_today",get)
    monkeypatch.setattr(r.service,"start_today",start)
    def denied():
        raise HTTPException(403,"No seller profile")
    app.dependency_overrides[r.require_seller]=denied
    c=TestClient(app)
    base="/distribuidora/pwa/sales"
    assert c.get(base+"/today").status_code==403
    assert c.post(base+"/start",json={"expected_date":"2026-12-01"}).status_code==403
    get.assert_not_called()
    start.assert_not_called()
    app.dependency_overrides[r.require_seller]=lambda:{"id":2}
    response=c.get(base+"/today")
    assert response.status_code==200 and response.headers["cache-control"]=="no-store"
    get.assert_called_once_with({"id":2})
    assert c.post(base+"/start",json={"expected_date":"2026-12-01","user_id":3}).status_code==422
    assert c.post(base+"/start",json={"expected_date":"2026-12-01"}).status_code==200
    assert start.call_count==1
    assert start.call_args.args[0]=={"id":2}


def test_management_link_requires_owner(monkeypatch):
    app=FastAPI()
    app.include_router(r.router)
    assign=Mock(return_value={"items":[]})
    read=Mock(return_value={"items":[]})
    monkeypatch.setattr(r.service,"assign_seller",assign)
    monkeypatch.setattr(r.service,"get_management",read)
    monkeypatch.setenv("AUTH_OWNER_USER_IDS","1")
    c=TestClient(app)
    base="/distribuidora/sales-management"
    app.dependency_overrides[r.require_management_access]=lambda:{"id":5,"is_owner":True}
    assert c.get(base+"/today").status_code==200
    read.assert_called_once_with({"id":5,"is_owner":True},owner=False)
    assert c.patch(base+"/links/vendedor_1",json={"user_id":2,"expected_user_id":None}).status_code==403
    assign.assert_not_called()
    app.dependency_overrides[r.require_management_access]=lambda:{"id":1}
    assert c.patch(base+"/links/vendedor_1",json={"user_id":True,"expected_user_id":None}).status_code==422
    assert c.patch(base+"/links/vendedor_1",json={"user_id":2,"expected_user_id":None,"actor":99}).status_code==422
    assert c.patch(base+"/links/vendedor_1",json={"user_id":2,"expected_user_id":None}).status_code==200
    assign.assert_called_once_with({"id":1},"vendedor_1",2,None)


def test_simple_attention_and_client_contracts(monkeypatch):
    app=FastAPI();app.include_router(r.router)
    write=Mock(return_value={"items":[]});read=Mock(return_value={"items":[]})
    monkeypatch.setattr(r.sales_attention,"record",write)
    monkeypatch.setattr(r.sales_client_tools,"portfolio",read)
    path="/distribuidora/pwa/sales/journeys/42/clients/101/attention"
    payload={"expected_date":"2026-12-01","status":"done","expected_status":None}
    def denied():raise HTTPException(403,"No seller")
    app.dependency_overrides[r.require_seller]=denied
    c=TestClient(app)
    assert c.put(path,json=payload).status_code==403
    assert c.get("/distribuidora/pwa/sales/clients").status_code==403
    app.dependency_overrides[r.require_seller]=lambda:{"id":2}
    assert c.put(path,json={**payload,"gps":{}}).status_code==422
    assert c.put(path,json=payload).status_code==200
    assert write.call_args.args[:3]==({"id":2},42,101)
    assert c.get("/distribuidora/pwa/sales/clients?mode=inactive").status_code==200
    read.assert_called_once_with({"id":2},"inactive","",0)


def test_order_identity_and_owner_controls(monkeypatch):
    from backend.services import sales_orders
    app=FastAPI()
    app.include_router(r.router)
    client=TestClient(app)
    report=Mock(return_value={"items":[]})
    monkeypatch.setattr(sales_orders,"report",report)
    def denied():
        raise HTTPException(403,"Denied")
    app.dependency_overrides[r.require_seller]=denied
    for suffix in ("orders","results","catalog","route-summary","recovery-tasks"):
        assert client.get("/distribuidora/pwa/sales/"+suffix).status_code==403
    app.dependency_overrides[r.require_management_access]=lambda:{"id":5}
    monkeypatch.setattr(r,"is_owner",lambda user:user["id"]==1)
    base="/distribuidora/sales-management/"
    assert client.get(base+"recovery-tasks").status_code==403
    assert client.post(base+"recovery-tasks",json={"items":[{"id":101,"seller":"vendedor_1"}]}).status_code==403
    assert client.get(base+"portfolio").status_code==403
    assert client.get(base+"portfolio/101").status_code==403
    assert client.get(base+"orders").status_code==403
    assert client.get(base+"plan/vendedor_1").status_code==403
    report.assert_not_called()
    app.dependency_overrides[r.require_seller]=lambda:{"id":2}
    response=client.get("/distribuidora/pwa/sales/orders?seller_id=80&management=true")
    assert response.status_code==200 and "no-store" in response.headers["cache-control"]
    report.assert_called_once_with({"id":2})
    app.dependency_overrides[r.require_management_access]=lambda:{"id":1}
    assert client.get(base+"orders").status_code==200
    report.assert_called_with({"id":1},management=True)
    assert client.get(base+"orders?period=week").status_code==200
    report.assert_called_with({"id":1},management=True,period="week")
    assert client.get(base+"orders?period=year").status_code==422


def test_discount_approval_erp_owner_and_seller_separation(monkeypatch):
    from uuid import uuid4
    app = FastAPI()
    app.include_router(r.router)
    monkeypatch.setenv("AUTH_OWNER_USER_IDS", "1")
    app.dependency_overrides[r.require_management_access] = lambda: {"id": 2, "is_owner": True}
    decision = Mock(return_value={"status": "approved"})
    monkeypatch.setattr(r.discounts, "decide", decision)
    client = TestClient(app)
    url = "/distribuidora/sales-management/discount-requests"
    ticket = uuid4()
    assert client.get(url).status_code == 403
    assert client.post(f"{url}/{ticket}/approve").status_code == 403
    decision.assert_not_called()
    app.dependency_overrides[r.require_management_access] = lambda: {"id": 1}
    assert client.post(f"{url}/{ticket}/accept").status_code == 422
    assert client.post(f"{url}/{ticket}/approve").json() == {"status": "approved"}
    decision.assert_called_once_with({"id": 1}, ticket, True)
    app.dependency_overrides[r.require_seller] = lambda: {"id": 2}
    assert client.put(f"/distribuidora/pwa/sales/discount-requests/{ticket}",
                      json={"seller_user_id": 1, "approved": True}).status_code == 422


def test_opportunities_require_seller_or_owner_and_ignore_foreign_scope(monkeypatch):
    app = FastAPI()
    app.include_router(r.router)
    monkeypatch.setenv("AUTH_OWNER_USER_IDS", "1")
    report = Mock(return_value={"items": []})
    monkeypatch.setattr(r.sales_opportunities, "report", report)
    client = TestClient(app)
    field = "/distribuidora/pwa/sales/opportunities"
    dashboard = "/distribuidora/sales-management/opportunities"

    def denied():
        raise HTTPException(403)

    app.dependency_overrides[r.require_seller] = denied
    app.dependency_overrides[r.require_management_access] = lambda: {"id": 5, "is_owner": True}
    assert client.get(field).status_code == client.get(dashboard).status_code == 403
    report.assert_not_called()
    app.dependency_overrides[r.require_seller] = lambda: {"id": 2}
    app.dependency_overrides[r.require_management_access] = lambda: {"id": 1}
    response = client.get(field+"?seller=vendedor_2&management=true")
    assert response.status_code == 200 and "no-store" in response.headers["cache-control"]
    report.assert_called_once_with({"id": 2})
    response = client.get(dashboard)
    assert response.status_code == 200 and "no-store" in response.headers["cache-control"]
    report.assert_called_with({"id": 1}, management=True)


def test_coverage_is_read_only_and_owner_only(monkeypatch):
    from datetime import date

    app = FastAPI()
    app.include_router(r.router)
    monkeypatch.setenv("AUTH_OWNER_USER_IDS", "1")
    report = Mock(return_value={"items": []})
    monkeypatch.setattr(r.sales_coverage, "report", report)
    client = TestClient(app)
    url = "/distribuidora/sales-management/coverage/example"
    app.dependency_overrides[r.require_management_access] = lambda: {"id": 5, "is_owner": True}
    assert client.get(url).status_code == 403
    app.dependency_overrides[r.require_management_access] = lambda: {"id": 1}
    assert client.post(url).status_code == 405
    assert client.get(url + "?cutoff=invalid").status_code == 422
    report.assert_not_called()
    response = client.get(url + "?cutoff=2026-09-30")
    assert response.status_code == 200 and response.headers["cache-control"] == "private, no-store"
    report.assert_called_once_with({"id": 1}, "example", date(2026, 9, 30))
