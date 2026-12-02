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


def test_visit_contracts_authorization_and_no_foreign_identity(monkeypatch):
    from uuid import uuid4
    app=FastAPI();app.include_router(r.router)
    write=Mock(return_value={"items":[]})
    monkeypatch.setattr(r.sales_visits,"submit",write)
    base="/distribuidora/pwa/sales/journeys/42/clients/100/result"
    payload={"expected_date":"2026-12-01","request_id":str(uuid4()),"result":"no_order","reason":"No necesita"}
    def denied():raise HTTPException(403,"No seller")
    app.dependency_overrides[r.require_seller]=denied
    c=TestClient(app)
    assert c.post(base,json=payload).status_code==403
    app.dependency_overrides[r.require_seller]=lambda:{"id":2}
    assert c.post(base,json={**payload,"seller_code":"vendedor_2"}).status_code==422
    assert c.post(base,json={**payload,"gps":{"latitude":100,"longitude":0,"accuracy_m":10}}).status_code==422
    assert c.post(base,json=payload).status_code==200
    assert write.call_count==1 and write.call_args.args[:3]==({"id":2},42,100)
