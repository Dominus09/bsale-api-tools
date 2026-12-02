"""Disposable PostgreSQL test; no production env or credentials are used."""
from contextlib import closing
from datetime import date
from pathlib import Path
import os

import psycopg2
import pytest
from fastapi import HTTPException

from backend.services import sales_journey as svc

pytestmark=pytest.mark.skipif(os.getenv("LQ_SALES_JOURNEY_PG_QA")!="1",reason="requires isolated PostgreSQL CI service")
DAY=date(2026,12,1) # Tuesday


@pytest.fixture(scope="module")
def database():
    def connect():
        return psycopg2.connect(host="127.0.0.1",port=55432,dbname="lq_sales_journey_qa",
                                user="lq_qa",password="qa_only_not_production",connect_timeout=5)
    with closing(connect()) as conn:
        conn.autocommit=True
        with conn.cursor() as cur:
            cur.execute("SELECT current_database(),current_user,to_regnamespace('bsale'),to_regnamespace('sales')")
            assert cur.fetchone()==("lq_sales_journey_qa","lq_qa",None,None)
            cur.execute("""
                CREATE SCHEMA bsale;
                CREATE SCHEMA app;
                CREATE TABLE bsale.users(id integer PRIMARY KEY, email text, nombre_usuario text, active boolean);
                INSERT INTO bsale.users VALUES(1,'owner@test.invalid','Owner',true),(2,'a@test.invalid','Seller A',true),
                    (3,'b@test.invalid','Seller B',true),(4,'driver@test.invalid','Driver',true),
                    (5,'other@test.invalid','Wrong company',true),(6,'off@test.invalid','Inactive',false),
                    (7,'office@test.invalid','Wrong office',true);
                CREATE TABLE app.user_apps(user_id integer,app_code text,active boolean);
                CREATE TABLE app.user_operational_profiles(user_id integer,profile_code text,active boolean);
                CREATE TABLE app.user_companies(user_id integer,company_id integer);
                CREATE TABLE app.user_offices(user_id integer,company_id integer,office_id integer);
                INSERT INTO app.user_apps VALUES(1,'erp',true),(2,'pwa',true),(3,'pwa',true),
                    (4,'pwa',true),(5,'pwa',true),(6,'pwa',true),(7,'pwa',true);
                INSERT INTO app.user_operational_profiles VALUES(2,'vendedor',true),(3,'vendedor',true),
                    (4,'chofer',true),(5,'vendedor',true),(6,'vendedor',true),(7,'vendedor',true);
                INSERT INTO app.user_companies VALUES(1,3),(2,3),(3,3),(4,3),(5,1),(6,3),(7,3);
                INSERT INTO app.user_offices VALUES(2,3,1),(3,3,1),(4,3,1),(5,1,1),(6,3,1),(7,3,4);
                CREATE TABLE bsale.vendedores_app(codigo text PRIMARY KEY,nombre text,activo boolean,tipo_usuario text);
                INSERT INTO bsale.vendedores_app VALUES('vendedor_1','A',true,'vendedor'),
                    ('vendedor_2','B',true,'vendedor'),('vendedor_3','C',false,'vendedor'),
                    ('chofer_1','Driver',true,'chofer');
                CREATE TABLE bsale.rutero(company_id bigint,bsale_id bigint,first_name text,last_name text,
                    nombre_fantasia text,company text,address text,city text,municipality text,phone text,observaciones text,
                    lat double precision,lon double precision,tipo_atencion text,dia_atencion text,dia_extra text,
                    vendedor text,activo boolean,orden_manual integer,orden_ruta integer,
                    PRIMARY KEY(company_id,bsale_id));
                INSERT INTO bsale.rutero(company_id,bsale_id,nombre_fantasia,address,city,lat,lon,tipo_atencion,dia_atencion,dia_extra,vendedor,activo,orden_manual,orden_ruta) VALUES
                    (3,101,'First','Address A','Quellon',-43.1,-73.6,'terreno','Martes',NULL,'vendedor_1',true,2,1),
                    (3,102,'Phone','Address B','Quellon',0,0,'telefonico','martes',NULL,'vendedor_1',true,1,2),
                    (3,103,'Saturday','Address C','Quellon',NULL,NULL,'terreno','martes','sabado','vendedor_1',true,3,3),
                    (3,104,'Other seller','Address D','Castro',NULL,NULL,'terreno','martes',NULL,'vendedor_2',true,1,1),
                    (1,101,'Other company',NULL,NULL,NULL,NULL,'terreno','martes',NULL,'vendedor_1',true,1,1),
                    (3,105,'Inactive client',NULL,NULL,NULL,NULL,'terreno','martes',NULL,'vendedor_1',false,1,1),
                    (3,106,'Unscheduled phone',NULL,NULL,NULL,NULL,'telefonico','telefonico',NULL,'vendedor_1',true,1,1);
                CREATE TABLE bsale.rutas_dia(id bigint PRIMARY KEY,vendedor text,fecha date,hora_inicio timestamptz,hora_fin timestamptz,estado text);
                CREATE TABLE bsale.visitas(id bigint PRIMARY KEY,ruta_id bigint,estado text);
                INSERT INTO bsale.rutas_dia VALUES(1,'vendedor_1','2026-12-01',NULL,NULL,'en_progreso'),
                    (2,'vendedor_2','2026-12-01',now(),NULL,'en_progreso');
                INSERT INTO bsale.visitas VALUES(1,1,'pendiente'),(2,2,'visitado');
            """)
            sql=(Path(__file__).resolve().parents[1]/"sql"/"072_sales_journey_foundation_PROPOSED.sql").read_text()
            cur.execute(sql)
            cur.execute(sql)
            sql=(Path(__file__).resolve().parents[1]/"sql"/"073_sales_visit_results_PROPOSED.sql").read_text()
            cur.execute(sql)
            cur.execute(sql)
    return connect


@pytest.fixture
def service(database,monkeypatch):
    monkeypatch.setattr(svc,"get_connection",database)
    monkeypatch.setattr(svc,"today",lambda:DAY)
    return database


def test_actual_rutero_identity_snapshot_and_idempotent_start(service):
    owner={"id":1}
    a={"id":2}
    b={"id":3}
    assert svc.get_today(a)["seller"] is None
    management=svc.get_management(owner,owner=True)
    assert [x["code"] for x in management["items"]]==["vendedor_1","vendedor_2"]
    assert {x["id"] for x in management["eligible_users"]}=={2,3}
    svc.assign_seller(owner,"vendedor_1",2,None)
    svc.assign_seller(owner,"vendedor_2",3,None)
    state=svc.get_today(a)
    assert state["planned"]==2 and state["can_start"]
    assert [r["client_bsale_id"] for r in state["items"]]==[102,101]
    assert state["items"][0]["attention_type"]=="telefonico" and state["items"][0]["latitude"] is None
    assert state["items"][1]["latitude"]==-43.1
    assert [r["client_bsale_id"] for r in svc.get_today(b)["items"]]==[104]
    assert svc.get_today(b)["legacy_activity"] and not svc.get_today(b)["can_start"]
    with pytest.raises(HTTPException) as exc:
        svc.start_today(b,DAY)
    assert exc.value.status_code==409
    with pytest.raises(HTTPException) as exc:
        svc.start_today(a,date(2026,11,30))
    assert exc.value.status_code==409
    started=svc.start_today(a,DAY)
    assert started["journey"] and not started["can_start"]
    assert svc.start_today(a,DAY)["journey"]==started["journey"]
    with closing(service()) as conn,conn.cursor() as cur:
        cur.execute("UPDATE bsale.rutero SET nombre_fantasia='Changed',orden_manual=9 WHERE company_id=3 AND bsale_id=102")
        conn.commit()
        cur.execute("SELECT count(*) FROM sales.journeys")
        assert cur.fetchone()[0]==1
        cur.execute("SELECT count(*) FROM sales.journey_clients")
        assert cur.fetchone()[0]==2
        cur.execute("SELECT estado FROM bsale.visitas ORDER BY id")
        assert cur.fetchall()==[("pendiente",),("visitado",)]
    assert svc.get_today(a)["items"]==started["items"]
    with pytest.raises(HTTPException) as exc:
        svc.assign_seller(owner,"vendedor_1",None,2)
    assert exc.value.status_code==409
    with pytest.raises(HTTPException) as exc:
        svc.assign_seller(owner,"vendedor_2",2,3)
    assert exc.value.status_code==409
    assert svc.get_management(owner,owner=False)["eligible_users"]==[]
    assert svc.get_management(owner,owner=True)["items"][0]["started_at"] is not None
    with closing(service()) as conn,conn.cursor() as cur:
        cur.execute("SELECT seller_code,previous_user_id,new_user_id,actor_user_id FROM sales.seller_link_audit ORDER BY id")
        assert cur.fetchall()==[("vendedor_1",None,2,1),("vendedor_2",None,3,1)]


@pytest.mark.parametrize("user_id",[4,5,6,7])
def test_invalid_profile_company_active_office_denied(service,user_id):
    with pytest.raises(HTTPException) as exc:
        svc.get_today({"id":user_id})
    assert exc.value.status_code==403


def test_scope_rechecked_when_revoked(service):
    with closing(service()) as conn,conn.cursor() as cur:
        cur.execute("UPDATE app.user_apps SET active=false WHERE user_id=2 AND app_code='pwa'")
        conn.commit()
    try:
        with pytest.raises(HTTPException) as exc:
            svc.get_today({"id":2})
        assert exc.value.status_code==403
    finally:
        with closing(service()) as conn,conn.cursor() as cur:
            cur.execute("UPDATE app.user_apps SET active=true WHERE user_id=2 AND app_code='pwa'")
            conn.commit()


def test_online_visits_and_close_on_new_day(service,monkeypatch):
    from backend.services import sales_visits as v
    from PIL import Image
    from uuid import uuid4
    import base64, io
    day=date(2026,12,8)
    monkeypatch.setattr(svc,"today",lambda:day)
    owner={"id":1};seller={"id":2};other={"id":3}
    current=svc.get_today(seller)
    if not current["seller"]:
        svc.assign_seller(owner,"vendedor_1",2,None)
    state=svc.start_today(seller,day)
    jid=state["journey"]["id"]
    assert state["progress"]["pending"]==2
    def body(**kwargs):
        return v.VisitInput(expected_date=day,request_id=uuid4(),**kwargs)
    def rejects(code,fn):
        with pytest.raises(HTTPException) as exc:
            fn()
        assert exc.value.status_code==code
    phone=body(result="no_order",reason="Sin stock requerido")
    rejects(404,lambda:v.submit(other,jid,102,phone))
    rejects(404,lambda:v.submit(seller,jid,999,phone))
    rejects(422,lambda:v.submit(seller,jid,102,body(result="no_order")))
    rejects(422,lambda:v.submit(seller,jid,102,body(result="order_declared",gps={"latitude":-43.1,"longitude":-73.6,"accuracy_m":10})))
    first=v.submit(seller,jid,102,phone)
    assert first["progress"]["telephone"]==1 and first["progress"]["pending"]==1
    assert v.submit(seller,jid,102,phone)["progress"]==first["progress"]
    rejects(409,lambda:v.submit(seller,jid,102,body(result="order_declared")))
    rejects(422,lambda:v.close_journey(seller,jid,v.CloseInput(expected_date=day)))
    rejects(422,lambda:v.submit(seller,jid,101,body(result="order_declared",gps={"latitude":-43.1,"longitude":-73.6,"accuracy_m":10})))
    buf=io.BytesIO();Image.new("RGB",(32,32),"red").save(buf,"JPEG")
    encoded=base64.b64encode(buf.getvalue()).decode()
    gps={"latitude":-43.1,"longitude":-73.6,"accuracy_m":10}
    field=body(result="order_declared",gps=gps,photo_base64=encoded)
    saved={}
    def unavailable(**kw):raise RuntimeError("test storage failure")
    monkeypatch.setattr(v.storage,"put_bytes",unavailable)
    rejects(503,lambda:v.submit(seller,jid,101,field))
    assert svc.get_today(seller)["progress"]["pending"]==1
    def put(**kw):saved[kw["object_key"]]=kw["body"]
    monkeypatch.setattr(v.storage,"put_bytes",put)
    rejects(422,lambda:v.submit(seller,jid,101,body(result="order_declared",photo_base64=encoded)))
    result=v.submit(seller,jid,101,field)
    assert result["progress"]["order_declared"]==1 and result["progress"]["field_validated"]==1
    assert result["progress"]["pending"]==0 and len(saved)==1
    assert v.submit(seller,jid,101,field)["progress"]==result["progress"] and len(saved)==1
    close=v.CloseInput(expected_date=day)
    closed=v.close_journey(seller,jid,close)
    assert closed["progress"]["closed_at"]
    assert v.close_journey(seller,jid,close)["progress"]==closed["progress"]
    detail=v.management_detail(owner,jid)
    assert detail["progress"]==closed["progress"]
    assert "photo_key" not in str(detail)
    monkeypatch.setattr(v.storage,"get_object_bytes",lambda key,**kw:(saved[key],"image/jpeg",len(saved[key])))
    assert v.management_photo(owner,jid,101)==next(iter(saved.values()))
    rejects(404,lambda:v.management_photo(owner,jid,102))
    rejects(403,lambda:v.management_detail(other,jid))
    with closing(service()) as conn,conn.cursor() as cur:
        cur.execute("SELECT estado FROM bsale.visitas ORDER BY id")
        assert cur.fetchall()==[("pendiente",),("visitado",)]


def test_location_rules():
    from backend.services.sales_visits import locate,GpsReading,jpeg_bytes
    gps=GpsReading(latitude=-43.1,longitude=-73.6,accuracy_m=10)
    assert locate("terreno",-43.1,-73.6,gps)==("validated",None,0)
    assert locate("terreno",-43.2,-73.6,gps)[1]=="outside_radius"
    assert locate("terreno",None,None,gps)[1]=="client_coordinates_missing"
    assert locate("terreno",-43.1,-73.6,None)[1]=="gps_missing"
    assert locate("terreno",-43.1,-73.6,GpsReading(latitude=-43.1,longitude=-73.6,accuracy_m=200))[1]=="gps_accuracy"
    with pytest.raises(HTTPException):jpeg_bytes("aGVsbG8=")


def test_review_and_close_with_pending(service,monkeypatch):
    from backend.services import sales_visits as v
    from PIL import Image
    from uuid import uuid4
    import base64,io
    day=date(2026,12,15)
    monkeypatch.setattr(svc,"today",lambda:day)
    owner={"id":1};seller={"id":2}
    if not svc.get_today(seller)["seller"]:
        svc.assign_seller(owner,"vendedor_1",2,None)
    state=svc.start_today(seller,day)
    jid=state["journey"]["id"]
    buf=io.BytesIO();Image.new("RGB",(32,32),"blue").save(buf,"JPEG")
    encoded=base64.b64encode(buf.getvalue()).decode()
    monkeypatch.setattr(v.storage,"put_bytes",lambda **kw:None)
    body=v.VisitInput(expected_date=day,request_id=uuid4(),result="unavailable",
        reason="Local cerrado",location_note="GPS sin señal",photo_base64=encoded)
    result=v.submit(seller,jid,101,body)
    assert result["progress"]["review"]==1 and result["progress"]["field_validated"]==0
    assert result["progress"]["unavailable"]==1 and result["progress"]["pending"]==1
    close=v.CloseInput(expected_date=day,pending_reason="No alcanzó tiempo")
    closed=v.close_journey(seller,jid,close)
    assert closed["progress"]["closed_at"] and closed["progress"]["pending"]==1
    assert closed["progress"]["pending_reason"]=="No alcanzó tiempo"
    assert v.submit(seller,jid,101,body)["progress"]==closed["progress"]
    with pytest.raises(HTTPException) as exc:
        v.submit(seller,jid,102,v.VisitInput(expected_date=day,request_id=uuid4(),result="order_declared"))
    assert exc.value.status_code==409
    assert v.management_detail(owner,jid)["progress"]==closed["progress"]
