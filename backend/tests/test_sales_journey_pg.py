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
                                user="lq_qa",password=os.environ["POSTGRES_PASSWORD"],connect_timeout=5)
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
                    vendedor text,activo boolean,orden_manual integer,orden_ruta integer,rut_clean varchar,
                    PRIMARY KEY(company_id,bsale_id));
                INSERT INTO bsale.rutero(company_id,bsale_id,nombre_fantasia,address,city,lat,lon,tipo_atencion,dia_atencion,dia_extra,vendedor,activo,orden_manual,orden_ruta) VALUES
                    (3,101,'First','Address A','Quellon',-43.1,-73.6,'terreno','Martes',NULL,'vendedor_1',true,2,1),
                    (3,102,'Phone','Address B','Quellon',0,0,'telefonico','martes',NULL,'vendedor_1',true,1,2),
                    (3,103,'Saturday','Address C','Quellon',NULL,NULL,'terreno','martes','sabado','vendedor_1',true,3,3),
                    (3,104,'Other seller','Address D','Castro',NULL,NULL,'terreno','martes',NULL,'vendedor_2',true,1,1),
                    (1,101,'Other company',NULL,NULL,NULL,NULL,'terreno','martes',NULL,'vendedor_1',true,1,1),
                    (3,105,'Inactive client',NULL,NULL,NULL,NULL,'terreno','martes',NULL,'vendedor_1',false,1,1),
                    (3,106,'Unscheduled phone',NULL,NULL,NULL,NULL,'telefonico','telefonico',NULL,'vendedor_1',true,1,1);
                UPDATE bsale.rutero SET rut_clean='12.345.670-k' WHERE company_id=3 AND bsale_id=101;
                UPDATE bsale.rutero SET rut_clean='76543210-3' WHERE bsale_id=102;
                UPDATE bsale.rutero SET rut_clean='99999999-9' WHERE bsale_id IN (104,105) OR company_id=1;
                CREATE TABLE bsale.rutas_dia(id bigint PRIMARY KEY,vendedor text,fecha date,hora_inicio timestamptz,hora_fin timestamptz,estado text);
                CREATE TABLE bsale.visitas(id bigint PRIMARY KEY,ruta_id bigint,estado text);
                INSERT INTO bsale.rutas_dia VALUES(1,'vendedor_1','2026-12-01',NULL,NULL,'en_progreso'),
                    (2,'vendedor_2','2026-12-01',now(),NULL,'en_progreso');
                INSERT INTO bsale.visitas VALUES(1,1,'pendiente'),(2,2,'visitado');
            """)
            sql=(Path(__file__).resolve().parents[1]/"sql"/"072_sales_journey_foundation_PROPOSED.sql").read_text()
            cur.execute(sql)
            cur.execute(sql)
            sql=(Path(__file__).resolve().parents[1]/"sql"/"073_sales_simple_attention_PROPOSED.sql").read_text()
            cur.execute(sql);cur.execute(sql)
            cur.execute("""
                CREATE SCHEMA bsale_raw;
                CREATE TABLE bsale_raw.documents(company_id int,office_id int,bsale_id int,client_id int,
                    document_type_id int,emission_date date,state int,missing_since timestamptz,
                    total_amount numeric,payload jsonb,number bigint,version_hash text DEFAULT 'a',
                    details_complete boolean DEFAULT true);
                INSERT INTO bsale_raw.documents VALUES
                    (3,1,1,101,6,'2026-09-01',0,NULL,100000,'{"netAmount":80000}',11),
                    (3,1,2,101,6,'2026-10-01',0,NULL,120000,'{"netAmount":100000}',12),
                    (3,1,3,102,1,'2026-11-25',0,NULL,25000,'{"netAmount":21000}',13),
                    (3,1,4,104,6,'2026-11-28',0,NULL,500000,'{"netAmount":420000}',14),
                    (3,1,5,101,9,'2026-11-28',0,NULL,1200,'{"netAmount":1000}',15),
                    (3,1,6,102,9,'2026-11-29',0,NULL,3000,'{"netAmount":2400}',16),
                    (3,1,7,102,6,'2026-11-30',1,NULL,3000,'{}',17),
                    (3,2,8,102,6,'2026-11-30',0,NULL,3000,'{}',18),
                    (1,1,9,102,6,'2026-11-30',0,NULL,3000,'{}',19),
                    (3,1,10,102,6,'2026-11-30',0,now(),3000,'{}',20);
                CREATE TABLE bsale_raw.sales_sync_windows(company_id int,office_id int,document_type_id int,
                    emission_date date,status text);
                INSERT INTO bsale_raw.sales_sync_windows SELECT 3,1,k,'2026-09-01'::date+i,'complete'
                    FROM generate_series(0,90) i CROSS JOIN unnest(ARRAY[1,6,9]) k;
                CREATE TABLE bsale_raw.document_details(company_id int,document_id bigint,variant_id bigint,
                    document_version_hash text,quantity numeric,payload jsonb);
                INSERT INTO bsale_raw.document_details VALUES (3,1,201,'a',6,'{}'),(3,2,201,'a',12,'{}'),
                    (1,2,201,'a',999,'{}'),(3,2,201,'stale',20,'{}'),(3,4,202,'a',20,'{}');
                CREATE TABLE bsale_raw.document_sellers(company_id int,document_id int,user_id int);
                CREATE TABLE bsale.clients(company_id int,bsale_id int,nombre_fantasia text,company text,
                    first_name text,last_name text,city text,municipality text);
                INSERT INTO bsale.clients(company_id,bsale_id,municipality) VALUES(3,101,' Quellón '),(3,102,'Quellon');
                INSERT INTO bsale_raw.document_sellers VALUES(3,1,80),(3,2,80),(3,3,59),(3,3,85),(3,5,80),(3,6,59);
                CREATE TABLE bsale.variants(company_id bigint,bsale_id bigint,product_id bigint,description text,code text);
                CREATE TABLE bsale.products(company_id bigint,bsale_id bigint,product_type_id bigint,name text);
                CREATE TABLE bsale.product_types(company_id bigint,bsale_id bigint,name text);
                INSERT INTO bsale.variants VALUES(3,201,301,'1 litro','SKU201');
                INSERT INTO bsale.products VALUES(3,301,401,'Bebida ejemplo');
                INSERT INTO bsale.product_types VALUES(3,401,'Bebidas');
                ALTER TABLE bsale.variants ADD COLUMN bar_code text, ADD COLUMN units_per_box int;
                CREATE TABLE bsale_raw.variants(company_id int,bsale_id int,state int,missing_since timestamptz);
                INSERT INTO bsale_raw.variants VALUES(3,201,0,null);
            """)
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        migration=(Path(__file__).resolve().parents[1]/"sql"/"074_sales_commercial_PROPOSED.sql").read_text()
        cur.execute(migration)
        cur.execute(migration)
        migration=(Path(__file__).resolve().parents[1]/"sql"/"075_sales_publications_PROPOSED.sql").read_text()
        cur.execute(migration);cur.execute(migration)
        migration=(Path(__file__).resolve().parents[1]/"sql"/"076_sales_discount_policy_PROPOSED.sql").read_text()
        cur.execute(migration);cur.execute(migration)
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


def test_simple_attention_and_client_tools(service,monkeypatch):
    from backend.services import sales_attention as a,sales_client_tools as crm
    owner={"id":1};seller={"id":2};other={"id":3}
    if not svc.get_today(seller)["seller"]:
        svc.assign_seller(owner,"vendedor_1",2,None)
    if not svc.get_today(other)["seller"]:
        svc.assign_seller(owner,"vendedor_2",3,None)
    state=svc.start_today(seller,DAY);jid=state["journey"]["id"]
    def record(client,status,expected=None,user=seller):
        return a.record(user,jid,client,a.AttentionInput(expected_date=DAY,status=status,expected_status=expected))
    from datetime import datetime, timezone, timedelta
    at=datetime(2026,12,1,14,tzinfo=timezone.utc)
    class Clock(datetime):
        @classmethod
        def now(cls,tz=None):
            return at+timedelta(days=1)
    with monkeypatch.context() as patch:
        patch.setattr(a,"datetime",Clock)
        patch.setattr(svc,"today",lambda:DAY+timedelta(days=1))
        offline=a.AttentionInput(expected_date=DAY,status="done",expected_status=None,occurred_at=at)
        for _ in range(2):
            first=a.record(seller,jid,101,offline)
            assert first["date"]==DAY.isoformat()
            visit=next(r for r in first["items"] if r["client_bsale_id"]==101)
            assert datetime.fromisoformat(visit["attention"]["recorded_at"])==at
        with pytest.raises(HTTPException):
            a.record(other,jid,101,offline)
        with pytest.raises(HTTPException):
            a.record(seller,jid,101,offline.model_copy(update={"status":"not_done"}))
        with pytest.raises(HTTPException):
            a.record(seller,jid,101,offline.model_copy(update={"occurred_at":at+timedelta(days=1)}))
    assert first["attention_progress"]["visited"]==1 and first["attention_progress"]["pending"]==1
    assert record(101,"done")["attention_progress"]==first["attention_progress"]
    assert record(101,"not_done","done")["attention_progress"]["not_visited"]==1
    with pytest.raises(HTTPException) as exc:record(101,"done")
    assert exc.value.status_code==409
    with pytest.raises(HTTPException) as exc:record(101,"done",user=other)
    assert exc.value.status_code==404
    assert record(102,"done")["attention_progress"]["contacted"]==1
    assert svc.get_management(owner,owner=True)["items"][0]["attention_progress"]["not_visited"]==1
    portfolio=crm.portfolio(seller,"all")
    assert {x["client_id"] for x in portfolio["items"]}=={101,102,103,106}
    assert [x["client_id"] for x in crm.portfolio(seller,"inactive")["items"]]==[101]
    assert {x["client_id"] for x in crm.portfolio(seller,"no_history")["items"]}=={103,106}
    assert [x["client_id"] for x in crm.portfolio(seller,"all","102")["items"]]==[102]
    for q in ("12.345.670-K", "12345670k", "12 345 670 - k", "12345670", "12.345"):
        matched=crm.portfolio(seller,"all",q)["items"]
        assert [(x["client_id"],x["rut"]) for x in matched]==[(101,"12345670K")]
    assert [x["client_id"] for x in crm.portfolio(seller,"all","76.543.210-3")["items"]]==[102]
    assert not crm.portfolio(seller,"all","99.999.999-9")["items"]
    assert not crm.portfolio(seller,"inactive","765432103")["items"]
    assert not crm.portfolio(seller,"all","123456701")["items"]
    assert next(x for x in portfolio["items"] if x["client_id"]==103)["rut"] is None
    profile=crm.profile(seller,101)
    assert profile["stats"]["last_purchase"]==date(2026,10,1)
    assert profile["stats"]["purchases_180d"]==2
    assert profile["habitual"][0]["product_type"]=="Bebidas"
    assert profile["not_recent"][0]["variant"]=="1 litro"
    assert len(profile["recent_purchases"])==3
    assert profile["stats"]["net_30d"]==-1000 and profile["stats"]["purchases_30d"]==0
    assert profile["habitual"][0]["units"]==18
    assert profile["buying_signals"][0]["purchases"]==2
    assert all("receipts" not in row for key in ("buying_signals","habitual","not_recent") for row in profile[key])
    assert profile["coverage"]["closed"]==91
    assert profile["source"]=="bsale_raw.documents"
    stats=crm.profile(seller,102)["stats"]
    assert stats["last_purchase"]==date(2026,11,25)
    assert stats["net_30d"]==18600 and stats["gross_30d"]==22000 and stats["credits_30d"]==1
    assert next(x for x in portfolio["items"] if x["client_id"]==102)["net_30d"]==18600
    with pytest.raises(HTTPException) as exc:crm.profile(seller,104)
    assert exc.value.status_code==404
    assert crm.profile(other,104)["stats"]["purchases_30d"]==1
    with closing(service()) as conn,conn.cursor() as cur:
        cur.execute("SELECT estado FROM bsale.visitas ORDER BY id")
        assert cur.fetchall()==[("pendiente",),("visitado",)]


def test_calls_are_optional_scoped_repeatable_and_idempotent(service,monkeypatch):
    from uuid import uuid4
    from backend.services import sales_rutero as routes
    user={"id":2}
    if not svc.get_today(user)["seller"]:
        svc.assign_seller({"id":1},"vendedor_1",2,None)
    monkeypatch.setattr(svc,"today",lambda:date(2026,12,2))
    assert svc.get_today(user)["planned"]==0
    def call(client=106,status="done",key=None):
        return routes.PhoneCall(client_id=client,request_id=key or uuid4(),status=status,expected_date=svc.today())
    first=call(status="not_done")
    routes.calls(user,first)
    routes.calls(user,first)
    rows=routes.calls(user,call())["items"]
    phone=next(x for x in rows if x["id"]==106)
    assert phone["attempts"]==2 and phone["reached"]==1 and phone["phone_only"]
    with pytest.raises(HTTPException) as conflict:
        routes.calls(user,call(key=first.request_id))
    assert conflict.value.status_code==409
    for client in (104,105):
        with pytest.raises(HTTPException) as denied:
            routes.calls(user,call(client))
        assert denied.value.status_code==404
    routes.calls(user,call(101))
    assert svc.get_today(user)["journey"] is None
    assert svc.get_management({"id":1},owner=True)["items"][0]["calls"]==3
    monkeypatch.setattr(svc,"today",lambda:date(2026,12,7))
    assert all(x["attempts"]==0 for x in routes.calls(user)["items"])
    with pytest.raises(HTTPException) as stale:
        routes.calls(user,first)
    assert stale.value.status_code==409


def test_island_anchor_and_owner(service,monkeypatch):
    from backend.services import sales_rutero as routes
    monkeypatch.setenv("AUTH_OWNER_USER_IDS","1")
    with closing(service()) as conn,conn,conn.cursor() as cur:
        cur.execute("""INSERT INTO bsale.rutero(company_id,bsale_id,city,tipo_atencion,dia_atencion,vendedor,activo)
            VALUES (3,501,' Achao ','terreno','Jueves','vendedor_3',true),
            (3,502,'CURACO DE VÉLEZ','terreno','Jueves','vendedor_3',true),
            (3,503,'Dalcahue','terreno','Jueves','vendedor_3',true),
            (3,504,'Melinka ','terreno','Jueves','vendedor_2',true)""")
        assert len(svc._agenda(cur,"vendedor_3",date(2026,12,24)))==3
        assert not svc._agenda(cur,"vendedor_2",date(2026,12,24))
    rule=routes.Schedule(revision=0,anchor_day=date(2026,12,24))
    with pytest.raises(HTTPException) as denied:
        routes.save_schedule({"id":2},rule)
    assert denied.value.status_code==403
    with pytest.raises(HTTPException) as invalid:
        routes.save_schedule({"id":1},routes.Schedule(revision=0,anchor_day=DAY))
    assert invalid.value.status_code==422
    revision=routes.save_schedule({"id":1},rule)["achao"]["revision"]
    with pytest.raises(HTTPException) as stale:
        routes.save_schedule({"id":1},rule)
    assert stale.value.status_code==409
    with closing(service()) as conn,conn.cursor() as cur:
        assert len(svc._agenda(cur,"vendedor_3",date(2027,1,7)))==3
        assert [r["client_bsale_id"] for r in svc._agenda(cur,"vendedor_3",date(2026,12,31))]==[503]
    routes.save_schedule({"id":1},routes.Schedule(revision=revision,anchor_day=None))


def test_owner_suggestions_exclude_active_and_deduplicate(service,monkeypatch):
    from backend.services import sales_rutero as routes
    monkeypatch.setenv("AUTH_OWNER_USER_IDS","1")
    with closing(service()) as conn,conn,conn.cursor() as cur:
        cur.execute("""INSERT INTO bsale_raw.documents VALUES (3,1,52,200,6,'2026-11-30',0,NULL,1200,'{}',52),
                (3,1,53,300,9,'2026-11-20',0,NULL,1200,'{}',53);
            INSERT INTO bsale_raw.document_sellers VALUES(3,52,85),(3,52,59),(3,53,89);""")
    result=routes.candidates({"id":1})["items"]
    assert len(result)==1 and result[0]["id"]==200 and result[0]["purchases"]==1
    assert result[0]["codes"]==["vendedor_1","vendedor_3"]
    with pytest.raises(HTTPException) as denied:
        routes.candidates({"id":2})
    assert denied.value.status_code==403


def test_quellon_cohorts_and_incomplete_month(service,monkeypatch):
    from backend.services import sales_rutero as routes
    monkeypatch.setenv("AUTH_OWNER_USER_IDS","1")
    with pytest.raises(HTTPException) as denied:
        routes.quellon({"id":2})
    assert denied.value.status_code==403
    rows=routes.quellon({"id":1})["months"]
    assert len(rows)==3 and rows[1]["retained"]==1
    assert rows[2]["buyers"]==1 and rows[2]["left"]==1 and rows[2]["added"]==1
    assert rows[2]["gross"]==20800 and rows[2]["net"]==17600
    assert rows[2]["losses"][0]["id"]==101
    assert sum(x["buyers"] for x in rows[2]["sectors"].values())==1
    monkeypatch.setattr(svc,"today",lambda:date(2027,1,1))
    assert "gross" not in routes.quellon({"id":1})["months"][-1]


def test_daily_orders_isolation_and_totals(service):
    from backend.services.sales_orders import report
    seller = {"id": 2}
    if not svc.get_today(seller)["seller"]:
        svc.assign_seller({"id":1}, "vendedor_1", 2, None)
    with closing(service()) as conn, conn, conn.cursor() as cur:
        cur.execute("""
          CREATE SCHEMA distribuidora;
          CREATE TABLE distribuidora.documents(document_id int, number int, seller_id int, client_id int,
              net_amount numeric, last_synced_at timestamptz, company_id int DEFAULT 3, office_id int DEFAULT 1,
              document_type_id int DEFAULT 33, state int DEFAULT 0, emission_date timestamp DEFAULT '2026-12-01');
          CREATE TABLE distribuidora.document_sellers(document_id int,seller_id int);
          INSERT INTO distribuidora.documents(document_id,number,seller_id,client_id,net_amount)
          SELECT n,n,85,101,100 FROM generate_series(1,11) n;
          UPDATE distribuidora.documents SET state=1 WHERE document_id=3;
          UPDATE distribuidora.documents SET office_id=2 WHERE document_id=4;
          UPDATE distribuidora.documents SET company_id=1 WHERE document_id=5;
          UPDATE distribuidora.documents SET document_type_id=6 WHERE document_id=6;
          UPDATE distribuidora.documents SET emission_date='2026-12-02' WHERE document_id=7;
          UPDATE distribuidora.documents SET seller_id=80,net_amount=NULL WHERE document_id=8;
          UPDATE distribuidora.documents SET number=10 WHERE document_id=11;
          INSERT INTO distribuidora.document_sellers SELECT document_id,seller_id FROM distribuidora.documents;
          INSERT INTO distribuidora.document_sellers VALUES(9,59),(1,85);
        """)
    mine = report(seller)["items"]
    assert len(mine)==1 and mine[0]["orders"]==2 and mine[0]["customers"]==1
    assert mine[0]["net"]==200 and [r["number"] for r in mine[0]["details"]]==[2,1]
    team = report({"id":1}, management=True)
    assert team["excluded"]==3 and team["items"][1]["net"] is None
    assert all("details" not in item for item in team["items"])


def test_commercial_plan_and_notes(service,monkeypatch):
    from backend.services import sales_commercial as crm, sales_attention as visit, sales_client_tools
    seller={"id":2}
    if not svc.get_today(seller)["seller"]:
        svc.assign_seller({"id":1},"vendedor_1",2,None)
    jid=svc.start_today(seller,DAY)["journey"]["id"]
    current=next(x for x in svc.get_today(seller)["items"] if x["client_bsale_id"]==101).get("attention") or {}
    body=visit.AttentionInput(expected_date=DAY,status="done",expected_status=current.get("status"),reason="Tiene stock",note="Llamar")
    visit.record(seller,jid,101,body)
    assert any(x["note"]=="Llamar" for x in sales_client_tools.profile(seller,101)["history"])
    plan=crm.Plan(day=DAY,revision=0,net_goal=1000,client_goal=7,focus="Sidra",offers="Oferta")
    assert crm.manage({"id":1},"vendedor_1",plan)["revision"]==1
    with pytest.raises(HTTPException) as exc:
        crm.manage({"id":1},"vendedor_1",plan)
    assert exc.value.status_code==409
    result=crm.results(seller)
    assert result["expected"]==0 and result["plan"]["focus"]=="Sidra"
    monkeypatch.setattr(svc,"today",lambda:date(2026,12,10))
    assert crm.results(seller)["plan"]["focus"]==""
    assert crm.results(seller)["plan"]["net_goal"]==1000


def test_closed_history_and_decline_order(service):
    from backend.services import sales_client_tools as crm
    seller={"id":2}
    if not svc.get_today(seller)["seller"]:
        svc.assign_seller({"id":1},"vendedor_1",2,None)
    with closing(service()) as conn, conn, conn.cursor() as cur:
        cur.execute("""INSERT INTO bsale_raw.documents VALUES
            (3,1,80,101,6,'2026-12-01',0,NULL,999999,'{"netAmount":900000}',80)""")
    rows=crm.portfolio(seller,sort="value")["items"]
    assert rows[0]["client_id"]==101 and rows[0]["net_history"]==179000
    assert rows[0]["last_net"]==100000
    assert crm.portfolio(seller,sort="drop")["items"][0]["decline"]==1000
    assert crm.profile(seller,101)["stats"]["last_purchase"]==date(2026,10,1)
    summary=crm.route_summary(seller)["items"]
    assert summary[101]["net"]==100000 and 104 not in summary


def test_field_catalog_scope_and_freshness(service):
    from backend.services.sales_commercial import field_catalog
    user = {"id": 2}
    if not svc.get_today(user)["seller"]:
        svc.assign_seller({"id": 1}, "vendedor_1", 2, None)
    with closing(service()) as conn, conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE bsale_raw.price_lists(company_id int,bsale_id int,state int,missing_since timestamptz);
            INSERT INTO bsale_raw.price_lists VALUES(3,13,0,null),(3,16,0,null);
            CREATE TABLE bsale_raw.variant_prices(company_id int,variant_id int,price_list_id int,
                variant_value numeric,variant_value_with_taxes numeric,api_fetched_at timestamptz,missing_since timestamptz);
            INSERT INTO bsale_raw.variant_prices VALUES(3,201,13,527,735,now(),null),(3,201,16,545,760,now(),null);
            CREATE TABLE bsale.catalog_view(variant_id bigint, image_url text);
            CREATE TABLE bsale.variant_prices(company_id int,variant_id int,price_list_id int,price_net numeric,price_gross numeric);
            CREATE TABLE bsale_raw.stocks(company_id int,office_id int,variant_id int,quantity_available int,api_fetched_at timestamptz);
            INSERT INTO bsale.variant_prices VALUES(3,201,13,509,710),(3,201,16,200,238);
            INSERT INTO bsale_raw.stocks VALUES(3,1,201,12,now()-interval '3 hours'),(3,4,201,90,now());
            UPDATE bsale.rutero SET city='Quellon' WHERE vendedor='vendedor_1';
        """)
        conn.commit()
        row, = field_catalog(user)["items"]
        assert row["route_price"] == 735 and row["route_net"] == 527 and row["available"] is None
        assert row["island_price"] is None and "rotation" not in row
        # A missing detail in the last 30 days suppresses all inferred signals.
        cur.execute("UPDATE bsale_raw.stocks SET api_fetched_at=now()")
        conn.commit()
        assert "rotation" not in field_catalog(user)["items"][0]
        cur.execute("INSERT INTO bsale_raw.document_details VALUES (3,3,202,'a',3,'{}'),(3,3,201,'old',50,'{}'),(3,5,201,'a',25,'{}'),(3,8,201,'a',90,'{}'),(3,52,202,'a',1,'{}')")
        conn.commit()
        assert field_catalog(user)["items"][0]["rotation"] == "idle"
        cur.execute("INSERT INTO bsale_raw.document_details VALUES (3,3,201,'a',4,'{}')")
        conn.commit()
        assert field_catalog(user)["items"][0]["rotation"] == "slow"
        cur.execute("UPDATE bsale_raw.document_details SET quantity=5 WHERE document_id=3 AND document_version_hash='a'")
        conn.commit()
        assert "rotation" not in field_catalog(user)["items"][0]
        cur.execute("UPDATE bsale_raw.document_details SET quantity=1 WHERE document_id=3")
        cur.execute("DELETE FROM bsale_raw.sales_sync_windows WHERE emission_date='2026-11-30'")
        conn.commit()
        assert "rotation" not in field_catalog(user)["items"][0]
        cur.execute("INSERT INTO bsale_raw.sales_sync_windows SELECT 3,1,k,'2026-11-30','complete' FROM unnest(ARRAY[1,6,9]) k")
        cur.execute("DELETE FROM bsale_raw.document_details WHERE company_id=3 AND document_id IN (3,5,8,52)")
        cur.execute("UPDATE bsale.rutero SET city=' Melinka ' WHERE bsale_id=101 AND company_id=3")
        cur.execute("UPDATE bsale_raw.stocks SET api_fetched_at=now()")
        conn.commit()
        pack = field_catalog(user)
        assert 101 in pack["melinka"]
        row, = pack["items"]
        assert row["island_net"] == 545 and row["island_price"] == 760 and row["available"] == 12
        cur.execute("UPDATE bsale_raw.variant_prices SET api_fetched_at=now()-interval '25 hours'")
        conn.commit()
        pack = field_catalog(user)
        assert pack["price_source"] == "raw-v2"
        assert all(pack["items"][0][key] is None for key in ("route_price","route_net","island_price","island_net"))

def test_commercial_publications(service):
    with closing(service()) as conn, conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE IF NOT EXISTS bsale_raw.stocks(company_id int,office_id int,variant_id int,quantity_available int,api_fetched_at timestamptz)")
    from backend.services import sales_publications as pub
    owner={"id":1}
    seller={"id":2}
    if not svc.get_today(seller)["seller"]:
        svc.assign_seller(owner,"vendedor_1",2,None)
    data=pub.Strategy(title="Estrategia QA",description="Condición QA",starts_on=DAY,ends_on=DAY,status="published",seller_codes=["vendedor_1"])
    created=pub.save_strategy(owner,data)
    assert created["revision"]==1
    assert [x["title"] for x in pub.seller_publications(seller)["strategies"]]==["Estrategia QA"]
    with pytest.raises(HTTPException) as error:
        pub.save_strategy(owner,data,created["id"])
    assert error.value.status_code==409
    with pytest.raises(HTTPException):
        pub.strategies(seller)
    focus=pub.Focus(week_start=pub.monday(DAY),revision=0,items=[pub.FocusItem(id=201,reason="Prioridad")])
    result=pub.focus(owner,focus.week_start,focus)
    assert result["items"][0]["name"]=="Bebida ejemplo"
    assert pub.seller_publications(seller)["focus"]["items"][0]["id"]==201
    pub.save_strategy(owner,data.model_copy(update={"status":"suspended","revision":1}),created["id"])
    assert not pub.seller_publications(seller)["strategies"]


def test_matrix_and_single_recovery(service):
    from backend.services import sales_publications as pub
    from datetime import timedelta
    owner, seller = {"id":1}, {"id":2}
    if not svc.get_today(seller)["seller"]:
        svc.assign_seller(owner,"vendedor_1",2,None)
    rules = dict(boxes=[2,4,7], bottles=[5,8,11], flour=[7], bonus=[1,2],
                 bonus_label="Complemento QA", bonus_cap=1, pack_cap=2, seller_cap=2,
                 volume_label="Sin acción",volume_min=1,volume_rate=1,volume_enabled=False,
                 recovery_enabled=True,recovery_days=40,recovery_rate=2)
    with pytest.raises(ValueError):
        pub.DiscountPolicy(**{**rules, "boxes":[2,2,7]})
    body = pub.Strategy(title="Prueba",description="QA",starts_on=DAY,ends_on=DAY,
                        policy=rules,status="published")
    created = pub.save_strategy(owner,body)
    assert pub.seller_publications(seller)["strategies"][0]["policy"] == rules
    with pytest.raises(HTTPException) as err:
        pub.save_strategy(owner,body.model_copy(update={"seller_codes":["vendedor_1"]}))
    assert err.value.status_code==409
    with closing(service()) as conn, conn, conn.cursor() as cur:
        cur.execute("""INSERT INTO bsale.rutero(company_id,bsale_id,vendedor,activo) VALUES (3,987,'vendedor_1',TRUE);
                     INSERT INTO bsale_raw.documents(company_id,office_id,client_id,document_type_id,emission_date,state)
                       VALUES(3,1,987,6,%s,0);
                     CREATE SCHEMA IF NOT EXISTS distribuidora;
                     CREATE TABLE IF NOT EXISTS distribuidora.documents(company_id int,office_id int,client_id int,
                         document_type_id int,state int,emission_date date);
                     INSERT INTO distribuidora.documents(company_id,office_id,client_id,document_type_id,state,emission_date)
                       VALUES(3,1,987,33,0,%s)""",(DAY-timedelta(days=40),DAY))
    check=pub.RecoveryCheck(strategy_id=created["id"],revision=1,expected_date=DAY,last_purchase=DAY-timedelta(days=40))
    with pytest.raises(HTTPException) as err:
        pub.recovery(seller,987,check)
    assert "OC" in err.value.detail
    with closing(service()) as conn, conn, conn.cursor() as cur:
        cur.execute("UPDATE distribuidora.documents SET state=1 WHERE client_id=987")
    with pytest.raises(HTTPException) as err:
        pub.recovery(seller,104,check)
    assert err.value.status_code==404
    assert not pub.recovery(seller,987,check)["registered"]
    confirm=check.model_copy(update={"confirm":True})
    assert pub.recovery(seller,987,confirm)["registered"]
    with pytest.raises(HTTPException) as err:
        pub.recovery(seller,987,confirm)
    assert "registrado" in err.value.detail
    pub.save_strategy(owner,body.model_copy(update={"revision":1,"status":"suspended"}),created["id"])
    with pytest.raises(HTTPException):
        pub.recovery(seller,987,check)


def test_discount_approval_bound_to_actual_prices_seller_and_snapshot(service, monkeypatch):
    from uuid import uuid4
    from concurrent.futures import ThreadPoolExecutor
    from backend.services import sales_publications as pub, sales_discount_requests as discounts
    owner, seller = {"id": 1}, {"id": 2}
    if not svc.get_today(seller)["seller"]:
        svc.assign_seller(owner, "vendedor_1", 2, None)
    migration = (Path(__file__).resolve().parents[1]/"sql"/"077_sales_discount_approvals_PROPOSED.sql").read_text()
    with closing(service()) as conn, conn, conn.cursor() as cur:
        cur.execute("""SELECT (now() AT TIME ZONE 'America/Santiago')::date""")
        date_now = cur.fetchone()[0]
        cur.execute("""
            CREATE TABLE IF NOT EXISTS bsale_raw.price_lists(company_id int,bsale_id int,state int,missing_since timestamptz);
            CREATE TABLE IF NOT EXISTS bsale_raw.variant_prices(company_id int,variant_id int,price_list_id int,
                variant_value numeric,variant_value_with_taxes numeric,api_fetched_at timestamptz,missing_since timestamptz);
            CREATE TABLE IF NOT EXISTS bsale_raw.stocks(company_id int,office_id int,variant_id int,quantity_available int,api_fetched_at timestamptz);
            CREATE TABLE bsale.variant_cost(company_id int,variant_id int,average_cost_net numeric);
            DELETE FROM bsale_raw.price_lists WHERE bsale_id=13;
            INSERT INTO bsale_raw.price_lists VALUES(3,13,0,null);
            INSERT INTO bsale.variants VALUES(3,801,301,'Botella 1 L','SKU801','00123',12);
            INSERT INTO bsale_raw.variants VALUES(3,801,0,null);
            INSERT INTO bsale_raw.stocks VALUES(3,1,801,240,now());
            INSERT INTO bsale_raw.variant_prices VALUES(3,801,13,800,1000,now(),null);
            INSERT INTO bsale.variant_cost VALUES(3,801,540);
            UPDATE bsale.rutero SET city='Quellon' WHERE company_id=3 AND bsale_id=101;
        """)
    monkeypatch.setattr(svc, "today", lambda: date_now)
    limits = list(range(1,11))
    rules = dict(boxes=limits,bottles=limits,flour=[4],bonus=[2]*9,bonus_label="Extra QA",
                 bonus_cap=6,pack_cap=8,seller_cap=6,volume_label="Especial QA",volume_min=84,volume_rate=12,
                 volume_enabled=False,recovery_enabled=False,recovery_days=30,recovery_rate=2)
    strategy = pub.Strategy(title="Tramos QA",description="QA",starts_on=date_now,ends_on=date_now,
                            policy=rules,status="published")
    sid = pub.save_strategy(owner,strategy)["id"]
    with closing(service()) as conn, conn, conn.cursor() as cur:
        cur.execute(migration)
        cur.execute(migration)
        cur.execute("SELECT revision,policy->>'seller_cap' FROM sales.strategies WHERE id=%s",(sid,))
        assert cur.fetchone()==(2,"8")
    line = discounts.Item(id=801,count=109,eligible=108,excluded=False,rate=8,requested=9,price=1000,net=800)
    proposal = discounts.Proposal(client_id=101,day=date_now,strategy_id=sid,revision=2,lines=[line],
                                  store="Local",payment="Efectivo",delivery=None,invoice=True,island=False)
    with pytest.raises(ValueError):
        discounts.Proposal.model_validate({**proposal.model_dump(),"invoice":False})
    for edits in ({"requested":10},{"excluded":True},{"count":106},{"price":500},{"eligible":109}):
        with pytest.raises(HTTPException) as err:
            discounts.seller_ticket(seller,uuid4(),proposal.model_copy(update={"lines":[line.model_copy(update=edits)]}),create=True)
        assert err.value.status_code==409
    for bad in ({"client_id":104},{"revision":1},{"island":True}):
        with pytest.raises(HTTPException):
            discounts.seller_ticket(seller,uuid4(),proposal.model_copy(update=bad),create=True)
    key=uuid4()
    for _ in range(2):
        result=discounts.seller_ticket(seller,key,proposal,create=True)
        assert result=={"ticket":str(key),"status":"pending","gross":100360}
    pending,=discounts.queue(owner)["items"]
    assert pending["quote"]["gross"]==99280 and pending["margin"] is not None
    with pytest.raises(HTTPException):
        discounts.seller_ticket({"id":3},key,proposal)
    assert discounts.decide(owner,key,True)["status"]=="approved"
    assert discounts.seller_ticket(seller,key,proposal)["gross"]==99280
    with pytest.raises(HTTPException):
        discounts.seller_ticket(seller,key,proposal.model_copy(update={"store":"Otro"}))
    discounts.cancel(seller,key)
    with pytest.raises(HTTPException):
        discounts.seller_ticket(seller,key,proposal)
    rejected=uuid4()
    discounts.seller_ticket(seller,rejected,proposal,create=True)
    discounts.decide(owner,rejected,False)
    assert discounts.seller_ticket(seller,rejected,proposal)["gross"]==100360
    concurrent=uuid4()
    discounts.seller_ticket(seller,concurrent,proposal,create=True)
    def decision(approve):
        try:
            discounts.decide(owner,concurrent,approve)
            return 200
        except HTTPException as exc:
            return exc.status_code
    with ThreadPoolExecutor(max_workers=2) as executor:
        assert sorted(executor.map(decision,[True,False]))==[200,409]
    stale=uuid4()
    discounts.seller_ticket(seller,stale,proposal,create=True)
    with closing(service()) as conn, conn, conn.cursor() as cur:
        cur.execute("UPDATE bsale_raw.variant_prices SET variant_value_with_taxes=950 WHERE variant_id=801")
    with pytest.raises(HTTPException) as err:
        discounts.decide(owner,stale,True)
    assert err.value.status_code==409
    assert discounts.decide(owner,stale,False)["status"]=="rejected"


def test_invoice_tier_recalculated_per_format():
    from backend.services.sales_publications import DiscountPolicy
    from backend.services.sales_discount_requests import Item, _calculate
    policy = DiscountPolicy(boxes=list(range(1,11)),bottles=list(range(1,11)),flour=[4],
                            bonus=[1]*9,bonus_label="Extra QA lata 450 cc × 6",bonus_cap=6,
                            pack_cap=8,seller_cap=8,volume_label="Especial QA 330 cc × 24",
                            volume_min=84,volume_rate=12,volume_enabled=True,
                            recovery_enabled=False,recovery_days=30,recovery_rate=2)
    rows = {}
    items = []
    def add(name, desc, cat, box, count, units, base, requested, excluded=False):
        i=len(items)+1
        rows[i]=dict(name=name,description=desc,category=cat,units_per_box=box,stock=5000,
                     price=1000,net=800,code="QA")
        items.append(Item(id=i,count=count,eligible=units,excluded=excluded,rate=base,
                          requested=requested,price=1000,net=800))
    add("Especial QA","Desechable 330 cc (SEC 24)","Cervezas",24,2016,2016,12,12)
    add("Lager","470 cc (SEC 24)","Cervezas",24,25,24,8,10)
    add("Lager Pack","X 12 lata 350 cc (SEC 2)","Cervezas",2,2,2,8,8)
    add("Extra QA","Lata 450 cc (SEC 6)","Licores",None,6,6,0,0)
    add("Botella","750 cc","Vinos",6,8,8,8,9)
    add("Harina","25 kg","Harinas",1,20,0,0,0)
    add("Oferta QA","500 cc","Bebidas",12,24,0,0,0,True)
    result=_calculate(items,rows,policy)
    assert result["base"]-result["gross"] == 24*20+8*10
    assert result["lines"][1]["gross"] == 22600
    rows[2]["stock"]=24
    with pytest.raises(HTTPException):
        _calculate(items,rows,policy)


def test_client_links_require_repeated_baskets_and_strip_invoice_ids():
    from backend.services.sales_client_tools import _buying_signals
    products = [
        dict(variant_id=i, receipts=ids, last_purchase="2026-12-09", purchases=len(ids),
             last_paid=100, last_units=10, typical_units=10, interval_days=None)
        for i, ids in [(1, [10, 11, 12]), (2, [10, 11]), (3, [12])]
    ]
    result = _buying_signals(products)
    assert result[0]["linked"] == [{"variant": 2, "together": 2}]
    assert result[1]["linked"] == [{"variant": 1, "together": 2}]
    assert "linked" not in result[2]
    assert all("receipts" not in row for row in products + result)


def test_route_fallback_and_affinity_ignore_ubiquitous_products():
    from backend.services.sales_commercial import _aggregate_markets
    rows = [
        dict(client_id=i, city=f"city-{i % 3}", emission_date=day,
             variants=[1, 2, 3] if i < 3 else [1, 4])
        for i in range(9) for day in [1, 2]
    ]
    result = _aggregate_markets(rows)
    assert all(r["city"] == "" and "client_id" not in r for r in result)
    assert {(r["anchor"], r["variant"]) for r in result if "anchor" in r} == {(2, 3), (3, 2)}
    assert all(r["repeat"] == r["buyers"] for r in result if "stores" in r)
    assert not _aggregate_markets(rows[:8])


def test_market_counts_distinct_clients_and_days():
    from backend.services.sales_commercial import _aggregate_markets
    rows = [dict(client_id=i, city="city", emission_date=1, variants=[2, 3] if i < 2 else [2])
            for i in range(5)]
    result = _aggregate_markets(rows * 3)
    assert {r["city"] for r in result} == {"city", ""}
    assert all(r["variant"] == 2 and r["buyers"] == 5 and r["repeat"] == 0 for r in result)


def test_contact_verification_and_review(service):
    from backend.services import sales_contacts as contacts
    from pydantic import ValidationError
    from uuid import uuid4

    migration = (Path(__file__).resolve().parents[1]/"sql"/"078_sales_contacts_PROPOSED.sql").read_text()
    with closing(service()) as conn, conn.cursor() as cur:
        conn.autocommit = True
        cur.execute(migration)
        cur.execute(migration)
    seller, owner = {"id": 2}, {"id": 1}
    if not svc.get_today(seller)["seller"]:
        svc.assign_seller(owner, "vendedor_1", 2, None)
    def fetch():
        return next(r for r in contacts.directory(seller)["items"] if r["id"] == 102)

    with closing(service()) as conn, conn, conn.cursor() as cur:
        cur.execute("UPDATE bsale.rutero SET nombre_fantasia='Phone', company='Comercial QA SpA' WHERE company_id=3 AND bsale_id=102")
    initial = fetch()
    assert initial["name"] == "Phone" and initial["registered_name"] == "Comercial QA SpA"
    values = dict(initial["data"], seller=initial["seller"], version=initial["version"])
    assert not initial["data"]["geo_verified"]
    report = contacts.inbox(owner)
    assert len(report["items"]) == sum(s["total"] for s in report["sellers"])
    assert any(c["id"] == 102 and not c["updated"] for c in report["items"])
    with pytest.raises(ValidationError):
        contacts.Edit(**dict(values, geo_verified=True, lat=None, lon=None))
    values.update(phone="912345678", verified=True, geo_verified=True, person="QA", whatsapp="phone", lat=-42.4, lon=-73.6)
    for input_value in ("9123456789", "91234567", "+56912345678", "91234567x", 912345678):
        with pytest.raises(ValidationError):
            contacts.Edit(**dict(values, phone=input_value))
    with pytest.raises(ValidationError):
        contacts.Edit(**dict(values, alternate=values["phone"]))
    with pytest.raises(HTTPException) as error:
        contacts.update(seller, 102, uuid4(), contacts.Edit(**dict(values,verified=False)))
    assert error.value.status_code == 422
    edit = contacts.Edit(**values)
    with pytest.raises(HTTPException) as error:
        contacts.update(seller, 104, uuid4(), edit)
    assert error.value.status_code == 403
    ticket = uuid4()
    result = contacts.update(seller, 102, ticket, edit)
    from backend.services import sales_client_tools
    listing = contacts.management_clients(owner)
    entry = next(r for r in listing["items"] if r["id"]==102)
    assert entry["verified"] and entry["phone"]==values["phone"]
    detail = sales_client_tools.profile(owner,102,management=True)
    assert detail["client"]["contact"]["phone"]==entry["phone"]
    with pytest.raises(HTTPException):
        sales_client_tools.profile(owner,999999,management=True)
    assert result["registered_name"] == initial["registered_name"]
    assert result["pending"] and result["data"]["verified"]
    report = contacts.inbox(owner)
    assert next(c for c in report["items"] if c["id"] == 102)["data"]["geo_verified"]
    assert next(s for s in report["sellers"] if s["codigo"] == initial["seller"])["complete"] >= 1
    assert contacts.update(seller, 102, ticket, edit) == result
    with pytest.raises(HTTPException) as error:
        contacts.update(seller, 102, uuid4(), edit)
    assert error.value.status_code == 409
    assert len([r for r in contacts.inbox(owner)["edits"] if r["client_id"] == 102]) == 1
    other = uuid4()
    contacts.update(seller, 102, other, contacts.Edit(**dict(values,version=result["version"],note="QA")))
    with pytest.raises(HTTPException) as error:
        contacts.processed(owner, ticket)
    assert error.value.status_code == 409
    assert fetch()["pending"]
    contacts.processed(owner, other)
    assert not fetch()["pending"]
    with closing(service()) as conn, conn, conn.cursor() as cur:
        cur.execute("UPDATE bsale.rutero SET phone='987654321' WHERE company_id=3 AND bsale_id=102")
    assert fetch()["data"]["phone"] == "912345678"
    assert fetch()["data"]["note"] == "QA"


def test_commercial_dashboard_cut_and_distinct_customers():
    from backend.services.sales_orders import dashboard
    from datetime import datetime
    now = datetime(2026, 12, 17, 15, 30)
    def row(day, hour, seller, net):
        at = datetime(2026, 12, day, hour)
        return (1, net, 77, None, seller, at.date(), at)
    rows = [row(17, 10, 80, 100), row(17, 11, 85, 300), row(17, 12, None, 15),
            row(10, 14, 80, 250), row(10, 16, 80, 900), row(14, 9, 80, 200)]
    day = dashboard(rows, now, False)
    assert day["totals"] == dict(orders=2, net=400, customers=1)
    # An OC reissued after its original date must not hide today's chart.
    late = (*rows[3][:6],now)
    view = dashboard(rows[:2]+[late],now,False)
    assert view["trend"][-1] == 400 and not view["previous"]
    assert day["previous"][-1] == 250 and day["excluded"] == 1
    assert dashboard(rows, now, True)["trend"] == [200, 200, 200, 600]
    assert dashboard([row(17, 10, 80, None)], now, False)["totals"]["net"] is None


def test_dashboard_latest_order_per_seller():
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo

    from backend.services.sales_orders import dashboard

    NOW = datetime(2026, 12, 17, 15, 30, tzinfo=ZoneInfo("America/Santiago"))


    def row(seller, day, generated):
        return (1, 100, 77, NOW, seller, NOW.date().replace(day=day), generated)


    def last(rows, weekly=False):
        result = dashboard(rows, NOW, weekly)
        return {r["code"]: r["last_order"] for r in result["items"]}

    rows = [row(80, 17, datetime(2026, 12, 17, 14, 7)),
            row(80, 17, datetime(2026, 12, 17, 9)),
            row(None, 17, datetime(2026, 12, 17, 15)),
            row(85, 16, datetime(2026, 12, 16, 18, 1)),
            row(85, 15, None), row(59, 10, datetime(2026, 12, 10, 12))]
    assert last(rows) == dict(vendedor_1=None, vendedor_2="14:07",
                              vendedor_3=None, vendedor_4=None)
    week = last(rows, True)
    assert week["vendedor_1"] == "16/12 18:01"
    assert week["vendedor_2"] == "17/12 14:07"
    assert week["vendedor_3"] is None


    # Missing, reissued or future OC times must not suggest a stale last order.
    for bad in (None, NOW - timedelta(days=1), NOW + timedelta(minutes=1)):
        rows = [row(80, 17, bad), row(80, 17, datetime(2026, 12, 17, 9)),
                row(89, 17, datetime(2026, 12, 17, 15, 30))]
        assert last(rows)["vendedor_2"] is None
        assert last(rows, True)["vendedor_2"] is None
        assert last(rows)["vendedor_4"] == "15:30"


def test_separate_actions():
    from backend.services.sales_publications import Action, Strategy, effective
    from backend.services.sales_discount_requests import _group, DiscountPolicy
    rules = dict(boxes=list(range(1,11)), bottles=list(range(1,11)), flour=[1], bonus=[1]*9,
                 bonus_label="Extra QA", bonus_cap=1, pack_cap=8, seller_cap=8,
                 volume_label="Sin acción",volume_min=1,volume_rate=1,volume_enabled=False,
                 recovery_enabled=False,recovery_days=40,recovery_rate=2)
    action = dict(variant=321, minimum=10, rate=9)
    args = dict(title="Test", description="QA", starts_on=DAY, ends_on=DAY)
    with pytest.raises(ValueError):
        Strategy(**args, policy=rules, action=action)
    with pytest.raises(ValueError):
        Strategy(**args, policy={**rules,"volume_enabled":True})
    with pytest.raises(ValueError):
        Action(**{**action,"rate":11})
    data = effective(rules, dict(**action, box=24, label="QA 330 cc"))
    assert not rules["volume_enabled"] and data["volume_rate"] == 9
    policy = DiscountPolicy(**rules).model_copy(update=data)
    row = dict(id=321,name="Lager QA",category="Cervezas",description="330 cc",units_per_box=24)
    assert _group(row,policy) == ("volume",24)
    assert _group(dict(row,id=322),policy) == ("boxes",24)


def test_split_legacy_is_atomic(service):
    from backend.services import sales_publications as pub
    from psycopg2.extras import Json
    owner={"id":1}
    rules=dict(boxes=list(range(1,11)), bottles=list(range(1,11)), flour=[1], bonus=[1]*9,
               bonus_label="Extra QA",bonus_cap=1,pack_cap=8,seller_cap=8,
               volume_label="QA",volume_min=5,volume_rate=7,volume_enabled=True,
               recovery_enabled=False,recovery_days=40,recovery_rate=2)
    with closing(service()) as conn, conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE IF NOT EXISTS bsale_raw.stocks(company_id int,office_id int,variant_id int,quantity_available int,api_fetched_at timestamptz)")
        cur.execute("UPDATE bsale.variants SET units_per_box=12 WHERE bsale_id=201")
        cur.execute("""INSERT INTO sales.strategies(title, description,flyer,starts_on,ends_on,seller_codes,
                    highlighted,status,actor_user_id,policy)
                    VALUES('QA','QA','','2031-01-01','2031-01-02','{}',false,'published',1,%s)
                    RETURNING id""",(Json(rules),))
        ident=cur.fetchone()[0]
    change=pub.Split(revision=1,title="General",description="QA",action=dict(variant=201,minimum=5,rate=7))
    result=pub.split_strategy(owner,ident,change)
    assert not result["table"]["policy"]["volume_enabled"]
    assert result["action"]["action"]["variant"]==201
    assert result["action"]["id"]!=ident
    with pytest.raises(HTTPException):
        pub.split_strategy(owner,ident,change)


def test_route_rules_migration_and_confirmation(service):
    from backend.services import route_rules as rr
    migration = (Path(__file__).resolve().parents[1]/"sql"/"079_route_rules_PROPOSED.sql").read_text()
    with closing(service()) as conn, conn.cursor() as cur:
        conn.autocommit=True
        cur.execute("""CREATE TABLE bsale.products_master(id serial PRIMARY KEY, barcode text UNIQUE,
          sku text, product_id bigint, variant_id bigint, product_name text,variant_name text,
          product_type text,companies jsonb,units_per_box int, updated_at timestamptz);
          INSERT INTO bsale.variants VALUES(3,901,301,'Lata QA (SEC 12)','SKU901','00901',NULL);
          INSERT INTO bsale_raw.variants VALUES(3,901,0,null);""")
        cur.execute(migration)
        cur.execute(migration)
        cur.execute("SELECT units_per_box FROM bsale.products_master WHERE barcode='00901'")
        assert cur.fetchall()==[(12,)]
    owner={"id":1}
    def sample(data):
        return next(row for row in data["items"] if row["id"]==901)
    # A regular SKU without a special deal must retain its resolved SEC.
    from psycopg2.extras import RealDictCursor
    with closing(service()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        item = {"id": 901}
        rr.attach(cur, [item], DAY)
        assert item["units_per_box"] == 12 and "special" not in item
        cur.execute("UPDATE bsale.products_master SET units_per_box=6 WHERE barcode='00901'")
        rr.attach(cur, [item], DAY)
        assert item["conflict"] and item["units_per_box"] is None
        conn.rollback()
    assert sample(rr.manage(owner))["mode"]=="pending"
    edit=rr.Change(targets=[dict(id=901,revision=0)],field="mode",value="boxes")
    assert sample(rr.manage(owner,edit))["mode"]=="boxes"
    with pytest.raises(HTTPException) as stale:
        rr.manage(owner,edit)
    assert stale.value.status_code==409
    for revision,value in enumerate(["total","volume","off"],1):
        change=rr.Change(targets=[dict(id=901,revision=revision)],field="restriction",value=value,reason="QA")
        row=sample(rr.manage(owner,change))
        assert row["mode"]=="boxes" and row["restriction"]==(None if value=="off" else value)


def test_recovery_dashboard_and_isolation(service):
    from uuid import uuid4
    from backend.services import sales_recovery as recovery
    from pydantic import ValidationError

    with closing(service()) as conn, conn.cursor() as cur:
        conn.autocommit = True
        folder = Path(__file__).resolve().parents[1]/"sql"
        sql = (folder/"080_sales_recovery.sql").read_text() + (folder/"082_recovery_offline.sql").read_text()
        cur.execute(sql)
        cur.execute(sql)
        cur.execute("""INSERT INTO bsale_raw.documents(company_id,office_id,bsale_id,client_id,
            document_type_id,emission_date,state,total_amount,payload)
            VALUES (3,1,99901,106,6,'2026-10-17',0,100,'{"netAmount":84}'),
                   (3,1,99902,106,9,'2026-11-27',0,20,'{"netAmount":16}')""")
    seller, owner = {"id":2}, {"id":1}
    if not svc.get_today(seller)["seller"]:
        svc.assign_seller(owner, "vendedor_1", 2, None)
    code = svc.get_today(seller)["seller"]["code"]
    def listing():
        return {r["id"]:r for r in recovery.report(owner,code)["items"]}
    report = recovery.report(seller)
    assert report["lost"] == 45 and report["seller"] == code
    assert listing()[106]["days"] == 45 and listing()[106]["net"] == 84
    assert 104 not in listing()
    values = dict(request_id=uuid4(), seller=code, expected_date=DAY, channel="whatsapp",
                  status="done", reason="Precio", note="Ejemplo", follow_up=DAY)
    with pytest.raises(ValidationError):
        recovery.Result(**dict(values,status="not_done"))
    body = recovery.Result(**values)
    with pytest.raises(HTTPException) as denied:
        recovery.record(seller,104,body)
    assert denied.value.status_code == 404
    for _ in range(2):
        assert recovery.record(seller,106,body)["saved"]
    assert listing()[106]["contact"]["reason"] == "Precio"
    from backend.services import sales_client_tools
    history = sales_client_tools.profile(owner,106,management=True)["history"]
    assert sum(h["reason"]=="Precio" for h in history) == 1
    with closing(service()) as conn, conn, conn.cursor() as cur:
        cur.execute("UPDATE bsale_raw.documents SET emission_date=%s WHERE bsale_id=99901",(DAY,))
    assert 106 not in listing()
    with pytest.raises(HTTPException) as conflict:
        recovery.record(seller,106,recovery.Result(**dict(values,note="Otro")))
    assert conflict.value.status_code == 409


def test_recovery_board_purchase_days_and_credits(service):
    from backend.services.sales_recovery import board
    def rows():
        return {r["id"]:r for r in board({"id":1})["items"]}
    with closing(service()) as conn, conn, conn.cursor() as cur:
        cur.execute("""INSERT INTO bsale_raw.sales_sync_windows
            SELECT 3,1,k,day::date,'complete' FROM generate_series('2026-06-04'::date,
            '2026-08-31'::date,interval '1 day') day CROSS JOIN unnest(ARRAY[1,6,9]) k""")
        cur.execute("""INSERT INTO bsale_raw.documents(company_id,office_id,bsale_id,client_id,
            document_type_id,emission_date,state,total_amount,payload)
            VALUES (3,1,99001,103,6,'2026-11-16',0,100,'{"netAmount":80}'),
                   (3,1,99002,103,6,'2026-11-16',0,200,'{"netAmount":160}'),
                   (3,1,99003,103,1,'2026-11-24',0,300,'{"netAmount":240}'),
                   (3,1,99004,103,9,'2026-11-30',0,50,'{"netAmount":40}')""")
        conn.commit()
        result=rows()
        assert 101 not in result  # active OC
        assert 106 not in result  # purchased today
        row=result[103]
        assert row["days"]==7 and row["average_days"]==8 and row["estimate"]==220
        assert row["visits"]==2 and not {"rut","note","phone"} & row.keys()
        cur.execute("UPDATE bsale_raw.documents SET payload='{}' WHERE bsale_id=99002")
        conn.commit()
        assert rows()[103]["estimate"] is None
        cur.execute("UPDATE bsale_raw.documents SET state=1 WHERE bsale_id=99003")
        conn.commit()
        assert rows()[103]["average_days"] is None


def test_assignment_window():
    from datetime import datetime,timedelta,timezone
    from backend.services.recovery_assignments import evaluate
    start=datetime(2026,12,1,15,tzinfo=timezone.utc)
    end=start+timedelta(days=14)
    contact=start+timedelta(minutes=5)
    task=dict(assigned_at=start,deadline=end)
    def touch(at,status="done"):
        return dict(at=at,status=status)
    def sale(at,kind=6,net=150):
        return dict(at=at,day=at.date(),kind=kind,net=net)
    def run(touches,docs):
        return evaluate(task,touches,docs,end)
    assert run([],[])["status"]=="expired"
    assert run([touch(start-timedelta(seconds=1))],[sale(contact)])["status"]=="unassisted"
    assert run([touch(contact)],[sale(start+timedelta(seconds=1))])["status"]=="unassisted"
    assert run([touch(contact)],[sale(end)])["status"]=="expired"
    assert run([touch(contact)],[dict(sale(contact),at=None)])["status"]=="review"
    assert run([touch(contact,"not_done")],[sale(end-timedelta(days=1))])["status"]=="unassisted"
    result=run([touch(contact),touch(contact+timedelta(minutes=1),"not_done")],
        [sale(contact+timedelta(hours=1)),sale(contact+timedelta(hours=2)),
         sale(contact+timedelta(days=3)),sale(contact+timedelta(days=4),9,20)])
    assert result["status"]=="recovered" and result["net"]==280 and result["attempts"]==2


def test_assignment_isolation_and_automatic_recovery(service):
    from backend.services import recovery_assignments as tasks
    from datetime import datetime,timedelta,timezone
    with closing(service()) as conn, conn.cursor() as cur:
        conn.autocommit=True
        sql=(Path(__file__).resolve().parents[1]/"sql"/"081_sales_recovery_assignments.sql").read_text()
        cur.execute(sql)
        cur.execute(sql)
    owner={"id":1}
    seller={"id":2}
    code=svc.get_today(seller)["seller"]["code"]
    def batch(code):
        return tasks.Selection(items=[dict(id=103,seller=code)])
    with pytest.raises(HTTPException) as denied:
        tasks.assign(owner,batch("other"))
    assert denied.value.status_code==409
    assert tasks.assign(owner,batch(code))["assigned"]==1
    with pytest.raises(HTTPException) as duplicate:
        tasks.assign(owner,batch(code))
    assert duplicate.value.status_code==409
    assert tasks.tracking(seller)["items"][0]["client_id"]==103
    with closing(service()) as conn, conn, conn.cursor() as cur:
        now=datetime.now(timezone.utc)
        start=now-timedelta(hours=2)
        cur.execute("UPDATE sales.recovery_assignments SET assigned_at=%s,deadline=%s",
                    (start,start+timedelta(days=14)))
        at=now-timedelta(minutes=5)
        cur.execute("""INSERT INTO bsale_raw.documents(company_id,office_id,bsale_id,client_id,
            document_type_id,emission_date,state,total_amount,payload)
            VALUES (3,1,99991,103,6,%s,0,150,jsonb_build_object('generationDate',%s,'netAmount',120))""",
            (at.astimezone(tasks.CHILE).date(),int(at.timestamp())))
        conn.commit()
        def report():
            return tasks.tracking(owner,management=True)["items"][0]
        assert report()["status"]=="unassisted"
        cur.execute("""INSERT INTO sales.phone_contacts(request_id,company_id,seller_code,actor_user_id,
            client_bsale_id,work_date,status,recorded_at) VALUES(gen_random_uuid(),3,%s,2,103,%s,'done',%s)""",
            (code,at.astimezone(tasks.CHILE).date(),at-timedelta(minutes=1)))
        conn.commit()
        result=report()
        assert result["net"]==120 and result["status"]=="recovered"
        assert tasks.tracking(seller)["items"]==[]
        cur.execute("UPDATE bsale_raw.documents SET state=1 WHERE bsale_id=99991")
        conn.commit()
        assert report()["status"]=="open"
        cur.execute("UPDATE bsale.rutero SET vendedor='vendedor_2' WHERE bsale_id=103")
        conn.commit()
        assert not report()["on_route"] and not tasks.tracking(seller)["items"]


def test_offline_recovery_replay_and_retry(service,monkeypatch):
    from datetime import datetime, timedelta, timezone
    from uuid import uuid4
    from pydantic import ValidationError
    from backend.services import sales_recovery as recovery
    seller={"id":2}
    code=svc.get_today(seller)["seller"]["code"]
    at=datetime(2026,11,30,19,tzinfo=timezone.utc)
    # Freeze the test clock independently of the day CI is run.
    class Clock(datetime):
        @classmethod
        def now(cls,tz=None):
            return at+timedelta(days=1)
    monkeypatch.setattr(recovery,"datetime",Clock)
    values=dict(request_id=uuid4(),seller=code,expected_date=at.date(),
                occurred_at=at,channel="telefonico",status="not_done",reason="No responde",
                note="",follow_up=DAY,follow_up_at=at+timedelta(hours=20))
    with pytest.raises(ValidationError):
        recovery.Result(**dict(values,follow_up_at=at))
    with pytest.raises(ValidationError):
        recovery.Result(**dict(values,status="not_done",reason="Pedido tomado"))
    body=recovery.Result(**values)
    for _ in range(2):
        assert recovery.record(seller,101,body)["saved"]
    with closing(service()) as conn,conn.cursor() as cur:
        cur.execute("""SELECT recorded_at,follow_up_at,received_at IS NOT NULL
            FROM sales.recovery_contacts WHERE request_id=%s""",(str(body.request_id),))
        assert cur.fetchall()==[(at,values["follow_up_at"],True)]
    with pytest.raises(HTTPException) as conflict:
        recovery.record(seller,101,recovery.Result(**dict(values,note="cambio")))
    assert conflict.value.status_code==409
    order=recovery.Result(**dict(values,request_id=uuid4(),status="done",reason="Pedido tomado",
                                 follow_up=None,follow_up_at=None))
    assert recovery.record(seller,101,order)["saved"]


def test_opportunities_active_portfolio_and_confirmed_units(service, monkeypatch):
    """Synthetic 84-day series, independent of seasonal fixtures in this module."""
    from datetime import timedelta
    from backend.services import sales_opportunities as opportunities
    day = date(2028, 4, 1)
    monkeypatch.setattr(svc, "today", lambda: day)
    if not svc.get_today({"id": 2})["seller"]:
        svc.assign_seller({"id": 1}, "vendedor_1", 2, None)

    with closing(service()) as conn, conn.cursor() as cur:
        conn.autocommit = True
        cur.execute("""
            ALTER TABLE bsale_raw.documents ADD COLUMN details_count int DEFAULT 1;
            ALTER TABLE bsale_raw.document_details ADD COLUMN bsale_id bigint,
                ADD COLUMN related_detail_id bigint;
            CREATE SCHEMA IF NOT EXISTS distribuidora;
            CREATE TABLE IF NOT EXISTS distribuidora.documents(company_id int,office_id int,client_id int,
                document_type_id int,state int,emission_date timestamp);
            INSERT INTO bsale_raw.sales_sync_windows
                SELECT 3,1,k,date '2028-04-01'-i,'complete' FROM generate_series(1,84) i
                CROSS JOIN unnest(ARRAY[1,6,9,10,25]) k;
            INSERT INTO bsale.rutero(company_id,bsale_id,nombre_fantasia,city,vendedor,activo)
                SELECT 3,i,'Local QA '||i,CASE WHEN i=803 THEN ' MELINKA ' ELSE 'Ciudad QA' END,
                    CASE WHEN i=802 THEN 'vendedor_2' ELSE 'vendedor_1' END,i<>804
                FROM generate_series(801,808) i;
            INSERT INTO bsale.products VALUES(3,810,401,'Marca QA'),(3,811,401,'Otra QA');
            INSERT INTO bsale.variants VALUES
                (3,821,810,'Lata (SEC 12)','A','81001',12),
                (3,822,810,'Botella (SEC 6)','B','81002',6),
                (3,823,811,'Bolsa (SEC 1)','C','81003',1);
            INSERT INTO bsale_raw.variants VALUES(3,821,0,NULL),(3,822,0,NULL),(3,823,0,NULL);
            INSERT INTO bsale_raw.documents(company_id,office_id,bsale_id,client_id,document_type_id,
                emission_date,state,payload,number)
                SELECT 3,1,c*100+i,c,6,date '2028-04-01'-i,0,
                    jsonb_build_object('netAmount',CASE WHEN i>56 THEN 150 WHEN i>28 THEN 100
                    WHEN c IN (805,806) THEN 400 ELSE 210 END),c*100+i
                FROM generate_series(801,808) c CROSS JOIN unnest(ARRAY[84,57,56,35,29,1]) i
                WHERE NOT (c=808 AND i=1);
            INSERT INTO bsale_raw.document_details
                SELECT 3,bsale_id,CASE WHEN bsale_id%100<>1 THEN 821 WHEN client_id=805 THEN 822
                    WHEN client_id IN (802,806) THEN 821 ELSE 823 END,
                    'a',CASE WHEN bsale_id%100=1 THEN 6 ELSE 12 END,'{}',bsale_id,NULL
                FROM bsale_raw.documents WHERE client_id BETWEEN 801 AND 808;
            INSERT INTO distribuidora.documents(company_id,office_id,client_id,document_type_id,state,emission_date)
                VALUES (3,1,802,33,0,'2028-04-01 17:00'),(3,1,801,33,1,'2028-04-01'),
                       (3,2,801,33,0,'2028-04-01'),(3,1,801,33,0,'2028-04-02');
            INSERT INTO bsale_raw.documents(company_id,office_id,bsale_id,client_id,document_type_id,
                emission_date,state,payload,number) VALUES
                (3,1,91000,801,9,'2028-03-31',0,'{"netAmount":60}',91000),
                (3,1,91001,801,10,'2028-03-04',0,'{"netAmount":25}',91001),
                (3,1,91002,801,25,'2028-03-05',0,'{"netAmount":20}',91002),
                (3,1,91003,801,25,'2028-03-06',0,'{"netAmount":25}',91003),
                (3,1,91004,801,6,'2028-04-01',0,'{"netAmount":900}',91004),
                (3,1,91005,801,6,'2028-03-29',1,'{"netAmount":900}',91005),
                (3,2,91006,801,6,'2028-03-29',0,'{"netAmount":900}',91006);
            INSERT INTO bsale_raw.document_details VALUES
                (3,91000,821,'a',24,'{}',91000,NULL),(3,91001,823,'a',1,'{}',91001,91003),
                (3,91002,823,'a',1,'{}',91002,NULL),(3,91003,823,'a',1,'{}',91003,NULL),
                (3,80101,821,'stale',72,'{}',99998,NULL);
            UPDATE bsale_raw.documents SET details_complete=false WHERE bsale_id=80701;
        """)
        folder = Path(__file__).resolve().parents[1]/"sql"
        for migration in ("083_sales_commercial.sql", "084_sales_manual_receipts.sql"):
            cur.execute((folder/migration).read_text())
        cur.execute("""
            INSERT INTO bsale_raw.sales_nc_flags VALUES(3,1,91000,'a',true,false);
            INSERT INTO bsale_raw.sales_report_precision
                VALUES(3,1,91002,'a',15,15,repeat('a',64)),(3,1,91001,'old',700,700,repeat('a',64));
        """)

        def report():
            return opportunities.report({"id": 2})

        board = opportunities.report({"id": 1}, management=True)
        assert board["through"] == day-timedelta(days=1)
        assert all(board[key] for key in ("complete","supplementary_complete","baseline_complete",
                                          "orders_complete","products_complete"))
        assert board["omitted_products"] == 1
        items = {row["id"]: row for row in board["items"]}
        assert set(items) == {801, 802, 806, 807}  # exclude island, inactive, substitution, lapsed
        assert items[802]["ordered_today"] and not items[801]["ordered_today"]
        assert items[802]["risk"] and items[802]["sustained"]  # exactly 30%
        assert not items[806]["risk"] and items[806]["products"][0]["status"] == "down"
        assert items[806]["products"][0]["recent_units"] == 6
        assert items[807]["products"] == []
        assert items[801]["recent_net"] == 190 and items[801]["before_net"] == 300
        assert (items[801]["before_days"],items[801]["recent_days"]) == (3,3)
        change, = items[801]["products"]
        assert (change["status"],change["before_units"],change["recent_units"]) == ("lost",36,0)
        assert change["units_per_box"] == 12 and change["category"] == "Bebidas"
        assert change["last_purchase"] == day-timedelta(days=29)
        own = report()
        assert own["seller"] == "vendedor_1" and {r["id"] for r in own["items"]} == {801,806,807}
        for uid in (4,5,6,7):
            with pytest.raises(HTTPException):
                opportunities.report({"id":uid})
        cur.execute("UPDATE bsale_raw.sales_nc_flags SET price_adjustment=false WHERE document_id=91000")
        assert next(r for r in report()["items"] if r["id"]==801)["products"] == []
        cur.execute("UPDATE bsale_raw.sales_nc_flags SET version_hash='other' WHERE document_id=91000")
        assert report()["omitted_products"] == 2
        cur.execute("UPDATE bsale_raw.sales_sync_windows SET status='pending' WHERE emission_date='2028-01-08'")
        partial = report()
        assert not partial["baseline_complete"] and not any(r["sustained"] for r in partial["items"])
        assert partial["complete"] and not partial["supplementary_complete"]
        cur.execute("UPDATE bsale_raw.sales_sync_windows SET status='pending' WHERE emission_date='2028-03-31'")
        assert not report()["complete"] and report()["items"] == []


def test_phone_only_progress_and_legacy_pending_changes(service):
    """Verifying a number is independent of location and of the manual Bsale queue."""
    from uuid import uuid4
    from pydantic import ValidationError
    from backend.services import sales_contacts as contacts

    seller, owner = {"id": 2}, {"id": 1}
    if not svc.get_today(seller)["seller"]:
        svc.assign_seller(owner, "vendedor_1", 2, None)
    with closing(service()) as conn, conn.cursor() as cur:
        conn.autocommit = True
        cur.execute((Path(__file__).resolve().parents[1]/"sql"/"078_sales_contacts_PROPOSED.sql").read_text())
        cur.execute("""
            INSERT INTO bsale.rutero(company_id,bsale_id,nombre_fantasia,vendedor,activo,phone)
            VALUES (3,9201,'Nuevo A','vendedor_1',true,'+56 9 0000 0001'),
                   (3,9202,'Nuevo B','vendedor_1',true,NULL)
        """)

    def row(client):
        return next(c for c in contacts.directory(seller)["items"] if c["id"] == client)

    def phone_edit(c, **updates):
        data = {k: v for k, v in c["data"].items() if k not in ("lat", "lon", "geo_verified")}
        data.update(updates)
        return contacts.Edit(seller=c["seller"], version=c["version"], **data)

    def report():
        inbox = contacts.inbox(owner)
        counts = next(s for s in inbox["sellers"] if s["codigo"] == "vendedor_1")
        assert counts["complete"] == counts["verified"]
        for c in inbox["items"]:
            if c["id"] in (9201, 9202) and c["updated"]:
                latest, = [e for e in inbox["edits"] if e["client_id"] == c["id"] and e["latest"]]
                assert (c["phone_pending"], c["geo_pending"]) == (latest["phone_pending"], latest["geo_pending"])
        return counts, {c["id"]: c for c in inbox["items"]}

    before, clients = report()
    assert not clients[9201]["data"]["verified"]  # A valid number is not a confirmation.
    for malformed in (dict(lat=None), dict(lon=-73.5), dict(geo_verified=False)):
        with pytest.raises(ValidationError):
            phone_edit(row(9201), **malformed)
    edit = phone_edit(row(9201), verified=True)
    ticket = uuid4()
    saved = contacts.update(seller, 9201, ticket, edit)
    assert contacts.update(seller, 9201, ticket, edit) == saved
    assert saved["data"]["verified"] and saved["data"]["lat"] is None and not saved["pending"]
    after, _ = report()
    assert after["complete"] == before["complete"] + 1
    assert after["geo_verified"] == before["geo_verified"]

    # An earlier device can still send its original queued location update.
    legacy = phone_edit(row(9202), lat=-42.3, lon=-73.5, geo_verified=True)
    contacts.update(seller, 9202, uuid4(), legacy)
    counts, clients = report()
    assert counts["complete"] == after["complete"]
    assert clients[9202]["geo_pending"] and not clients[9202]["phone_pending"]
    change = phone_edit(row(9202), phone="900000002", verified=True, whatsapp="phone")
    saved = contacts.update(seller, 9202, uuid4(), change)
    assert (saved["data"]["lat"], saved["data"]["lon"], saved["data"]["geo_verified"]) == (-42.3, -73.5, True)
    ticket = uuid4()
    contacts.update(seller, 9202, ticket, phone_edit(saved, note="Prueba"))
    counts, clients = report()
    assert clients[9202]["geo_pending"] and clients[9202]["phone_pending"]
    assert counts["complete"] == after["complete"] + 1
    contacts.processed(owner, ticket)
    ticket = uuid4()
    contacts.update(seller, 9202, ticket, phone_edit(row(9202), alternate="900000003"))
    _, clients = report()
    assert clients[9202]["phone_pending"] and not clients[9202]["geo_pending"]
    contacts.processed(owner, ticket)
    _, clients = report()
    assert not clients[9202]["phone_pending"] and not clients[9202]["geo_pending"]


def test_coverage_current_portfolio_distinct_purchase_days(service, monkeypatch):
    from backend.services import sales_coverage

    owner = {"id": 1}
    day = date(2030, 1, 15)
    monkeypatch.setattr(svc, "today", lambda: day)
    with closing(service()) as conn, conn.cursor() as cur:
        conn.autocommit = True
        cur.execute("""ALTER TABLE bsale_raw.document_details
                       ADD COLUMN IF NOT EXISTS bsale_id bigint,
                       ADD COLUMN IF NOT EXISTS related_detail_id bigint""")
        folder = Path(__file__).resolve().parents[1]/"sql"
        for script in ("078_sales_contacts_PROPOSED.sql", "084_sales_manual_receipts.sql"):
            cur.execute((folder/script).read_text())
        cur.execute("""
            INSERT INTO bsale.vendedores_app VALUES ('coverage_qa','QA',true,'vendedor');
            INSERT INTO bsale.rutero(company_id,bsale_id,vendedor,activo,city,tipo_atencion,dia_extra) VALUES
                (3,9301,' COVERAGE_QA ',true,' Melinka ','telefonico',NULL),
                (3,9302,'coverage_qa',true,NULL,'terreno','sabado'),
                (3,9303,'coverage_qa',true,'Ciudad','terreno',NULL),
                (3,9304,'coverage_qa',false,NULL,NULL,NULL),
                (1,9305,'coverage_qa',true,NULL,NULL,NULL);
            INSERT INTO sales.contact_edits
                (ticket,company_id,client_id,seller_code,author,fingerprint,before_data,after_data,overrides,pending)
                VALUES ('33333333-2222-1111-0000-000000000009',3,9301,'coverage_qa',1,
                        'QA','{}','{"phone":"900000003"}','{"phone":"900000003"}',true);
            INSERT INTO bsale_raw.sales_sync_windows
                SELECT 3,1,k,'2029-10-01'::date+i,'complete' FROM generate_series(0,105) i
                CROSS JOIN unnest(ARRAY[1,6,9,10,25]) k;
            INSERT INTO bsale_raw.documents(company_id,office_id,bsale_id,client_id,document_type_id,
                emission_date,state,total_amount,number) VALUES
                (3,1,9401,9301,6,'2029-09-30',0,10,9401),
                (3,1,9402,9301,6,'2029-10-01',0,10,9402),
                (3,1,9403,9301,1,'2029-10-01',0,10,9403),
                (3,1,9404,9301,10,'2029-12-16',0,10,9404),
                (3,1,9405,9301,25,'2029-12-17',0,10,9405),
                (3,1,9406,9301,25,'2029-12-29',0,10,9406),
                (3,1,9407,9301,6,'2030-01-15',0,10,9407),
                (3,1,9408,9301,6,'2030-01-16',0,10,9408),
                (3,1,9409,9302,9,'2030-01-10',0,10,9409),
                (3,1,9410,9302,6,'2030-01-10',0,0,9410),
                (3,1,9411,9302,6,'2030-01-10',1,10,9411),
                (3,4,9412,9302,6,'2030-01-10',0,10,9412),
                (1,1,9413,9302,6,'2030-01-10',0,10,9413),
                (3,1,9415,9301,9,'2030-01-11',0,10,9415);
            UPDATE bsale_raw.documents SET payload='{"netAmount":8}'
                WHERE bsale_id BETWEEN 9401 AND 9415 AND client_id=9301;
            INSERT INTO bsale_raw.sales_report_precision VALUES
                (3,1,9402,'a',10,7.5,repeat('a',64)),(3,1,9403,'old',100,80,repeat('a',64));
            INSERT INTO bsale_raw.document_details(company_id,document_id,bsale_id,quantity,related_detail_id)
                VALUES(3,9405,9405,1,NULL),(3,9406,9406,1,NULL),(3,9407,9407,1,9406);
        """)

        report = sales_coverage.report(owner, "coverage_qa")
        assert report["cutoff"] == day and report["start"] == date(2029, 10, 1)
        assert report["in_progress"] and report["supplementary_complete"]
        assert report["closed"] == report["expected"] == 106
        clients = {c["id"]: c for c in report["items"]}
        assert set(clients) == {9301, 9302, 9303}
        a = clients[9301]
        assert a["city"] == "Melinka" and a["phone_only"] and a["has_phone"]
        assert "phone" not in a
        assert a["net"] == 31.5  # five purchases, one NC, precision only for the current revision
        assert clients[9302]["net"] is None and clients[9303]["net"] == 0
        assert (a["days"], a["months"], a["days30"]) == (4, 3, 2)
        assert (a["last"], a["previous"]) == (day, date(2029, 12, 17))
        assert clients[9302]["day"] == "Sabado" and not clients[9302]["has_phone"]
        for cid in (9302, 9303):
            assert clients[cid]["days"] == 0
            assert clients[cid]["last"] is clients[cid]["previous"] is None

        # A duplicate folio outside this seller's portfolio invalidates both manual receipts.
        cur.execute("""
            INSERT INTO bsale_raw.documents(company_id,office_id,bsale_id,client_id,document_type_id,
                emission_date,state,total_amount,number) VALUES (3,1,9414,104,10,'2029-12-18',0,10,9404);
            UPDATE bsale_raw.sales_sync_windows SET status='pending'
                WHERE emission_date='2030-01-14' AND document_type_id=6;
        """)
        past = sales_coverage.report(owner, "coverage_qa", date(2030, 1, 14))
        assert not past["in_progress"] and not past["supplementary_complete"]
        assert (past["closed"], past["expected"]) == (105, 106)
        backdated = next(r for r in past["items"] if r["id"] == 9301)
        assert backdated["days"] == 2 and backdated["net"] is None
        for user, code, cutoff, status in (({"id": 2}, "coverage_qa", None, 403),
                                            (owner, "vendedor_3", None, 404),
                                            (owner, "chofer_1", None, 404),
                                            (owner, "coverage_qa", date(2030, 1, 16), 422)):
            with pytest.raises(HTTPException) as err:
                sales_coverage.report(user, code, cutoff)
            assert err.value.status_code == status
