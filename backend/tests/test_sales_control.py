"""Synthetic inventory. Opt into an isolated local PostgreSQL cluster only."""
import os
from pathlib import Path
from contextlib import closing
from datetime import date
from decimal import Decimal
from unittest.mock import Mock
import psycopg2
import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from backend.routers import sales_control as sc


def test_requires_management_and_company(monkeypatch):
    app = FastAPI()
    app.include_router(sc.router)
    conn = Mock(side_effect=AssertionError("unexpected connection"))
    monkeypatch.setattr(sc, "get_connection", conn)

    def denied():
        raise HTTPException(403)

    app.dependency_overrides[sc.require_management_access] = denied
    client = TestClient(app)
    assert client.get("/analytics/sales-control").status_code == 403
    conn.assert_not_called()


@pytest.mark.skipif(os.getenv("LQ_CONTROL_QA")!="1",reason="local disposable cluster")
def test_inventory_and_missing_days(monkeypatch):
    def connect():
        return psycopg2.connect(host="127.0.0.1",port=55433,user="lq_qa",dbname="postgres",connect_timeout=3)
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        cur.execute("SELECT to_regnamespace('bsale_raw')")
        assert cur.fetchone()==(None,)
        cur.execute("""
            CREATE SCHEMA bsale_raw;
            CREATE TABLE bsale_raw.document_types(company_id int,bsale_id int,payload jsonb,missing_since timestamptz);
            INSERT INTO bsale_raw.document_types
                SELECT c,k,jsonb_build_object('name','Tipo '||k,'use',0,'state',0,'isSalesNote',sn),d
                FROM (VALUES (3,10,0,NULL::timestamptz),(3,15,0,NULL),(3,33,1,NULL),
                             (4,27,0,NULL),(3,31,0,now())) a(c,k,sn,d);
            CREATE TABLE bsale_raw.sales_sync_windows(id int,company_id int,office_id int,
              emission_date date,document_type_id int,status text,expected_count int,
              completed_at timestamptz,manifest_checked_at timestamptz);
            CREATE TABLE bsale_raw.documents(company_id int,office_id int,emission_date date,
              document_type_id int,bsale_id int,number int,state int,total_amount numeric,
              details_complete boolean,client_id int,payload jsonb,missing_since timestamptz);
            CREATE TABLE bsale_raw.sales_sync_documents(window_id int,document_id int,active boolean,
              status text,expected_state int,expected_amount numeric,expected_client_id int);
            INSERT INTO bsale_raw.sales_sync_windows SELECT k,3,1,'2025-01-01',k,'complete',
              CASE k WHEN 1 THEN 2 WHEN 9 THEN 1 ELSE 0 END,now(),now() FROM unnest(ARRAY[1,6,9]) k;
            INSERT INTO bsale_raw.documents VALUES
              (3,1,'2025-01-01',1,10,30,0,119,true,7,'{"netAmount":100}',NULL),
              (3,1,'2025-01-01',1,11,31,1,300,true,7,'{}',NULL),
              (3,4,'2025-01-01',1,12,32,0,300,true,7,'{}',NULL),
              (4,1,'2025-01-01',1,13,33,0,300,true,7,'{}',NULL),
              (3,1,'2025-01-01',1,14,34,0,300,true,7,'{}',now()),
              (3,1,'2025-01-01',9,15,35,0,0,true,7,'{"netAmount":"0"}',NULL),
              (3,1,'2025-01-03',6,16,36,0,200,false,7,'{"netAmount":"?"}',NULL);
            INSERT INTO bsale_raw.sales_sync_documents VALUES
              (1,10,true,'complete',0,119,7),(1,11,true,'complete',1,300,7),
              (9,15,true,'complete',0,0,7),(1,99,false,'error',0,119,7);
        """)
        cur.execute("""ALTER TABLE bsale_raw.documents ADD COLUMN version_hash text DEFAULT 'test';
            CREATE TABLE bsale_raw.document_details(company_id int,document_id int,bsale_id int,
                related_detail_id int,quantity numeric);
            INSERT INTO bsale_raw.document_details VALUES (3,10,101,0,20),(3,15,102,101,10);""")
        migration=(Path(__file__).parents[1]/"sql/083_sales_commercial.sql").read_text()
        cur.execute(migration)
        cur.execute(migration)
        manual=(Path(__file__).parents[1]/"sql/084_sales_manual_receipts.sql").read_text()
        cur.execute(manual)
        cur.execute(manual)
        snap=sc.snapshot(conn,date(2025,1,3))
        assert snap["untracked_types"]==[{"id":15,"name":"Tipo 15"}]
        rows=snap["rows"]
        assert len(rows)==15 and rows[-2]["kind"]==10
        assert rows[-2]["status"] is None
        assert rows[1]["net"] is None and rows[1]["incomplete"]==1
        assert all(r["status"] is None for r in rows[5:10])
        bill,empty,credit=rows[-5:-2]
        assert (bill["docs"],bill["gross"],bill["net"],bill["stored"],bill["mismatch"])==(1,119,100,2,0)
        assert empty["status"]=="complete" and empty["docs"]==0 and credit["zeros"]==[35]
        assert credit["unknown_units"]==1 and credit["pending_numbers"]==[35] and bill["units"]==20
        cur.execute("""INSERT INTO bsale_raw.sales_nc_flags VALUES (3,1,15,'test',true,false);
            INSERT INTO bsale_raw.documents VALUES
              (3,1,'2025-01-02',25,20,40,0,119,true,7,'{"netAmount":100}',NULL,'test'),
              (3,1,'2025-01-02',25,21,41,0,119,true,7,'{"netAmount":100}',NULL,'test');
            INSERT INTO bsale_raw.document_details VALUES (3,20,201,0,20),(3,21,202,0,20),(3,16,301,201,20);""")
        result=sc.snapshot(conn,date(2025,1,3))["rows"]
        assert result[-3]["adjustments"]==1 and result[-3]["units"]==0
        assert result[-6]["docs"]==1 and result[-6]["linked"]==1 and result[-6]["gross"]==119
        cur.execute("UPDATE bsale_raw.document_details SET quantity=1 WHERE document_id=16")
        assert sc.snapshot(conn,date(2025,1,3))["rows"][-6]["review"]==1
        cur.execute("UPDATE bsale_raw.document_details SET related_detail_id=999 WHERE document_id IN (16,20)")
        assert sc.snapshot(conn,date(2025,1,3))["rows"][-6]["review"]==1
        cur.execute("UPDATE bsale_raw.documents SET state=1 WHERE bsale_id=16")
        cur.execute("UPDATE bsale_raw.sales_nc_flags SET price_adjustment=false")
        result=sc.snapshot(conn,date(2025,1,3))["rows"]
        assert result[-6]["docs"]==2 and result[-3]["units"]==10
        cur.execute("UPDATE bsale_raw.sales_sync_documents SET document_id=50 WHERE document_id=10")
        assert sc.snapshot(conn,date(2025,1,3))["rows"][-5]["mismatch"]==1
        # Same folio across types is legitimate. A redeemed voucher is not a second sale.
        cur.execute("""INSERT INTO bsale_raw.documents VALUES
             (3,1,'2025-01-01',10,22,30,0,119,true,7,'{"netAmount":100}',NULL,'v1');
             INSERT INTO bsale_raw.document_details VALUES (3,22,401,202,20);
             INSERT INTO bsale_raw.sales_report_precision
             VALUES (3,1,10,'test',118.654321,99.912345,repeat('a',64),now());""")
        result=sc.snapshot(conn,date(2025,1,3))["rows"]
        assert result[-6]["docs"]==1 and result[-6]["linked"]==1
        assert result[-2]["docs"]==1 and result[-2]["gross"]==result[-2]["commercial_gross"]==119
        bill=result[-5]
        assert (bill["precision_docs"],bill["stale_precision"])==(1,0)
        assert bill["gross"]==119 and bill["commercial_gross"]==Decimal("118.654321")
        assert bill["net"]==100 and bill["commercial_net"]==Decimal("99.912345")
        cur.execute("""UPDATE bsale_raw.documents SET version_hash='new' WHERE bsale_id=10;
            INSERT INTO bsale_raw.documents VALUES
             (3,1,'2025-01-02',10,23,30,0,119,true,7,'{"netAmount":100}',NULL,'v2');""")
        result=sc.snapshot(conn,date(2025,1,3))["rows"]
        assert result[-5]["commercial_gross"]==119 and result[-5]["stale_precision"]==1
        for duplicate in (result[-2],result[-7]):
            assert duplicate["review"]==1 and duplicate["pending_numbers"]==[30]
            assert duplicate["docs"]==duplicate["commercial_gross"]==0
        conn.commit()
    app = FastAPI()
    app.include_router(sc.router)
    app.dependency_overrides[sc.require_management_access] = lambda: {"id":7}
    monkeypatch.setattr(sc, "get_connection", connect)
    monkeypatch.setattr(sc.sales_journey, "today", lambda: date(2025,1,3))
    check = Mock(side_effect=HTTPException(403))
    monkeypatch.setattr(sc.sales_journey, "_scope", check)
    client = TestClient(app)
    assert client.get("/analytics/sales-control").status_code == 403
    check.side_effect = None
    response = client.get("/analytics/sales-control")
    assert response.status_code == 200
    assert response.headers["cache-control"] == "private, no-store"
    assert response.json()["rows"][-5]["net"] == 100
    assert check.call_args.args[1] == 7 and check.call_args.kwargs == {"seller":False}
