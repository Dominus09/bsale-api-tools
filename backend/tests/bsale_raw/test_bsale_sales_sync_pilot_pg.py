"""Real PostgreSQL disposable QA. No access to live Bsale or production DB."""
from contextlib import closing
from datetime import date,datetime,timezone
from decimal import Decimal
import os
from pathlib import Path

import psycopg2
import pytest

from backend.jobs.audit_bsale_sales import Header
from backend.services.bsale_raw import sales_sync as m
from backend.services.bsale_raw.core.document_bundle import build_header,build_child_rows,make_bundle
from backend.services.bsale_raw.core.document_engine import document_pipeline_spec
from backend.services.bsale_raw.core.snapshot import FetchedItem,Snapshot,SnapshotValidationError
from backend.tests.bsale_raw.test_bsale_raw_document_point import header,detail,seller

DAY=date(2026,11,30)
TS=int(datetime(2026,11,30,tzinfo=timezone.utc).timestamp())
SQL=Path(__file__).resolve().parents[2]/"sql"/"bsale_raw"


@pytest.fixture
def conn():
    if os.environ.get("LQ_SALES_RAW_PG_QA")!="1":
        pytest.skip("Isolated PG QA opt-in required")
    db=psycopg2.connect(host="127.0.0.1",port=55433,dbname="lq_sales_raw_qa",
                        user="lq_qa",password="qa_only_not_production",connect_timeout=5)
    try:
        with db,db.cursor() as cur:
            cur.execute("SELECT current_database()")
            assert cur.fetchone()[0]=="lq_sales_raw_qa"
            cur.execute("DROP SCHEMA IF EXISTS bsale_raw CASCADE")
            cur.execute("DROP SCHEMA IF EXISTS bsale CASCADE")
            cur.execute("CREATE SCHEMA bsale")
            cur.execute("CREATE TABLE bsale.companies(company_id bigint primary key)")
            cur.execute("INSERT INTO bsale.companies VALUES(1),(3)")
        for name in ("001_schema_sources.sql","002_sync_control.sql","006_documents.sql",
                     "proposals/013_sales_sync_pilot_PROPOSED.sql"):
            db.autocommit=True
            with db.cursor() as cur:
                cur.execute((SQL/name).read_text())
            db.autocommit=False
        yield db
    finally:
        db.close()


def fetch_one(conn,sql,params=()):
    with conn,conn.cursor() as cur:
        cur.execute(sql,params)
        return cur.fetchone()


def fake_bundle(kind,expected,tax_amount=190,now=None):
    doc=expected.id
    now=now or datetime.now(timezone.utc)
    spec,children=document_pipeline_spec("documents")
    h=header(doc=doc,type_id=kind,emissionDate=TS,totalAmount=int(expected.amount),state=expected.state)
    h["client"]["id"]=str(expected.client_id)
    typed=build_header(spec,doc,h,frozenset((*m.TYPES,10,25)))
    parts={}
    for name,rows in {"details":[detail(1,201,doc=doc,qty=2)],
                      "references":[],"sellers":[seller(77),seller(78)]}.items():
        snap=Snapshot(items=[FetchedItem(r,now) for r in rows],api_count=len(rows),pages=1)
        parts[name]=build_child_rows(name,children[name],doc,snap)
    b=make_bundle(company_id=3,document_id=doc,header=h,typed=typed,children=parts,
                  attributes=[],api_fetched_at=now,children_fetched_at=now)
    tax={99:{"id":99,"tax":{"id":1},"totalAmount":tax_amount,"exemptAmount":0}}
    return b,tax


@pytest.fixture
def api(monkeypatch):
    class Api:
        rows={1:{101:Header(101,0,77,Decimal(11900))},
              6:{201:Header(201,0,77,Decimal(11900))},
              9:{301:Header(301,1,77,Decimal(11900))}}
        failed=set()
        tax_amount=190
        calls=[]
        def inventory(self,client,day,kind):
            assert day==DAY
            return dict(self.rows[kind]),{}
        def get_bundle(self,client,day,kind,expected):
            self.calls.append(expected.id)
            if expected.id in self.failed:
                raise RuntimeError("test failure, not logged")
            return fake_bundle(kind,expected,self.tax_amount)
    a=Api()
    monkeypatch.setattr(m,"inventory",a.inventory)
    monkeypatch.setattr(m,"get_bundle",a.get_bundle)
    return a


def run(conn,limit=25,refresh=False):
    return m.process_day(conn,object(),DAY,max_documents=limit,refresh=refresh)


def test_resume_and_idempotence(conn,api):
    partial=run(conn,1)
    assert sum(r["complete"] for r in partial)==1
    assert sum(r["pending"] for r in partial)==2
    # Simulate death after committed claim. No new worker overlaps the old session.
    with conn,conn.cursor() as cur:
        cur.execute("UPDATE bsale_raw.sales_sync_documents SET status='processing' WHERE document_id=201")
    done=run(conn)
    assert len(done)==3 and all(r["status"]=="complete" for r in done)
    assert api.calls==[101,201,301]
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.documents")==(3,)
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.document_details")==(3,)
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.document_sellers")==(6,)
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.sales_document_meta")==(3,)
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.sales_document_change_log")==(3,)
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.document_change_log")==(0,)
    assert fetch_one(conn,"SELECT state FROM bsale_raw.documents WHERE bsale_id=301")==(1,)
    assert all(r["status"]=="complete" for r in run(conn))
    assert api.calls==[101,201,301]
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.sales_document_change_log")==(3,)


def test_failure_is_recoverable_and_atomic(conn,api,monkeypatch):
    orig=m.PgRawTx.replace_document_children
    def fail_after_write(self,spec,name,bundle,**kwargs):
        n=orig(self,spec,name,bundle,**kwargs)
        if bundle.document_id==201 and name=="details":
            raise RuntimeError("simulated interrupted DB transaction")
        return n
    monkeypatch.setattr(m.PgRawTx,"replace_document_children",fail_after_write)
    rows=run(conn)
    assert rows[1]["errors"]==1 and rows[1]["status"]!="complete"
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.documents WHERE bsale_id=201")==(0,)
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.document_details WHERE document_id=201")==(0,)
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.sales_document_meta WHERE document_id=201")==(0,)
    monkeypatch.setattr(m.PgRawTx,"replace_document_children",orig)
    with conn,conn.cursor() as cur:
        cur.execute("UPDATE bsale_raw.sales_sync_documents SET retry_at=clock_timestamp() WHERE document_id=201")
    assert all(r["status"]=="complete" for r in run(conn))
    assert fetch_one(conn,"SELECT attempts FROM bsale_raw.sales_sync_documents WHERE document_id=201")==(2,)


def test_tax_only_change_and_tampering_detected(conn,api):
    assert all(r["status"]=="complete" for r in run(conn))
    old=fetch_one(conn,"SELECT base_version_hash,sales_version_hash FROM bsale_raw.sales_document_meta WHERE document_id=101")
    api.tax_amount=200
    assert all(r["status"]=="complete" for r in run(conn,refresh=True))
    new=fetch_one(conn,"SELECT base_version_hash,sales_version_hash FROM bsale_raw.sales_document_meta WHERE document_id=101")
    assert old[0]==new[0] and old[1]!=new[1]
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.sales_document_change_log")==(6,)
    with conn,conn.cursor() as cur:
        cur.execute("DELETE FROM bsale_raw.document_details WHERE document_id=201")
    rows=run(conn)
    assert rows[1]["status"]=="blocked" and rows[1]["pending"]==1
    assert all(r["status"]=="complete" for r in run(conn))
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.document_details WHERE document_id=201")==(1,)


def test_api_removal_never_silently_deletes_raw(conn,api):
    assert all(r["status"]=="complete" for r in run(conn))
    api.rows[1]={}
    rows=run(conn)
    assert rows[0]["status"]=="blocked" and rows[0]["last_error"]=="RAW_ID_SET_MISMATCH"
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.documents WHERE bsale_id=101")==(1,)


def test_worker_lock_and_budget(conn,api):
    with m.company_worker(conn):
        with closing(psycopg2.connect(host="127.0.0.1",port=55433,dbname="lq_sales_raw_qa",
              user="lq_qa",password="qa_only_not_production",connect_timeout=5)) as other:
            with pytest.raises(RuntimeError):
                with m.company_worker(other):
                    pytest.fail("Concurrent worker allowed")
    class Client:
        def get_json(self,*a,**kw):return {}
    bounded=m.BoundedClient(Client(),max_gets=1)
    assert bounded.get_json("x")=={}
    with pytest.raises(m.BudgetExceeded):bounded.get_json("x")


def test_scope_mismatch_fails_without_write(conn,api,monkeypatch):
    orig=api.get_bundle
    from dataclasses import replace
    def wrong(client,day,kind,expected):
        b,t=orig(client,day,kind,expected)
        return (replace(b,company_id=1),t) if expected.id==201 else (b,t)
    monkeypatch.setattr(m,"get_bundle",wrong)
    rows=run(conn)
    assert rows[1]["errors"]==1
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.documents WHERE company_id=1 OR bsale_id=201")==(0,)


def test_manifest_safety():
    with pytest.raises(SnapshotValidationError):
        m.validate_manifest({1:Header(1,0,None,None)})
    with pytest.raises(m.WindowTooLarge):
        m.validate_manifest({i:Header(i,0,None,Decimal(1)) for i in range(1,252)})


def test_late_document_preserves_already_complete_ids(conn,api):
    assert all(r["status"]=="complete" for r in run(conn))
    api.rows[9][302]=Header(302,0,77,Decimal(11900))
    assert all(r["status"]=="complete" for r in run(conn))
    assert api.calls==[101,201,301,302]
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.sales_document_change_log")==(4,)
    assert fetch_one(conn,"SELECT attempts FROM bsale_raw.sales_sync_documents WHERE document_id=301")==(1,)


def test_range_resumes_and_recheck_preserves_unchanged(conn,api,monkeypatch):
    from datetime import timedelta
    from backend.services.bsale_raw import sales_range as r
    prior=DAY-timedelta(days=1)
    orig=api.inventory
    seen=[]
    def inv(client,day,kind):
        seen.append(day)
        return ({},{}) if day==prior else orig(client,day,kind)
    monkeypatch.setattr(m,"inventory",inv)
    class Client:
        can_continue=True
        stop_reason=None
    client=Client()
    first=r.run_range(conn,client,prior,DAY,max_documents=1,emit=lambda s:None,single_batch=True)
    assert not first.complete and first.days[0].complete
    assert first.days[1].stored==1 and first.days[1].expected==3
    seen.clear()
    second=r.run_range(conn,client,prior,DAY,emit=lambda s:None)
    assert second.complete and second.skipped==1
    assert set(seen)=={DAY} and api.calls==[101,201,301]
    seen.clear()
    third=r.run_range(conn,client,prior,DAY,emit=lambda s:None)
    assert third.complete and third.skipped==2 and seen==[]
    # A stored complete day is not assumed to have no subsequent API changes.
    api.rows[9][302]=Header(302,0,77,Decimal(11900))
    recheck=r.run_range(conn,client,prior,DAY,recheck=True,emit=lambda s:None)
    assert recheck.complete and recheck.days[1].stored==4
    assert api.calls==[101,201,301,302]


def test_range_budget_and_fatal_http_stops_all_days(conn,api,monkeypatch):
    from datetime import timedelta
    from backend.services.bsale_raw import sales_range as r
    from backend.services.bsale.http_client import BsaleHttpError
    class Http:
        def get_json(self,*a,**kw):
            raise BsaleHttpError("SECRET",endpoint="/documents",status=429)
    client=r.RangeClient(Http())
    original=api.inventory
    def inv(client,day,kind):
        return original(client,day,kind)
    monkeypatch.setattr(m,"inventory",inv)
    def fetch(client,*args):
        return client.get_json("documents")
    monkeypatch.setattr(m,"get_bundle",fetch)
    result=r.run_range(conn,client,DAY,DAY+timedelta(days=1),emit=lambda s:None)
    assert not result.complete and result.stop_reason=="HTTP_429"
    assert result.days[0].errors==1 and result.days[1].windows==0
    assert client.remaining==2399
    with pytest.raises(m.BudgetExceeded):client.get_json("documents")
    assert client.remaining==2399
    label=fetch_one(conn,"SELECT last_error FROM bsale_raw.sales_sync_documents WHERE status='error'")[0]
    assert "SECRET" not in label and "HTTP=429" in label


def test_range_does_not_certify_missing_windows_and_validates_bounds(conn):
    from datetime import timedelta
    from backend.services.bsale_raw import sales_range as r
    rows=r.read_progress(conn,DAY,DAY)
    assert len(rows)==1 and not rows[0].complete and rows[0].windows==0
    with pytest.raises(ValueError):r.days_between(DAY,DAY-timedelta(days=1))
    with pytest.raises(ValueError):r.days_between(DAY,DAY+timedelta(days=366))


def test_header_drift_retries_whole_bundle_once_then_saves(conn,api,monkeypatch):
    from backend.jobs.probe_bsale_sales import HeaderChangedDuringFetch
    original=api.get_bundle
    attempted=[]
    logs=[]
    def drifting(client,day,kind,expected):
        attempted.append(expected.id)
        if expected.id==201 and attempted.count(201)==1:
            raise HeaderChangedDuringFetch({"urlPdf":"private-a"},{"urlPdf":"private-b"})
        return original(client,day,kind,expected)
    monkeypatch.setattr(m,"get_bundle",drifting)
    monkeypatch.setattr(m.time,"sleep",lambda seconds:None)
    rows=m.process_day(conn,object(),DAY,emit=logs.append)
    assert all(r["status"]=="complete" for r in rows)
    assert attempted==[101,201,201,301]
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.sales_document_change_log")==(3,)
    assert any("REINTENTO CABECERA" in x and "campos=urlPdf" in x for x in logs)
    assert any("DOC 201 | GUARDADO" in x for x in logs)
    assert not any("private-" in x for x in logs)


def test_persistent_header_drift_never_writes_or_certifies(conn,api,monkeypatch):
    from backend.jobs.probe_bsale_sales import HeaderChangedDuringFetch
    original=api.get_bundle
    attempted=[]
    def drifting(client,day,kind,expected):
        attempted.append(expected.id)
        if expected.id==201:
            raise HeaderChangedDuringFetch({"totalAmount":100},{"totalAmount":101})
        return original(client,day,kind,expected)
    monkeypatch.setattr(m,"get_bundle",drifting)
    monkeypatch.setattr(m.time,"sleep",lambda seconds:None)
    rows=run(conn)
    assert rows[1]["errors"]==1 and rows[1]["status"]!="complete"
    assert attempted.count(201)==2
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.documents WHERE bsale_id=201")==(0,)
    label=fetch_one(conn,"SELECT last_error FROM bsale_raw.sales_sync_documents WHERE document_id=201")[0]
    assert "HeaderChangedDuringFetch" in label and "campos=totalAmount" in label


def test_recovered_http_429_pauses_before_next_get():
    from types import SimpleNamespace
    from backend.services.bsale_raw.sales_range import RangeClient
    class Http:
        def __init__(self):
            self.session=SimpleNamespace(stats=SimpleNamespace(http_429=0))
            self.calls=0
        def get_json(self,*args,**kwargs):
            self.calls+=1
            self.session.stats.http_429+=1
            return {"count":0,"items":[]}
    raw=Http()
    client=RangeClient(raw)
    assert client.get_json("x")=={"count":0,"items":[]}
    assert client.stop_reason=="HTTP_429_OBSERVED"
    assert not client.can_continue
    with pytest.raises(m.BudgetExceeded):
        client.get_json("x")
    assert raw.calls==1


def test_range_drains_81_documents_in_two_batches_without_reinventory(conn,api,monkeypatch):
    from backend.services.bsale_raw import sales_range as r
    api.rows={1:{},6:{i:Header(i,0,77,Decimal(11900)) for i in range(1000,1081)},9:{}}
    inventory_calls=[]
    orig=api.inventory
    def inv(client,day,kind):
        inventory_calls.append((day,kind))
        return orig(client,day,kind)
    monkeypatch.setattr(m,"inventory",inv)
    class Client:
        can_continue=True
        stop_reason=None
    logs=[]
    result=r.run_range(conn,Client(),DAY,DAY,emit=logs.append)
    assert result.complete
    assert result.days[0].stored==result.days[0].expected==81
    assert len(api.calls)==len(set(api.calls))==81
    assert len(inventory_calls)==6 # three manifests, three final checks
    assert any("| LOTE 2 |" in line for line in logs)
    assert sum("CONCILIACION FINAL" in line for line in logs)==1
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.sales_document_meta")==(81,)
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.document_change_log")==(0,)


def test_range_drains_other_documents_but_never_reclaims_error_in_same_pass(conn,api,monkeypatch):
    from backend.services.bsale_raw import sales_range as r
    api.failed={201}
    orig=m.fail_claim
    def immediate_retry(connection,wid,doc_id,exc):
        orig(connection,wid,doc_id,exc)
        with connection,connection.cursor() as cur:
            cur.execute("UPDATE bsale_raw.sales_sync_documents SET retry_at=clock_timestamp() WHERE window_id=%s AND document_id=%s",(wid,doc_id))
    monkeypatch.setattr(m,"fail_claim",immediate_retry)
    class Client:
        can_continue=True
        stop_reason=None
    result=r.run_range(conn,Client(),DAY,DAY,max_documents=1,emit=lambda s:None)
    assert not result.complete and result.days[0].stored==2 and result.days[0].errors==1
    assert api.calls==[101,201,301]
    api.failed.clear()
    result=r.run_range(conn,Client(),DAY,DAY,max_documents=1,emit=lambda s:None)
    assert result.complete and api.calls==[101,201,301,201]


def test_range_shared_budget_stops_between_batches_and_resumes(conn,api,monkeypatch):
    from backend.services.bsale_raw import sales_range as r
    original=api.get_bundle
    class HTTP:
        def get_json(self,*a,**kw):
            return {}
    client=r.RangeClient(HTTP(),max_gets=2)
    def fetch(c,day,kind,expected):
        c.get_json("fixture")
        return original(c,day,kind,expected)
    monkeypatch.setattr(m,"get_bundle",fetch)
    first=r.run_range(conn,client,DAY,DAY,max_documents=1,emit=lambda s:None)
    assert not first.complete and first.days[0].stored==2
    assert first.days[0].pending==1 and first.days[0].processing==first.days[0].errors==0
    assert client.remaining==0 and first.stop_reason=="BUDGET"
    next_client=r.RangeClient(HTTP(),max_gets=20)
    second=r.run_range(conn,next_client,DAY,DAY,max_documents=1,emit=lambda s:None)
    assert second.complete and api.calls==[101,201,301]


def test_cron_provisional_then_close_and_detect_changes(conn,api,monkeypatch):
    from backend.jobs import sync_bsale_sales_cron as cron
    from backend.services.bsale_raw.sales_range import RangeClient,read_progress
    budget=RangeClient(object())
    now=datetime(2026,11,30,0,15)  # Only today in this slot, before nightly review.
    assert cron.tick(conn,budget,now)==0
    assert not read_progress(conn,DAY,DAY)[0].complete
    assert api.calls==[101,201,301]
    assert cron.tick(conn,budget,now)==0
    assert api.calls==[101,201,301]
    api.rows[6][201]=Header(201,1,77,Decimal(11900))
    api.rows[1][102]=Header(102,0,77,Decimal(11900))
    monkeypatch.setattr(cron,"plan",lambda *_: [(DAY,"REVISION")])
    assert cron.tick(conn,budget,datetime(2026,12,1,1))==0
    assert sorted(api.calls[3:])==[102,201]
    assert read_progress(conn,DAY,DAY)[0].complete
    assert fetch_one(conn,"SELECT state FROM bsale_raw.documents WHERE bsale_id=201")==(1,)


def test_voucher_resume_and_notes(conn,api):
    from datetime import timedelta
    from backend.services.bsale_raw import commercial_sync as cs
    from unittest.mock import Mock
    api.rows[9][301]=Header(301,0,77,Decimal(11900))
    api.rows[25]={401:Header(401,0,77,Decimal(300))}
    run(conn)
    with conn,conn.cursor() as cur:
        cur.execute((SQL.parent/"083_sales_commercial.sql").read_text())
    now=datetime.combine(DAY,datetime.min.time()).replace(hour=2)
    assert (DAY-timedelta(days=2),25) in list(cs.commercial_days(conn,now,(25,10)))
    for provisional in (True,False,False):
        rows=m._process_day_locked(conn,object(),DAY,kinds=(25,),provisional=provisional)
        assert len(rows)==1 and rows[0]["status"]==("loading" if provisional else "complete")
    assert api.calls.count(401)==1
    assert all(r["status"]=="complete" for r in m.status_rows(conn,DAY))
    client=Mock(can_continue=True,stop_reason=None)
    item={"office":{"id":"1"},"credit_note":{"id":"301"},"priceAdjustment":1,"editTexts":0}
    client.get_json.return_value={"items":[item],"count":1}
    cs.sync_notes(conn,client,DAY,True)
    cs.sync_notes(conn,client,DAY,True)
    assert client.get_json.call_count==1
    assert fetch_one(conn,"SELECT document_id,price_adjustment,edit_texts FROM bsale_raw.sales_nc_flags")== (301,True,False)
    assert cs.flags(client,302)==(None,None)
    item.update(priceAdjustment=0,editTexts=1)
    assert cs.flags(client,301)==(False,True)
    item.update(editTexts=0)
    assert cs.flags(client,301)==(False,False)
    client.get_json.return_value={"items":[],"count":0}
    assert cs.flags(client,301)==(None,None)


def test_manual_receipt_resume_scoped_by_kind(conn,api,monkeypatch):
    from datetime import timedelta
    from backend.services.bsale_raw import commercial_sync as cs
    from unittest.mock import Mock
    api.rows[10]={501:Header(501,0,77,Decimal(11900))}
    run(conn)
    with conn,conn.cursor() as cur:
        cur.execute((SQL.parent/"083_sales_commercial.sql").read_text())
        cur.execute((SQL.parent/"084_sales_manual_receipts.sql").read_text())
        cur.execute("""CREATE TABLE bsale_raw.document_types(company_id int,bsale_id int,payload jsonb,missing_since date);
            INSERT INTO bsale_raw.document_types VALUES
            (3,10,'{"name":"BOLETA MANUAL","use":0,"isSalesNote":0}',NULL);
            INSERT INTO bsale_raw.sales_sync_windows
               (company_id,office_id,document_type_id,emission_date,status,expected_count,completed_at)
            SELECT 3,1,k,'2025-01-01'::date+i,'complete',0,now()
            FROM generate_series(0,%s::date-'2025-01-01'::date) i CROSS JOIN (VALUES(10),(25)) t(k)
            WHERE k=25 OR '2025-01-01'::date+i<>%s""", (DAY,DAY))
    now=datetime.combine(DAY+timedelta(days=1),datetime.min.time()).replace(hour=9)
    assert list(cs.commercial_days(conn,now,(25,10)))==[(now.date(),25),(now.date(),10),(DAY,10)]
    assert list(cs.commercial_days(conn,now,(25,10),manual_history=True))==[(DAY,10)]
    client=Mock(can_continue=True,stop_reason=None)
    monkeypatch.setattr(cs,"sync_notes",Mock(side_effect=AssertionError("unexpected NC refresh")))
    for _ in range(2):
        assert cs.supplement(conn,client,now,manual_history=True)==0
    assert api.calls.count(501)==1
    assert fetch_one(conn,"SELECT count(*) FROM bsale_raw.documents WHERE document_type_id=10")== (1,)
    assert list(cs.commercial_days(conn,now,(25,10),manual_history=True))==[]
    assert all(r["status"]=="complete" for r in m.status_rows(conn,DAY,(1,6,9,10,25)))
    with conn,conn.cursor() as cur:
        cur.execute("UPDATE bsale_raw.document_types SET payload='{}'")
    assert cs.supplement(conn,client,now,manual_history=True)==1


def test_nightly_manual_history_catches_up_both_years_without_reopening_vales(conn):
    from datetime import timedelta
    from backend.services.bsale_raw import commercial_sync as cs
    today=date(2027,1,1)
    start=date(2025,1,1)
    now=datetime(2027,1,1,1,0)
    kinds=(25,10)
    with conn, conn.cursor() as cur:
        cur.execute("""INSERT INTO bsale_raw.sales_sync_windows
            (company_id,office_id,document_type_id,emission_date,status,expected_count,completed_at)
            SELECT 3,1,25,%s::date+i,'complete',0,now()
            FROM generate_series(0,%s) i""",(start,(today-start).days-1))
    seen=set()
    for _ in range(4):
        plan=list(cs.commercial_days(conn,now,kinds))
        assert len(plan)==len(set(plan))
        assert plan[:4]==[(today,25),(today,10),(today-timedelta(days=1),25),(today-timedelta(days=1),10)]
        assert all(kind==10 and start<=day<today and day not in seen for day,kind in plan[4:])
        due={day for day,kind in plan if kind==10 and day<today}
        seen.update(due)
        with conn, conn.cursor() as cur:
            cur.execute("""INSERT INTO bsale_raw.sales_sync_windows
                (company_id,office_id,document_type_id,emission_date,status,expected_count,completed_at)
                SELECT 3,1,10,d,'complete',0,now() FROM unnest(%s::date[]) d
                ON CONFLICT DO NOTHING""",(list(due),))
    assert len(seen)==730
    assert len(list(cs.commercial_days(conn,now,kinds)))==4
    assert not list(cs.commercial_days(conn,now,kinds,manual_history=True))
