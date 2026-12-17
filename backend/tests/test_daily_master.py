"""Catalog-only cron and real, isolated PostgreSQL publication."""
from contextlib import closing
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
import psycopg2
from backend.services.bsale import catalog_job as job, daily_master


@pytest.mark.parametrize("phase, publish", [("catalog",True),("stock",False),("prices_costs",False)])
def test_catalog_cron(monkeypatch, phase, publish):
    captured = {}
    monkeypatch.setattr(job, "run_locked", lambda **kw: (0,captured.update(kw)))
    assert job.run_single_phase_script(phase) == 0
    assert captured["include_global_steps"] is publish


def test_incomplete_catalog_keeps_master(monkeypatch):
    monkeypatch.setattr(job,"load_companies_strict",lambda factory: [SimpleNamespace(company_id=3)])
    recorder=SimpleNamespace(start=lambda **kw:None,finish=lambda **kw:None)
    def failed(company, **kwargs):
        return {"ok":False,"error":"QA"}
    stats=job.run_sync(company_phases={"catalog":failed},recorder=recorder,
                       connection_factory=lambda: pytest.fail("Unexpected publication"))
    assert not stats["global_steps"]["logistics_master"]["ok"]
    assert stats["status"]=="failed"


@pytest.mark.skipif(os.getenv("LQ_PRODUCT_MASTER_PG_QA")!="1",reason="isolated PostgreSQL only")
def test_daily_master_postgres(monkeypatch):
    with closing(psycopg2.connect(host="127.0.0.1",port=55432,dbname="lq_product_master_qa",
                                  user="lq_qa",password="qa_only_not_production",connect_timeout=5)) as admin:
        admin.autocommit=True
        with admin.cursor() as cur:
            cur.execute("CREATE DATABASE lq_daily_master_qa")
    def connect():
        return psycopg2.connect(host="127.0.0.1",port=55432,dbname="lq_daily_master_qa",
                                user="lq_qa",password="qa_only_not_production",connect_timeout=5)
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        cur.execute("SELECT current_database(),current_user")
        assert cur.fetchone()==("lq_daily_master_qa","lq_qa")
        cur.execute("""
        CREATE SCHEMA bsale;
        CREATE TABLE bsale.companies(company_id bigint PRIMARY KEY);
        INSERT INTO bsale.companies VALUES(1),(3);
        CREATE TABLE bsale.products_master(id serial PRIMARY KEY, barcode text UNIQUE,
            product_id bigint, variant_id bigint, product_name text, variant_name text, sku text,
            product_type text, companies jsonb, units_per_box int, last_bsale_sync_at timestamptz,
            updated_at timestamptz, supplier_id int, weight_box_kg numeric, boxes_per_pallet int);
        CREATE TABLE bsale.products(company_id bigint,bsale_id bigint,name text,product_type_id bigint);
        INSERT INTO bsale.products VALUES(3,1,'Demo',1),(1,1,'Other',1);
        CREATE TABLE bsale.product_types(company_id bigint,bsale_id bigint,name text);
        CREATE TABLE bsale.variants(company_id bigint,bsale_id bigint,product_id bigint,
            code text,bar_code text,description text,units_per_box int);
        INSERT INTO bsale.variants VALUES
            (3,1,1,'a',' 001 ','Can 473 ml (SEC 12)',NULL),
            (3,2,1,'b','002','(SEC 24)',NULL),
            (3,3,1,'c','003','(SEC 4) (SEC 6)',NULL),
            (3,4,1,'d','004','(SEC 4)',NULL),
            (3,5,1,'e',' 004 ','(SEC 4)',NULL),
            (3,6,1,'f','005','473 ml',NULL),
            (3,7,1,'g','006','(SEC 12)',NULL),
            (3,8,1,'h','007','(SEC 12)',NULL),
            (3,9,999,'i','008','(SEC 12)',NULL),
            (1,1,1,'x','006','(SEC 24)',NULL);
        INSERT INTO bsale.products_master(barcode,units_per_box,supplier_id,weight_box_kg,boxes_per_pallet)
        VALUES('002',6,55,8.5,40),('004',NULL,NULL,NULL,NULL);
        """)
        cur.execute((Path(__file__).parents[1]/"sql"/"051_product_master_variants_sync_columns.sql").read_text())
        cur.execute("""INSERT INTO bsale.product_master_variants
            (product_master_id,company_id,variant_id,product_id,barcode,mapping_status,mapping_source)
            VALUES(1,3,99,1,'002','MANUAL','MANUAL')""")
    snapshots={3:[1,2,3,4,5,6,7,9],1:[1]}
    def phase(company,**kwargs):
        return {"ok":True,"_master_ids":snapshots[company.company_id]}
    monkeypatch.setattr(job,"load_companies_strict",lambda factory:[SimpleNamespace(company_id=i) for i in snapshots])
    stats=job.run_sync(company_phases={"catalog":phase},connection_factory=connect,
        recorder=SimpleNamespace(start=lambda **kw:None,finish=lambda **kw:None))
    assert stats["status"]=="success",stats
    result=stats["global_steps"]["logistics_master"]
    assert result["sec_filled"]==1 and result["master_added"]==4 and result["ambiguous_barcodes"]==1
    assert result["missing_product"]==1 and result["missing_product_sample"]==[(3,9)]
    assert "_master_ids" not in str(stats)
    assert daily_master.reconcile(connect,snapshots)["master_added"]==0
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        cur.execute("SELECT barcode,units_per_box FROM bsale.products_master ORDER BY barcode")
        assert cur.fetchall()==[("001",12),("002",6),("003",None),("004",None),("005",None),("006",None)]
        cur.execute("SELECT supplier_id,weight_box_kg,boxes_per_pallet FROM bsale.products_master WHERE barcode='002'")
        assert cur.fetchone()==(55,8.5,40)
        cur.execute("SELECT barcode,variant_id,mapping_status FROM bsale.product_master_variants WHERE barcode IN ('001','002','004') ORDER BY barcode")
        assert cur.fetchall()==[("001",1,"AUTO_EXACT"),("002",99,"MANUAL"),("004",None,"AMBIGUOUS")]
    def fail(*args,**kw):
        raise ValueError("QA rollback")
    monkeypatch.setattr(daily_master,"refresh_all_mappings",fail)
    with pytest.raises(ValueError,match="QA rollback"):
        daily_master.reconcile(connect,{**snapshots,3:snapshots[3]+[8]})
    with closing(connect()) as conn, conn.cursor() as cur:
        cur.execute("SELECT units_per_box FROM bsale.variants WHERE bsale_id=8")
        assert cur.fetchone()==(None,)
        cur.execute("SELECT count(*) FROM bsale.products_master WHERE barcode='007'")
        assert cur.fetchone()==(0,)
