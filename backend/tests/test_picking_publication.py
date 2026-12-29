"""Publicación de picking en una base PostgreSQL desechable, con datos ficticios."""
from io import BytesIO

import psycopg2
import pytest
from openpyxl import load_workbook

from backend.services.distribuidora import dispatch_plan_service as svc
from backend.tests.test_productivity_source import MIGRATIONS, connection  # noqa: F401


@pytest.fixture
def plan(connection, monkeypatch):
    monkeypatch.setattr(svc, "get_connection", lambda: psycopg2.connect(connection.dsn))
    monkeypatch.setattr(svc, "PLAN_DEBUG_RERAISE", True)
    monkeypatch.setattr(svc, "collect_stale_plan_order_warnings", lambda *_: [])
    monkeypatch.setattr(svc, "resolve_operational_statuses_batch", lambda *a, **kw: {})
    monkeypatch.setattr(
        "backend.services.distribuidora.dispatch_plan_load_batch_service.reconcile_document_load_assignments",
        lambda *a, **kw: {},
    )
    with connection, connection.cursor() as c:
        for num in ("025", "037"):
            c.execute(next(MIGRATIONS.glob(num + "_*.sql")).read_text())
        c.execute("""
            CREATE TABLE bsale.clients(company_id int, bsale_id bigint, phone text);
            CREATE TABLE bsale.products_master(id bigint,barcode text,product_type text,
                          product_name text,variant_name text,units_per_box numeric);
            CREATE TABLE bsale.products(company_id int,bsale_id bigint,product_type_id bigint,name text);
            CREATE TABLE bsale.product_types(company_id int,bsale_id bigint,name text);
            CREATE TABLE bsale.variants(company_id int,bsale_id bigint,product_id bigint,
                          bar_code text,code text,description text,units_per_box numeric);
            INSERT INTO bsale.variants VALUES (3,40,7,'EAN','ABC','SKU',6),(3,41,8,'ABC','XYZ','Otro',13);
            CREATE TABLE distribuidora.v_orders_purchase(document_id bigint,forma_pago text,observaciones text,tipo_documento_a_generar text);
            INSERT INTO distribuidora.v_orders_purchase VALUES (10,'Crédito',NULL,'Boleta');
            CREATE TABLE distribuidora.route_planning_summary(planning_date date,truck text,
                            general_observation text,driver text,assistant_1 text,assistant_2 text);
            ALTER TABLE distribuidora.documents ADD COLUMN document_type_name text, ADD COLUMN document_type_id int DEFAULT 6,
                  ADD COLUMN tracking_number text, ADD COLUMN seller_name text, ADD COLUMN total_amount numeric;
            ALTER TABLE distribuidora.document_details ADD COLUMN total_amount numeric DEFAULT 9,
                  ADD COLUMN variant_description text;
            UPDATE distribuidora.document_details SET variant_code='ABC';
            UPDATE distribuidora.documents SET tracking_number='Portón',total_amount=18 WHERE document_id=20;
            INSERT INTO distribuidora.dispatch_plan(id,route_name,status,driver_user_id,driver_name)
                VALUES (1,'Norte','planned',7,'Titular');
            INSERT INTO distribuidora.dispatch_plan_orders(dispatch_plan_id,oc_document_id,client_id,client_name)
                VALUES (1,10,23,'Local');
        """)
    rows = [dict(oc_document_id=10, oc_number=70, related_document_id=20, is_invoiced_confirmed=True)]
    monkeypatch.setattr(svc.repo, "list_invoiced_documents", lambda *_: rows)
    return rows


def test_auto_picking_without_ors_route_requires_invoicing_and_runs_once(connection, plan):
    with connection, connection.cursor() as c:
        c.execute(next(MIGRATIONS.glob("050_*.sql")).read_text())
        c.execute("UPDATE distribuidora.dispatch_plan SET ors_metrics_calculated=false WHERE id=1")
    invoice = plan.pop()
    svc._try_auto_generate_picking_snapshot(1)
    assert svc._resolve_picking_row(1) is None
    plan.append(invoice)
    svc._try_auto_generate_picking_snapshot(1)
    svc._try_auto_generate_picking_snapshot(1)
    with connection.cursor() as c:
        c.execute("""
            SELECT p.status, p.ors_metrics_calculated, pk.version, pk.stops_count
            FROM distribuidora.dispatch_plan p
            JOIN distribuidora.dispatch_plan_pickings pk ON pk.dispatch_plan_id = p.id
            WHERE p.id = 1
        """)
        assert c.fetchall() == [("picking_generated", False, 1, 1)]


def test_lite_and_versioned_crew(connection, plan, monkeypatch):
    def missing_view(cur, _):
        cur.execute("SELECT 1 FROM nonexistent_test_view")

    monkeypatch.setattr(svc.repo, "list_invoiced_documents", missing_view)
    monkeypatch.setattr(svc.repo, "list_invoiced_documents_lite", lambda *_: plan)
    result = svc.generate_plan_picking(1)
    assert result["ready"] and result["version"] == 1
    assert result["clients"][0]["client_id"] == 23
    assert result["clients"][0]["document_type"] == "Factura"
    assert result["clients"][0]["payment_method"] == "Crédito"
    assert result["clients"][0]["delivery_notes"] == "Portón"
    assert result["items"][0]["unidades"] == 6
    assert result["items"][0]["units_per_box"] == 6
    grouped = svc.compute_picking_products_for_related_documents(1, [20, 20, 88])
    assert len(grouped) == 1 and grouped[0]["unidades"] == 6
    assert not svc.generate_plan_picking(1, only_if_absent=True)["ready"]
    with connection, connection.cursor() as c:
        c.execute("UPDATE distribuidora.dispatch_plan SET driver_user_id=8, driver_name='Relevo'")
    assert svc.get_picking_by_client(1)["header"]["driver_name"] == "Relevo"
    excel, _ = svc.build_picking_client_excel_bytes(1)
    wb = load_workbook(BytesIO(excel))
    assert dict(wb["Encabezado"].values)["driver_name"] == "Relevo"
    assert svc.generate_plan_picking(1)["version"] == 2
    assert svc.get_picking_by_client(1, version=1)["header"]["driver_name"] == "Titular"


def test_supplement_partial_exclusions_and_missing_products(connection, plan):
    assert svc.generate_plan_picking(1)["ready"]
    with connection, connection.cursor() as c:
        c.execute("""
            INSERT INTO distribuidora.documents(document_id,state,number,company_id,office_id)
                VALUES (11,0,71,3,1),(12,0,72,3,1),(21,0,81,3,1);
            INSERT INTO distribuidora.dispatch_plan_orders(dispatch_plan_id,oc_document_id,client_id)
                VALUES (1,11,24),(1,12,25);
            UPDATE distribuidora.dispatch_plan_orders SET excluded_at=NOW(), excluded_by_user_id=7,
                 exclude_reason='Exclusión de prueba', exclusion_kind='admin' WHERE oc_document_id=12;
        """)
    plan.append(dict(oc_document_id=12, oc_number=72, related_document_id=20, is_invoiced_confirmed=True))
    assert not svc.generate_plan_picking(1, validate=False)["ready"]
    partial = svc.generate_plan_picking(1, validate=False, pending_supplement=[11])
    assert partial["version"] == 2 and len(partial["clients"]) == 1
    assert any("parcial" in s for s in partial["warnings"])
    plan.append(dict(oc_document_id=11, oc_number=71, related_document_id=21, is_invoiced_confirmed=True))
    assert not svc.generate_plan_picking(1, validate=False)["ready"]
    assert svc.get_picking_by_client(1)["version"] == 2
    with connection, connection.cursor() as c:
        c.execute("UPDATE distribuidora.documents SET state=1 WHERE document_id=11")
    assert svc.generate_plan_picking(1)["version"] == 3


def test_lock_state_and_rollback(connection, plan, monkeypatch):
    assert svc.generate_plan_picking(1)["version"] == 1
    def fail_after_insert(cur, plan_id, status):
        assert status == "picking_generated"
        with connection, connection.cursor() as other:
            with pytest.raises(psycopg2.errors.LockNotAvailable):
                other.execute("SELECT id FROM distribuidora.dispatch_plan WHERE id=1 FOR UPDATE NOWAIT")
        raise RuntimeError("Interrupción de prueba")
    monkeypatch.setattr(svc.repo, "update_plan_status", fail_after_insert)
    monkeypatch.setattr(svc, "PLAN_DEBUG_RERAISE", False)
    assert not svc.generate_plan_picking(1)["ready"]
    with connection, connection.cursor() as c:
        c.execute("SELECT version,is_current FROM distribuidora.dispatch_plan_pickings")
        assert c.fetchall() == [(1, True)]
        c.execute("SELECT count(*) FROM distribuidora.dispatch_plan_order_events")
        assert c.fetchone() == (1,)
        c.execute("UPDATE distribuidora.dispatch_plan SET status='dispatched'")
    assert "ya no admite" in svc.generate_plan_picking(1, validate=False)["reason"]


def test_probable_links_and_rejected_ambiguous_invoice(connection, plan):
    plan[:] = [dict(oc_document_id=10, oc_number=70, probable_document_id=20, probable_score=67)]
    assert not svc.generate_plan_picking(1)["ready"]
    result = svc.generate_plan_picking(1, include_probable=True)
    assert result["clients"][0]["is_probable_included"] is True
    plan[0]["probable_score"] = 90
    result = svc.generate_plan_picking(1)
    assert result["version"] == 2
    assert result["clients"][0]["relation_source"] == "auto_match"
    with connection, connection.cursor() as c:
        c.execute("""
            INSERT INTO distribuidora.documents(document_id,state,number,company_id,office_id)
                VALUES (11,0,71,3,1);
            INSERT INTO distribuidora.dispatch_plan_orders(dispatch_plan_id,oc_document_id,client_id)
                VALUES (1,11,23);
        """)
    plan.append(dict(oc_document_id=11, oc_number=71, related_document_id=20, is_invoiced_confirmed=True))
    assert not svc.generate_plan_picking(1, validate=False)["ready"]
    assert svc.get_picking_by_client(1)["version"] == 2
