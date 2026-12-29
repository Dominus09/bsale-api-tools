"""Pruebas aisladas, con PostgreSQL temporal y datos ficticios. No necesitan analytics."""
import os
from contextlib import closing
from datetime import date
from fractions import Fraction
from pathlib import Path
from uuid import uuid4

import psycopg2
import pytest
from fastapi import HTTPException
from psycopg2 import sql

from backend.services.distribuidora import transport_productivity as simulation
from backend.services.distribuidora.productivity_source import load_routes

MIGRATIONS = Path(__file__).resolve().parents[1] / "sql" / "distribuidora"
START = date(2027, 1, 1)
END = date(2027, 2, 1)


@pytest.fixture
def connection():
    dsn = os.getenv("PRODUCTIVITY_TEST_DSN")
    if not dsn:
        pytest.skip("PRODUCTIVITY_TEST_DSN requiere un PostgreSQL local con CREATEDB")
    options = psycopg2.extensions.parse_dsn(dsn)
    if options.get("hostaddr", options.get("host")) not in {"127.0.0.1", "::1", "localhost"}:
        pytest.skip("Solo se admite PostgreSQL local")
    name = "qa_productivity_" + uuid4().hex
    with closing(psycopg2.connect(dsn)) as admin, admin.cursor() as cur:
        admin.autocommit = True
        cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            with closing(psycopg2.connect(dsn, dbname=name)) as conn:
                with conn, conn.cursor() as c:
                    c.execute("""
                        CREATE SCHEMA bsale;
                        CREATE SCHEMA distribuidora;
                        CREATE TABLE bsale.users (id integer PRIMARY KEY);
                        INSERT INTO bsale.users VALUES (7), (8);
                        CREATE TABLE distribuidora.trucks (id integer PRIMARY KEY, name text);
                        CREATE TABLE distribuidora.documents (
                            document_id bigint PRIMARY KEY, state integer, number bigint,
                            company_id integer, office_id integer);
                        CREATE TABLE distribuidora.document_details (
                            document_id bigint, detail_id bigint PRIMARY KEY, variant_id bigint, quantity numeric, variant_code text);
                        INSERT INTO distribuidora.documents VALUES (10,0,70,3,1), (20,0,80,3,1);
                        INSERT INTO distribuidora.document_details VALUES (20,30,40,4,NULL), (20,31,40,2,NULL);
                    """)
                    for migration in ("021", "023", "027", "031_dispatch", "034", "035", "037", "045",
                                      "051", "052", "054", "056", "057", "058", "061_delivery",
                                      "062_dispatch_plan_order_admin_exclude_AWAITING"):
                        path, = MIGRATIONS.glob(migration + "*.sql")
                        c.execute(path.read_text(encoding="utf-8"))
                yield conn
        finally:
            cur.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))


def _plan(c, pid=1, day=START):
    c.execute("""
        INSERT INTO distribuidora.dispatch_plan
            (id,planning_date,route_name,status,driver_user_id,driver_name)
        VALUES (%(p)s,%(day)s,'Sur','picking_generated',7,'Chofer QA');
        INSERT INTO distribuidora.dispatch_plan_orders
            (dispatch_plan_id,oc_document_id,client_id,client_name)
        VALUES (%(p)s,10,5,'Cliente QA');
        INSERT INTO distribuidora.dispatch_plan_pickings
            (id, dispatch_plan_id, version,generated_at)
        VALUES (%(p)s,%(p)s,1,%(day)s);
        INSERT INTO distribuidora.dispatch_plan_picking_clients
            (picking_id, dispatch_plan_id, oc_document_id,related_document_id,client_id)
        VALUES (%(p)s,%(p)s,10,20,5);
        INSERT INTO distribuidora.dispatch_plan_picking_products
            (picking_id,dispatch_plan_id,variant_id,unidades,units_per_box)
        VALUES (%(p)s,%(p)s,40,6,12);
        INSERT INTO distribuidora.delivery_visits
            (id,company_id,dispatch_plan_id,customer_key,driver_user_id,status,ended_at,closure_review_status)
        VALUES (%(p)s,3,%(p)s,'id:5',7,'completed',%(day)s + interval '8 hours','verified');
        INSERT INTO distribuidora.delivery_document_results
            (id,visit_id,related_document_id,result_status)
        VALUES (%(p)s,%(p)s,20,'full');
        INSERT INTO distribuidora.delivery_line_results
            (visit_id,document_result_id,source_detail_id,variant_id,planned_units,delivered_units)
        VALUES (%(p)s,%(p)s,30,40,4,4), (%(p)s,%(p)s,31,40,2,2);
        """, {"p": pid, "day": day})


@pytest.fixture
def cur(connection):
    try:
        with connection.cursor() as c:
            _plan(c)
            yield c
    finally:
        connection.rollback()


def _one(cur):
    row, = load_routes(cur, START, END)
    return row


def test_uses_frozen_factor_and_only_current_picking(cur):
    cur.execute("""
        INSERT INTO distribuidora.dispatch_plan_pickings(id,dispatch_plan_id,version,is_current)
        VALUES (89,1,2,false);
        INSERT INTO distribuidora.dispatch_plan_picking_products
            (picking_id,dispatch_plan_id,variant_id,unidades,units_per_box)
        VALUES (89,1,40,6,1);
    """)
    row = _one(cur)
    assert row["status"] == "met" and row["boxes"] == Fraction(1, 2)
    assert row["clients"] == row["delivered"] == 1
    assert row["flags"] == [] and not row["boxes_pending"]
    assert row["assistant_count"] is None
    assert row["_source_revision"] == _one(cur)["_source_revision"]
    cur.execute("UPDATE distribuidora.dispatch_plan SET peonetas_recorded=true")
    revised = _one(cur)
    assert revised["_source_revision"] != row["_source_revision"]
    assert revised["assistant_count"] == 0


def test_partial_counts_only_actual_units_without_rounding(cur):
    before = _one(cur)
    cur.execute("""
        UPDATE distribuidora.delivery_visits SET status='partial';
        UPDATE distribuidora.delivery_document_results SET result_status='partial';
        UPDATE distribuidora.delivery_line_results SET delivered_units=2,undelivered_units=2,
          undelivered_reason='prep_error'
        WHERE source_detail_id=30;
    """)
    row = _one(cur)
    assert row["boxes"] == Fraction(1, 3) and not row["boxes_pending"]
    assert row["status"] == "pending" and row["partial"] == 1
    assert row["stops"][0]["reason"] == "Error de preparación"
    assert row["_source_revision"] != before["_source_revision"]


def test_no_delivery_never_earns_boxes(cur):
    cur.execute("""
        UPDATE distribuidora.delivery_visits SET status='not_delivered',result_reason='closed_store';
        UPDATE distribuidora.delivery_document_results SET result_status='none';
        DELETE FROM distribuidora.delivery_line_results;
    """)
    row = _one(cur)
    assert row["failed"] == 1 and row["boxes"] == 0
    assert row["status"] == "pending" and row["stops"][0]["reason"] == "Local cerrado"


@pytest.mark.parametrize("change", [
    "UPDATE distribuidora.delivery_visits SET status='in_progress', ended_at=NULL",
    "UPDATE distribuidora.delivery_visits SET status='cancelled'",
    "UPDATE distribuidora.delivery_visits SET admin_classification='pilot_test'",
    "UPDATE distribuidora.delivery_visits SET admin_classification='voided_admin',"
    " voided_at=now(),voided_by_user_id=1,void_reason='Prueba'",
])
def test_unconfirmed_or_void_visit_never_penalized_or_credited(cur, change):
    cur.execute(change)
    row = _one(cur)
    assert row["status"] == "pending" and row["boxes"] == 0
    assert row["missing"] == 1 and not row["failed"]


def test_ambiguous_factor_blocks_volume_only(cur):
    cur.execute("UPDATE distribuidora.dispatch_plan_picking_products SET units_per_box=NULL")
    row = _one(cur)
    assert row["status"] == "met" and row["boxes_pending"] and row["boxes"] == 0
    assert row["stops"][0]["boxes"] is None


def test_no_double_credit_for_new_attempt_even_across_months(cur):
    _plan(cur, 2, date(2026, 12, 30))
    row = _one(cur)
    assert row["boxes"] == 0 and row["boxes_pending"] and "Posible reentrega" in row["flags"]
    other, = load_routes(cur, date(2026, 12, 1), END, plan_id=2)
    assert other["boxes"] == Fraction(1, 2)
    assert load_routes(cur, START, END, plan_id=2) == []


def test_scope_conflict_fails_closed(cur):
    cur.execute("UPDATE distribuidora.documents SET office_id=4 WHERE document_id=10")
    assert load_routes(cur, START, END) == []


@pytest.mark.parametrize("change", [
    "UPDATE distribuidora.document_details SET detail_id=97 WHERE detail_id=30",
    "UPDATE distribuidora.dispatch_plan_pickings SET generated_at='2027-01-15'",
    "UPDATE distribuidora.dispatch_plan SET driver_user_id=8",
    "UPDATE distribuidora.documents SET state=8888 WHERE document_id=20",
])
def test_reissued_or_stale_results_never_automatically_count(cur, change):
    before = _one(cur)
    cur.execute(change)
    row = _one(cur)
    assert row["status"] == "pending" and row["boxes_pending"] and row["boxes"] == 0
    assert before["_source_revision"] != row["_source_revision"]


def test_exclusion_and_offline_review(cur):
    cur.execute("""
        INSERT INTO distribuidora.delivery_offline_ops
            (company_id,driver_user_id,dispatch_plan_id,customer_key,op_type,idempotency_key,
             client_mutation_id,request_hash,status,created_by_user_id)
        VALUES (3,7,1,'id:5','complete_delivery','demo','demo','demo','processing',7);
    """)
    pending = _one(cur)
    assert pending["status"] == "pending" and "Sincronización por revisar" in pending["flags"]
    cur.execute("""
        DELETE FROM distribuidora.delivery_offline_ops;
        DELETE FROM distribuidora.delivery_visits;
        UPDATE distribuidora.dispatch_plan_orders SET excluded_at=now(),excluded_by_user_id=1,
            exclude_reason='QA',exclusion_kind='admin';
    """)
    excluded = _one(cur)
    assert excluded["status"] == "excluded" and excluded["clients"] == 0 and not excluded["boxes"]
    assert pending["_source_revision"] != excluded["_source_revision"]


def test_two_documents_same_stop_and_missing_client(cur):
    cur.execute("""
        INSERT INTO distribuidora.documents VALUES (11,0,71,3,1), (21,0,81,3,1);
        INSERT INTO distribuidora.document_details VALUES (21,32,41,12,NULL);
        INSERT INTO distribuidora.dispatch_plan_orders
            (dispatch_plan_id,oc_document_id,client_id,client_name) VALUES (1,11,5,'Cliente QA');
        INSERT INTO distribuidora.dispatch_plan_picking_clients
            (picking_id, dispatch_plan_id, oc_document_id,related_document_id,client_id)
        VALUES (1,1,11,21,5);
        INSERT INTO distribuidora.dispatch_plan_picking_products
            (picking_id,dispatch_plan_id,variant_id,unidades,units_per_box)
        VALUES (1,1,41,12,24);
        INSERT INTO distribuidora.delivery_document_results
            (id,visit_id,related_document_id,result_status) VALUES (2,1,21,'full');
        INSERT INTO distribuidora.delivery_line_results
            (visit_id,document_result_id,source_detail_id,variant_id,planned_units,delivered_units)
        VALUES (1,2,32,41,12,12);
    """)
    complete = _one(cur)
    assert complete["status"] == "met" and complete["clients"] == 1 and complete["boxes"] == 1
    cur.execute("""
        UPDATE distribuidora.dispatch_plan_orders SET client_id=6 WHERE oc_document_id=11;
    """)
    missing = _one(cur)
    assert missing["clients"] == 2 and missing["missing"] == 1
    assert missing["status"] == "pending" and missing["boxes"] == Fraction(1, 2)


def test_pending_review_without_automatic_penalty(cur):
    cur.execute("UPDATE distribuidora.delivery_visits SET closure_review_status='pending_review'")
    row = _one(cur)
    assert row["status"] == "pending" and row["boxes"] == Fraction(1, 2)
    assert row["delivered"] == 1 and not row["failed"]


def test_no_picking_yet_keeps_assigned_routes_pending(cur):
    cur.execute("""
        DELETE FROM distribuidora.delivery_visits;
        DELETE FROM distribuidora.dispatch_plan_pickings;
        UPDATE distribuidora.dispatch_plan SET status='planned';
    """)
    row = _one(cur)
    assert row["status"] == "pending" and "Sin picking vigente" in row["flags"]
    cur.execute("UPDATE distribuidora.dispatch_plan SET driver_user_id=NULL")
    assert load_routes(cur, START, END) == []


def test_individual_results_access_stale_review_and_frozen_month(connection, monkeypatch):
    """Ejecutar run contra 085 y las tablas de permisos, sin tocar nómina ni usuarios reales."""
    with connection, connection.cursor() as c:
        c.execute("""
            ALTER TABLE bsale.users ADD COLUMN active boolean DEFAULT true,
                ADD COLUMN role text DEFAULT 'operativo', ADD COLUMN nombre_usuario text;
            UPDATE bsale.users SET nombre_usuario=CASE WHEN id=7 THEN 'Chofer QA' ELSE 'Peoneta QA' END;
            INSERT INTO bsale.users(id,role,nombre_usuario)
            VALUES (9,'gerencia','Supervisor QA'),(10,'operativo','Ajeno QA'),(11,'operativo','Otra oficina QA');
            CREATE TABLE bsale.companies(company_id integer PRIMARY KEY);
            INSERT INTO bsale.companies VALUES (3);
        """)
        for migration in ("061_auth_user_companies", "064_auth_user_apps", "065_auth_user_operational_profiles",
                          "066_auth_user_offices", "085_transport_productivity", "085_transport_productivity"):
            c.execute((MIGRATIONS.parent / f"{migration}.sql").read_text(encoding="utf-8"))
        _plan(c, day=date(2024, 1, 10))
        c.execute("""
            INSERT INTO app.user_companies(user_id,company_id) SELECT id,3 FROM bsale.users;
            INSERT INTO app.user_apps(user_id,app_code)
            SELECT id,CASE WHEN id=9 THEN 'erp' ELSE 'pwa' END FROM bsale.users;
            INSERT INTO app.user_offices(user_id,company_id,office_id)
            SELECT id,3,CASE WHEN id=11 THEN 4 ELSE 1 END FROM bsale.users;
            INSERT INTO app.user_operational_profiles(user_id,profile_code)
            VALUES (7,'chofer'),(8,'bodega'),(10,'chofer'),(11,'bodega');
            INSERT INTO distribuidora.transport_policy(effective_month,version,routes,boxes)
            VALUES ('2024-01-01','demo','[{"min":100,"amount":9}]','[{"min":2,"amount":4}]');
            UPDATE distribuidora.dispatch_plan SET assistant_count=1, peonetas_recorded=true;
            UPDATE distribuidora.dispatch_plan_picking_products SET units_per_box=2;
        """)

    def connect():
        return psycopg2.connect(os.environ["PRODUCTIVITY_TEST_DSN"], dbname=connection.info.dbname)

    monkeypatch.setattr(simulation, "get_connection", connect)
    month, manager = "2024-01", {"id": 9, "role": "gerencia"}

    def change(snapshot, action, **data):
        return simulation.run(manager, month, action=action, fields={
            "revision": snapshot["revision"], "reason": "Detalle privado QA", **data,
        })

    initial = simulation.run(manager, month)
    assert initial["problems"]
    assert "u:11" not in {item["key"] for item in initial["workers"]}
    crew = change(initial, "crew", plan_id=1, keys=["u:8"])
    assert not crew["problems"]
    from backend.services.distribuidora.dispatch_plan_driver_service import _departure_check
    with connection, connection.cursor() as c:
        test_plan = dict(id=1, driver_user_id=7, planning_date=date(2024,1,1), document_count=1)
        before = _departure_check(c, test_plan)
        assert before["helpers"] == [next(p["name"] for p in crew["people"] if p["key"] == "u:8")]
        assert before["version"] == 1 and before["assistant_count"] == 1
        assert _departure_check(c, dict(test_plan, driver_user_id=10)) is None
    assert len(crew["people"]) == 2 and all(p["total"] == 13 for p in crew["people"])
    with pytest.raises(HTTPException) as stale:
        change(initial, "review", plan_id=1, key="u:7", status="failed")
    assert stale.value.status_code == 409
    reviewed = change(crew, "review", plan_id=1, key="u:7", status="failed")
    assert {p["key"]: p["total"] for p in reviewed["people"]} == {"u:7": 4, "u:8": 13}

    for uid, role, total in ((7, "chofer", 4), (8, "peoneta", 13)):
        own = simulation.run({"id": uid}, month, own=True)
        assert own["person"]["total"] == total and own["routes"][0]["role"] == role
        for private in ("Cliente QA", "Detalle privado QA", "Peoneta QA" if uid == 7 else "Chofer QA"):
            assert private not in str(own)
    unrelated = simulation.run({"id": 10}, month, own=True)
    assert not unrelated["routes"] and not unrelated["person"]
    with pytest.raises(HTTPException) as forbidden:
        simulation.run({"id": 11}, month, own=True)
    assert forbidden.value.status_code == 403

    with connection, connection.cursor() as c:
        c.execute("UPDATE distribuidora.delivery_visits SET version=version+1")
    invalidated = simulation.run(manager, month)
    assert invalidated["routes"][0]["crew"][0]["status"] == "pending"
    with pytest.raises(HTTPException) as blocked:
        change(invalidated, "close")
    assert blocked.value.status_code == 409
    validated = change(invalidated, "review", plan_id=1, key="u:7", status="met")
    closed = change(validated, "close")
    assert closed["closed"] and closed["routes"][0]["boxes"] == 3

    with connection, connection.cursor() as c:
        c.execute("UPDATE distribuidora.dispatch_plan_picking_products SET units_per_box=NULL")
    assert simulation.run(manager, month)["people"] == closed["people"]
    assert simulation.run({"id": 8}, month, own=True)["person"]["total"] == 13
    reopened = change(closed, "reopen")
    assert not reopened["closed"] and reopened["routes"][0]["boxes_pending"]
    assert reopened["problems"]
    reconciled = change(reopened, "boxes", plan_id=1, boxes=2)
    assert not reconciled["routes"][0]["boxes_pending"]
    assert reconciled["routes"][0]["boxes"] == 2
    registered = change(reconciled, "workers", name="Suplente QA")
    helper = next(p["key"] for p in registered["workers"] if p["name"] == "Suplente QA")
    replaced = change(registered, "crew", plan_id=1, keys=[helper])
    assert replaced["routes"][0]["boxes_pending"]
    assert {p["key"] for p in replaced["people"]} == {"u:7", helper}
    assert simulation.run({"id": 8}, month, own=True)["routes"] == []
    with connection.cursor() as c:
        c.execute("SELECT count(*) FROM bsale.users")
        assert c.fetchone()[0] == 5  # El alta de un peoneta no crea credenciales.

    # Aunque se vuelva a la misma cantidad, la asignación nominal ya no es fiable.
    with connection, connection.cursor() as c:
        c.execute("""INSERT INTO distribuidora.dispatch_plan_order_events(dispatch_plan_id, action)
                     VALUES (1, 'update_peonetas'), (1, 'update_peonetas')""")
        assert not _departure_check(c, test_plan)["helpers"]
    recheck = simulation.run(manager, month)
    assert {p["key"] for p in recheck["people"]} == {"u:7"}
    assert recheck["problems"]
    with connection, connection.cursor() as c:
        c.execute("""UPDATE distribuidora.dispatch_plan_orders SET excluded_at=now(),
                     excluded_by_user_id=7,exclude_reason='Prueba',exclusion_kind='admin'""")
        assert any("fuera del plan" in msg for msg in _departure_check(c, test_plan)["alerts"])


def test_discrepancy_in_settlement_or_document_forces_individual_review(cur):
    cur.execute("UPDATE distribuidora.delivery_document_results SET result_status='partial'")
    assert _one(cur)["status"] == "pending"
    cur.execute("""
        UPDATE distribuidora.delivery_document_results SET result_status='full';
        INSERT INTO distribuidora.dispatch_plan_cuadratura (dispatch_plan_id, not_loaded_v2)
        VALUES (1, '[{"units": 2}]');
    """)
    disputed = _one(cur)
    assert disputed["status"] == "pending" and disputed["boxes_pending"]


@pytest.mark.parametrize("status", ["dispatched", "delivered", "closed", "squared"])
def test_completed_route_remains_in_monthly_report(cur, status):
    cur.execute("UPDATE distribuidora.dispatch_plan SET status=%s", (status,))
    assert _one(cur)["status"] == "met"


def test_unquantified_partial_defers_box_bonus_for_entire_crew(cur):
    cur.execute("""
        UPDATE distribuidora.delivery_visits SET status='partial',closure_review_status='pending_review';
        UPDATE distribuidora.delivery_document_results SET result_status='partial';
        DELETE FROM distribuidora.delivery_line_results;
    """)
    route = _one(cur)
    assert route["partial"] == 1 and route["status"] == "pending"
    assert route["boxes_pending"] and route["stops"][0]["boxes"] is None
    assert "Posible reentrega" not in route["flags"]
    route["crew"] = [{"key": str(i), "name": name, "status": route["status"]}
                     for i, name in enumerate(("Chofer QA", "Peoneta QA"))]
    crew = simulation.summarize([route], {"routes": [], "boxes": [{"min": 0, "amount": 1}]})
    assert len(crew) == 2
    assert all(p["boxes_pending"] and p["box_bonus"] is None and p["total"] is None for p in crew)
