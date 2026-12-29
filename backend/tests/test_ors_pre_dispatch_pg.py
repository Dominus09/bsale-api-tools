"""Pre-despacho ORS, asignación y lectura PWA en PostgreSQL local y desechable.

SIMPLE_PLANNING_TEST_DSN debe apuntar a un PostgreSQL local de pruebas con CREATEDB.
"""
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import date
from pathlib import Path
from threading import Barrier
from uuid import uuid4

import psycopg2
from psycopg2 import sql
import pytest
from fastapi import HTTPException

from backend.auth import multiapp
from backend.routers import distribuidora_dispatch_plan as api
from backend.routers import distribuidora_pwa_driver as pwa
from backend.services.distribuidora import dispatch_plan_driver_service as drivers
from backend.services.distribuidora import dispatch_plan_service as plans


DSN = (os.getenv("SIMPLE_PLANNING_TEST_DSN") or "").strip()
pytestmark = pytest.mark.skipif(not DSN, reason="Requiere PostgreSQL local de pruebas")
MIGRATIONS = Path(__file__).resolve().parents[1] / "sql" / "distribuidora"


def _setup(cur):
    cur.execute("""
        CREATE SCHEMA bsale;
        CREATE SCHEMA app;
        CREATE SCHEMA distribuidora;
        CREATE TABLE bsale.users (
            id integer PRIMARY KEY, email text, role text, active boolean, nombre_usuario text
        );
        CREATE TABLE app.user_apps(user_id int, app_code text, active boolean);
        CREATE TABLE app.user_operational_profiles(user_id int, profile_code text, active boolean);
        CREATE TABLE app.user_companies(user_id int, company_id int);
        CREATE TABLE app.user_offices(user_id int, company_id int, office_id int);
        INSERT INTO bsale.users VALUES
            (10, 'a@example.test', 'operativo', true, 'Chofer A'),
            (11, 'b@example.test', 'operativo', true, 'Chofer B'),
            (12, 'c@example.test', 'operativo', true, 'Otra oficina');
        INSERT INTO app.user_apps SELECT id, 'pwa', true FROM bsale.users;
        INSERT INTO app.user_operational_profiles SELECT id, 'chofer', true FROM bsale.users;
        INSERT INTO app.user_companies SELECT id, 3 FROM bsale.users;
        INSERT INTO app.user_offices VALUES (10,3,1), (11,3,1), (12,3,4);

        CREATE TABLE distribuidora.trucks (
            id int PRIMARY KEY, name text, plate text, max_weight_kg int, active boolean
        );
        INSERT INTO distribuidora.trucks VALUES (2, 'Hino', 'QA0011', 4100, true);
        CREATE TABLE distribuidora.route_planning_summary (
            planning_date date, truck text, driver text, general_observation text,
            assistant_1 text, assistant_2 text
        );
        INSERT INTO distribuidora.route_planning_summary (planning_date, truck, driver)
        VALUES ('2026-12-23', 'Hino', 'Chofer B');
        CREATE TABLE distribuidora.documents (
            document_id bigint PRIMARY KEY, source_document_id bigint, state int,
            company_id int, office_id int, document_type_id int
        );
        INSERT INTO distribuidora.documents VALUES (901, 5001, 0, 3, 1, 33), (902, 5002, 0, 3, 1, 33);
        CREATE VIEW distribuidora.v_orders_purchase_status AS
            SELECT document_id, false AS is_invoiced, NULL::bigint AS invoicing_document_id
            FROM distribuidora.documents;
        CREATE VIEW distribuidora.v_documents_latest AS
            SELECT document_id, 0 AS total_amount FROM distribuidora.documents;
    """)
    for number in (21, 23, 25, 27, 34, 37, 43, 50, 52, 54):
        migration, = MIGRATIONS.glob(f"{number:03}_*.sql")
        cur.execute(migration.read_text(encoding="utf-8"))
    cur.execute("ALTER TABLE distribuidora.dispatch_plan_orders ADD COLUMN excluded_at timestamptz")


@pytest.fixture
def db(monkeypatch):
    options = psycopg2.extensions.parse_dsn(DSN)
    if options.get("hostaddr", options.get("host")) not in {"127.0.0.1", "::1", "localhost"}:
        pytest.skip("Solo se ejecuta contra PostgreSQL local")
    name = "qa_ors_" + uuid4().hex

    def connect():
        return psycopg2.connect(DSN, dbname=name)

    with closing(psycopg2.connect(DSN)) as admin, admin.cursor() as cur:
        admin.autocommit = True
        cur.execute("SELECT rolcreatedb OR rolsuper FROM pg_roles WHERE rolname = current_user")
        if not cur.fetchone()[0]:
            pytest.skip("Se requiere CREATEDB para aislar la prueba")
        cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            with closing(connect()) as conn, conn, conn.cursor() as setup:
                _setup(setup)
            for module in (plans, drivers, multiapp, pwa.read_svc):
                monkeypatch.setattr(module, "get_connection", connect)
            # Las vistas de peso y datos comerciales de Bsale no forman parte de esta prueba.
            monkeypatch.setattr(plans, "_enrich_orders_snapshot", lambda cur, orders: orders)
            monkeypatch.setattr(plans, "freeze_orders_weight", lambda cur, orders, **kw: orders)
            monkeypatch.setattr(plans, "fetch_live_metrics_by_document_ids", lambda *_: {})
            monkeypatch.setattr(plans, "_try_auto_generate_picking_snapshot", lambda _: None)
            monkeypatch.setattr(plans.repo, "_EXCLUDE_COLS_READY", None)
            yield connect
        finally:
            cur.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))


def _confirm(uid, doc=901, *, session_id=None, assistant_count=None):
    body = api.ConfirmDispatchPlanBody(
        plan_session_id=session_id or f"sesion-ors-{doc}", truck_id=2, route_name="Sur",
        planning_date=date(2026, 12, 23), driver_user_id=uid,
        driver_count=1, diesel_price_per_liter=1600,
        orders=[{"oc_document_id": doc, "client_id": 333, "oc_total_amount": 15000}],
        **({"assistant_count": assistant_count} if assistant_count is not None else {}),
    )
    return api.confirm_plan(body, _ops={"id": 5, "role": "gerencia"})


def _assert_nothing_saved(connect):
    with closing(connect()) as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT (SELECT count(*) FROM distribuidora.dispatch_plan),
                   (SELECT count(*) FROM distribuidora.dispatch_plan_orders),
                   (SELECT count(*) FROM distribuidora.dispatch_plan_order_events)
        """)
        assert cur.fetchone() == (0, 0, 0)


def test_ors_visible_to_selected_driver_before_picking(db, monkeypatch):
    visible = []
    monkeypatch.setattr(
        plans, "_try_auto_generate_picking_snapshot",
        lambda plan_id: visible.extend(drivers.list_plans_for_driver_user(10)),
    )
    plan = _confirm(10)["plan"]
    assert plan["driver_user_id"] == 10
    assert plan["driver_name"] == "Chofer A"  # Prevalece sobre el nombre histórico del camión.
    assert [p["id"] for p in visible] == [plan["id"]]
    assert visible[0]["planning_date"] == date(2026, 12, 23)
    assert visible[0]["order_count"] == 1 and visible[0]["document_count"] == 0
    assert drivers.list_plans_for_driver_user(11) == []
    restored, = plans.list_session_plans("sesion-ors-901")
    assert (restored["driver_user_id"], restored["driver_name"]) == (10, "Chofer A")
    with closing(db()) as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT action, payload->>'new_driver_user_id', payload->>'actor_user_id'
            FROM distribuidora.dispatch_plan_order_events WHERE dispatch_plan_id = %s
        """, (plan["id"],))
        assert cur.fetchall() == [("assign_driver", "10", "5")]
    with pytest.raises(HTTPException) as conflict:
        _confirm(11)
    assert conflict.value.status_code == 409
    assert drivers.list_plans_for_driver_user(11) == []
    second = _confirm(10, 902)
    assert [p["id"] for p in second["same_day_conflicts"]] == [plan["id"]]


def test_ors_without_route_keeps_all_orders_driver_and_manual_costs(db, monkeypatch):
    picking_attempts = []
    monkeypatch.setattr(plans, "_try_auto_generate_picking_snapshot", picking_attempts.append)
    with closing(db()) as conn, conn, conn.cursor() as cur:
        cur.execute("""
            INSERT INTO distribuidora.documents
            SELECT n, 4100+n, 0, 3, 1, 33 FROM generate_series(903, 923) AS n
        """)
    orders = [
        {
            "oc_document_id": 924 - i, "route_order": i, "client_id": 200 + i,
            "lat": -42.1 if i <= 19 else None, "lng": -73.5 if i <= 19 else None,
        }
        for i in range(1, 24)
    ]
    body = api.ConfirmDispatchPlanBody(
        plan_session_id="sesion-sin-ors", truck_id=2, route_name="Sur",
        planning_date=date(2026, 12, 23), driver_user_id=10, assistant_count=2,
        diesel_price_per_liter=1600, ferry_cost_clp=4000, extras_cost_clp=1500,
        ors_metrics_calculated=False, km_total=None, duration_min=None,
        liters_estimated=None, route_geometry=None, orders=orders,
    )
    actor = {"id": 5, "role": "gerencia"}
    plan = api.confirm_plan(body, _ops=actor)["plan"]
    assert plan["planning_origin"] == "ors"
    assert plan["ors_metrics_calculated"] is False
    assert picking_attempts == [plan["id"]]
    visible, = drivers.list_plans_for_driver_user(10)
    assert visible["id"] == plan["id"] and visible["order_count"] == 23
    assert visible["planning_date"] == date(2026, 12, 23)
    with closing(db()) as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT km_total, duration_min, liters_estimated, route_geometry,
                   fuel_cost_clp, total_route_cost_clp, ferry_cost_clp, extras_cost_clp,
                   assistant_count, peonetas_recorded
            FROM distribuidora.dispatch_plan WHERE id = %s
        """, (plan["id"],))
        assert cur.fetchone() == (None, None, None, None, 0, 0, 4000, 1500, 2, True)
        cur.execute("""
            SELECT oc_document_id, route_order, lat, lng FROM distribuidora.dispatch_plan_orders
            WHERE dispatch_plan_id = %s ORDER BY route_order
        """, (plan["id"],))
        assert cur.fetchall() == [
            (o["oc_document_id"], o["route_order"], o["lat"], o["lng"]) for o in orders
        ]
    with pytest.raises(HTTPException) as duplicate:
        api.confirm_plan(body, _ops=actor)
    assert duplicate.value.status_code == 409
    restored, = plans.list_session_plans("sesion-sin-ors")
    assert restored["id"] == plan["id"] and restored["order_count"] == 23
    assert restored["planning_origin"] == "ors" and restored["ors_metrics_calculated"] is False
    assert picking_attempts == [plan["id"]]


@pytest.mark.parametrize("reported, expected", [(None, (0, False)), (0, (0, True)), (2, (2, True))])
def test_ors_distinguishes_explicit_zero_from_missing_before_picking(db, monkeypatch, reported, expected):
    visible = []

    def read_for_picking(plan_id):
        with closing(db()) as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT assistant_count, peonetas_recorded FROM distribuidora.dispatch_plan WHERE id=%s",
                (plan_id,),
            )
            visible.append(cur.fetchone())

    monkeypatch.setattr(plans, "_try_auto_generate_picking_snapshot", read_for_picking)
    _confirm(10, assistant_count=reported)
    assert visible == [expected]


def test_wrong_office_rejects_entire_dispatch(db):
    with pytest.raises(HTTPException) as denied:
        _confirm(12)
    assert denied.value.status_code == 403
    _assert_nothing_saved(db)


def test_ors_same_truck_session_serializes_different_orders(db, monkeypatch):
    # Dos pestañas, dos choferes y OC disjuntas. Los locks por OC no se cruzan.
    session = "sesion-ors-simultanea"
    start = Barrier(2)
    insert = plans.repo.insert_dispatch_plan

    def insert_with_overlap(cur, fields):
        result = insert(cur, fields)
        cur.execute("SELECT pg_sleep(0.2)")  # mantener el primer INSERT sin commit
        return result

    monkeypatch.setattr(plans.repo, "insert_dispatch_plan", insert_with_overlap)

    def confirm(uid, doc):
        start.wait(timeout=5)
        try:
            _confirm(uid, doc, session_id=session)
        except HTTPException as exc:
            assert exc.status_code == 409 and "este camión" in exc.detail
            return None
        return uid, doc

    with ThreadPoolExecutor(max_workers=2) as pool:
        attempts = [pool.submit(confirm, uid, doc) for uid, doc in [(10, 901), (11, 902)]]
        outcomes = [attempt.result(timeout=15) for attempt in attempts]
    winner, = [outcome for outcome in outcomes if outcome is not None]
    plan, = plans.list_session_plans(session)
    assert plan["driver_user_id"] == winner[0]
    with closing(db()) as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT p.driver_user_id, o.oc_document_id
            FROM distribuidora.dispatch_plan p
            JOIN distribuidora.dispatch_plan_orders o ON o.dispatch_plan_id = p.id
            JOIN distribuidora.dispatch_plan_order_events e ON e.dispatch_plan_id = p.id
            WHERE e.action = 'assign_driver'
        """)
        assert cur.fetchall() == [winner]


def test_session_lookup_distinguishes_no_plans_from_sql_failure(db):
    def lookup():
        return api.list_plans_by_session("sesion-ors-901", user={"id": 5, "role": "gerencia"})

    assert lookup() == {"items": []}
    _confirm(10)
    with closing(db()) as conn, conn, conn.cursor() as cur:
        cur.execute("ALTER TABLE distribuidora.dispatch_plan RENAME TO plan_temporal")
    with pytest.raises(HTTPException) as unavailable:
        lookup()
    assert unavailable.value.status_code == 503


def test_recheck_access_after_selector_loaded(db):
    offered = drivers.list_available_drivers(company_id=3, office_id=1)["items"]
    assert {d["user_id"] for d in offered} == {10, 11}
    with closing(db()) as conn, conn, conn.cursor() as cur:
        cur.execute("UPDATE app.user_apps SET active = false WHERE user_id = 10")
    with pytest.raises(HTTPException) as denied:
        _confirm(10)
    assert denied.value.detail["code"] == "pwa_required"
    _assert_nothing_saved(db)


def test_failed_assignment_event_rolls_back_dispatch(db):
    with closing(db()) as conn, conn, conn.cursor() as cur:
        cur.execute("""
            ALTER TABLE distribuidora.dispatch_plan_order_events
            ADD CONSTRAINT reject_assignment CHECK (action <> 'assign_driver')
        """)
    with pytest.raises(psycopg2.errors.CheckViolation):
        _confirm(10)
    _assert_nothing_saved(db)


@pytest.mark.parametrize("office,kind", [(4, 33), (1, 6)])
def test_only_central_warehouse_purchase_orders_are_accepted(db, office, kind):
    with closing(db()) as conn, conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE distribuidora.documents SET office_id = %s, document_type_id = %s
            WHERE document_id = 901
        """, (office, kind))
    with pytest.raises(HTTPException) as conflict:
        _confirm(10)
    assert conflict.value.status_code == 409
    _assert_nothing_saved(db)


def test_post_commit_failure_still_returns_confirmed_dispatch(db, monkeypatch):
    def fail_picking(plan_id):
        raise RuntimeError("Picking temporalmente no disponible")

    monkeypatch.setattr(plans, "_try_auto_generate_picking_snapshot", fail_picking)
    monkeypatch.setattr(plans, "get_dispatch_plan", lambda plan_id: None)
    result = _confirm(10)
    assert result["picking_warning"]
    assert [row["oc_document_id"] for row in result["orders"]] == [901]
    plan = result["plan"]
    assert plan["driver_user_id"] == 10
    assert plan["driver_name"] == "Chofer A"
    assert plan["planning_date"] == "2026-12-23"
    persisted, = drivers.list_plans_for_driver_user(10)
    assert persisted["id"] == plan["id"]
    assert persisted["planning_code"] == plan["planning_code"]

def test_ors_confirmation_reaches_mis_despachos_and_follows_driver_change(db):
    plan = _confirm(10)["plan"]

    def mine(uid):
        user = {"id": uid, "_multiapp_scope": multiapp.load_multiapp_scope(uid, always_load_companies=True)}
        return pwa.list_my_despachos(limit=50, user=user)["items"]

    own, = mine(10)
    assert own["id"] == plan["id"] and own["planning_date"] == "2026-12-23"
    assert own["status"] == "planned" and own["driver_user_id"] == 10
    assert mine(11) == []
    drivers.assign_driver_to_plan(
        plan_id=plan["id"], driver_user_id=11, actor={"id": 5, "role": "gerencia"},
        reason="Relevo antes de la salida", company_id=3, office_id=1,
    )
    assert mine(10) == []
    assert [p["id"] for p in mine(11)] == [plan["id"]]


def test_ors_driver_change_keeps_office_of_purchase_orders(db):
    plan = _confirm(10)["plan"]
    with pytest.raises(drivers.DriverAssignError) as denied:
        drivers.assign_driver_to_plan(
            plan_id=plan["id"], driver_user_id=12, actor={"id": 5, "role": "gerencia"},
            reason="Prueba de relevo", company_id=3, office_id=4,
        )
    assert denied.value.code == "office_not_allowed"
    assert drivers.list_plans_for_driver_user(12) == []
    assert len(drivers.list_plans_for_driver_user(10)) == 1


def test_ors_mis_despachos_hides_route_after_office_change(db):
    plan = _confirm(10)["plan"]
    with closing(db()) as conn, conn, conn.cursor() as cur:
        cur.execute("UPDATE app.user_offices SET office_id = 4 WHERE user_id = 10")
    user = {"id": 10, "_multiapp_scope": multiapp.load_multiapp_scope(10, always_load_companies=True)}
    assert pwa.list_my_despachos(limit=50, user=user)["items"] == []
    with pytest.raises(HTTPException) as denied:
        pwa.read_svc.enforce_driver_plan_read_access(user, plan["id"])
    assert denied.value.status_code == 403


def test_driver_exclusions_apply_to_picker_and_stale_submissions(db, monkeypatch):
    monkeypatch.delenv("DISPATCH_EXCLUDED_DRIVER_USER_IDS", raising=False)
    with closing(db()) as conn, conn, conn.cursor() as cur:
        cur.execute("""
            INSERT INTO bsale.users
            SELECT uid, 'test' || uid || '@example.test', 'gerencia', true, 'Supervisión'
            FROM (VALUES (1), (2), (13)) AS accounts(uid);
            INSERT INTO app.user_apps VALUES (1,'pwa',true), (2,'pwa',true), (13,'pwa',true);
            INSERT INTO app.user_operational_profiles VALUES
                (1,'chofer',true), (2,'chofer',true), (13,'chofer',true);
            INSERT INTO app.user_companies VALUES (1,3), (2,3), (13,3);
            INSERT INTO app.user_offices VALUES (1,3,1), (2,3,1), (13,3,1);
        """)
    result = drivers.list_available_drivers(company_id=3, office_id=1, include_diagnostics=True)
    assert {u["user_id"] for u in result["items"]} == {10, 11, 13}
    assert result["diagnostics"]["eligible_count"] == 3
    missing = {d["user_id"]: d["missing"] for d in result["diagnostics"]["ineligible_near_misses"]}
    assert missing[1] == missing[2] == ["driver_assignment_excluded"]
    for uid in (1, 2):
        report = drivers.diagnose_driver_eligibility(uid, company_id=3, office_id=1)
        assert report["active"] and report["has_pwa"] and report["has_chofer_profile"]
        assert not report["eligible"] and report["missing"] == ["driver_assignment_excluded"]
        with pytest.raises(HTTPException) as denied:
            _confirm(uid)
        assert denied.value.status_code == 409
        assert denied.value.detail["code"] == "driver_assignment_excluded"
    _assert_nothing_saved(db)


def test_exclusion_preserves_assigned_plan_and_allows_another_driver(db, monkeypatch):
    plan = _confirm(10)["plan"]
    monkeypatch.setenv("DISPATCH_EXCLUDED_DRIVER_USER_IDS", "10")
    user = {"id": 10, "_multiapp_scope": multiapp.load_multiapp_scope(10, always_load_companies=True)}
    assert [p["id"] for p in pwa.list_my_despachos(limit=50, user=user)["items"]] == [plan["id"]]
    stored, = plans.list_session_plans("sesion-ors-901")
    assert stored["driver_user_id"] == 10
    actor = {"id": 10, "role": "gerencia"}
    drivers.assign_driver_to_plan(
        plan_id=plan["id"], driver_user_id=11, actor=actor,
        reason="Relevo antes de la salida", company_id=3, office_id=1,
    )
    with pytest.raises(drivers.DriverAssignError) as denied:
        drivers.assign_driver_to_plan(
            plan_id=plan["id"], driver_user_id=10, actor=actor,
            reason="Reenvío desde formulario antiguo", company_id=3, office_id=1,
        )
    assert denied.value.code == "driver_assignment_excluded"
    assert [p["id"] for p in drivers.list_plans_for_driver_user(11)] == [plan["id"]]
