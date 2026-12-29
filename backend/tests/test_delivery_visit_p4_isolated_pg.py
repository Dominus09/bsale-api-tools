"""P4: visitas en Postgres aislado (nunca analytics).

Requiere SIMPLE_PLANNING_TEST_DSN.
"""

from __future__ import annotations

import os
from pathlib import Path
import pytest
from fastapi import HTTPException

from backend.repositories.distribuidora import delivery_visit_repo as visit_repo
from backend.services.distribuidora import delivery_visit_service as svc

DSN = (os.getenv("SIMPLE_PLANNING_TEST_DSN") or "").strip()
ROOT = Path(__file__).resolve().parents[2]
SQL_056 = ROOT / "backend" / "sql" / "distribuidora" / "056_delivery_visits_evidence.sql"
SQL_057 = ROOT / "backend" / "sql" / "distribuidora" / "057_delivery_visit_closure_guards.sql"

pytestmark = pytest.mark.skipif(
    not DSN,
    reason="Define SIMPLE_PLANNING_TEST_DSN a Postgres de prueba aislado (nunca analytics)",
)


def _assert_isolated(uri: str) -> None:
    low = uri.lower()
    for b in ("analytics", "quillotana", "prod", "coolify", "neon.tech", "supabase"):
        if b in low:
            raise RuntimeError(f"DSN sospechoso: {b}")


def _connect():
    import psycopg2
    from psycopg2.extras import RealDictCursor

    _assert_isolated(DSN)
    return psycopg2.connect(DSN, cursor_factory=RealDictCursor)


def _split_sql(raw: str) -> list[str]:
    parts: list[str] = []
    buf: list[str] = []
    for line in raw.splitlines():
        if line.strip() == "-- +go":
            chunk = "\n".join(buf).strip()
            if chunk:
                parts.append(chunk)
            buf = []
        else:
            buf.append(line)
    chunk = "\n".join(buf).strip()
    if chunk:
        parts.append(chunk)
    return parts


def _bootstrap(conn):
    cur = conn.cursor()
    cur.execute("CREATE SCHEMA IF NOT EXISTS distribuidora")
    for t in (
        "delivery_report_snapshots",
        "delivery_conformity",
        "delivery_evidence",
        "delivery_collections",
        "delivery_line_results",
        "delivery_document_results",
        "delivery_visit_events",
        "delivery_visits",
        "document_details",
        "dispatch_plan",
    ):
        cur.execute(f"DROP TABLE IF EXISTS distribuidora.{t} CASCADE")
    cur.execute(
        """
        CREATE TABLE distribuidora.dispatch_plan (
            id BIGSERIAL PRIMARY KEY,
            status TEXT NOT NULL DEFAULT 'confirmed',
            planning_code TEXT
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE distribuidora.document_details (
            detail_id BIGINT PRIMARY KEY,
            document_id BIGINT NOT NULL,
            line_number INT,
            variant_id BIGINT,
            variant_description TEXT,
            variant_code TEXT,
            quantity NUMERIC(18, 4)
        )
        """
    )
    conn.commit()
    for path in (SQL_056, SQL_057):
        raw = path.read_text(encoding="utf-8")
        for stmt in _split_sql(raw):
            cur.execute(stmt)
    conn.commit()
    cur.execute(
        "INSERT INTO distribuidora.dispatch_plan (id, planning_code) VALUES (10, 'PLAN-TEST-P4')"
    )
    # Documento 555 con dos líneas mismo variant (identidad distinta)
    cur.execute(
        """
        INSERT INTO distribuidora.document_details
            (detail_id, document_id, line_number, variant_id, variant_description, quantity)
        VALUES
            (88001, 555, 1, 1, 'Prod A', 4),
            (88002, 555, 2, 1, 'Prod A', 2)
        """
    )
    conn.commit()
    cur.close()


@pytest.fixture()
def isolated_db(monkeypatch):
    conn = _connect()
    _bootstrap(conn)
    conn.close()

    def fake_get_connection():
        return _connect()

    monkeypatch.setattr(svc, "get_connection", fake_get_connection)
    yield
    # cleanup soft
    c = _connect()
    cur = c.cursor()
    cur.execute("DROP TABLE IF EXISTS distribuidora.delivery_visits CASCADE")
    c.commit()
    cur.close()
    c.close()


def _user():
    return {"id": 42, "email": "chofer@test.local"}


def test_start_resume_finalize_idempotent(isolated_db, monkeypatch):
    monkeypatch.setattr(
        svc.read_svc, "enforce_driver_plan_read_access", lambda _u, _p: 42
    )
    monkeypatch.setattr(
        svc.loc_svc,
        "_resolve_client",
        lambda _p, _k: {"client_id": 9001, "customer_key": "id:9001", "client_name": "A"},
    )
    monkeypatch.setattr(svc.loc_svc, "_parse_client_id", lambda _k, _c: 9001)
    monkeypatch.setattr(
        svc.loc_svc, "_authorized_company_id_for_plan", lambda _u, _p: 3
    )

    first = svc.start_visit(
        user=_user(),
        plan_id=10,
        customer_key="id:9001",
        latitude=-42.47,
        longitude=-73.76,
        accuracy_m=12.5,
        gps_captured_at="2026-03-15T18:00:00Z",
        gps_source="device",
        idempotency_key="idem-start-1",
    )
    assert first["created"] is True
    assert first["visit"]["status"] == "in_progress"
    visit_id = first["visit"]["id"]
    version = first["visit"]["version"]

    second = svc.start_visit(
        user=_user(),
        plan_id=10,
        customer_key="id:9001",
        latitude=-42.47,
        longitude=-73.76,
        accuracy_m=20.0,
        gps_captured_at="2026-03-15T18:05:00Z",
        idempotency_key="idem-start-2",
    )
    assert second["created"] is False
    assert second["resumed"] is True
    assert second["visit"]["id"] == visit_id

    replay = svc.start_visit(
        user=_user(),
        plan_id=10,
        customer_key="id:9001",
        latitude=-42.47,
        longitude=-73.76,
        accuracy_m=20.0,
        idempotency_key="idem-start-1",
    )
    assert replay["idempotent_replay"] is True
    assert replay["visit"]["id"] == visit_id

    # Cierre "completed" ahora exige líneas + conformidad (probado en otro test).
    # Aquí validamos cancelación simple / no delivered path no aplica; usamos cancel.
    closed = svc.finalize_visit(
        user=_user(),
        plan_id=10,
        visit_id=visit_id,
        expected_version=version,
        status="cancelled",
        latitude=-42.47,
        longitude=-73.76,
        accuracy_m=15.0,
        gps_captured_at="2026-03-15T19:00:00Z",
    )
    assert closed["finalized"] is True
    assert closed["persisted"] is True
    assert closed["visit"]["status"] == "cancelled"

    again = svc.finalize_visit(
        user=_user(),
        plan_id=10,
        visit_id=visit_id,
        expected_version=version,
        status="cancelled",
    )
    assert again["idempotent_replay"] is True
    assert again["finalized"] is False


def test_start_without_gps_requires_exception(isolated_db, monkeypatch):
    monkeypatch.setattr(
        svc.read_svc, "enforce_driver_plan_read_access", lambda _u, _p: 42
    )
    monkeypatch.setattr(
        svc.loc_svc,
        "_resolve_client",
        lambda _p, _k: {"client_id": 9002, "customer_key": "id:9002"},
    )
    monkeypatch.setattr(svc.loc_svc, "_parse_client_id", lambda _k, _c: 9002)
    monkeypatch.setattr(
        svc.loc_svc, "_authorized_company_id_for_plan", lambda _u, _p: 3
    )

    with pytest.raises(HTTPException) as ei:
        svc.start_visit(
            user=_user(),
            plan_id=10,
            customer_key="id:9002",
        )
    assert ei.value.status_code == 400

    ok = svc.start_visit(
        user=_user(),
        plan_id=10,
        customer_key="id:9002",
        gps_exception_code="permission_denied",
        gps_exception_note="Usuario denegó geolocalización",
    )
    assert ok["created"] is True
    assert ok["visit"]["start_gps"]["lat"] is None
    assert ok["visit"]["gps_exception_code"] == "permission_denied"


def test_name_key_blocked(isolated_db, monkeypatch):
    monkeypatch.setattr(
        svc.read_svc, "enforce_driver_plan_read_access", lambda _u, _p: 42
    )
    monkeypatch.setattr(
        svc.loc_svc,
        "_resolve_client",
        lambda _p, _k: {"client_id": None, "customer_key": "name:sin-id"},
    )

    def _raise(_k, _c):
        raise HTTPException(status_code=422, detail="sin id")

    monkeypatch.setattr(svc.loc_svc, "_parse_client_id", _raise)
    with pytest.raises(HTTPException) as ei:
        svc.start_visit(
            user=_user(),
            plan_id=10,
            customer_key="name:sin-id",
            latitude=1.0,
            longitude=1.0,
        )
    assert ei.value.status_code == 422


def test_version_conflict(isolated_db, monkeypatch):
    monkeypatch.setattr(
        svc.read_svc, "enforce_driver_plan_read_access", lambda _u, _p: 42
    )
    monkeypatch.setattr(
        svc.loc_svc,
        "_resolve_client",
        lambda _p, _k: {"client_id": 9003, "customer_key": "id:9003"},
    )
    monkeypatch.setattr(svc.loc_svc, "_parse_client_id", lambda _k, _c: 9003)
    monkeypatch.setattr(
        svc.loc_svc, "_authorized_company_id_for_plan", lambda _u, _p: 3
    )

    started = svc.start_visit(
        user=_user(),
        plan_id=10,
        customer_key="id:9003",
        latitude=-41.0,
        longitude=-73.0,
        accuracy_m=8.0,
    )
    visit_id = started["visit"]["id"]

    with pytest.raises(HTTPException) as ei:
        svc.finalize_visit(
            user=_user(),
            plan_id=10,
            visit_id=visit_id,
            expected_version=99,
            status="cancelled",
        )
    assert ei.value.status_code == 409


def test_tables_ready_realdict(isolated_db):
    conn = _connect()
    cur = conn.cursor()
    assert visit_repo.tables_ready(cur) is True
    cur.close()
    conn.close()


def test_lines_collection_and_report(isolated_db, monkeypatch):
    monkeypatch.setattr(
        svc.read_svc, "enforce_driver_plan_read_access", lambda _u, _p: 42
    )
    monkeypatch.setattr(
        svc.loc_svc,
        "_resolve_client",
        lambda _p, _k: {
            "client_id": 9010,
            "customer_key": "id:9010",
            "client_name": "Razón social de prueba",
            "fantasy_name": "Cliente Test",
            "documents": [
                {"related_document_id": 555, "document_type": "boleta",
                 "document_number": 9001, "document_total": 12000},
            ],
        },
    )
    monkeypatch.setattr(svc.loc_svc, "_parse_client_id", lambda _k, _c: 9010)
    monkeypatch.setattr(
        svc.loc_svc, "_authorized_company_id_for_plan", lambda _u, _p: 3
    )
    monkeypatch.setattr(
        svc.loc_svc,
        "_normalize_facade_image",
        lambda raw, _mime: (raw, "image/jpeg", "jpg"),
    )

    class _FakeStorage:
        ObjectStorageNotConfigured = type("ObjectStorageNotConfigured", (Exception,), {})

        @staticmethod
        def build_delivery_evidence_object_key(**_k):
            return "evid/test-closed.jpg"

        @staticmethod
        def put_bytes(**_k):
            return None

        @staticmethod
        def object_exists(_k):
            return True

    monkeypatch.setattr(svc, "storage", _FakeStorage)

    started = svc.start_visit(
        user=_user(),
        plan_id=10,
        customer_key="id:9010",
        latitude=-42.0,
        longitude=-73.0,
        accuracy_m=10.0,
    )
    vid = started["visit"]["id"]
    ver = started["visit"]["version"]

    saved = svc.save_document_lines(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        related_document_id=555,
        oc_document_id=100,
        document_number=9001,
        document_type="boleta",
        document_total=12000,
        result_status="partial",
        notes=None,
        lines=[
            {
                "source_detail_id": 88001,
                "line_number": 1,
                "variant_id": 1,
                "product_name": "Prod A",
                "planned_units": 4,
                "delivered_units": 3,
                "undelivered_reason": "physical_shortage",
            },
            {
                "source_detail_id": 88002,
                "line_number": 2,
                "variant_id": 1,
                "product_name": "Prod A",
                "planned_units": 2,
                "delivered_units": 2,
            },
        ],
    )
    assert len(saved["lines"]) == 2
    assert {int(x["source_detail_id"]) for x in saved["lines"]} == {88001, 88002}
    assert saved["persisted"] is True
    assert float(saved["lines"][0]["undelivered_units"]) == 3.0 or float(
        saved["lines"][0]["undelivered_units"]
    ) == 1.0

    col = svc.declare_collection(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        document_result_id=int(saved["document_result"]["id"]),
        method="cash",
        document_amount=12000,
        declared_amount=5000,
        note="parcial",
    )
    assert col["persisted"] is True

    # Local cerrado exige fotografía confirmada (no basta excepción).
    evid = svc.upload_incident_evidence(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        evidence_kind="closed_store",
        data=b"\xff\xd8\xff" + b"0" * 128,
        content_type="image/jpeg",
        latitude=-42.0,
        longitude=-73.0,
        accuracy_m=12.0,
        idempotency_key="p4-closed-photo-1",
        proximity_exception_code="test_lab",
        proximity_exception_note="Prueba aislada sin georef de cliente",
    )
    assert evid["persisted"] is True
    assert evid["evidence"].get("upload_confirmed") is True

    # No delivered: líneas con entregado>0 bloquearían; limpiamos vía status none
    # Re-guardar líneas en 0 entregado
    cleared = svc.save_document_lines(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        related_document_id=555,
        oc_document_id=100,
        document_number=9001,
        document_type="boleta",
        document_total=12000,
        result_status="none",
        notes=None,
        lines=[
            {
                "source_detail_id": 88001,
                "variant_id": 1,
                "product_name": "Prod A",
                "planned_units": 4,
                "delivered_units": 0,
                "undelivered_reason": "physical_shortage",
            },
            {
                "source_detail_id": 88002,
                "variant_id": 1,
                "product_name": "Prod A",
                "planned_units": 2,
                "delivered_units": 0,
                "undelivered_reason": "physical_shortage",
            },
        ],
    )
    # Cada save_document_lines incrementa version; no usar la de start.
    assert int(cleared["visit_version"]) >= int(ver)

    from datetime import datetime, timezone

    gps_ts = datetime.now(timezone.utc).isoformat()
    closed = svc.finalize_visit(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        expected_version=int(cleared["visit_version"]),
        status="not_delivered",
        result_reason="closed_store",
        result_note="Local cerrado prueba",
        latitude=-42.0,
        longitude=-73.0,
        accuracy_m=12.0,
        gps_captured_at=gps_ts,
        gps_exception_code="client_gps_missing",
        gps_exception_note="Prueba aislada: cliente sin coordenadas referenciales",
    )
    assert closed["finalized"] is True
    # Excepción de proximidad → pending_review (no inventar verified).
    assert closed["closure_review_status"] == "pending_review"

    # Un reporte legado con el marcador «Cliente» debe corregirse sin borrar la auditoría.
    conn = _connect()
    cur = conn.cursor()
    old = visit_repo.insert_report_snapshot(
        cur, visit_id=vid, report_text="🏪 Cliente · Boleta 9001",
        payload={}, generated_by_user_id=42,
    )
    conn.commit()
    conn.close()
    report = svc.build_whatsapp_report(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        client_name="Cliente",
        planning_code="PLAN-TEST-P4",
        driver_name="Chofer Test",
    )
    assert "Cliente Test" in report["report_text"]
    assert "Boleta 9001 $12.000" in report["report_text"]
    assert report["snapshot_id"] != old["id"]
    assert report["idempotent_replay"] is False
    assert "LOCAL CERRADO" in report["report_text"] or "CERRADO" in report["header"]
    assert "Chofer Test" in report["report_text"]
    assert "PLAN-TEST-P4" in report["report_text"]
    assert report["share"]["delivery_claimed"] is False
    assert report["share"]["auto_send"] is False
    assert "-42.0" not in report["report_text"]
    assert "r2.dev" not in report["report_text"].lower()
    assert "group_invite_link" in report["omitted"]
    assert "photos" in report["omitted"]
    # Anti-duplicado: reintento reutiliza snapshot.
    again = svc.build_whatsapp_report(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        client_name="Otra parada",
        planning_code="PLAN-TEST-P4",
        driver_name="Chofer Test",
    )
    assert again.get("idempotent_replay") is True
    assert again["snapshot_id"] == report["snapshot_id"]
    assert again["report_text"] == report["report_text"]
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT report_text FROM distribuidora.delivery_report_snapshots WHERE visit_id = %s ORDER BY id",
        (vid,),
    )
    assert [row["report_text"] for row in cur.fetchall()] == [old["report_text"], report["report_text"]]
    conn.close()


def test_schema_integrity_restrict_and_composites(isolated_db):
    """056: RESTRICT al plan + FK compuestas + columnas 057."""
    conn = _connect()
    cur = conn.cursor()

    def _val(row, key=None):
        if row is None:
            return None
        if isinstance(row, dict) or hasattr(row, "keys"):
            if key is not None:
                return row[key]
            return next(iter(row.values()))
        return row[0] if key is None else row[key]

    tables = [
        "delivery_visits",
        "delivery_visit_events",
        "delivery_document_results",
        "delivery_line_results",
        "delivery_collections",
        "delivery_evidence",
        "delivery_conformity",
        "delivery_report_snapshots",
    ]
    for t in tables:
        cur.execute(
            "SELECT to_regclass(%s) IS NOT NULL AS ok",
            (f"distribuidora.{t}",),
        )
        assert _val(cur.fetchone(), "ok") is True, t

    for col in ("closure_review_status",):
        cur.execute(
            """
            SELECT 1 AS ok FROM information_schema.columns
            WHERE table_schema='distribuidora'
              AND table_name='delivery_visits'
              AND column_name=%s
            """,
            (col,),
        )
        assert cur.fetchone() is not None

    for col in (
        "summary_payload",
        "visit_version_at_sign",
        "invalidated_at",
        "invalidate_reason",
    ):
        cur.execute(
            """
            SELECT 1 AS ok FROM information_schema.columns
            WHERE table_schema='distribuidora'
              AND table_name='delivery_conformity'
              AND column_name=%s
            """,
            (col,),
        )
        assert cur.fetchone() is not None

    cur.execute(
        """
        SELECT 1 AS ok FROM information_schema.columns
        WHERE table_schema='distribuidora'
          AND table_name='delivery_line_results'
          AND column_name='source_detail_id'
        """
    )
    assert cur.fetchone() is not None

    cur.execute(
        """
        INSERT INTO distribuidora.delivery_visits (
            company_id, dispatch_plan_id, customer_key, client_id,
            driver_user_id, status
        ) VALUES (3, 10, 'id:77', 77, 42, 'in_progress')
        RETURNING id
        """
    )
    visit_id = int(_val(cur.fetchone(), "id"))
    conn.commit()

    # Borrar plan con visita debe fallar (RESTRICT)
    with pytest.raises(Exception):
        cur.execute("DELETE FROM distribuidora.dispatch_plan WHERE id = 10")
        conn.commit()
    conn.rollback()

    cur.execute(
        """
        INSERT INTO distribuidora.delivery_document_results (
            visit_id, related_document_id, result_status
        ) VALUES (%s, 1, 'full')
        RETURNING id
        """,
        (visit_id,),
    )
    doc_id = int(_val(cur.fetchone(), "id"))
    conn.commit()

    # Línea con visit_id ajeno debe fallar (FK compuesta)
    cur.execute(
        """
        INSERT INTO distribuidora.delivery_visits (
            company_id, dispatch_plan_id, customer_key, client_id,
            driver_user_id, status
        ) VALUES (3, 10, 'id:78', 78, 42, 'in_progress')
        RETURNING id
        """
    )
    other_visit = int(_val(cur.fetchone(), "id"))
    conn.commit()
    with pytest.raises(Exception):
        cur.execute(
            """
            INSERT INTO distribuidora.delivery_line_results (
                visit_id, document_result_id, source_detail_id,
                planned_units, delivered_units, undelivered_units
            ) VALUES (%s, %s, 1, 1, 1, 0)
            """,
            (other_visit, doc_id),
        )
        conn.commit()
    conn.rollback()

    # Evidencia con company_id distinto debe fallar
    with pytest.raises(Exception):
        cur.execute(
            """
            INSERT INTO distribuidora.delivery_evidence (
                visit_id, company_id, evidence_kind, object_key,
                captured_by_user_id, upload_confirmed
            ) VALUES (%s, 99, 'closed_store', 'k/test', 42, TRUE)
            """,
            (visit_id,),
        )
        conn.commit()
    conn.rollback()

    # Dos líneas mismo variant, distinto source_detail_id: OK
    cur.execute(
        """
        INSERT INTO distribuidora.delivery_line_results (
            visit_id, document_result_id, source_detail_id, variant_id,
            planned_units, delivered_units, undelivered_units
        ) VALUES
            (%s, %s, 1001, 55, 2, 2, 0),
            (%s, %s, 1002, 55, 3, 1, 2)
        """,
        (visit_id, doc_id, visit_id, doc_id),
    )
    conn.commit()

    # Mismo source_detail_id duplicado: NO
    with pytest.raises(Exception):
        cur.execute(
            """
            INSERT INTO distribuidora.delivery_line_results (
                visit_id, document_result_id, source_detail_id, variant_id,
                planned_units, delivered_units, undelivered_units
            ) VALUES (%s, %s, 1001, 55, 1, 1, 0)
            """,
            (visit_id, doc_id),
        )
        conn.commit()
    conn.rollback()

    cur.close()
    conn.close()


def test_progressive_line_upsert_keeps_prior_lines(isolated_db, monkeypatch):
    """Guardar línea a línea no borra las ya persistidas; pending hasta completar."""
    monkeypatch.setattr(
        svc.read_svc, "enforce_driver_plan_read_access", lambda _u, _p: 42
    )
    monkeypatch.setattr(
        svc.loc_svc,
        "_resolve_client",
        lambda _p, _k: {"client_id": 9010, "customer_key": "id:9010"},
    )
    monkeypatch.setattr(svc.loc_svc, "_parse_client_id", lambda _k, _c: 9010)
    monkeypatch.setattr(
        svc.loc_svc, "_authorized_company_id_for_plan", lambda _u, _p: 3
    )

    started = svc.start_visit(
        user=_user(),
        plan_id=10,
        customer_key="id:9010",
        latitude=-42.0,
        longitude=-73.0,
        accuracy_m=10.0,
    )
    vid = started["visit"]["id"]

    first = svc.save_document_lines(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        related_document_id=555,
        oc_document_id=100,
        document_number=9001,
        document_type="boleta",
        document_total=12000,
        result_status="pending",
        notes=None,
        lines=[
            {
                "source_detail_id": 88001,
                "line_number": 1,
                "variant_id": 1,
                "product_name": "Prod A",
                "planned_units": 4,
                "delivered_units": 4,
            }
        ],
    )
    assert first["persisted"] is True
    assert first["document_complete"] is False
    assert first["document_result"]["result_status"] == "pending"
    assert len(first["lines"]) == 1

    second = svc.save_document_lines(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        related_document_id=555,
        oc_document_id=100,
        document_number=9001,
        document_type="boleta",
        document_total=12000,
        result_status="pending",
        notes=None,
        lines=[
            {
                "source_detail_id": 88002,
                "line_number": 2,
                "variant_id": 1,
                "product_name": "Prod A",
                "planned_units": 2,
                "delivered_units": 1,
                "undelivered_reason": "physical_shortage",
            }
        ],
    )
    assert second["document_complete"] is True
    assert {int(x["source_detail_id"]) for x in second["lines"]} == {88001, 88002}
    assert second["document_result"]["result_status"] == "partial"

    # Edición posterior: actualiza 88001 sin perder 88002
    third = svc.save_document_lines(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        related_document_id=555,
        oc_document_id=100,
        document_number=9001,
        document_type="boleta",
        document_total=12000,
        result_status="pending",
        notes=None,
        lines=[
            {
                "source_detail_id": 88001,
                "line_number": 1,
                "variant_id": 1,
                "product_name": "Prod A",
                "planned_units": 4,
                "delivered_units": 2,
                "undelivered_reason": "damaged",
            }
        ],
    )
    by_id = {int(x["source_detail_id"]): x for x in third["lines"]}
    assert len(by_id) == 2
    assert float(by_id[88001]["delivered_units"]) == 2.0
    assert float(by_id[88002]["delivered_units"]) == 1.0
    assert by_id[88001]["undelivered_reason"] == "damaged"


def test_save_lines_version_conflict_and_partial_registered(isolated_db, monkeypatch):
    """expected_version desfasada → 409; parcial/cero quedan persistidas (registradas)."""
    monkeypatch.setattr(
        svc.read_svc, "enforce_driver_plan_read_access", lambda _u, _p: 42
    )
    monkeypatch.setattr(
        svc.loc_svc,
        "_resolve_client",
        lambda _p, _k: {"client_id": 9010, "customer_key": "id:9010"},
    )
    monkeypatch.setattr(svc.loc_svc, "_parse_client_id", lambda _k, _c: 9010)
    monkeypatch.setattr(
        svc.loc_svc, "_authorized_company_id_for_plan", lambda _u, _p: 3
    )

    started = svc.start_visit(
        user=_user(),
        plan_id=10,
        customer_key="id:9010",
        latitude=-42.0,
        longitude=-73.0,
        accuracy_m=10.0,
    )
    vid = started["visit"]["id"]
    v0 = int(started["visit"]["version"])

    first = svc.save_document_lines(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        related_document_id=555,
        oc_document_id=None,
        document_number=9001,
        document_type="boleta",
        document_total=12000,
        result_status="pending",
        notes=None,
        expected_version=v0,
        lines=[
            {
                "source_detail_id": 88001,
                "planned_units": 4,
                "delivered_units": 0,
                "undelivered_reason": "physical_shortage",
                "product_name": "Prod A",
            }
        ],
    )
    assert first["persisted"] is True
    assert first["document_complete"] is False
    assert float(first["lines"][0]["delivered_units"]) == 0.0
    v1 = int(first["visit_version"])
    assert v1 == v0 + 1

    with pytest.raises(HTTPException) as ei:
        svc.save_document_lines(
            user=_user(),
            plan_id=10,
            visit_id=vid,
            related_document_id=555,
            oc_document_id=None,
            document_number=9001,
            document_type="boleta",
            document_total=12000,
            result_status="pending",
            notes=None,
            expected_version=v0,  # stale
            lines=[
                {
                    "source_detail_id": 88001,
                    "planned_units": 4,
                    "delivered_units": 4,
                    "product_name": "Prod A",
                }
            ],
        )
    assert ei.value.status_code == 409

    # Sin expected_version (PWA legacy) sigue funcionando.
    legacy = svc.save_document_lines(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        related_document_id=555,
        oc_document_id=None,
        document_number=9001,
        document_type="boleta",
        document_total=12000,
        result_status="pending",
        notes=None,
        lines=[
            {
                "source_detail_id": 88002,
                "planned_units": 2,
                "delivered_units": 1,
                "undelivered_reason": "damaged",
                "product_name": "Prod A",
            }
        ],
    )
    assert legacy["document_complete"] is True
    assert {int(x["source_detail_id"]) for x in legacy["lines"]} == {88001, 88002}
    # 88001 no se borró ni se “des-registró”
    zero = next(x for x in legacy["lines"] if int(x["source_detail_id"]) == 88001)
    assert float(zero["delivered_units"]) == 0.0
    assert zero["undelivered_reason"] == "physical_shortage"


def test_mixed_collections_cash_and_pending(isolated_db, monkeypatch):
    monkeypatch.setattr(
        svc.read_svc, "enforce_driver_plan_read_access", lambda _u, _p: 42
    )
    monkeypatch.setattr(
        svc.loc_svc,
        "_resolve_client",
        lambda _p, _k: {"client_id": 9010, "customer_key": "id:9010"},
    )
    monkeypatch.setattr(svc.loc_svc, "_parse_client_id", lambda _k, _c: 9010)
    monkeypatch.setattr(
        svc.loc_svc, "_authorized_company_id_for_plan", lambda _u, _p: 3
    )
    started = svc.start_visit(
        user=_user(),
        plan_id=10,
        customer_key="id:9010",
        latitude=-42.0,
        longitude=-73.0,
        accuracy_m=10.0,
    )
    vid = started["visit"]["id"]
    saved = svc.save_document_lines(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        related_document_id=555,
        oc_document_id=None,
        document_number=9001,
        document_type="boleta",
        document_total=155033,
        result_status="full",
        notes=None,
        lines=[
            {
                "source_detail_id": 88001,
                "planned_units": 4,
                "delivered_units": 4,
                "product_name": "A",
            },
            {
                "source_detail_id": 88002,
                "planned_units": 2,
                "delivered_units": 2,
                "product_name": "B",
            },
        ],
    )
    doc_res_id = int(saved["document_result"]["id"])
    mixed = svc.declare_collections_mixed(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        document_result_id=doc_res_id,
        document_amount=155033,
        payments=[
            {"method": "cash", "declared_amount": 50000},
            {"method": "pending", "declared_amount": 105033},
        ],
    )
    assert mixed["persisted"] is True
    assert len(mixed["collections"]) == 2
    assert float(mixed["sum_declared"]) == 155033.0
    assert float(mixed["pending_balance"] or 0) == 0.0
    methods = {c["method"] for c in mixed["collections"]}
    assert methods == {"cash", "pending"}
    cash_row = next(c for c in mixed["collections"] if c["method"] == "cash")
    pending_row = next(c for c in mixed["collections"] if c["method"] == "pending")
    assert cash_row.get("verified_amount") is None
    assert float(cash_row["declared_amount"]) == 50000.0
    assert float(pending_row["declared_amount"]) == 105033.0
    assert float(pending_row["pending_balance"] or 0) == 105033.0

    # Reintento reemplaza (no duplica) y permite transferencia informada + pending.
    mixed2 = svc.declare_collections_mixed(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        document_result_id=doc_res_id,
        document_amount=155033,
        payments=[
            {"method": "cash", "declared_amount": 50000},
            {"method": "transfer_declared", "declared_amount": 70000},
            {"method": "pending", "declared_amount": 35033},
        ],
    )
    assert mixed2["persisted"] is True
    assert len(mixed2["collections"]) == 3
    assert float(mixed2["sum_declared"]) == 155033.0
    assert float(mixed2["pending_balance"] or 0) == 0.0
    by_m = {c["method"]: c for c in mixed2["collections"]}
    assert float(by_m["cash"]["declared_amount"]) == 50000.0
    assert float(by_m["transfer_declared"]["declared_amount"]) == 70000.0
    assert float(by_m["pending"]["declared_amount"]) == 35033.0
    assert by_m["transfer_declared"].get("verified_amount") is None
    assert "credit" not in by_m or by_m.get("credit") is None

    conn = _connect()
    try:
        cur = conn.cursor()
        rows = visit_repo.list_collections(cur, int(vid))
        assert len(rows) == 3
        assert {r["method"] for r in rows} == {
            "cash",
            "transfer_declared",
            "pending",
        }
        cur.close()
    finally:
        conn.close()

    # Endpoint simple sigue compatible (append de una fila).
    simple = svc.declare_collection(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        document_result_id=doc_res_id,
        method="credit",
        document_amount=155033,
        declared_amount=0,
        note="compat",
    )
    assert simple["persisted"] is True
    assert simple["collection"]["method"] == "credit"
    assert simple["collection"].get("verified_amount") is None


def test_mixed_replace_drops_orphan_null_document_rows(isolated_db, monkeypatch):
    """Filas antiguas sin document_result_id no deben contaminar el resumen."""
    monkeypatch.setattr(
        svc.read_svc, "enforce_driver_plan_read_access", lambda _u, _p: 42
    )
    monkeypatch.setattr(
        svc.loc_svc,
        "_resolve_client",
        lambda _p, _k: {"client_id": 9010, "customer_key": "id:9010"},
    )
    monkeypatch.setattr(svc.loc_svc, "_parse_client_id", lambda _k, _c: 9010)
    monkeypatch.setattr(
        svc.loc_svc, "_authorized_company_id_for_plan", lambda _u, _p: 3
    )
    started = svc.start_visit(
        user=_user(),
        plan_id=10,
        customer_key="id:9010",
        latitude=-42.0,
        longitude=-73.0,
        accuracy_m=10.0,
    )
    vid = started["visit"]["id"]
    saved = svc.save_document_lines(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        related_document_id=555,
        oc_document_id=None,
        document_number=9001,
        document_type="boleta",
        document_total=155033,
        result_status="full",
        notes=None,
        lines=[
            {
                "source_detail_id": 88001,
                "planned_units": 4,
                "delivered_units": 4,
                "product_name": "A",
            },
            {
                "source_detail_id": 88002,
                "planned_units": 2,
                "delivered_units": 2,
                "product_name": "B",
            },
        ],
    )
    doc_res_id = int(saved["document_result"]["id"])
    # Simula fila huérfana del endpoint simple antiguo.
    conn = _connect()
    try:
        cur = conn.cursor()
        visit_repo.insert_collection(
            cur,
            visit_id=int(vid),
            document_result_id=None,
            method="pending",
            document_amount=155033,
            declared_amount=120000,
            verified_amount=None,
            pending_balance=120000,
            note="huerfana",
            created_by_user_id=42,
        )
        conn.commit()
        cur.close()
    finally:
        conn.close()

    mixed = svc.declare_collections_mixed(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        document_result_id=doc_res_id,
        document_amount=155033,
        payments=[
            {"method": "cash", "declared_amount": 50000},
            {"method": "transfer_declared", "declared_amount": 90000},
            {"method": "pending", "declared_amount": 15033},
        ],
    )
    assert mixed["persisted"] is True
    assert len(mixed["collections"]) == 3

    detail = svc.get_visit_detail(user=_user(), plan_id=10, visit_id=vid)
    cols = detail["collections"]
    assert all(c.get("document_result_id") is not None for c in cols)
    pending_sum = sum(
        float(c["declared_amount"] or 0) for c in cols if c["method"] == "pending"
    )
    assert pending_sum == 15033.0
    assert 120000.0 not in [
        float(c["declared_amount"] or 0) for c in cols if c["method"] == "pending"
    ]


def test_mixed_collection_error_keeps_prior_rows(isolated_db, monkeypatch):
    monkeypatch.setattr(
        svc.read_svc, "enforce_driver_plan_read_access", lambda _u, _p: 42
    )
    monkeypatch.setattr(
        svc.loc_svc,
        "_resolve_client",
        lambda _p, _k: {"client_id": 9010, "customer_key": "id:9010"},
    )
    monkeypatch.setattr(svc.loc_svc, "_parse_client_id", lambda _k, _c: 9010)
    monkeypatch.setattr(
        svc.loc_svc, "_authorized_company_id_for_plan", lambda _u, _p: 3
    )
    started = svc.start_visit(
        user=_user(),
        plan_id=10,
        customer_key="id:9010",
        latitude=-42.0,
        longitude=-73.0,
        accuracy_m=10.0,
    )
    vid = started["visit"]["id"]
    saved = svc.save_document_lines(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        related_document_id=555,
        oc_document_id=None,
        document_number=9001,
        document_type="boleta",
        document_total=1000,
        result_status="full",
        notes=None,
        lines=[
            {
                "source_detail_id": 88001,
                "planned_units": 1,
                "delivered_units": 1,
                "product_name": "A",
            },
            {
                "source_detail_id": 88002,
                "planned_units": 1,
                "delivered_units": 1,
                "product_name": "B",
            },
        ],
    )
    doc_res_id = int(saved["document_result"]["id"])
    ok = svc.declare_collections_mixed(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        document_result_id=doc_res_id,
        document_amount=1000,
        payments=[{"method": "cash", "declared_amount": 1000}],
    )
    assert ok["persisted"] is True

    with pytest.raises(HTTPException) as ei:
        svc.declare_collections_mixed(
            user=_user(),
            plan_id=10,
            visit_id=vid,
            document_result_id=doc_res_id,
            document_amount=1000,
            payments=[
                {"method": "cash", "declared_amount": 800},
                {"method": "pending", "declared_amount": 500},
            ],
        )
    assert ei.value.status_code == 400

    conn = _connect()
    try:
        cur = conn.cursor()
        rows = visit_repo.list_collections(cur, int(vid))
        assert len(rows) == 1
        assert rows[0]["method"] == "cash"
        assert float(rows[0]["declared_amount"]) == 1000.0
        cur.close()
    finally:
        conn.close()


def test_collection_after_conformity_invalidates(isolated_db, monkeypatch):
    monkeypatch.setattr(
        svc.read_svc, "enforce_driver_plan_read_access", lambda _u, _p: 42
    )
    monkeypatch.setattr(
        svc.loc_svc,
        "_resolve_client",
        lambda _p, _k: {"client_id": 9010, "customer_key": "id:9010"},
    )
    monkeypatch.setattr(svc.loc_svc, "_parse_client_id", lambda _k, _c: 9010)
    monkeypatch.setattr(
        svc.loc_svc, "_authorized_company_id_for_plan", lambda _u, _p: 3
    )
    monkeypatch.setattr(
        svc.loc_svc,
        "_normalize_facade_image",
        lambda raw, _mime: (raw, "image/png", "png"),
    )

    class _FakeStorage:
        ObjectStorageNotConfigured = type("ObjectStorageNotConfigured", (Exception,), {})

        @staticmethod
        def build_delivery_signature_object_key(**_k):
            return "sig/test.png"

        @staticmethod
        def put_bytes(**_k):
            return None

        @staticmethod
        def object_exists(_k):
            return True

    monkeypatch.setattr(svc, "storage", _FakeStorage)

    started = svc.start_visit(
        user=_user(),
        plan_id=10,
        customer_key="id:9010",
        latitude=-42.0,
        longitude=-73.0,
        accuracy_m=10.0,
    )
    vid = started["visit"]["id"]
    ver0 = int(started["visit"]["version"])
    saved = svc.save_document_lines(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        related_document_id=555,
        oc_document_id=None,
        document_number=9001,
        document_type="boleta",
        document_total=155033,
        result_status="full",
        notes=None,
        lines=[
            {
                "source_detail_id": 88001,
                "planned_units": 4,
                "delivered_units": 4,
                "product_name": "A",
            },
            {
                "source_detail_id": 88002,
                "planned_units": 2,
                "delivered_units": 2,
                "product_name": "B",
            },
        ],
    )
    doc_res_id = int(saved["document_result"]["id"])
    svc.declare_collections_mixed(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        document_result_id=doc_res_id,
        document_amount=155033,
        payments=[
            {"method": "cash", "declared_amount": 50000},
            {"method": "transfer_declared", "declared_amount": 70000},
            {"method": "pending", "declared_amount": 35033},
        ],
    )
    conf = svc.submit_conformity(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        receptor_name="Receptor Test",
        signature_png=b"\x89PNG\r\n\x1a\n" + b"0" * 64,
        refused=False,
        refuse_reason=None,
        latitude=-42.0,
        longitude=-73.0,
        accuracy_m=8.0,
    )
    assert conf["persisted"] is True
    assert conf["valid"] is True
    assert "collections" in (conf["conformity"].get("summary_payload") or {})

    changed = svc.declare_collections_mixed(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        document_result_id=doc_res_id,
        document_amount=155033,
        payments=[
            {"method": "cash", "declared_amount": 10000},
            {"method": "pending", "declared_amount": 145033},
        ],
    )
    assert changed["conformity_invalidated"] is True
    assert int(changed["visit_version"]) > ver0

    conn = _connect()
    try:
        cur = conn.cursor()
        row = visit_repo.get_conformity(cur, int(vid))
        assert row is not None
        assert row.get("invalidated_at") is not None
        cur.close()
    finally:
        conn.close()


def test_two_invoices_mixed_keeps_other_doc_and_audits_delete(
    isolated_db, monkeypatch
):
    """Dos facturas: reemplazar A + huérfanas no toca B; evento audita deleted_prior_rows."""
    monkeypatch.setattr(
        svc.read_svc, "enforce_driver_plan_read_access", lambda _u, _p: 42
    )
    monkeypatch.setattr(
        svc.loc_svc,
        "_resolve_client",
        lambda _p, _k: {"client_id": 9010, "customer_key": "id:9010"},
    )
    monkeypatch.setattr(svc.loc_svc, "_parse_client_id", lambda _k, _c: 9010)
    monkeypatch.setattr(
        svc.loc_svc, "_authorized_company_id_for_plan", lambda _u, _p: 3
    )

    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO distribuidora.document_details
                (detail_id, document_id, line_number, variant_id, variant_description, quantity)
            VALUES
                (99001, 556, 1, 2, 'Prod B1', 1),
                (99002, 556, 2, 2, 'Prod B2', 1)
            """
        )
        conn.commit()
        cur.close()
    finally:
        conn.close()

    started = svc.start_visit(
        user=_user(),
        plan_id=10,
        customer_key="id:9010",
        latitude=-42.0,
        longitude=-73.0,
        accuracy_m=10.0,
    )
    vid = started["visit"]["id"]

    saved_a = svc.save_document_lines(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        related_document_id=555,
        oc_document_id=None,
        document_number=51819,
        document_type="factura",
        document_total=155033,
        result_status="full",
        notes=None,
        lines=[
            {
                "source_detail_id": 88001,
                "planned_units": 4,
                "delivered_units": 4,
                "product_name": "A1",
            },
            {
                "source_detail_id": 88002,
                "planned_units": 2,
                "delivered_units": 2,
                "product_name": "A2",
            },
        ],
    )
    saved_b = svc.save_document_lines(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        related_document_id=556,
        oc_document_id=None,
        document_number=51820,
        document_type="factura",
        document_total=80000,
        result_status="full",
        notes=None,
        lines=[
            {
                "source_detail_id": 99001,
                "planned_units": 1,
                "delivered_units": 1,
                "product_name": "B1",
            },
            {
                "source_detail_id": 99002,
                "planned_units": 1,
                "delivered_units": 1,
                "product_name": "B2",
            },
        ],
    )
    doc_a = int(saved_a["document_result"]["id"])
    doc_b = int(saved_b["document_result"]["id"])
    assert doc_a != doc_b

    # Declaración vigente de B (debe sobrevivir).
    svc.declare_collections_mixed(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        document_result_id=doc_b,
        document_amount=80000,
        payments=[
            {"method": "cash", "declared_amount": 80000},
        ],
    )
    # Legacy A: pending 120000 + huérfana NULL.
    svc.declare_collections_mixed(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        document_result_id=doc_a,
        document_amount=155033,
        payments=[
            {"method": "pending", "declared_amount": 120000},
            {"method": "cash", "declared_amount": 35033},
        ],
    )
    conn = _connect()
    try:
        cur = conn.cursor()
        visit_repo.insert_collection(
            cur,
            visit_id=int(vid),
            document_result_id=None,
            method="pending",
            document_amount=155033,
            declared_amount=99999,
            verified_amount=None,
            pending_balance=99999,
            note="orphan-legacy",
            created_by_user_id=42,
        )
        conn.commit()
        cur.close()
    finally:
        conn.close()

    # Nueva distribución A (ejemplo físico 50+90+15).
    mixed_a = svc.declare_collections_mixed(
        user=_user(),
        plan_id=10,
        visit_id=vid,
        document_result_id=doc_a,
        document_amount=155033,
        payments=[
            {"method": "cash", "declared_amount": 50000},
            {"method": "transfer_declared", "declared_amount": 90000},
            {"method": "pending", "declared_amount": 15033},
        ],
    )
    assert mixed_a["persisted"] is True
    assert float(mixed_a["sum_declared"]) == 155033.0

    detail = svc.get_visit_detail(user=_user(), plan_id=10, visit_id=vid)
    cols = detail["collections"]
    assert all(c.get("document_result_id") is not None for c in cols)
    by_doc: dict[int, list] = {}
    for c in cols:
        by_doc.setdefault(int(c["document_result_id"]), []).append(c)
    assert set(by_doc.keys()) == {doc_a, doc_b}
    assert len(by_doc[doc_b]) == 1
    assert by_doc[doc_b][0]["method"] == "cash"
    assert float(by_doc[doc_b][0]["declared_amount"]) == 80000.0
    assert len(by_doc[doc_a]) == 3
    pending_a = sum(
        float(c["declared_amount"] or 0)
        for c in by_doc[doc_a]
        if c["method"] == "pending"
    )
    assert pending_a == 15033.0
    assert 120000.0 not in [
        float(c["declared_amount"] or 0) for c in by_doc[doc_a]
    ]
    assert 99999.0 not in [float(c["declared_amount"] or 0) for c in cols]

    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT action, payload
            FROM distribuidora.delivery_visit_events
            WHERE visit_id = %s AND action = 'collections_mixed_declared'
            ORDER BY id DESC
            LIMIT 1
            """,
            (int(vid),),
        )
        ev = cur.fetchone()
        assert ev is not None
        payload = ev["payload"] if isinstance(ev, dict) else ev[1]
        if isinstance(payload, str):
            import json

            payload = json.loads(payload)
        assert int(payload.get("document_result_id")) == doc_a
        assert int(payload.get("deleted_prior_rows") or 0) >= 2
        assert int(payload.get("payment_count")) == 3
        cur.close()
    finally:
        conn.close()


def test_driver_partial_review_is_audited_and_does_not_invent_units(isolated_db, monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setattr(svc.read_svc, "enforce_driver_plan_read_access", lambda u, _p: u["id"])
    monkeypatch.setattr(svc, "_client_ref_coords", lambda *_: (None, None))
    monkeypatch.setattr("backend.auth.multiapp.get_scope", lambda _: SimpleNamespace(
        company_ids=[3], load_failed=False,
    ))
    source = {
        "related_document_id": 555, "document_number": 712, "document_type": "Factura electrónica",
        "document_total": 8000, "quantities_registrable": True, "oc_document_id": 541,
    }

    def ficha(plan_id, customer_key):
        assert (plan_id, customer_key) == (10, "id:9030")
        return {"documents": [
            source, {**source, "related_document_id": 556, "relation_source": "probable_match"},
        ]}

    monkeypatch.setattr(svc.read_svc, "get_client_ficha_for_driver", ficha)
    monkeypatch.setattr(svc, "_expected_related_document_ids", lambda *_: [555])
    conn = _connect()
    with conn, conn.cursor() as cur:
        cur.execute("""
            INSERT INTO distribuidora.delivery_visits
                (company_id, dispatch_plan_id, customer_key, driver_user_id, status)
            VALUES (3,10,'id:9030',42,'in_progress') RETURNING id
        """)
        visit_id = cur.fetchone()["id"]
    conn.close()
    visit = dict(user=_user(), plan_id=10, visit_id=visit_id)
    request = dict(**visit, mode="partial_review", related_document_id=555, expected_version=1,
                   document_number=999, document_type="OC", document_total=1)
    for change, expected in [
        ({"related_document_id": 556}, 422), ({"related_document_id": 557}, 422),
        ({"expected_version": 3}, 409), ({"user": {"id": 43}}, 403),
        ({"rest_delivered_confirmed": True}, 400), ({"expected_version": None}, 400),
        ({"difference_lines": [{"source_detail_id": 88001, "delivered_units": 3}]}, 400),
    ]:
        with pytest.raises(HTTPException) as err:
            svc.confirm_document_delivery(**{**request, **change})
        assert err.value.status_code == expected

    saved = svc.confirm_document_delivery(**request)
    doc = saved["document_result"]
    assert saved["visit_version"] == 2 and saved["lines"] == []
    assert doc["quantity_review_pending"] and doc["result_status"] == "partial"
    assert doc["document_total"] == 8000 and doc["document_number"] == 712
    assert doc["document_type"] == source["document_type"]
    replay = svc.confirm_document_delivery(**request)
    assert replay["idempotent_replay"] and replay["visit_version"] == 2
    detail = svc.get_visit_detail(**visit)
    assert detail["documents"] == [doc]
    assert detail["lines"] == detail["collections"] == []
    with pytest.raises(HTTPException) as old:
        svc.save_document_lines(
            **visit, related_document_id=555, expected_version=2, result_status="full",
            oc_document_id=None, document_number=712, document_type="Factura",
            document_total=8000, notes=None,
            lines=[{"source_detail_id": 88001, "planned_units": 4, "delivered_units": 4}],
        )
    assert old.value.status_code == 409

    closure = dict(**visit, status="partial", latitude=-33, longitude=-72)
    with pytest.raises(HTTPException, match="forma de pago"):
        svc.finalize_visit(**closure, expected_version=2)
    payment = dict(**visit, document_result_id=doc["id"], method="cash", document_amount=8000)
    with pytest.raises(HTTPException) as legacy_amount:
        svc.declare_collection(**payment, declared_amount=8000, note=None)
    assert legacy_amount.value.status_code == 422
    with pytest.raises(HTTPException) as orphan:
        svc.declare_collection(**{**payment, "document_result_id": None}, declared_amount=1, note=None)
    assert orphan.value.status_code == 422
    with pytest.raises(HTTPException) as mixed:
        svc.declare_collections_mixed(
            **visit, document_result_id=doc["id"], document_amount=8000,
            payments=[{"method": "cash", "declared_amount": 3000}],
        )
    assert mixed.value.status_code == 422
    paid = svc.declare_payment_method(**payment)
    for key in ("document_amount", "declared_amount", "verified_amount", "pending_balance"):
        assert paid["collection"][key] is None
    version = paid["visit_version"]
    for wrong in [{"status": "completed"}, {"status": "not_delivered", "result_reason": "closed_store"},
                  {"latitude": None, "longitude": None}]:
        with pytest.raises(HTTPException) as err:
            svc.finalize_visit(**{**closure, **wrong}, expected_version=version)
        assert err.value.status_code == 422

    result = svc.finalize_visit(**closure, expected_version=version)
    assert result["visit"]["status"] == "partial"
    assert result["visit"]["result_note"] == svc.PARTIAL_REVIEW_NOTE
    assert result["closure_review_status"] == "pending_review"
    assert svc.finalize_visit(**closure, expected_version=version)["idempotent_replay"]
    with pytest.raises(HTTPException) as closed:
        svc.confirm_document_delivery(**request)
    assert closed.value.status_code == 409
    row, = svc.list_visits_for_erp(user=_user())["items"]
    assert row["quantity_review_pending"]
    assert row["delivered_units"] is row["pending_units"] is row["declared_collected"] is None
    conn = _connect()
    with conn, conn.cursor() as cur:
        events = visit_repo.list_visit_events(cur, visit_id)
    conn.close()
    assert [e["action"] for e in events].count("document_partial_reported") == 1
    assert [e["action"] for e in events].count("visit_finalized") == 1
