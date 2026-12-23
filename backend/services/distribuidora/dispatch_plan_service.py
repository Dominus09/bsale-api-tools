"""Planificación por camión: confirmación, snapshot, facturación y picking."""

from __future__ import annotations

import json
import logging
import re
import unicodedata
from datetime import date, datetime, timezone
from decimal import Decimal
from io import BytesIO
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd

from backend.auth.permissions import has_margin_view_access
from backend.db import get_connection
from backend.repositories.distribuidora import dispatch_plan_picking_repo as picking_repo
from backend.repositories.distribuidora import dispatch_plan_repo as repo
from backend.services.distribuidora import dispatch_plan_driver_service as driver_svc
from backend.services.distribuidora.dispatch_commercial_margin_service import (
    audit_bsale_margin_fields,
    compute_plan_commercial_margin,
)
from backend.utils.json_safe import serialize_row, serialize_rows, serialize_value
from backend.utils.load_summary import build_load_summary
from backend.utils.plan_debug import (
    PLAN_DEBUG_RERAISE,
    log_plan_debug_context,
    plan_debug_on_error,
)
from backend.utils.ors_stability import (
    empty_invoicing_payload,
    empty_invoiced_documents_response,
    empty_picking_by_client_response,
    empty_picking_by_product_response,
    empty_plan_dashboard,
    global_invoicing_warning,
    log_debug,
    log_error,
)
from backend.utils.dashboard_stage import (
    PICKING_CLIENT_COUNT_SQL,
    PICKING_PRODUCT_COUNT_SQL,
    DashboardStageRun,
    dashboard_connection,
    log_repo_end,
    log_repo_start,
)
from backend.utils.deadlock_debug import timed_execute
from backend.utils.invoicing_auto_confirm import (
    apply_operational_invoicing_rows,
    invoicing_summary_counts,
)
from backend.services.distribuidora.oc_document_chain_resolver import (
    resolve_operational_statuses_batch,
)
from backend.services.distribuidora.oc_operational_status import (
    FULFILL_EXCLUDED_CANCELLED,
    FULFILL_EXCLUDED_PREEXISTING,
    FULFILL_EXCLUDED_STATUSES,
    plan_progress_counts,
)
from backend.utils.dispatch_plan_picking import (
    build_picking_client_excel,
    build_picking_product_excel,
    fetch_picking_header,
    inv_status_sql_filter,
    normalize_client_stop,
    normalize_product_row,
    picking_warnings_from_stops,
)
from backend.utils.dispatch_plan_weight_snapshot import (
    aggregate_plan_weight,
    build_stop_snapshots,
    freeze_orders_weight,
    plan_weight_is_frozen,
)
from backend.utils.order_live_metrics import (
    fetch_live_metrics_by_document_ids,
    overlay_snapshot_orders,
)
from backend.utils.picking_display import (
    compute_items_totals,
    count_snapshot_clients,
    enrich_picking_product_rows,
)
from backend.utils.picking_readiness import (
    PICKING_WAIT_MESSAGE,
    evaluate_picking_readiness,
    picking_block_from_invoicing,
    picking_not_ready_payload,
)
from backend.utils.picking_sql import (
    BARCODE_EXPR,
    BSALE_PRODUCT_JOIN,
    CAJAS_AGG_EXPR,
    CAJAS_LINE_EXPR,
    PM_JOIN,
    PM_TIPO_PRODUCTO_EXPR,
    PRODUCTO_EXPR,
    VARIANTE_EXPR,
    VARIANTS_JOIN,
)
from backend.utils.plan_detail_debug import log_plan_detail_debug, plan_detail_step

logger = logging.getLogger(__name__)


class InvoicingDocumentsUnavailable(Exception):
    """Vista full y fallback lite fallaron; el dashboard debe degradar, no 500."""

    def __init__(
        self,
        full_view_error: str,
        lite_exc: Exception | None = None,
    ) -> None:
        self.full_view_error = full_view_error
        self.lite_error = (
            f"{type(lite_exc).__name__}: {lite_exc}" if lite_exc is not None else None
        )
        super().__init__(full_view_error)


def _invoicing_connection_rollback(conn: Any, *, plan_id: int, label: str) -> None:
    try:
        conn.rollback()
        logger.info("[INVOICING_ROLLBACK] plan_id=%s label=%s", plan_id, label)
    except Exception as rb_exc:
        logger.warning(
            "[INVOICING_ROLLBACK] plan_id=%s label=%s failed: %s",
            plan_id,
            label,
            rb_exc,
        )


def _format_invoicing_exc(exc: Exception) -> str:
    return f"{type(exc).__name__}: {exc}"


VALID_STATUSES = frozenset(
    {
        "draft",
        "planned",
        "invoicing",
        "ready_for_picking",
        "picking_generated",
        "closed",
        "dispatched",
        "delivered",
        "squared",
    }
)


def _pick(*values: Any) -> Any:
    for v in values:
        if v is None:
            continue
        if isinstance(v, str) and not v.strip():
            continue
        return v
    return None


def _enrich_orders_snapshot(cur, orders: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Congela datos operativos desde OC + atributos + vendedores (no solo vista parcial)."""
    ids = [int(o["oc_document_id"]) for o in orders if o.get("oc_document_id")]
    if not ids:
        return orders
    cur.execute(
        """
        SELECT
            d.document_id,
            d.number,
            d.client_id,
            COALESCE(
                NULLIF(BTRIM(p.nombre_fantasia), ''),
                NULLIF(BTRIM(fa.nombre_fantasia), ''),
                NULLIF(BTRIM(c.nombre_fantasia), ''),
                NULLIF(BTRIM(c.company), ''),
                CONCAT_WS(
                    ' ',
                    NULLIF(BTRIM(c.first_name), ''),
                    NULLIF(BTRIM(c.last_name), '')
                )
            ) AS client_name,
            COALESCE(
                NULLIF(BTRIM(p.nombre_fantasia), ''),
                NULLIF(BTRIM(fa.nombre_fantasia), ''),
                NULLIF(BTRIM(c.nombre_fantasia), '')
            ) AS fantasy_name,
            COALESCE(
                NULLIF(BTRIM(p.address), ''),
                NULLIF(BTRIM(d.address), ''),
                NULLIF(BTRIM(c.address), '')
            ) AS address,
            COALESCE(
                NULLIF(BTRIM(p.city), ''),
                NULLIF(BTRIM(p.municipality), ''),
                NULLIF(BTRIM(d.municipality), ''),
                NULLIF(BTRIM(d.city), ''),
                NULLIF(BTRIM(c.municipality), ''),
                NULLIF(BTRIM(c.city), '')
            ) AS city,
            COALESCE(
                NULLIF(BTRIM(p.forma_pago), ''),
                NULLIF(BTRIM(attr_pay.attribute_value), '')
            ) AS payment_method,
            COALESCE(
                NULLIF(BTRIM(p.tipo_documento_a_generar), ''),
                NULLIF(BTRIM(attr_tipo.attribute_value), '')
            ) AS document_type_to_generate,
            COALESCE(
                NULLIF(BTRIM(p.seller_name), ''),
                NULLIF(BTRIM(ds.seller_name), ''),
                NULLIF(BTRIM(d.seller_name), '')
            ) AS seller_name,
            COALESCE(p.total_amount, d.total_amount) AS total_amount
        FROM distribuidora.v_documents_latest d
        LEFT JOIN distribuidora.v_orders_purchase p ON p.document_id = d.document_id
        LEFT JOIN distribuidora.v_oc_attributes_flat fa ON fa.document_id = d.document_id
        LEFT JOIN bsale.clients c
            ON c.company_id = 3 AND c.bsale_id = d.client_id
        LEFT JOIN LATERAL (
            SELECT s.seller_name
            FROM distribuidora.document_sellers s
            WHERE s.document_id = d.document_id
            ORDER BY s.id ASC
            LIMIT 1
        ) ds ON TRUE
        LEFT JOIN LATERAL (
            SELECT da.attribute_value
            FROM distribuidora.document_attributes da
            WHERE da.document_id = d.document_id
              AND UPPER(BTRIM(da.attribute_name)) = 'FORMA DE PAGO'
            ORDER BY da.id DESC NULLS LAST
            LIMIT 1
        ) attr_pay ON TRUE
        LEFT JOIN LATERAL (
            SELECT da.attribute_value
            FROM distribuidora.document_attributes da
            WHERE da.document_id = d.document_id
              AND UPPER(BTRIM(da.attribute_name)) IN (
                  'TIPO DE DOCUMENTO A GENERAR',
                  'TIPO DOCUMENTO A GENERAR'
              )
            ORDER BY da.id DESC NULLS LAST
            LIMIT 1
        ) attr_tipo ON TRUE
        WHERE d.document_id = ANY(%s)
          AND d.company_id = 3
        """,
        (ids,),
    )
    cols = [c[0] for c in cur.description]
    by_id = {int(r[0]): dict(zip(cols, r)) for r in cur.fetchall()}
    out: list[dict[str, Any]] = []
    for o in orders:
        row = dict(o)
        src = by_id.get(int(row["oc_document_id"])) or {}
        row["oc_number"] = _pick(row.get("oc_number"), src.get("number"))
        row["client_id"] = _pick(row.get("client_id"), src.get("client_id"))
        row["client_name"] = _pick(row.get("client_name"), src.get("client_name"))
        row["fantasy_name"] = _pick(row.get("fantasy_name"), src.get("fantasy_name"))
        row["address"] = _pick(row.get("address"), src.get("address"))
        row["city"] = _pick(row.get("city"), src.get("city"))
        row["payment_method"] = _pick(row.get("payment_method"), src.get("payment_method"))
        row["document_type_to_generate"] = _pick(
            row.get("document_type_to_generate"),
            src.get("document_type_to_generate"),
        )
        row["seller_name"] = _pick(row.get("seller_name"), src.get("seller_name"))
        row["oc_total_amount"] = _pick(row.get("oc_total_amount"), src.get("total_amount"))
        out.append(row)
    return out


def _serialize(d: dict[str, Any]) -> dict[str, Any]:
    return serialize_row(d)


def _slug_filename_part(text: str) -> str:
    s = unicodedata.normalize("NFKD", text or "")
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = re.sub(r"[^a-zA-Z0-9]+", "_", s).strip("_").lower()
    return s[:48] or "ruta"


def list_recent_plans(*, limit: int = 50) -> list[dict[str, Any]]:
    log_debug("GET /dispatch-plans", extra={"limit": limit})
    conn = get_connection()
    try:
        cur = conn.cursor()
        try:
            rows = repo.list_recent_plans(cur, limit=limit)
        except Exception as exc:
            log_error("GET /dispatch-plans", exc, extra={"phase": "primary"})
            rows = repo.list_recent_plans_minimal(cur, limit=limit)
        cur.close()
        out = serialize_rows(rows)
        log_debug("GET /dispatch-plans", rows=len(out))
        return out
    except Exception as exc:
        log_error("GET /dispatch-plans", exc, extra={"phase": "connection"})
        return []
    finally:
        conn.close()


def list_session_plans(plan_session_id: str) -> list[dict[str, Any]]:
    log_debug("GET /dispatch-plans/by-session", extra={"session": plan_session_id[:12]})
    conn = get_connection()
    try:
        cur = conn.cursor()
        try:
            rows = repo.list_plans_by_session(cur, plan_session_id)
        finally:
            cur.close()
        out = serialize_rows(rows)
        log_debug("GET /dispatch-plans/by-session", rows=len(out))
        return out
    finally:
        conn.close()


def get_plan_header(
    plan_id: int,
    *,
    stage_run: DashboardStageRun | None = None,
) -> dict[str, Any] | None:
    log_debug("GET /dispatch-plans/{id}/header", planning_id=plan_id)

    def _fetch(cur: Any) -> dict[str, Any] | None:
        t0 = log_repo_start(plan_id, "repo.get_plan_header")
        try:
            plan = repo.get_plan_header(cur, plan_id)
            log_repo_end(plan_id, "repo.get_plan_header", t0, rows=1 if plan else 0)
            return plan
        except Exception as exc:
            log_repo_end(plan_id, "repo.get_plan_header", t0, error=repr(exc))
            raise

    try:
        if stage_run:
            with dashboard_connection(plan_id, stage_run) as (cur, _conn):
                plan = _fetch(cur)
        else:
            conn = get_connection()
            try:
                cur = conn.cursor()
                plan = _fetch(cur)
                cur.close()
            finally:
                conn.close()
    except Exception as exc:
        log_error("GET /dispatch-plans/{id}/header", exc, planning_id=plan_id)
        return None
    if not plan:
        return None
    return _serialize(plan)


def _hydrate_plan_orders(
    cur,
    orders: list[dict[str, Any]],
    *,
    plan_status: str | None,
) -> list[dict[str, Any]]:
    if not orders:
        return []
    freeze_weight = plan_weight_is_frozen(plan_status)
    if freeze_weight:
        live_by_id = fetch_live_metrics_by_document_ids(
            cur,
            [int(o["oc_document_id"]) for o in orders],
        )
        return overlay_snapshot_orders(orders, live_by_id, freeze_weight=True)
    live_by_id = fetch_live_metrics_by_document_ids(
        cur,
        [int(o["oc_document_id"]) for o in orders],
    )
    return overlay_snapshot_orders(orders, live_by_id, freeze_weight=False)


def get_dispatch_plan(plan_id: int) -> dict[str, Any] | None:
    log_debug("GET /dispatch-plans/{id}", planning_id=plan_id)
    conn = get_connection()
    try:
        cur = conn.cursor()
        try:
            plan = repo.get_plan_by_id(cur, plan_id)
            if not plan:
                cur.close()
                return None
            orders = repo.list_plan_orders(cur, plan_id)
            if orders:
                orders = _hydrate_plan_orders(
                    cur,
                    orders,
                    plan_status=plan.get("status"),
                )
        except Exception as exc:
            log_error("GET /dispatch-plans/{id}", exc, planning_id=plan_id)
            return None
        cur.close()
        out = {"plan": _serialize(plan), "orders": serialize_rows(orders)}
        log_debug("GET /dispatch-plans/{id}", planning_id=plan_id, rows=len(orders))
        return out
    finally:
        conn.close()


def collect_stale_plan_order_warnings(cur, plan_id: int) -> list[str]:
    orders = repo.list_plan_orders(cur, plan_id)
    if not orders:
        return []
    live_by_id = fetch_live_metrics_by_document_ids(
        cur,
        [int(o["oc_document_id"]) for o in orders],
    )
    overlaid = overlay_snapshot_orders(orders, live_by_id)
    stale = [o for o in overlaid if o.get("planning_stale")]
    if not stale:
        return []
    ocs = ", ".join(
        str(o.get("oc_number") or o.get("oc_document_id")) for o in stale[:8]
    )
    suffix = f" (+{len(stale) - 8} más)" if len(stale) > 8 else ""
    return [
        "La planificación contiene órdenes modificadas posteriormente en Bsale "
        f"(OC: {ocs}{suffix}). Revise monto, peso, ciudad o día de entrega."
    ]


def confirm_dispatch_plan(
    *,
    plan_session_id: str,
    truck_id: int,
    route_name: str,
    planning_name: str | None = None,
    driver_count: int,
    assistant_count: int,
    driver_cost_clp: int,
    assistant_cost_clp: int,
    diesel_price_per_liter: float | None,
    km_total: float | None,
    duration_min: float | None,
    liters_estimated: float | None,
    fuel_cost_clp: int,
    ferry_cost_clp: int,
    toll_cost_clp: int,
    extras_cost_clp: int,
    crew_cost_clp: int,
    total_route_cost_clp: int,
    route_geometry: dict[str, Any] | None,
    orders: list[dict[str, Any]],
    planning_date: date | None = None,
    driver_user_id: int | None = None,
    actor: dict[str, Any] | None = None,
    planning_origin: str = "ors",
    ors_metrics_calculated: bool = True,
    conn: Any | None = None,
    run_auto_picking: bool = True,
) -> dict[str, Any]:
    """Confirma un plan por camión (motor único ORS / simple_list).

    Si ``conn`` se provee, no hace commit/close (el caller controla la TX).
    ORS asigna al chofer en esta TX. En simple_list la sesión lo asigna
    antes de confirmar su propia TX.
    Con ``ors_metrics_calculated=False`` persiste métricas ORS como NULL y
    costos CLP en 0 legacy, sin interpretarlos como costo real.
    """
    from backend.services.distribuidora.dispatch_plan_oc_guard import (
        CONFIRM_BLOCKING_PLAN_STATUSES,
        OcConfirmConflictError,
        OcDocumentStateError,
        acquire_oc_confirm_locks,
        acquire_ors_truck_session_lock,
        assert_documents_active_for_confirm,
        assert_ocs_available_for_confirm,
        pre_dispatch_scope,
    )

    if not orders:
        raise ValueError("Se requiere al menos una OC para confirmar el plan.")
    origin = str(planning_origin or "ors").strip().lower()
    if origin not in ("ors", "simple_list"):
        raise ValueError(f"planning_origin inválido: {planning_origin!r}")
    metrics_ok = bool(ors_metrics_calculated)
    if origin == "ors" and not metrics_ok:
        # ORS tradicional siempre calcula; evitar inconsistencias accidentales.
        metrics_ok = True
    if metrics_ok:
        if diesel_price_per_liter is None:
            raise ValueError("diesel_price_per_liter es obligatorio cuando ORS calculó métricas")
        if km_total is None or duration_min is None or liters_estimated is None:
            raise ValueError("km/duración/litros son obligatorios cuando ORS calculó métricas")

    pname = (planning_name or route_name or "").strip() or f"Camión {truck_id}"
    now = datetime.now(timezone.utc)
    pdate = planning_date or (
        now.astimezone(ZoneInfo("America/Santiago")).date() if origin == "ors" else date.today()
    )
    doc_ids = [int(o["oc_document_id"]) for o in orders if o.get("oc_document_id")]
    if origin == "ors":
        driver_svc.assert_ors_assigner(actor)
        if type(driver_user_id) is not int or driver_user_id <= 0 or driver_count < 1:
            raise driver_svc.DriverAssignError(
                "Selecciona un chofer responsable para cerrar el camión.",
                code="driver_required",
            )
        if len(set(doc_ids)) != len(orders):
            raise OcDocumentStateError("Hay órdenes repetidas o sin identificador.")

    owns_conn = conn is None
    if owns_conn:
        conn = get_connection()
    plan_id: int | None = None
    conflicts = []
    try:
        cur = conn.cursor()
        locked_ids = acquire_oc_confirm_locks(cur, doc_ids)
        assert_documents_active_for_confirm(cur, locked_ids or doc_ids)
        if origin == "ors":
            company_id, office_id = pre_dispatch_scope(cur, doc_ids)
            eligible = driver_svc.assert_user_is_eligible_driver(
                cur, driver_user_id, company_id=company_id, office_id=office_id
            )
        assert_ocs_available_for_confirm(cur, locked_ids or doc_ids)

        cur.execute(
            "SELECT name, max_weight_kg, active FROM distribuidora.trucks WHERE id = %s",
            (truck_id,),
        )
        truck_row = cur.fetchone()
        if not truck_row:
            raise ValueError(f"Camión {truck_id} no existe")
        if truck_row[2] is False:
            raise ValueError(f"Camión {truck_id} está inactivo")
        frozen_truck_name = (
            str(truck_row[0]).strip() if truck_row and truck_row[0] else route_name
        )
        truck_max_weight_kg = int(truck_row[1]) if truck_row and truck_row[1] else None
        if origin == "ors":
            acquire_ors_truck_session_lock(
                cur, plan_session_id=plan_session_id, truck_id=truck_id
            )
        existing = repo.get_latest_plan_for_truck_session(
            cur, plan_session_id=plan_session_id, truck_id=truck_id
        )
        blocking_statuses = CONFIRM_BLOCKING_PLAN_STATUSES if origin == "ors" else (
            "planned",
            "invoicing",
            "ready_for_picking",
            "picking_generated",
            "dispatched",
            "delivered",
        )
        if existing and existing.get("status") in blocking_statuses:
            message = (
                f"Ya existe un plan confirmado para este camión (id={existing['id']}, "
                f"estado={existing['status']})."
            )
            if origin == "ors":
                raise OcConfirmConflictError(message, code="truck_session_conflict")
            raise ValueError(message)

        from backend.utils.dispatch_plan_picking import resolve_crew_from_route_summary

        crew_driver, crew_assistants, _sello = resolve_crew_from_route_summary(
            cur,
            planning_date=pdate,
            truck_key=frozen_truck_name or (route_name or "").strip(),
        )

        def _metric_or_none(value: float | None, ndigits: int) -> float | None:
            if not metrics_ok or value is None:
                return None
            return round(float(value), ndigits)

        fields = {
            "plan_session_id": plan_session_id.strip(),
            "planning_date": pdate,
            "truck_id": truck_id,
            "route_name": (route_name or "").strip() or pname,
            "planning_name": pname,
            "truck_name": frozen_truck_name,
            "driver_user_id": driver_user_id if origin == "ors" else None,
            "driver_name": eligible["display_name"] if origin == "ors" else crew_driver or None,
            "assistant_names": ", ".join(crew_assistants) if crew_assistants else None,
            "status": "planned",
            "driver_count": max(0, int(driver_count)),
            "assistant_count": max(0, int(assistant_count)),
            "driver_cost_clp": int(driver_cost_clp) if metrics_ok else 0,
            "assistant_cost_clp": int(assistant_cost_clp) if metrics_ok else 0,
            "diesel_price_per_liter": (
                round(float(diesel_price_per_liter), 2)
                if metrics_ok and diesel_price_per_liter is not None
                else None
            ),
            "km_total": _metric_or_none(km_total, 3),
            "duration_min": _metric_or_none(duration_min, 2),
            "liters_estimated": _metric_or_none(liters_estimated, 3),
            "fuel_cost_clp": int(fuel_cost_clp) if metrics_ok else 0,
            "ferry_cost_clp": int(ferry_cost_clp) if metrics_ok else 0,
            "toll_cost_clp": int(toll_cost_clp) if metrics_ok else 0,
            "extras_cost_clp": int(extras_cost_clp) if metrics_ok else 0,
            "crew_cost_clp": int(crew_cost_clp) if metrics_ok else 0,
            "total_route_cost_clp": int(total_route_cost_clp) if metrics_ok else 0,
            "route_geometry": json.dumps(route_geometry) if route_geometry else None,
            "confirmed_at": now,
            "planning_origin": origin,
            "ors_metrics_calculated": metrics_ok,
        }
        enriched = _enrich_orders_snapshot(cur, orders)
        frozen_orders = freeze_orders_weight(cur, enriched, calculated_at=now)
        stops = build_stop_snapshots(frozen_orders)
        weight_fields = aggregate_plan_weight(
            frozen_orders,
            truck_max_weight_kg=truck_max_weight_kg,
            calculated_at=now,
        )
        plan_id, planning_code = repo.insert_dispatch_plan(cur, fields)
        repo.update_plan_weight_snapshot(cur, plan_id, weight_fields)
        logger.info(
            "[PLANNING_CODE_DEBUG] confirm_dispatch_plan plan_id=%s planning_code=%s origin=%s",
            plan_id,
            planning_code,
            origin,
        )
        repo.insert_plan_orders(cur, plan_id, frozen_orders)
        repo.insert_plan_stop_snapshots(cur, plan_id, stops)
        if origin == "ors":
            conflicts = driver_svc.record_ors_driver_assignment(
                cur,
                plan_id=plan_id,
                planning_date=pdate,
                actor=actor,
                driver_user_id=driver_user_id,
                driver_name=fields["driver_name"],
            )
        if owns_conn:
            conn.commit()
        cur.close()
    except (OcConfirmConflictError, OcDocumentStateError):
        if owns_conn:
            conn.rollback()
        raise
    except Exception:
        if owns_conn:
            conn.rollback()
        raise
    finally:
        if owns_conn:
            conn.close()

    if plan_id is None:
        raise ValueError("No se pudo confirmar el plan")
    if origin == "simple_list":
        if not owns_conn:
            return {"plan": {"id": plan_id}, "planning_origin": origin}
        if run_auto_picking:
            _try_auto_generate_picking_snapshot(plan_id)
        return get_dispatch_plan(plan_id) or {"plan": {"id": plan_id}}

    warning = None
    if run_auto_picking and owns_conn:
        # La asignación ya está guardada. Un fallo posterior no exige crear otro plan.
        try:
            _try_auto_generate_picking_snapshot(plan_id)
        except Exception:
            logger.exception("auto_picking_failed plan_id=%s", plan_id)
            warning = "Camión confirmado. Revisa el picking en Planificaciones."
    result = None
    if owns_conn:
        try:
            result = get_dispatch_plan(plan_id)
        except Exception:
            logger.exception("confirm_plan_readback_failed plan_id=%s", plan_id)
    if not result:
        # Recuperar la cabecera si solo falló la lectura de líneas. En último
        # término, devolver los datos que se insertaron y advertir del estado.
        header = get_plan_header(plan_id) if owns_conn else None
        if not header and owns_conn:
            warning = "Camión confirmado. Verifica el estado del picking en Planificaciones."
        result = {
            "plan": header or {
                "id": plan_id,
                "planning_code": planning_code,
                "plan_session_id": fields["plan_session_id"],
                "truck_id": fields["truck_id"],
                "truck_name": fields["truck_name"],
                "route_name": fields["route_name"],
                "planning_name": fields["planning_name"],
                "status": fields["status"],
                "planning_origin": origin,
                "planning_date": pdate.isoformat(),
                "driver_user_id": fields["driver_user_id"],
                "driver_name": fields["driver_name"],
            },
            "orders": serialize_rows(frozen_orders),
        }
    result["same_day_conflicts"] = conflicts
    if warning:
        result["picking_warning"] = warning
    return result


def update_dispatch_plan_status(plan_id: int, status: str) -> dict[str, Any]:
    st = status.strip().lower()
    if st not in VALID_STATUSES:
        raise ValueError(f"Estado inválido: {status}")
    conn = get_connection()
    try:
        cur = conn.cursor()
        if not repo.get_plan_by_id(cur, plan_id):
            raise ValueError("Plan no encontrado")
        repo.update_plan_status(cur, plan_id, st)
        conn.commit()
        cur.close()
    finally:
        conn.close()
    data = get_dispatch_plan(plan_id)
    if not data:
        raise ValueError("Plan no encontrado")
    return data


def _route_coverage_from_plan(plan: dict[str, Any]) -> str | None:
    """full | partial | none | None (legacy sin meta)."""
    geom = plan.get("route_geometry")
    if isinstance(geom, str):
        try:
            import json as _json

            geom = _json.loads(geom)
        except Exception:
            geom = None
    if isinstance(geom, dict):
        meta = geom.get("quillotana_route_meta")
        if isinstance(meta, dict) and meta.get("route_coverage"):
            return str(meta["route_coverage"])
    if plan.get("ors_metrics_calculated") is False:
        return "none"
    if plan.get("ors_metrics_calculated") is True:
        return "full"
    return None


def compute_plan_margin(
    plan_id: int,
    *,
    stage_run: DashboardStageRun | None = None,
    persist: bool = False,
) -> dict[str, Any]:
    """
    Margen comercial desde documentos actuales en PostgreSQL.

    ``persist=False`` (default en dashboard): no altera el snapshot histórico del plan.
    ``persist=True``: acción explícita «Actualizar datos comerciales».
    """
    def _compute(cur: Any, conn: Any) -> dict[str, Any]:
        t0 = log_repo_start(plan_id, "repo.get_plan_by_id")
        plan = repo.get_plan_by_id(cur, plan_id)
        log_repo_end(plan_id, "repo.get_plan_by_id", t0, rows=1 if plan else 0)
        if not plan:
            raise ValueError("Plan no encontrado")
        t1 = log_repo_start(plan_id, "compute_plan_commercial_margin")
        cm = compute_plan_commercial_margin(cur, plan_id)
        log_repo_end(plan_id, "compute_plan_commercial_margin", t1)
        ors_ok = plan.get("ors_metrics_calculated")
        coverage = _route_coverage_from_plan(plan)
        # Solo resultado post-transporte con ruta completa y métricas ORS.
        if ors_ok is False or coverage in ("none", "partial"):
            route_cost = None
            net_op = None
        else:
            route_cost = int(plan.get("total_route_cost_clp") or 0)
            net_op = (
                int(cm.commercial_margin_clp) - route_cost
                if cm.commercial_margin_clp is not None
                else None
            )
        if persist:
            t2 = log_repo_start(plan_id, "repo.update_plan_margin")
            repo.update_plan_margin(
                cur,
                plan_id,
                invoiced_sales_clp=cm.invoiced_revenue_clp,
                commercial_margin_clp=cm.commercial_margin_clp,
                final_margin_clp=net_op if net_op is not None else None,
                net_operational_clp=net_op,
                margin_computation_source=cm.source,
                margin_lines_with_cost=cm.lines_with_cost,
                margin_lines_total=cm.lines_total,
            )
            log_repo_end(plan_id, "repo.update_plan_margin", t2)
            conn.commit()
        return cm, route_cost, net_op, ors_ok, coverage, plan

    if stage_run:
        with dashboard_connection(plan_id, stage_run) as (cur, conn):
            cm, route_cost, net_op, ors_ok, coverage, plan = _compute(cur, conn)
    else:
        conn = get_connection()
        try:
            cur = conn.cursor()
            cm, route_cost, net_op, ors_ok, coverage, plan = _compute(cur, conn)
            cur.close()
        finally:
            conn.close()
    from datetime import datetime, timezone as _tz

    out = cm.as_dict()
    out["route_cost_clp"] = route_cost
    out["net_operational_clp"] = net_op
    out["ors_metrics_calculated"] = ors_ok
    out["route_coverage"] = coverage
    out["dispatch_plan_id"] = plan_id
    out["calculated_at"] = datetime.now(_tz.utc).isoformat()
    out["persisted"] = bool(persist)
    out["historical_commercial_margin_clp"] = plan.get("commercial_margin_clp")
    out["cost_basis"] = (
        "variant_cost_vigente_average_net_x_tax_factor"
        if out.get("source") in ("variant_cost", "variant_cost_partial")
        else out.get("source")
    )
    # No es costo histórico de la venta: catalogo Bsale vigente al momento del cálculo.
    if out.get("source") in ("variant_cost", "variant_cost_partial"):
        note = (out.get("message") or "").strip()
        vigente = (
            "Criterio de costo: variant_cost vigente (promedio neto × tax_factor), "
            "no costo histórico de la factura."
        )
        if vigente not in note:
            out["message"] = f"{note} {vigente}".strip() if note else vigente
    out["cost_coverage"] = {
        "lines_with_cost": out.get("lines_with_cost"),
        "lines_total": out.get("lines_total"),
    }
    if coverage == "partial":
        out["route_cost_unavailable_reason"] = (
            "Ruta parcial: km/costos ORS no representan todas las entregas; "
            "no se calcula resultado post-transporte."
        )
    elif ors_ok is False:
        out["route_cost_unavailable_reason"] = (
            "Ruta ORS no calculada (planning_origin=simple_list sin Calcular ruta)."
        )
        if out.get("commercial_margin_clp") is not None and not (
            out.get("message") or ""
        ).strip():
            out["message"] = (
                "Margen comercial disponible; resultado post-transporte pendiente de ORS."
            )
    return out


def get_margin_audit() -> dict[str, Any]:
    conn = get_connection()
    try:
        cur = conn.cursor()
        data = audit_bsale_margin_fields(cur)
        cur.close()
        return data
    finally:
        conn.close()


def _load_plan_orders_safe(
    plan_id: int,
    *,
    stage_run: DashboardStageRun | None = None,
) -> list[dict[str, Any]]:
    endpoint = "GET /dispatch-plans/{id}/dashboard"
    try:
        with plan_detail_step(
            endpoint,
            planning_id=plan_id,
            query="repo.list_plan_orders(dispatch_plan_orders)",
        ):
            if stage_run:
                with dashboard_connection(plan_id, stage_run) as (cur, _conn):
                    t0 = log_repo_start(plan_id, "repo.list_plan_orders")
                    plan = repo.get_plan_by_id(cur, plan_id)
                    orders = repo.list_plan_orders(cur, plan_id)
                    if plan and orders:
                        orders = _hydrate_plan_orders(
                            cur,
                            orders,
                            plan_status=plan.get("status"),
                        )
                    log_repo_end(
                        plan_id,
                        "repo.list_plan_orders",
                        t0,
                        rows=len(orders),
                    )
            else:
                conn = get_connection()
                try:
                    cur = conn.cursor()
                    plan = repo.get_plan_by_id(cur, plan_id)
                    orders = repo.list_plan_orders(cur, plan_id)
                    if plan and orders:
                        orders = _hydrate_plan_orders(
                            cur,
                            orders,
                            plan_status=plan.get("status"),
                        )
                    cur.close()
                finally:
                    conn.close()
        rows = serialize_rows(orders)
        log_plan_detail_debug(
            endpoint,
            planning_id=plan_id,
            query="repo.list_plan_orders",
            rows=len(rows),
        )
        return rows
    except Exception as exc:
        log_plan_detail_debug(
            endpoint,
            planning_id=plan_id,
            query="repo.list_plan_orders",
            rows=0,
            error=repr(exc),
        )
        log_error(endpoint, exc, planning_id=plan_id, extra={"phase": "orders"})
        return []


def count_picking_client_rows(
    plan_id: int,
    *,
    stage_run: DashboardStageRun | None = None,
) -> int:
    """Conteo liviano; no usar en GET /dashboard (lento: join a vista facturación)."""
    sql = PICKING_CLIENT_COUNT_SQL

    def _run(cur: Any) -> int:
        cur.execute(sql, (plan_id,))
        row = cur.fetchone()
        return int(row[0] or 0) if row else 0

    try:
        if stage_run:
            with dashboard_connection(plan_id, stage_run) as (cur, _conn):
                return _run(cur)
        conn = get_connection()
        try:
            cur = conn.cursor()
            n = _run(cur)
            cur.close()
            return n
        finally:
            conn.close()
    except Exception:
        if stage_run:
            raise
        return 0


def count_picking_product_rows(
    plan_id: int,
    *,
    stage_run: DashboardStageRun | None = None,
) -> int:
    """Filas consolidadas por producto; no usar en GET /dashboard."""
    sql = PICKING_PRODUCT_COUNT_SQL

    def _run(cur: Any) -> int:
        cur.execute(sql, (plan_id,))
        row = cur.fetchone()
        return int(row[0] or 0) if row else 0

    try:
        if stage_run:
            with dashboard_connection(plan_id, stage_run) as (cur, _conn):
                return _run(cur)
        conn = get_connection()
        try:
            cur = conn.cursor()
            n = _run(cur)
            cur.close()
            return n
        finally:
            conn.close()
    except Exception:
        if stage_run:
            raise
        return 0


def _try_auto_generate_picking_snapshot(plan_id: int) -> None:
    """Genera picking v1 (solo confirmados + auto ≥75) si la facturación ya está lista."""
    try:
        inv = get_invoiced_documents(plan_id)
    except Exception as exc:
        logger.info(
            "auto_picking_skip plan_id=%s invoicing_error=%s",
            plan_id,
            exc,
        )
        return
    readiness = evaluate_picking_readiness(inv, include_probable=False)
    if not readiness["ready"]:
        logger.info(
            "auto_picking_skip plan_id=%s reason=%s",
            plan_id,
            readiness.get("reason"),
        )
        return
    existing = _resolve_picking_row(plan_id)
    if existing:
        return
    result = generate_plan_picking(
        plan_id, validate=True, include_probable=False
    )
    if result.get("ready"):
        logger.info(
            "auto_picking_ok plan_id=%s version=%s",
            plan_id,
            result.get("version"),
        )


def _aggregate_picking_kpis(cur: Any, picking_id: int) -> dict[str, Any]:
    client_rows = picking_repo.list_picking_clients(cur, picking_id)
    product_rows = picking_repo.list_picking_products(cur, picking_id)
    clients_api = [picking_repo.client_row_to_api(r) for r in client_rows]
    enriched_products = enrich_picking_product_rows(cur, product_rows)
    items_api = [picking_repo.product_row_to_api(r) for r in enriched_products]
    totals = compute_items_totals(items_api)
    clients_n = count_snapshot_clients(clients_api)
    if clients_n == 0 and clients_api:
        clients_n = len(clients_api)
    return {
        "clients": clients_n,
        "documents": len(clients_api),
        "total_units": totals["unidades"],
        "estimated_boxes": totals["cajas"],
        "distinct_products": totals["distinct_products"],
        "sales_total_clp": float(
            sum(float(c.get("document_total") or 0) for c in clients_api)
        ),
    }


def _load_summary_context(
    plan_id: int,
    plan: dict[str, Any],
    inv: dict[str, Any],
    invoicing_block: dict[str, Any],
    margin_block: dict[str, Any] | None,
    *,
    orders: list[dict[str, Any]] | None = None,
    stage_run: DashboardStageRun | None = None,
) -> dict[str, Any]:
    picking_meta: dict[str, Any] | None = None
    picking_kpis: dict[str, Any] | None = None

    def _load(cur: Any) -> None:
        nonlocal picking_meta, picking_kpis
        row = picking_repo.get_picking_row(cur, plan_id, current_only=True)
        if not row:
            return
        meta = picking_repo.picking_meta_to_api(row)
        picking_meta = meta
        picking_kpis = _aggregate_picking_kpis(cur, int(row["id"]))
        picking_kpis["sales_total_clp"] = meta.get("document_total_clp")

    try:
        if stage_run:
            with dashboard_connection(plan_id, stage_run) as (cur, _conn):
                _load(cur)
        else:
            conn = get_connection()
            try:
                cur = conn.cursor()
                _load(cur)
                cur.close()
            finally:
                conn.close()
    except Exception:
        picking_meta = None
        picking_kpis = None

    try:
        header = fetch_picking_header(plan_id)
    except ValueError:
        header = None

    return build_load_summary(
        plan=plan,
        inv=inv,
        invoicing_block=invoicing_block,
        margin_block=margin_block,
        picking_meta=picking_meta,
        picking_kpis=picking_kpis,
        header=header,
        orders=orders,
    )


def _build_plan_dashboard(
    plan_id: int,
    plan: dict[str, Any],
    *,
    user_role: str | None = None,
    include_items: bool = False,
    include_margin: bool = False,
    stage_run: DashboardStageRun | None = None,
) -> dict[str, Any]:
    endpoint = "GET /dispatch-plans/{id}/dashboard"
    if stage_run:
        stage_run.log_stage(3, "load_invoiced_documents")
    orders = _load_plan_orders_safe(plan_id, stage_run=stage_run)

    try:
        with plan_detail_step(
            endpoint,
            planning_id=plan_id,
            query="get_invoiced_documents (v_dispatch_plan_invoiced_documents)",
        ):
            inv = get_invoiced_documents(plan_id, stage_run=stage_run)
    except ValueError:
        raise
    except Exception as exc:
        log_plan_detail_debug(
            endpoint,
            planning_id=plan_id,
            query="get_invoiced_documents",
            error=repr(exc),
        )
        inv = empty_invoicing_payload(
            plan_id,
            orders,
            full_view_error=_format_invoicing_exc(exc),
        )

    inv_items = inv.get("items") if isinstance(inv.get("items"), list) else []
    inv_summary = inv.get("summary") if isinstance(inv.get("summary"), dict) else {}
    inv_summary = {
        "confirmed": int(inv_summary.get("confirmed") or 0),
        "auto_confirmed": int(inv_summary.get("auto_confirmed") or 0),
        "probable": int(inv_summary.get("probable") or 0),
        "missing": int(inv_summary.get("missing") or 0),
        "total": int(inv_summary.get("total") or len(inv_items)),
    }

    total_oc_amount = sum(float(o.get("oc_total_amount") or 0) for o in orders)
    confirmed_amount = 0.0
    probable_amount = 0.0
    pending_amount = 0.0
    by_oc: dict[int, dict[str, Any]] = {}
    for o in orders:
        try:
            oc_id = int(o.get("oc_document_id") or 0)
        except (TypeError, ValueError):
            continue
        if oc_id:
            by_oc[oc_id] = o
    # Venta facturada = Σ documents.total_amount (Bsale, total con IVA) de docs
    # confirmados vigentes; no usar oc_total_amount. Dedup por related_document_id.
    seen_confirmed_docs: set[int] = set()
    for item in inv_items:
        try:
            oc_id = int(item.get("oc_document_id") or 0)
        except (TypeError, ValueError):
            continue
        oc = by_oc.get(oc_id) or {}
        oc_amt = float(oc.get("oc_total_amount") or 0)
        st = item.get("status")
        if st == "confirmed":
            try:
                doc_id = int(item.get("related_document_id") or 0)
            except (TypeError, ValueError):
                doc_id = 0
            if doc_id:
                if doc_id in seen_confirmed_docs:
                    continue
                seen_confirmed_docs.add(doc_id)
            doc_total = item.get("document_total")
            if doc_total is not None:
                try:
                    confirmed_amount += float(doc_total)
                    continue
                except (TypeError, ValueError):
                    pass
            # Sin total de factura no inventar con OC (evita ocultar deltas OC↔doc).
            continue
        if st == "probable":
            # Probable: aún no es factura confirmada; monto referencial = OC.
            probable_amount += oc_amt
        else:
            pending_amount += oc_amt

    inv_auto_confirmed = int(inv_summary.get("auto_confirmed") or 0)

    can_calc_margin = (
        include_margin
        and inv_summary["total"] > 0
        and inv_summary["missing"] == 0
        and inv_summary["confirmed"] > 0
    )
    margin_block: dict[str, Any] | None = None
    show_margin = has_margin_view_access({"role": user_role})
    oc_sales_clp = int(round(total_oc_amount))
    if can_calc_margin:
        if stage_run:
            stage_run.log_stage("margin", "load_margin")
        try:
            with plan_detail_step(
                endpoint,
                planning_id=plan_id,
                query="compute_plan_margin",
            ):
                # Lectura viva: no persistir (separado del snapshot histórico).
                margin_data = compute_plan_margin(
                    plan_id, stage_run=stage_run, persist=False
                )
        except Exception as exc:
            log_plan_detail_debug(
                endpoint,
                planning_id=plan_id,
                query="compute_plan_margin",
                error=repr(exc),
            )
            margin_data = {
                "commercial_margin_clp": None,
                "partial": True,
                "message": "No se pudo calcular margen (costos o migración pendiente).",
            }
        if show_margin:
            route_cost = margin_data.get("route_cost_clp")
            net_op = margin_data.get("net_operational_clp")
            msg = margin_data.get("message")
            coverage = margin_data.get("route_coverage") or _route_coverage_from_plan(
                plan
            )
            if plan.get("ors_metrics_calculated") is False or coverage == "partial":
                route_cost = None
                net_op = None
                if coverage == "partial" and not msg:
                    msg = (
                        "Margen comercial desde facturas; ruta parcial — "
                        "sin resultado post-transporte."
                    )
                elif plan.get("ors_metrics_calculated") is False and not msg:
                    msg = (
                        "Margen comercial desde facturas; costos de ruta no calculados "
                        "(sin ORS)."
                    )
            margin_pct = None
            rev = margin_data.get("invoiced_revenue_clp")
            cm_val = margin_data.get("commercial_margin_clp")
            if (
                cm_val is not None
                and rev
                and int(rev) > 0
                and not margin_data.get("partial")
            ):
                margin_pct = round(100.0 * float(cm_val) / float(rev), 2)
            margin_block = {
                "visible": True,
                "live": True,
                "oc_sales_clp": oc_sales_clp,
                "commercial_margin_clp": margin_data.get("commercial_margin_clp"),
                "commercial_margin_pct": margin_pct,
                "invoiced_revenue_clp": margin_data.get("invoiced_revenue_clp"),
                "invoiced_cost_clp": margin_data.get("invoiced_cost_clp"),
                "route_cost_clp": route_cost,
                "net_operational_clp": net_op,
                "ors_metrics_calculated": plan.get("ors_metrics_calculated"),
                "route_coverage": coverage,
                "source": margin_data.get("source"),
                "cost_basis": margin_data.get("cost_basis"),
                "cost_coverage": margin_data.get("cost_coverage"),
                "calculated_at": margin_data.get("calculated_at"),
                "historical_commercial_margin_clp": margin_data.get(
                    "historical_commercial_margin_clp"
                ),
                "partial": margin_data.get("partial"),
                "unavailable": margin_data.get("commercial_margin_clp") is None,
                "message": msg or margin_data.get("route_cost_unavailable_reason"),
            }
        else:
            margin_block = {"visible": False, "restricted": True}
    elif include_margin and show_margin and inv_summary["confirmed"] == 0:
        margin_block = {
            "visible": True,
            "oc_sales_clp": oc_sales_clp,
            "commercial_margin_clp": None,
            "invoiced_revenue_clp": 0,
            "route_cost_clp": None,
            "net_operational_clp": None,
            "unavailable": True,
            "partial": True,
            "message": (
                "Sin documentos facturados confirmados asociados al plan; "
                "no se calcula margen comercial (la venta OC no es venta facturada)."
            ),
        }
    elif plan.get("commercial_margin_clp") is not None and show_margin:
        route_cost = plan.get("total_route_cost_clp")
        net_op = plan.get("net_operational_clp") or plan.get("final_margin_clp")
        if plan.get("ors_metrics_calculated") is False:
            route_cost = None
            net_op = None
        margin_block = {
            "visible": True,
            "oc_sales_clp": oc_sales_clp,
            "commercial_margin_clp": plan.get("commercial_margin_clp"),
            "invoiced_revenue_clp": plan.get("invoiced_sales_clp"),
            "route_cost_clp": route_cost,
            "net_operational_clp": net_op,
            "ors_metrics_calculated": plan.get("ors_metrics_calculated"),
            "source": plan.get("margin_computation_source"),
            "partial": False,
            "message": "Margen almacenado.",
        }

    warnings = inv.get("warnings") if isinstance(inv.get("warnings"), list) else []
    probable_notes = (
        inv.get("probable_notes") if isinstance(inv.get("probable_notes"), list) else []
    )

    if stage_run:
        stage_run.log_stage(4, "build_response")

    invoicing_payload = {
        "total_orders": len(orders),
        "total_oc_amount_clp": int(round(total_oc_amount)),
        # Bases tributarias: OC y docs Bsale usan total_amount (con IVA).
        "amounts_basis": "document_total_with_tax",
        "amounts_basis_label_es": "Total documento (con IVA)",
        "confirmed": {
            "count": inv_summary["confirmed"],
            "amount_clp": int(round(confirmed_amount)),
            "auto_confirmed_count": inv_auto_confirmed,
            "amount_source": "related_document_total",
        },
        "probable": {
            "count": inv_summary["probable"],
            "amount_clp": int(round(probable_amount)),
            "amount_source": "oc_total_amount",
        },
        "pending": {
            "count": inv_summary["missing"],
            "amount_clp": int(round(pending_amount)),
            "amount_source": "oc_total_amount",
        },
    }

    load_summary = _load_summary_context(
        plan_id,
        plan,
        inv,
        invoicing_payload,
        margin_block,
        orders=orders,
        stage_run=stage_run,
    )

    payload = {
        "plan": plan,
        "load_summary": load_summary,
        "invoicing": invoicing_payload,
        "invoiced_items": inv_items if include_items else [],
        "plan_orders": [
            {
                "oc_document_id": o.get("oc_document_id"),
                "oc_number": o.get("oc_number"),
                "client_name": o.get("client_name") or o.get("fantasy_name"),
                "oc_total_amount": o.get("oc_total_amount"),
                "peso_total_kg": o.get("peso_total_kg"),
                "weight_kg": o.get("weight_kg") or o.get("peso_total_kg"),
                "cobertura_logistica": o.get("cobertura_logistica"),
                "porcentaje_cobertura_peso": o.get("porcentaje_cobertura_peso")
                or o.get("cobertura_logistica"),
                "route_order": o.get("route_order"),
                "weight_frozen": o.get("weight_frozen"),
            }
            for o in orders
        ],
        "warnings": warnings,
        "probable_notes": probable_notes,
        "margin": margin_block,
        "picking": picking_block_from_invoicing(plan_id, inv),
        "cuadratura": _cuadratura_status_light(plan_id),
        "degraded": bool(inv.get("invoicing_degraded")),
        "invoicing_source": inv.get("invoicing_source"),
    }
    return serialize_value(payload)


def _cuadratura_status_light(plan_id: int) -> dict[str, Any]:
    """Estado de cierre sin crear fila ni mutar documentos/pagos."""
    try:
        from backend.repositories.distribuidora import (
            dispatch_plan_cuadratura_repo as cuad_repo,
        )
        from backend.utils.dispatch_plan_cuadratura_v2 import operational_status_label

        conn = get_connection()
        try:
            cur = conn.cursor()
            row = cuad_repo.get_cuadratura_row(cur, plan_id)
            cur.close()
        finally:
            conn.close()
        if not row:
            return {
                "started": False,
                "status": "not_started",
                "label": "Cuadratura no iniciada",
                "closed_at": None,
            }
        status = str(row.get("status") or "pending")
        return {
            "started": True,
            "status": status,
            "label": operational_status_label(status),
            "closed_at": row.get("closed_at"),
        }
    except Exception:
        return {
            "started": False,
            "status": "not_started",
            "label": "Cuadratura no iniciada",
            "closed_at": None,
        }


def get_plan_dashboard(
    plan_id: int,
    *,
    user_role: str | None = None,
    include_items: bool = False,
    include_margin: bool = False,
    stage_run: DashboardStageRun | None = None,
) -> dict[str, Any]:
    """Dashboard del plan."""
    endpoint = "GET /dispatch-plans/{id}/dashboard"
    log_plan_detail_debug(endpoint, planning_id=plan_id, query="start")
    if stage_run:
        stage_run.log_stage(2, "load_header")
    try:
        with plan_detail_step(
            endpoint,
            planning_id=plan_id,
            query="get_plan_header",
        ):
            plan = get_plan_header(plan_id, stage_run=stage_run)
    except Exception as exc:
        log_plan_detail_debug(
            endpoint,
            planning_id=plan_id,
            query="get_plan_header",
            error=repr(exc),
        )
        raise ValueError("Plan no encontrado") from exc

    if not plan:
        raise ValueError("Plan no encontrado")

    try:
        return _build_plan_dashboard(
            plan_id,
            plan,
            user_role=user_role,
            include_items=include_items,
            include_margin=include_margin,
            stage_run=stage_run,
        )
    except ValueError:
        raise
    except Exception as exc:
        plan_debug_on_error(
            endpoint,
            plan_id,
            exc,
            log_plan_debug_context(plan_id, endpoint),
        )
        log_plan_detail_debug(
            endpoint,
            planning_id=plan_id,
            query="_build_plan_dashboard",
            error=repr(exc),
        )
        log_error(endpoint, exc, planning_id=plan_id)
        if PLAN_DEBUG_RERAISE:
            raise
        return serialize_value(
            empty_plan_dashboard(
                plan_id,
                plan,
                degraded_message=(
                    "No se pudo cargar facturación o métricas completas; "
                    "se muestran valores en cero."
                ),
            )
        )


def _invoicing_payload_from_rows(
    plan_id: int,
    rows: list[dict[str, Any]],
    *,
    invoicing_source: str = "full",
    invoicing_degraded: bool = False,
    extra_warnings: list[dict[str, Any]] | None = None,
    operational_by_oc: dict[int, Any] | None = None,
) -> dict[str, Any]:
    items = serialize_rows(apply_operational_invoicing_rows(rows))
    exclusions: list[dict[str, Any]] = []
    if operational_by_oc:
        for x in items:
            oid = int(x.get("oc_document_id") or 0)
            st = operational_by_oc.get(oid)
            if st is None:
                continue
            x["billing_status"] = st.billing_status
            x["dispatch_status"] = st.dispatch_status
            x["planning_eligible"] = st.planning_eligible
            x["dispatch_closed"] = st.dispatch_closed
            x["fulfillment_status"] = st.fulfillment_status
            x["excluded_reason"] = st.excluded_reason
            x["completion_source"] = st.completion_source
            x["billing_label_es"] = st.billing_label_es
            x["fulfillment_label_es"] = st.fulfillment_label_es
            x["credit_notes"] = st.credit_notes
            if st.confirmed_invoice and not x.get("related_document_id"):
                x["related_document_id"] = st.confirmed_invoice.get("document_id")
                x["related_document_number"] = st.confirmed_invoice.get("number")
                if st.evidence_source in ("direct_related", "indirect_related"):
                    x["status"] = "confirmed"
                    x["is_invoiced_confirmed"] = True
                    x["relation_source"] = (
                        "relateddetailid"
                        if st.evidence_source == "direct_related"
                        else "indirect_related"
                    )
            # Venta facturada: list_invoiced_* no trae document_total; usar
            # total_amount real del documento vinculado (cadena operacional).
            if x.get("document_total") is None and st.confirmed_invoice:
                amt = st.confirmed_invoice.get("total_amount")
                if amt is not None:
                    try:
                        x["document_total"] = float(amt)
                    except (TypeError, ValueError):
                        pass
            if st.completion_source == "invoice_preexisting" or (
                st.fulfillment_status == FULFILL_EXCLUDED_PREEXISTING
            ):
                # Informativo: factura anterior al plan; sigue siendo documento válido.
                x["invoice_predates_planning"] = True
                if not x.get("status") or x.get("status") == "missing":
                    if st.confirmed_invoice:
                        x["status"] = "confirmed"
                        x["is_invoiced_confirmed"] = True
            elif st.fulfillment_status == FULFILL_EXCLUDED_CANCELLED:
                exclusions.append(
                    {
                        "oc_document_id": oid,
                        "oc_number": x.get("oc_number"),
                        "excluded_reason": st.excluded_reason or "cancelled_order",
                        "billing_label_es": st.billing_label_es,
                        "confirmed_invoice": None,
                        "message": "Excluida: orden anulada",
                    }
                )
    summary = invoicing_summary_counts(items)
    warnings = list(extra_warnings or [])
    warnings.extend(
        {
            "oc_document_id": x["oc_document_id"],
            "oc_number": x.get("oc_number"),
            "message": "OC aún sin documento facturado asociado",
        }
        for x in items
        if x.get("status") == "missing"
        and x.get("fulfillment_status") not in FULFILL_EXCLUDED_STATUSES
        and x.get("billing_status") != "cancelled"
    )
    probable_notes = [
        {
            "oc_document_id": x["oc_document_id"],
            "oc_number": x.get("oc_number"),
            "message": "Coincidencia probable — no usar para picking hasta confirmar en Bsale",
            "probable_document_number": x.get("probable_document_number"),
            "probable_score": x.get("probable_score"),
        }
        for x in items
        if x.get("status") == "probable"
    ]
    eligible = int(summary.get("eligible") or 0)
    ready = (
        summary["missing"] == 0
        and summary["confirmed"] > 0
        and summary["confirmed"] == eligible
    )
    progress = None
    if operational_by_oc:
        progress = plan_progress_counts(list(operational_by_oc.values()))
    return {
        "dispatch_plan_id": plan_id,
        "items": items,
        "summary": summary,
        "warnings": warnings,
        "probable_notes": probable_notes,
        "exclusions": exclusions,
        "operational_progress": progress,
        "ready_for_picking": ready,
        "invoicing_source": invoicing_source,
        "invoicing_degraded": invoicing_degraded,
    }


def _load_invoiced_rows_with_fallback(
    conn: Any,
    cur: Any,
    plan_id: int,
) -> tuple[list[dict[str, Any]], str, bool, str | None]:
    """
    Vista completa; si falla, rollback y consulta lite por document_related.

    Returns:
        rows, source ('full' | 'lite'), degraded, full_view_error (si full falló y lite OK).
    """
    full_view_error: str | None = None
    exc_full: Exception | None = None

    t0 = log_repo_start(plan_id, "repo.list_invoiced_documents")
    try:
        rows = repo.list_invoiced_documents(cur, plan_id)
        log_repo_end(plan_id, "repo.list_invoiced_documents", t0, rows=len(rows))
        return rows, "full", False, None
    except Exception as e:
        exc_full = e
        full_view_error = _format_invoicing_exc(e)
        log_repo_end(
            plan_id,
            "repo.list_invoiced_documents",
            t0,
            error=full_view_error,
        )
        logger.warning(
            "[INVOICING_FALLBACK] plan_id=%s full_view_failed error=%s",
            plan_id,
            full_view_error,
            exc_info=e,
        )
        _invoicing_connection_rollback(conn, plan_id=plan_id, label="after_full_view_failed")

    t1 = log_repo_start(plan_id, "repo.list_invoiced_documents_lite")
    try:
        rows = repo.list_invoiced_documents_lite(cur, plan_id)
        log_repo_end(plan_id, "repo.list_invoiced_documents_lite", t1, rows=len(rows))
        return rows, "lite", True, full_view_error
    except Exception as exc_lite:
        log_repo_end(
            plan_id,
            "repo.list_invoiced_documents_lite",
            t1,
            error=_format_invoicing_exc(exc_lite),
        )
        _invoicing_connection_rollback(conn, plan_id=plan_id, label="after_lite_failed")
        raise InvoicingDocumentsUnavailable(
            full_view_error or _format_invoicing_exc(exc_lite),
            exc_lite,
        ) from exc_full


def get_invoiced_documents(
    plan_id: int,
    *,
    stage_run: DashboardStageRun | None = None,
) -> dict[str, Any]:
    """Facturación vinculada (alias operacional: /facturacion)."""
    endpoint = "GET /dispatch-plans/{id}/invoiced-documents"
    log_plan_detail_debug(
        endpoint,
        planning_id=plan_id,
        query="v_dispatch_plan_invoiced_documents",
    )

    def _fetch(cur: Any, conn: Any) -> dict[str, Any]:
        rows, source, degraded, full_err = _load_invoiced_rows_with_fallback(
            conn, cur, plan_id
        )
        extra: list[dict[str, Any]] = []
        if source == "lite":
            if full_err:
                extra.append(
                    global_invoicing_warning(
                        "Error en v_dispatch_plan_invoiced_documents (vista full): "
                        f"{full_err}"
                    )
                )
            extra.append(
                global_invoicing_warning(
                    "Facturación en modo rápido (document_related). "
                    "Coincidencias probables no evaluadas."
                )
            )
        operational_by_oc: dict[int, Any] = {}
        try:
            plan_row = repo.get_plan_by_id(cur, plan_id)
            planned_at = None
            if plan_row and plan_row.get("created_at"):
                planned_at = plan_row["created_at"]
                if getattr(planned_at, "tzinfo", None) is None:
                    planned_at = planned_at.replace(tzinfo=timezone.utc)
            oc_ids = [
                int(r["oc_document_id"])
                for r in rows
                if r.get("oc_document_id") is not None
            ]
            planned_at_by_oc: dict[int, datetime] = {}
            if oc_ids:
                cur.execute(
                    """
                    SELECT oc_document_id, created_at
                    FROM distribuidora.dispatch_plan_orders
                    WHERE dispatch_plan_id = %s AND oc_document_id = ANY(%s)
                    """,
                    (plan_id, oc_ids),
                )
                for oid, added in cur.fetchall():
                    if added is None:
                        added = planned_at
                    if added is None:
                        continue
                    if getattr(added, "tzinfo", None) is None:
                        added = added.replace(tzinfo=timezone.utc)
                    planned_at_by_oc[int(oid)] = added
                # Fallback plan.created_at for any OC missing row timestamp
                if planned_at is not None:
                    for oid in oc_ids:
                        planned_at_by_oc.setdefault(int(oid), planned_at)
                operational_by_oc = resolve_operational_statuses_batch(
                    cur,
                    oc_ids,
                    planned_at_by_oc=planned_at_by_oc,
                    in_plan=True,
                )
        except Exception as exc:
            logger.warning(
                "[OC_OPERATIONAL] plan_id=%s enrich failed: %s", plan_id, exc
            )
        return _invoicing_payload_from_rows(
            plan_id,
            rows,
            invoicing_source=source,
            invoicing_degraded=degraded,
            extra_warnings=extra,
            operational_by_oc=operational_by_oc or None,
        )

    def _empty_from_invoicing_failure(
        orders: list[dict[str, Any]],
        *,
        full_view_error: str | None = None,
        lite_error: str | None = None,
        summary_error: str | None = None,
    ) -> dict[str, Any]:
        return empty_invoicing_payload(
            plan_id,
            orders,
            invoicing_error=summary_error or full_view_error,
            full_view_error=full_view_error,
            lite_error=lite_error,
        )

    if stage_run:
        try:
            with dashboard_connection(plan_id, stage_run) as (cur, conn):
                t0 = log_repo_start(plan_id, "repo.get_plan_by_id")
                plan = repo.get_plan_by_id(cur, plan_id)
                log_repo_end(plan_id, "repo.get_plan_by_id", t0, rows=1 if plan else 0)
                if not plan:
                    raise ValueError("Plan no encontrado")
                with plan_detail_step(
                    endpoint,
                    planning_id=plan_id,
                    query="invoiced_documents",
                ):
                    return _fetch(cur, conn)
        except ValueError:
            raise
        except InvoicingDocumentsUnavailable as inv_exc:
            log_plan_detail_debug(
                endpoint,
                planning_id=plan_id,
                query="invoiced_documents",
                rows=0,
                error=inv_exc.full_view_error,
            )
            logger.warning(
                "[INVOICING_UNAVAILABLE] plan_id=%s full=%s lite=%s",
                plan_id,
                inv_exc.full_view_error,
                inv_exc.lite_error,
            )
            try:
                with dashboard_connection(plan_id, stage_run) as (cur, _conn):
                    orders = repo.list_plan_orders(cur, plan_id)
            except Exception:
                orders = []
            return _empty_from_invoicing_failure(
                serialize_rows(orders),
                full_view_error=inv_exc.full_view_error,
                lite_error=inv_exc.lite_error,
            )
        except Exception as exc:
            log_plan_detail_debug(
                endpoint,
                planning_id=plan_id,
                query="invoiced_documents",
                rows=0,
                error=repr(exc),
            )
            log_error(endpoint, exc, planning_id=plan_id)
            try:
                with dashboard_connection(plan_id, stage_run) as (cur, _conn):
                    orders = repo.list_plan_orders(cur, plan_id)
            except Exception:
                orders = []
            return _empty_from_invoicing_failure(
                serialize_rows(orders),
                full_view_error=_format_invoicing_exc(exc),
            )

    conn = get_connection()
    try:
        cur = conn.cursor()
        plan = repo.get_plan_by_id(cur, plan_id)
        if not plan:
            raise ValueError("Plan no encontrado")
        try:
            with plan_detail_step(
                endpoint,
                planning_id=plan_id,
                query="invoiced_documents",
            ):
                payload = _fetch(cur, conn)
        except InvoicingDocumentsUnavailable as inv_exc:
            log_plan_detail_debug(
                endpoint,
                planning_id=plan_id,
                query="invoiced_documents",
                rows=0,
                error=inv_exc.full_view_error,
            )
            logger.warning(
                "[INVOICING_UNAVAILABLE] plan_id=%s full=%s lite=%s",
                plan_id,
                inv_exc.full_view_error,
                inv_exc.lite_error,
            )
            _invoicing_connection_rollback(conn, plan_id=plan_id, label="invoicing_unavailable")
            try:
                orders = repo.list_plan_orders(cur, plan_id)
            except Exception:
                orders = []
            cur.close()
            return _empty_from_invoicing_failure(
                serialize_rows(orders),
                full_view_error=inv_exc.full_view_error,
                lite_error=inv_exc.lite_error,
            )
        except Exception as exc:
            log_plan_detail_debug(
                endpoint,
                planning_id=plan_id,
                query="invoiced_documents",
                rows=0,
                error=repr(exc),
            )
            log_error(endpoint, exc, planning_id=plan_id)
            _invoicing_connection_rollback(conn, plan_id=plan_id, label="invoiced_documents_failed")
            try:
                orders = repo.list_plan_orders(cur, plan_id)
            except Exception:
                orders = []
            cur.close()
            return _empty_from_invoicing_failure(
                serialize_rows(orders),
                full_view_error=_format_invoicing_exc(exc),
            )
        cur.close()
        log_plan_detail_debug(
            endpoint,
            planning_id=plan_id,
            query="list_invoiced_documents",
            rows=len(payload.get("items") or []),
        )
        return payload
    except ValueError:
        raise
    except Exception as exc:
        log_plan_detail_debug(
            endpoint,
            planning_id=plan_id,
            error=repr(exc),
        )
        log_error(endpoint, exc, planning_id=plan_id)
        return empty_invoiced_documents_response(plan_id)
    finally:
        conn.close()


def build_billing_excel_bytes(plan_id: int) -> tuple[bytes, str]:
    data = get_dispatch_plan(plan_id)
    if not data:
        raise ValueError("Plan no encontrado")
    plan = data["plan"]
    orders = data["orders"]
    if plan.get("status") == "draft":
        raise ValueError("El plan debe estar confirmado (planned) para exportar facturación.")

    crew_label = (
        f"{plan.get('driver_count', 1)} chofer / "
        f"{plan.get('assistant_count', 0)} peoneta(s)"
    )
    rows = []
    for o in orders:
        rows.append(
            {
                "numero_oc": o.get("oc_number") or o.get("oc_document_id"),
                "forma_pago": o.get("payment_method") or "",
                "tipo_documento_generar": o.get("document_type_to_generate") or "",
                "cliente": o.get("client_name") or "",
                "nombre_fantasia": o.get("fantasy_name") or o.get("client_name") or "",
                "direccion": o.get("address") or "",
                "ciudad": o.get("city") or "",
                "vendedor": o.get("seller_name") or "",
                "total": o.get("oc_total_amount"),
                "orden_ruta": o.get("route_order"),
                "camion": plan.get("truck_name") or plan.get("route_name"),
                "tripulacion": crew_label,
            }
        )
    df = pd.DataFrame(rows)
    buf = BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name="Facturacion", index=False)
        meta = pd.DataFrame(
            [
                {"campo": "plan_id", "valor": plan_id},
                {"campo": "planning_code", "valor": plan.get("planning_code")},
                {"campo": "planning_name", "valor": plan.get("planning_name")},
                {"campo": "ruta", "valor": plan.get("route_name")},
                {"campo": "km_total", "valor": plan.get("km_total")},
                {"campo": "costo_total_ruta", "valor": plan.get("total_route_cost_clp")},
            ]
        )
        meta.to_excel(writer, sheet_name="Resumen", index=False)
    buf.seek(0)
    slug = _slug_filename_part(str(plan.get("truck_name") or plan.get("route_name")))
    fname = f"facturacion_{slug}_{date.today().strftime('%Y%m%d')}.xlsx"
    return buf.getvalue(), fname


def _picking_doc_id_expr() -> str:
    return """
        COALESCE(
            inv.related_document_id,
            CASE WHEN inv.status = 'probable' THEN inv.probable_document_id END
        )
    """


def _picking_client_sql_view(*, include_probable: bool) -> str:
    status_filter = inv_status_sql_filter(include_probable=include_probable)
    doc_id = _picking_doc_id_expr()
    return f"""
            SELECT
                dpo.route_order,
                dpo.oc_document_id,
                dpo.lat,
                dpo.lng,
                dpo.client_id,
                dpo.client_name,
                dpo.fantasy_name,
                dpo.address,
                dpo.city,
                NULLIF(BTRIM(cl.phone), '') AS phone,
                {doc_id} AS related_document_id,
                COALESCE(
                    inv.related_document_number,
                    inv.probable_document_number
                ) AS related_document_number,
                COALESCE(
                    inv.related_document_type_label,
                    inv.probable_document_type_label
                ) AS related_document_type_label,
                inv.relation_source,
                inv.status AS invoicing_status,
                inv.probable_score,
                d_pay.forma_pago,
                d_pay.tipo_documento_a_generar,
                NULLIF(BTRIM(d_pay.observaciones), '') AS observaciones,
                NULLIF(BTRIM(d.tracking_number), '') AS delivery_notes,
                COALESCE(NULLIF(BTRIM(d.seller_name), ''), dpo.seller_name) AS seller_name,
                d.total_amount AS document_total,
                d.document_type_id
            FROM distribuidora.dispatch_plan_orders dpo
            INNER JOIN distribuidora.v_dispatch_plan_invoiced_documents inv
                ON inv.dispatch_plan_id = dpo.dispatch_plan_id
               AND inv.oc_document_id = dpo.oc_document_id
               {status_filter}
               AND {doc_id} IS NOT NULL
            INNER JOIN distribuidora.v_documents_latest d
                ON d.document_id = {doc_id}
            LEFT JOIN distribuidora.v_orders_purchase d_pay
                ON d_pay.document_id = dpo.oc_document_id
            LEFT JOIN bsale.clients cl
                ON cl.company_id = 3 AND cl.bsale_id = dpo.client_id
            WHERE dpo.dispatch_plan_id = %s
            ORDER BY dpo.route_order ASC, dpo.oc_document_id ASC
            """

_PICKING_CLIENT_SQL_LITE = """
            SELECT
                dpo.route_order,
                dpo.oc_document_id,
                dpo.lat,
                dpo.lng,
                dpo.client_id,
                dpo.client_name,
                dpo.fantasy_name,
                dpo.address,
                dpo.city,
                NULLIF(BTRIM(cl.phone), '') AS phone,
                st.invoicing_document_id AS related_document_id,
                st.invoicing_number AS related_document_number,
                CASE st.invoicing_document_type_id
                    WHEN 1 THEN 'Boleta'
                    WHEN 6 THEN 'Factura'
                    ELSE NULL
                END AS related_document_type_label,
                'relateddetailid' AS relation_source,
                'confirmed' AS invoicing_status,
                NULL::numeric AS probable_score,
                d_pay.forma_pago,
                d_pay.tipo_documento_a_generar,
                NULLIF(BTRIM(d_pay.observaciones), '') AS observaciones,
                NULLIF(BTRIM(d.tracking_number), '') AS delivery_notes,
                COALESCE(NULLIF(BTRIM(d.seller_name), ''), dpo.seller_name) AS seller_name,
                d.total_amount AS document_total,
                d.document_type_id
            FROM distribuidora.dispatch_plan_orders dpo
            INNER JOIN distribuidora.v_orders_purchase_status st
                ON st.document_id = dpo.oc_document_id
               AND COALESCE(st.is_invoiced, FALSE) = TRUE
            INNER JOIN distribuidora.v_documents_latest d
                ON d.document_id = st.invoicing_document_id
            LEFT JOIN distribuidora.v_orders_purchase d_pay
                ON d_pay.document_id = dpo.oc_document_id
            LEFT JOIN bsale.clients cl
                ON cl.company_id = 3 AND cl.bsale_id = dpo.client_id
            WHERE dpo.dispatch_plan_id = %s
            ORDER BY dpo.route_order ASC, dpo.oc_document_id ASC
            """

def _picking_product_sql_view(*, include_probable: bool) -> str:
    status_filter = inv_status_sql_filter(include_probable=include_probable)
    doc_id = _picking_doc_id_expr()
    return f"""
                SELECT
                    COALESCE(NULLIF(BTRIM(t.name), ''), 'Centro de despacho') AS sucursal_bodega,
                    MAX(pm.id) AS product_id,
                    MAX(dd.variant_id) AS variant_id,
                    {PM_TIPO_PRODUCTO_EXPR} AS tipo_producto,
                    {PRODUCTO_EXPR} AS producto,
                    {VARIANTE_EXPR} AS variante,
                    {BARCODE_EXPR} AS codigo_barras,
                    SUM(dd.quantity) AS unidades,
                    {CAJAS_AGG_EXPR} AS cajas,
                    MAX(v.units_per_box) AS units_per_box,
                    (
                        MAX(v.units_per_box) IS NULL OR MAX(v.units_per_box) <= 0
                    ) AS sin_unidad_caja,
                    SUM(dd.total_amount) AS total_monto
                FROM distribuidora.dispatch_plan_orders dpo
                INNER JOIN distribuidora.dispatch_plan dp
                    ON dp.id = dpo.dispatch_plan_id
                LEFT JOIN distribuidora.trucks t ON t.id = dp.truck_id
                INNER JOIN distribuidora.v_dispatch_plan_invoiced_documents inv
                    ON inv.dispatch_plan_id = dpo.dispatch_plan_id
                   AND inv.oc_document_id = dpo.oc_document_id
                   {status_filter}
                   AND {doc_id} IS NOT NULL
                INNER JOIN distribuidora.document_details dd
                    ON dd.document_id = {doc_id}
                {VARIANTS_JOIN}
                {BSALE_PRODUCT_JOIN}
                {PM_JOIN}
                WHERE dpo.dispatch_plan_id = %s
                GROUP BY
                    COALESCE(NULLIF(BTRIM(t.name), ''), 'Centro de despacho'),
                    {PM_TIPO_PRODUCTO_EXPR},
                    {PRODUCTO_EXPR},
                    {VARIANTE_EXPR},
                    {BARCODE_EXPR}
                ORDER BY tipo_producto, producto, codigo_barras NULLS LAST
                """

_PICKING_PRODUCT_SQL_LITE = f"""
                SELECT
                    MAX(pm.id) AS product_id,
                    MAX(dd.variant_id) AS variant_id,
                    {PM_TIPO_PRODUCTO_EXPR} AS tipo_producto,
                    {PRODUCTO_EXPR} AS producto,
                    {VARIANTE_EXPR} AS variante,
                    {BARCODE_EXPR} AS codigo_barras,
                    SUM(dd.quantity) AS unidades,
                    {CAJAS_AGG_EXPR} AS cajas,
                    SUM(dd.total_amount) AS total_monto
                FROM distribuidora.dispatch_plan_orders dpo
                INNER JOIN distribuidora.v_orders_purchase_status st
                    ON st.document_id = dpo.oc_document_id
                   AND COALESCE(st.is_invoiced, FALSE) = TRUE
                INNER JOIN distribuidora.document_details dd
                    ON dd.document_id = st.invoicing_document_id
                {VARIANTS_JOIN}
                {BSALE_PRODUCT_JOIN}
                {PM_JOIN}
                WHERE dpo.dispatch_plan_id = %s
                GROUP BY
                    {PM_TIPO_PRODUCTO_EXPR},
                    {PRODUCTO_EXPR},
                    {VARIANTE_EXPR},
                    {BARCODE_EXPR}
                ORDER BY tipo_producto, producto, codigo_barras NULLS LAST
                """


def compute_picking_products_for_related_documents(
    plan_id: int,
    related_document_ids: list[int],
    *,
    include_probable: bool = False,
) -> list[dict[str, Any]]:
    """Consolidado producto filtrado por documentos asignados a un picking operacional."""
    if not related_document_ids:
        return []
    try:
        inv_check = get_invoiced_documents(plan_id)
    except Exception:
        inv_check = {"invoicing_source": "lite"}
    use_lite = inv_check.get("invoicing_source") == "lite" and not include_probable
    doc_filter = (
        "AND st.invoicing_document_id = ANY(%s)"
        if use_lite
        else "AND inv.related_document_id = ANY(%s)"
    )
    if use_lite:
        product_sql = f"""
                SELECT
                    MAX(pm.id) AS product_id,
                    MAX(dd.variant_id) AS variant_id,
                    {PM_TIPO_PRODUCTO_EXPR} AS tipo_producto,
                    {PRODUCTO_EXPR} AS producto,
                    {VARIANTE_EXPR} AS variante,
                    {BARCODE_EXPR} AS codigo_barras,
                    SUM(dd.quantity) AS unidades,
                    {CAJAS_AGG_EXPR} AS cajas,
                    SUM(dd.total_amount) AS total_monto
                FROM distribuidora.dispatch_plan_orders dpo
                INNER JOIN distribuidora.v_orders_purchase_status st
                    ON st.document_id = dpo.oc_document_id
                   AND COALESCE(st.is_invoiced, FALSE) = TRUE
                   {doc_filter}
                INNER JOIN distribuidora.document_details dd
                    ON dd.document_id = st.invoicing_document_id
                {VARIANTS_JOIN}
                {BSALE_PRODUCT_JOIN}
                {PM_JOIN}
                WHERE dpo.dispatch_plan_id = %s
                GROUP BY
                    {PM_TIPO_PRODUCTO_EXPR},
                    {PRODUCTO_EXPR},
                    {VARIANTE_EXPR},
                    {BARCODE_EXPR}
                ORDER BY tipo_producto, producto, codigo_barras NULLS LAST
                """
    else:
        status_filter = inv_status_sql_filter(include_probable=include_probable)
        doc_id = _picking_doc_id_expr()
        product_sql = f"""
                SELECT
                    COALESCE(NULLIF(BTRIM(t.name), ''), 'Centro de despacho') AS sucursal_bodega,
                    MAX(pm.id) AS product_id,
                    MAX(dd.variant_id) AS variant_id,
                    {PM_TIPO_PRODUCTO_EXPR} AS tipo_producto,
                    {PRODUCTO_EXPR} AS producto,
                    {VARIANTE_EXPR} AS variante,
                    {BARCODE_EXPR} AS codigo_barras,
                    SUM(dd.quantity) AS unidades,
                    {CAJAS_AGG_EXPR} AS cajas,
                    MAX(v.units_per_box) AS units_per_box,
                    (
                        MAX(v.units_per_box) IS NULL OR MAX(v.units_per_box) <= 0
                    ) AS sin_unidad_caja,
                    SUM(dd.total_amount) AS total_monto
                FROM distribuidora.dispatch_plan_orders dpo
                INNER JOIN distribuidora.dispatch_plan dp
                    ON dp.id = dpo.dispatch_plan_id
                LEFT JOIN distribuidora.trucks t ON t.id = dp.truck_id
                INNER JOIN distribuidora.v_dispatch_plan_invoiced_documents inv
                    ON inv.dispatch_plan_id = dpo.dispatch_plan_id
                   AND inv.oc_document_id = dpo.oc_document_id
                   {status_filter}
                   AND {doc_id} IS NOT NULL
                   {doc_filter}
                INNER JOIN distribuidora.document_details dd
                    ON dd.document_id = {doc_id}
                {VARIANTS_JOIN}
                {BSALE_PRODUCT_JOIN}
                {PM_JOIN}
                WHERE dpo.dispatch_plan_id = %s
                GROUP BY
                    COALESCE(NULLIF(BTRIM(t.name), ''), 'Centro de despacho'),
                    {PM_TIPO_PRODUCTO_EXPR},
                    {PRODUCTO_EXPR},
                    {VARIANTE_EXPR},
                    {BARCODE_EXPR}
                ORDER BY tipo_producto, producto, codigo_barras NULLS LAST
                """
    conn = get_connection()
    try:
        cur = conn.cursor()
        timed_execute(
            cur,
            product_sql,
            (related_document_ids, plan_id),
            plan_id=plan_id,
            endpoint="compute-picking-batch",
        )
        pcols = [c[0] for c in cur.description]
        products = [dict(zip(pcols, r)) for r in cur.fetchall()]
        enriched_products = enrich_picking_product_rows(cur, products)
        cur.close()
    finally:
        conn.close()
    return [normalize_product_row(_serialize(p)) for p in enriched_products]


def _resolve_picking_row(
    plan_id: int,
    *,
    version: int | None = None,
    picking_id: int | None = None,
) -> dict[str, Any] | None:
    conn = get_connection()
    try:
        cur = conn.cursor()
        row = picking_repo.get_picking_row(
            cur,
            plan_id,
            version=version,
            picking_id=picking_id,
            current_only=version is None and picking_id is None,
        )
        cur.close()
        return row
    finally:
        conn.close()


def _weight_by_oc_from_plan_orders(
    cur, plan_id: int
) -> dict[int, dict[str, Any]]:
    orders = repo.list_plan_orders(cur, plan_id)
    out: dict[int, dict[str, Any]] = {}
    for o in orders:
        doc_id = int(o["oc_document_id"])
        peso = o.get("peso_total_kg")
        out[doc_id] = {
            "peso_total_kg": float(peso) if peso is not None else None,
            "cantidad_unidades": float(o.get("cantidad_unidades") or 0),
            "cantidad_cajas": float(o.get("cantidad_cajas") or 0),
            "cobertura_logistica": o.get("cobertura_logistica"),
        }
    return out


def _enrich_picking_with_plan_weight(
    cur,
    plan_id: int,
    clients: list[dict[str, Any]],
    items: list[dict[str, Any]],
    header: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    weights = _weight_by_oc_from_plan_orders(cur, plan_id)
    total_peso = 0.0
    enriched_clients: list[dict[str, Any]] = []
    for client in clients:
        row = dict(client)
        oc_id = row.get("oc_document_id")
        w = weights.get(int(oc_id)) if oc_id is not None else None
        if w and w.get("peso_total_kg") is not None:
            peso = float(w["peso_total_kg"])
            row["peso_total_kg"] = peso
            row["weight_kg"] = peso
            row["cantidad_unidades"] = w.get("cantidad_unidades")
            row["cantidad_cajas"] = w.get("cantidad_cajas")
            total_peso += peso
        enriched_clients.append(row)
    hdr = dict(header)
    hdr["peso_total_picking_kg"] = round(total_peso, 3) if total_peso > 0 else None
    plan = repo.get_plan_by_id(cur, plan_id) or {}
    if plan.get("weight_total_kg") is not None and not hdr.get("peso_total_picking_kg"):
        hdr["peso_total_picking_kg"] = float(plan["weight_total_kg"])
    return enriched_clients, items, hdr


def _load_persisted_picking_bundle(
    plan_id: int,
    picking_row: dict[str, Any],
) -> dict[str, Any]:
    conn = get_connection()
    try:
        cur = conn.cursor()
        pid = int(picking_row["id"])
        client_rows = picking_repo.list_picking_clients(cur, pid)
        product_rows = picking_repo.list_picking_products(cur, pid)
        enriched_products = enrich_picking_product_rows(cur, product_rows)
        meta = picking_repo.picking_meta_to_api(picking_row)
        clients = [picking_repo.client_row_to_api(r) for r in client_rows]
        items = [picking_repo.product_row_to_api(r) for r in enriched_products]
        header = dict(meta.get("header") or {})
        clients, items, header = _enrich_picking_with_plan_weight(
            cur, plan_id, clients, items, header
        )
        cur.close()
    finally:
        conn.close()
    item_totals = compute_items_totals(items)
    clients_n = count_snapshot_clients(clients)
    header["load_kpis"] = {
        "clients": clients_n or len(clients),
        "documents": len(clients),
        "sales_total_clp": int(
            round(sum(float(c.get("document_total") or 0) for c in clients))
        ),
        "distinct_products": item_totals["distinct_products"],
        "total_units": item_totals["unidades"],
        "estimated_boxes": item_totals["cajas"],
    }
    warnings = meta.get("warnings") or []
    return {
        "dispatch_plan_id": plan_id,
        "picking_id": meta["picking_id"],
        "version": meta["version"],
        "is_current": meta.get("is_current"),
        "generated_at": meta.get("generated_at"),
        "ready": True,
        "reason": None,
        "header": header,
        "clients": clients,
        "items": items,
        "warnings": warnings,
        "include_probable": meta.get("include_probable"),
        "source": "persisted",
        "totals": {
            "stops": len(clients),
            "clients": clients_n or len(clients),
            "document_total_clp": meta.get("document_total_clp"),
            "lines": item_totals["lines"],
            "unidades": item_totals["unidades"],
            "cajas": item_totals["cajas"],
            "total_monto_clp": item_totals["total_monto_clp"],
        },
    }


def _compute_picking_from_invoicing(
    plan_id: int,
    *,
    include_probable: bool,
    inv_check: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    use_lite = inv_check.get("invoicing_source") == "lite" and not include_probable
    stops_sql = (
        _PICKING_CLIENT_SQL_LITE
        if use_lite
        else _picking_client_sql_view(include_probable=include_probable)
    )
    product_sql = (
        _PICKING_PRODUCT_SQL_LITE
        if use_lite
        else _picking_product_sql_view(include_probable=include_probable)
    )
    conn = get_connection()
    try:
        cur = conn.cursor()
        timed_execute(cur, stops_sql, (plan_id,), plan_id=plan_id, endpoint="compute-picking")
        cols = [c[0] for c in cur.description]
        stops = [dict(zip(cols, r)) for r in cur.fetchall()]
        timed_execute(cur, product_sql, (plan_id,), plan_id=plan_id, endpoint="compute-picking")
        pcols = [c[0] for c in cur.description]
        products = [dict(zip(pcols, r)) for r in cur.fetchall()]
        cur.close()
    finally:
        conn.close()
    clients = [normalize_client_stop(_serialize(s)) for s in stops]
    items = [normalize_product_row(_serialize(p)) for p in products]
    return clients, items


def generate_plan_picking(
    plan_id: int,
    *,
    validate: bool = True,
    include_probable: bool = False,
    regenerated_by: str | None = None,
    regeneration_reason: str | None = None,
    regeneration_action: str = "generate",
) -> dict[str, Any]:
    """Calcula picking desde facturación y persiste nueva versión (cliente + producto)."""
    endpoint = "POST /dispatch-plans/{id}/picking/generate"
    try:
        inv_check = get_invoiced_documents(plan_id)
    except Exception as exc:
        inv_check = {
            "summary": {"confirmed": 0, "probable": 0, "missing": 0, "total": 0},
            "invoicing_unavailable": True,
            "invoicing_error": str(exc),
        }

    readiness = evaluate_picking_readiness(
        inv_check, include_probable=include_probable
    )
    if validate and not readiness["ready"]:
        return serialize_value(
            {
                "dispatch_plan_id": plan_id,
                "ready": False,
                "reason": readiness["reason"] or PICKING_WAIT_MESSAGE,
                "include_probable": include_probable,
            }
        )

    clients, items = _compute_picking_from_invoicing(
        plan_id, include_probable=include_probable, inv_check=inv_check
    )
    doc_total = sum(float(c.get("document_total") or 0) for c in clients)
    prod_total = sum(float(i.get("total_monto") or 0) for i in items)
    header = fetch_picking_header(plan_id)
    header["load_kpis"] = {
        "clients": len({c.get("client_id") for c in clients if c.get("client_id")}),
        "documents": len(clients),
        "sales_total_clp": int(round(doc_total)),
        "distinct_products": len(items),
        "total_units": sum(float(i.get("unidades") or 0) for i in items),
        "estimated_boxes": sum(
            float(i.get("cajas") or 0)
            for i in items
            if not i.get("sin_unidad_caja")
        ),
    }
    warnings = picking_warnings_from_stops(clients)
    conn_warn = get_connection()
    try:
        cur_warn = conn_warn.cursor()
        warnings = collect_stale_plan_order_warnings(cur_warn, plan_id) + warnings
        cur_warn.close()
    finally:
        conn_warn.close()
    if include_probable and int((inv_check.get("summary") or {}).get("probable") or 0) > 0:
        warnings.append(
            "El consolidado incluye documentos con coincidencia probable (60–74)."
        )
    if readiness.get("reason"):
        warnings.insert(0, readiness["reason"])

    conn = get_connection()
    try:
        cur = conn.cursor()
        version = picking_repo.get_next_picking_version(cur, plan_id)
        picking_repo.supersede_current_pickings(cur, plan_id)
        new_picking_id = picking_repo.insert_picking(
            cur,
            plan_id=plan_id,
            version=version,
            include_probable=include_probable,
            header=header,
            warnings=warnings,
            stops_count=len(clients),
            product_lines_count=len(items),
            document_total_clp=doc_total,
            product_total_monto_clp=prod_total,
            regenerated_by=regenerated_by,
            regeneration_reason=regeneration_reason,
        )
        picking_repo.insert_picking_clients(
            cur, picking_id=new_picking_id, plan_id=plan_id, clients=clients
        )
        picking_repo.insert_picking_products(
            cur, picking_id=new_picking_id, plan_id=plan_id, items=items
        )
        from backend.repositories.distribuidora import (
            dispatch_plan_load_batch_repo as batch_repo,
        )

        batch_repo.insert_order_event(
            cur,
            plan_id=plan_id,
            action=regeneration_action,
            user_name=regenerated_by,
            reason=regeneration_reason,
            picking_id=new_picking_id,
            picking_version=version,
        )
        conn.commit()
        cur.close()
    except Exception as exc:
        conn.rollback()
        log_error(endpoint, exc, planning_id=plan_id)
        if PLAN_DEBUG_RERAISE:
            raise
        return serialize_value(
            {
                "dispatch_plan_id": plan_id,
                "ready": False,
                "reason": f"No se pudo persistir picking: {exc}",
            }
        )
    finally:
        conn.close()

    mark_picking_generated(plan_id)
    # Tras nueva versión: sincronizar docs del picking y conciliar OC→grupo→factura.
    try:
        from backend.services.distribuidora import (
            dispatch_plan_load_batch_service as batch_svc,
        )

        batch_svc.reconcile_document_load_assignments(plan_id, overwrite_manual=False)
    except Exception:
        logger.exception(
            "document_batch_reconcile_after_picking plan_id=%s", plan_id
        )
    row = _resolve_picking_row(plan_id, picking_id=new_picking_id)
    if not row:
        raise ValueError("Picking persistido no encontrado tras generar")
    bundle = _load_persisted_picking_bundle(plan_id, row)
    bundle["validation"] = inv_check if validate else None
    return serialize_value(bundle)


def list_plan_pickings(plan_id: int, *, limit: int = 30) -> dict[str, Any]:
    conn = get_connection()
    try:
        cur = conn.cursor()
        versions = picking_repo.list_picking_versions(cur, plan_id, limit=limit)
        cur.close()
    finally:
        conn.close()
    return serialize_value(
        {
            "dispatch_plan_id": plan_id,
            "items": [
                {
                    "picking_id": v["id"],
                    "version": v["version"],
                    "is_current": v.get("is_current"),
                    "include_probable": v.get("include_probable"),
                    "generated_at": v.get("generated_at"),
                    "superseded_at": v.get("superseded_at"),
                    "stops_count": v.get("stops_count"),
                    "product_lines_count": v.get("product_lines_count"),
                    "regenerated_by": v.get("regenerated_by"),
                    "regeneration_reason": v.get("regeneration_reason"),
                }
                for v in versions
            ],
        }
    )


def get_picking_by_client(
    plan_id: int,
    *,
    validate: bool = True,
    include_probable: bool = False,
    version: int | None = None,
    picking_id: int | None = None,
    load_batch_id: int | None = None,
) -> dict[str, Any]:
    endpoint = "GET /dispatch-plans/{id}/picking-by-client"
    row = _resolve_picking_row(plan_id, version=version, picking_id=picking_id)
    if not row:
        return serialize_value(
            {
                "dispatch_plan_id": plan_id,
                "ready": False,
                "reason": (
                    "No hay picking persistido. Use POST /picking/generate "
                    "para crear una versión."
                ),
                "clients": [],
                "source": "persisted",
            }
        )
    bundle = _load_persisted_picking_bundle(plan_id, row)
    out = {
        k: v
        for k, v in bundle.items()
        if k in (
            "dispatch_plan_id",
            "picking_id",
            "version",
            "is_current",
            "generated_at",
            "ready",
            "reason",
            "header",
            "warnings",
            "include_probable",
            "source",
            "totals",
        )
    }
    out["clients"] = bundle["clients"]
    log_plan_detail_debug(
        endpoint, planning_id=plan_id, rows=len(out["clients"])
    )
    if load_batch_id is not None:
        from backend.services.distribuidora import dispatch_plan_load_batch_service as batch_svc

        return batch_svc.filter_picking_by_load_batch(out, plan_id, load_batch_id)
    return serialize_value(out)


def get_picking_by_product(
    plan_id: int,
    *,
    validate: bool = True,
    include_probable: bool = False,
    version: int | None = None,
    picking_id: int | None = None,
    load_batch_id: int | None = None,
) -> dict[str, Any]:
    endpoint = "GET /dispatch-plans/{id}/picking-by-product"
    row = _resolve_picking_row(plan_id, version=version, picking_id=picking_id)
    if not row:
        return serialize_value(
            {
                "dispatch_plan_id": plan_id,
                "ready": False,
                "reason": (
                    "No hay picking persistido. Use POST /picking/generate "
                    "para crear una versión."
                ),
                "items": [],
                "source": "persisted",
            }
        )
    bundle = _load_persisted_picking_bundle(plan_id, row)
    out = {
        k: v
        for k, v in bundle.items()
        if k in (
            "dispatch_plan_id",
            "picking_id",
            "version",
            "is_current",
            "generated_at",
            "ready",
            "reason",
            "header",
            "warnings",
            "include_probable",
            "source",
            "totals",
        )
    }
    out["items"] = bundle["items"]
    log_plan_detail_debug(endpoint, planning_id=plan_id, rows=len(out["items"]))
    if load_batch_id is not None:
        from backend.services.distribuidora import dispatch_plan_load_batch_service as batch_svc

        filtered = batch_svc.filter_picking_by_load_batch(out, plan_id, load_batch_id)
        filtered.pop("clients", None)
        return filtered
    return serialize_value(out)


def mark_picking_generated(plan_id: int) -> dict[str, Any]:
    return update_dispatch_plan_status(plan_id, "picking_generated")


def build_picking_client_excel_bytes(
    plan_id: int,
    *,
    version: int | None = None,
    picking_id: int | None = None,
) -> tuple[bytes, str]:
    data = get_picking_by_client(
        plan_id, validate=False, version=version, picking_id=picking_id
    )
    if not data.get("ready"):
        raise ValueError(data.get("reason") or "Picking cliente no disponible")
    header = data.get("header") or fetch_picking_header(plan_id)
    clients = data.get("clients") or []
    ver = data.get("version")
    base, _ = build_picking_client_excel(plan_id, header, clients)
    if ver is not None:
        slug = _slug_filename_part(str(header.get("truck_name")))
        fname = f"picking_cliente_{slug}_v{ver}.xlsx"
        return base, fname
    return build_picking_client_excel(plan_id, header, clients)


def build_picking_product_excel_bytes(
    plan_id: int,
    *,
    version: int | None = None,
    picking_id: int | None = None,
    load_batch_id: int | None = None,
) -> tuple[bytes, str]:
    if load_batch_id is not None:
        from backend.services.distribuidora import (
            dispatch_plan_load_batch_service as batch_svc,
        )

        batch_svc.assert_group_export_complete(plan_id)
    data = get_picking_by_product(
        plan_id,
        validate=False,
        version=version,
        picking_id=picking_id,
        load_batch_id=load_batch_id,
    )
    if not data.get("ready"):
        raise ValueError(data.get("reason") or "Picking producto no disponible")
    header = data.get("header") or fetch_picking_header(plan_id)
    items = data.get("items") or []
    if load_batch_id is not None and not items:
        raise ValueError(
            "Sin productos para este grupo: faltan documentos conciliados al lote "
            "o el picking aún no está listo para exportación por grupo."
        )
    ver = data.get("version")
    base, _ = build_picking_product_excel(plan_id, header, items)
    if ver is not None:
        slug = _slug_filename_part(str(header.get("truck_name")))
        batch_slug = ""
        lb = header.get("load_batch") or {}
        if isinstance(lb, dict) and lb.get("name"):
            batch_slug = f"_{_slug_filename_part(str(lb['name']))}"
        elif load_batch_id is not None:
            batch_slug = f"_grupo{int(load_batch_id)}"
        fname = f"picking_producto_{slug}{batch_slug}_v{ver}.xlsx"
        return base, fname
    return build_picking_product_excel(plan_id, header, items)


def repair_order_snapshots(plan_id: int) -> dict[str, Any]:
    """
    Rellena campos vacíos en órdenes ya guardadas (fix planes históricos).

    Idempotente: no cambia OC del plan ni recrea el despacho.
    También corrige ``cobertura_logistica=0`` con peso conocido cuando el freeze
    histórico usó una clave distinta (coverage_percent / porcentaje_cobertura).
    """
    conn = get_connection()
    try:
        cur = conn.cursor()
        orders = repo.list_plan_orders(cur, plan_id)
        if not orders:
            raise ValueError("Plan sin órdenes")
        enriched = _enrich_orders_snapshot(cur, orders)
        needs_weight = any(o.get("peso_total_kg") is None for o in orders)
        needs_coverage_fix = any(
            float(o.get("peso_total_kg") or 0) > 0
            and float(o.get("cobertura_logistica") or 0) <= 0
            for o in orders
        )
        if needs_weight or needs_coverage_fix:
            plan = repo.get_plan_by_id(cur, plan_id) or {}
            now = datetime.now(timezone.utc)
            frozen = freeze_orders_weight(cur, enriched, calculated_at=now)
            stops = build_stop_snapshots(frozen)
            cur.execute(
                "SELECT max_weight_kg FROM distribuidora.trucks WHERE id = %s",
                (plan.get("truck_id"),),
            )
            truck_row = cur.fetchone()
            truck_max = int(truck_row[0]) if truck_row and truck_row[0] else None
            weight_fields = aggregate_plan_weight(
                frozen,
                truck_max_weight_kg=truck_max,
                calculated_at=now,
            )
            if plan.get("weight_total_kg") is None or (
                needs_coverage_fix
                and float(plan.get("weight_cobertura_pct") or 0) <= 0
            ):
                repo.update_plan_weight_snapshot(cur, plan_id, weight_fields)
            if needs_weight:
                cur.execute(
                    "DELETE FROM distribuidora.dispatch_plan_stop_snapshots WHERE dispatch_plan_id = %s",
                    (plan_id,),
                )
                repo.insert_plan_stop_snapshots(cur, plan_id, stops)
            for o in frozen:
                new_cov = float(o.get("cobertura_logistica") or 0)
                cur.execute(
                    """
                    UPDATE distribuidora.dispatch_plan_orders
                    SET peso_total_kg = COALESCE(peso_total_kg, %s),
                        cantidad_productos = COALESCE(cantidad_productos, %s),
                        cantidad_unidades = COALESCE(cantidad_unidades, %s),
                        cantidad_cajas = COALESCE(cantidad_cajas, %s),
                        productos_sin_peso = COALESCE(productos_sin_peso, %s),
                        cobertura_logistica = CASE
                            WHEN (cobertura_logistica IS NULL OR cobertura_logistica = 0)
                                 AND %s > 0
                            THEN %s
                            ELSE COALESCE(cobertura_logistica, %s)
                        END,
                        peso_calculated_at = COALESCE(peso_calculated_at, %s)
                    WHERE dispatch_plan_id = %s AND oc_document_id = %s
                    """,
                    (
                        o.get("peso_total_kg"),
                        o.get("cantidad_productos"),
                        o.get("cantidad_unidades"),
                        o.get("cantidad_cajas"),
                        o.get("productos_sin_peso"),
                        new_cov,
                        new_cov,
                        new_cov,
                        o.get("peso_calculated_at"),
                        plan_id,
                        int(o["oc_document_id"]),
                    ),
                )
        for o in enriched:
            cur.execute(
                """
                UPDATE distribuidora.dispatch_plan_orders
                SET                     client_name = COALESCE(NULLIF(BTRIM(client_name), ''), %s),
                    fantasy_name = COALESCE(NULLIF(BTRIM(fantasy_name), ''), %s),
                    address = COALESCE(NULLIF(BTRIM(address), ''), %s),
                    city = COALESCE(NULLIF(BTRIM(city), ''), %s),
                    seller_name = COALESCE(NULLIF(BTRIM(seller_name), ''), %s),
                    payment_method = COALESCE(NULLIF(BTRIM(payment_method), ''), %s),
                    document_type_to_generate = COALESCE(
                        NULLIF(BTRIM(document_type_to_generate), ''), %s
                    )
                WHERE dispatch_plan_id = %s AND oc_document_id = %s
                """,
                (
                    o.get("client_name"),
                    o.get("fantasy_name"),
                    o.get("address"),
                    o.get("city"),
                    o.get("seller_name"),
                    o.get("payment_method"),
                    o.get("document_type_to_generate"),
                    plan_id,
                    int(o["oc_document_id"]),
                ),
            )
        conn.commit()
        cur.close()
    finally:
        conn.close()
    return get_dispatch_plan(plan_id) or {}
