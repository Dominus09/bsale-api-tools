"""Asignación de chofer (usuario multiapp) a dispatch_plan.

La asignación inicial ORS usa la transacción del plan. Los cambios de
chofer posteriores mantienen su propia transacción y conservan el picking.
"""

from __future__ import annotations

import logging
import os
from datetime import date
from typing import Any

from backend.auth.multiapp import APP_PWA, load_multiapp_scope, office_allowed
from backend.auth.permissions import has_management_access, normalized_role
from backend.db import get_connection
from backend.repositories.distribuidora import dispatch_plan_load_batch_repo as events_repo
from backend.repositories.distribuidora import dispatch_plan_repo as plan_repo

logger = logging.getLogger(__name__)

ACTION_ASSIGN_DRIVER = "assign_driver"
ACTION_UPDATE_PEONETAS = "update_peonetas"

PEONETAS_RATE_SOURCE_SNAPSHOT = "dispatch_plan.assistant_cost_clp"
PEONETAS_RATE_SOURCE_SETTINGS = "logistics_cost_settings.assistant_cost_clp_per_trip"


def resolve_peonetas_unit_rate_clp(
    plan_assistant_cost_clp: Any,
    settings_rate: int,
) -> tuple[int, str]:
    """Tarifa unitaria (CLP/peoneta/viaje).

    ``dispatch_plan.assistant_cost_clp`` es snapshot de tarifa unitaria (no el
    gasto total de la dotación). Si está congelada (>0) prevalece sobre la
    configuración vigente.
    """
    frozen = int(plan_assistant_cost_clp or 0)
    if frozen > 0:
        return frozen, PEONETAS_RATE_SOURCE_SNAPSHOT
    return int(settings_rate), PEONETAS_RATE_SOURCE_SETTINGS


def resolve_driver_unit_rate_clp(
    plan_driver_cost_clp: Any,
    settings_rate: int,
) -> int:
    """Tarifa unitaria chofer congelada en el plan si >0; si no, settings."""
    frozen = int(plan_driver_cost_clp or 0)
    if frozen > 0:
        return frozen
    return int(settings_rate)


ASSIGNABLE_PLAN_STATUSES = frozenset(
    {
        "planned",
        "invoicing",
        "ready_for_picking",
        "picking_generated",
        "dispatched",
    }
)

# Despachos que aún cuentan como “en curso” para aviso mismo día.
SAME_DAY_ACTIVE_STATUSES = frozenset(
    {
        "planned",
        "invoicing",
        "ready_for_picking",
        "picking_generated",
        "dispatched",
    }
)

DRIVER_ASSIGN_ROLES = frozenset({"gerencia", "operativo", "adm", "admin"})


class DriverAssignError(ValueError):
    def __init__(self, message: str, *, code: str = "driver_assign_rejected", http_status: int = 400):
        super().__init__(message)
        self.code = code
        self.http_status = http_status


def can_assign_dispatch_driver(user: dict[str, Any] | None) -> bool:
    """Administrador/supervisor ERP: gerencia/adm/operativo/owner."""
    from backend.auth.hierarchy import is_owner

    if not user:
        return False
    if is_owner(user):
        return True
    if has_management_access(user):
        return True
    return normalized_role(user) in DRIVER_ASSIGN_ROLES


def _display_name(row: dict[str, Any]) -> str:
    return (
        (row.get("nombre_usuario") or "").strip()
        or (row.get("email") or "").strip()
        or f"user:{row.get('id')}"
    )


def _load_user_row(cur, user_id: int) -> dict[str, Any] | None:
    cur.execute(
        """
        SELECT id, email, role, active, nombre_usuario
        FROM bsale.users
        WHERE id = %s
        """,
        (int(user_id),),
    )
    row = cur.fetchone()
    if not row:
        return None
    cols = [d[0] for d in cur.description]
    return dict(zip(cols, row))


# IDs de bsale.users con acceso operativo para supervisar la PWA.
# Esta lista solo afecta la elección de chofer, nunca la lectura ni al asignador.
_DEFAULT_DRIVER_EXCLUSIONS = frozenset({1, 2})


def _excluded_driver_user_ids() -> frozenset[int]:
    """La variable opcional sustituye la lista local. Vacía la desactiva."""
    raw = os.getenv("DISPATCH_EXCLUDED_DRIVER_USER_IDS")
    if raw is None:
        return _DEFAULT_DRIVER_EXCLUSIONS
    if not raw.strip():
        return frozenset()
    try:
        ids = frozenset(int(token.strip()) for token in raw.split(","))
    except ValueError:
        return _DEFAULT_DRIVER_EXCLUSIONS
    return ids if all(uid > 0 for uid in ids) else _DEFAULT_DRIVER_EXCLUSIONS


DRIVER_REQUIREMENT_LABELS_ES = {
    "user_inactive": "Usuario desactivado",
    "driver_assignment_excluded": "Esta cuenta está excluida de nuevas asignaciones de chofer.",
    "pwa_required": "Falta acceso PWA explícito (app.user_apps)",
    "chofer_profile_required": "Falta perfil operacional chofer activo",
    "company_not_allowed": "Sin empresa autorizada para el despacho",
    "office_not_allowed": "Sin oficina autorizada para el despacho",
    "scope_unavailable": "No se pudo verificar alcance multiapp",
    "user_not_found": "Usuario inexistente",
}


def _eligibility_from_scope(
    row: dict[str, Any],
    scope: Any,
    *,
    company_id: int | None = None,
    office_id: int | None = None,
) -> tuple[bool, list[str]]:
    missing: list[str] = []
    if not bool(row.get("active")):
        missing.append("user_inactive")
    if row.get("id") in _excluded_driver_user_ids():
        missing.append("driver_assignment_excluded")
    if scope.load_failed:
        missing.append("scope_unavailable")
        return False, missing
    if APP_PWA not in scope.apps:
        missing.append("pwa_required")
    if "chofer" not in scope.profiles:
        missing.append("chofer_profile_required")
    # Fail-closed: sin poder verificar empresa/oficina exigidas, no autorizar.
    if company_id is not None and getattr(scope, "companies_unverified", False):
        missing.append("scope_unavailable")
        return False, missing
    if (
        company_id is not None
        and office_id is not None
        and getattr(scope, "offices_unverified", False)
    ):
        missing.append("scope_unavailable")
        return False, missing
    if company_id is not None and scope.company_ids is not None:
        if int(company_id) not in scope.company_ids:
            missing.append("company_not_allowed")
    if company_id is not None and office_id is not None and scope.offices:
        if (int(company_id), int(office_id)) not in scope.offices:
            # Evitar ruido si ya falló la empresa.
            if "company_not_allowed" not in missing:
                missing.append("office_not_allowed")
    return (len(missing) == 0), missing


def _ors_order_scope(cur, plan_id: int) -> tuple[int | None, int | None]:
    """Recupera el origen de las OC de un plan ORS, sin confiar en datos de la pantalla."""
    cur.execute(
        """
        SELECT DISTINCT d.company_id, d.office_id
        FROM distribuidora.dispatch_plan p
        JOIN distribuidora.dispatch_plan_orders o ON o.dispatch_plan_id = p.id
        JOIN distribuidora.documents d ON d.document_id = o.oc_document_id
        WHERE p.id = %s AND p.planning_origin = 'ors'
        LIMIT 2
        """,
        (int(plan_id),),
    )
    rows = cur.fetchall()
    if not rows:
        return None, None  # Plan histórico sin documentos vinculados o de otro origen.
    if len(rows) != 1 or None in rows[0]:
        raise DriverAssignError(
            "No se pudo determinar una única oficina para las OC de este plan",
            code="scope_unavailable", http_status=409,
        )
    return int(rows[0][0]), int(rows[0][1])


def resolve_plan_company_office(cur, plan_id: int) -> tuple[int | None, int | None]:
    """Usa la sesión de la lista simplificada o la oficina de las OC del mapa."""
    from backend.auth.staff_session import _table_exists

    if _table_exists(cur, "distribuidora", "simple_planning_sessions"):
        cur.execute(
            """
            SELECT company_id, office_id
            FROM distribuidora.simple_planning_sessions
            WHERE confirmed_plan_id = %s
            ORDER BY updated_at DESC NULLS LAST, created_at DESC
            LIMIT 1
            """,
            (int(plan_id),),
        )
        row = cur.fetchone()
        if row:
            return int(row[0]), int(row[1])
    return _ors_order_scope(cur, plan_id)


def _driver_scope(_cur, user_id: int):
    """Alcance multiapp para elegibilidad de chofer.

    Usa conexión propia (no el cursor del listado): un SELECT fallido sobre
    ``user_companies``/tablas multiapp no debe abortar la TX del caller ni
    convertir el listado en HTTP 503 genérico.
    """
    return load_multiapp_scope(int(user_id), always_load_companies=True)


def diagnose_driver_eligibility(
    user_id: int,
    *,
    company_id: int | None = None,
    office_id: int | None = None,
) -> dict[str, Any]:
    """Diagnóstico de elegibilidad para administración (sin ampliar permisos)."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        row = _load_user_row(cur, int(user_id))
        if not row:
            cur.close()
            return {
                "user_id": int(user_id),
                "eligible": False,
                "missing": ["user_not_found"],
                "missing_labels": [DRIVER_REQUIREMENT_LABELS_ES["user_not_found"]],
                "requirements_summary_es": "Activo + PWA explícita + perfil chofer",
            }
        scope = _driver_scope(cur, int(user_id))
        ok, missing = _eligibility_from_scope(
            row, scope, company_id=company_id, office_id=office_id
        )
        cur.close()
        return {
            "user_id": int(user_id),
            "display_name": _display_name(row),
            "active": bool(row.get("active")),
            "eligible": ok,
            "has_pwa": APP_PWA in scope.apps and not scope.load_failed,
            "has_chofer_profile": "chofer" in scope.profiles and not scope.load_failed,
            "apps": sorted(scope.apps) if not scope.load_failed else [],
            "profiles": sorted(scope.profiles) if not scope.load_failed else [],
            "company_ids": (
                list(scope.company_ids)
                if scope.company_ids is not None and not scope.load_failed
                else None
            ),
            "offices": (
                [
                    {"company_id": c, "office_id": o}
                    for c, o in sorted(scope.offices)
                ]
                if not scope.load_failed
                else []
            ),
            "filter_company_id": company_id,
            "filter_office_id": office_id,
            "missing": missing,
            "missing_labels": [DRIVER_REQUIREMENT_LABELS_ES.get(m, m) for m in missing],
            "requirements_summary_es": (
                "Activo + PWA explícita + perfil chofer"
                + (
                    " + empresa/oficina del despacho"
                    if company_id is not None or office_id is not None
                    else ""
                )
            ),
        }
    finally:
        conn.close()


def assert_user_is_eligible_driver(
    cur,
    user_id: int,
    *,
    company_id: int | None = None,
    office_id: int | None = None,
) -> dict[str, Any]:
    """Valida usuario activo + PWA + perfil chofer (+ alcance opcional)."""
    row = _load_user_row(cur, user_id)
    if not row:
        raise DriverAssignError("Usuario inexistente", code="user_not_found", http_status=404)
    scope = _driver_scope(cur, int(user_id))
    ok, missing = _eligibility_from_scope(
        row, scope, company_id=company_id, office_id=office_id
    )
    if not ok:
        code = missing[0]
        if code == "scope_unavailable":
            status = 503
        elif code in ("company_not_allowed", "office_not_allowed"):
            status = 403
        else:
            status = 409
        raise DriverAssignError(
            DRIVER_REQUIREMENT_LABELS_ES.get(code, "Chofer no elegible"),
            code=code,
            http_status=status,
        )
    return {
        **row,
        "display_name": _display_name(row),
        "apps": sorted(scope.apps),
        "profiles": sorted(scope.profiles),
    }


def assert_ors_assigner(actor: dict[str, Any] | None) -> None:
    """Comprueba al planificador antes de consultar o bloquear las OC de Pre-despacho."""
    from backend.services.distribuidora.oc_source_resolver import COMPANY_ID, OFFICE_ID

    if not actor or not can_assign_dispatch_driver(actor):
        raise DriverAssignError(
            "Sin permiso para asignar choferes", code="forbidden", http_status=403
        )
    scope = actor.get("_multiapp_scope")
    if scope is not None:
        if scope.load_failed or scope.companies_unverified or scope.offices_unverified:
            raise DriverAssignError(
                "No se pudo verificar el alcance del planificador",
                code="scope_unavailable",
                http_status=503,
            )
        if not office_allowed(
            scope, company_id=COMPANY_ID, office_id=OFFICE_ID, require_assignment=False
        ):
            raise DriverAssignError(
                "Sin permiso para planificar en esta oficina",
                code="office_not_allowed",
                http_status=403,
            )


def list_available_drivers(
    *,
    company_id: int | None = None,
    office_id: int | None = None,
    include_diagnostics: bool = False,
) -> dict[str, Any]:
    """Choferes PWA activos (user_apps + user_operational_profiles).

    Causa frecuente de lista vacía: usuario con rol ERP operativo pero sin
    fila app.user_apps(pwa) y/o sin perfil chofer. El rol ERP no basta.
    """
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT u.id, u.email, u.nombre_usuario, u.active
            FROM bsale.users u
            INNER JOIN app.user_apps ua
                ON ua.user_id = u.id AND ua.app_code = 'pwa' AND ua.active IS TRUE
            INNER JOIN app.user_operational_profiles up
                ON up.user_id = u.id AND up.profile_code = 'chofer' AND up.active IS TRUE
            WHERE u.active IS TRUE
            ORDER BY lower(COALESCE(u.nombre_usuario, u.email))
            """
        )
        cols = [d[0] for d in cur.description]
        candidates = [dict(zip(cols, r)) for r in cur.fetchall()]
        out: list[dict[str, Any]] = []
        for row in candidates:
            uid = int(row["id"])
            try:
                eligible = assert_user_is_eligible_driver(
                    cur, uid, company_id=company_id, office_id=office_id
                )
            except DriverAssignError:
                continue
            out.append(
                {
                    "user_id": uid,
                    "email": eligible.get("email"),
                    "nombre_usuario": eligible.get("nombre_usuario"),
                    "display_name": eligible.get("display_name"),
                }
            )

        diagnostics: dict[str, Any] = {
            "requirements_summary_es": (
                "Usuario activo con acceso PWA, perfil de chofer y sin exclusión de reparto. "
                "El rol ERP por sí solo no habilita el selector."
            ),
            "eligible_count": len(out),
            "filter_company_id": company_id,
            "filter_office_id": office_id,
        }
        if include_diagnostics:
            try:
                cur.execute(
                    """
                    SELECT u.id, u.email, u.nombre_usuario, u.active
                    FROM bsale.users u
                    WHERE u.active IS TRUE
                      AND (
                        EXISTS (
                          SELECT 1 FROM app.user_apps ua
                          WHERE ua.user_id = u.id AND ua.app_code = 'pwa'
                        )
                        OR EXISTS (
                          SELECT 1 FROM app.user_operational_profiles up
                          WHERE up.user_id = u.id AND up.profile_code = 'chofer'
                        )
                      )
                    ORDER BY lower(COALESCE(u.nombre_usuario, u.email))
                    LIMIT 100
                    """
                )
                dcols = [d[0] for d in cur.description]
                near: list[dict[str, Any]] = []
                eligible_ids = {int(x["user_id"]) for x in out}
                for r in cur.fetchall():
                    drow = dict(zip(dcols, r))
                    uid = int(drow["id"])
                    if uid in eligible_ids:
                        continue
                    scope = _driver_scope(cur, uid)
                    _ok, missing = _eligibility_from_scope(
                        drow, scope, company_id=company_id, office_id=office_id
                    )
                    if not missing:
                        continue
                    near.append(
                        {
                            "user_id": uid,
                            "display_name": _display_name(drow),
                            "missing": missing,
                            "missing_labels": [
                                DRIVER_REQUIREMENT_LABELS_ES.get(m, m) for m in missing
                            ],
                        }
                    )
                diagnostics["ineligible_near_misses"] = near
                diagnostics["note_es"] = (
                    "Si creó un chofer y no aparece, revise en Admin → Usuarios que tenga "
                    "PWA + perfil chofer (no solo rol operativo ERP)."
                )
            except Exception:
                logger.exception("available-drivers diagnostics failed")
                try:
                    conn.rollback()
                except Exception:
                    pass
                diagnostics["diagnostics_error"] = True
                diagnostics["note_es"] = (
                    "Listado OK; el diagnóstico auxiliar falló y se omitió."
                )
        cur.close()
        return {"items": out, "diagnostics": diagnostics}
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def find_same_day_driver_conflicts(
    cur,
    *,
    driver_user_id: int,
    planning_date: date,
    exclude_plan_id: int,
) -> list[dict[str, Any]]:
    cur.execute(
        """
        SELECT id, planning_code, status, truck_id, route_name, planning_name
        FROM distribuidora.dispatch_plan
        WHERE driver_user_id = %s
          AND planning_date = %s
          AND id <> %s
          AND status = ANY(%s)
        ORDER BY id DESC
        """,
        (
            int(driver_user_id),
            planning_date,
            int(exclude_plan_id),
            list(SAME_DAY_ACTIVE_STATUSES),
        ),
    )
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def record_ors_driver_assignment(
    cur,
    *,
    plan_id: int,
    planning_date: date,
    actor: dict[str, Any],
    driver_user_id: int,
    driver_name: str,
) -> list[dict[str, Any]]:
    """Registra la asignación inicial antes del commit. Otro viaje solo genera aviso."""
    conflicts = find_same_day_driver_conflicts(
        cur,
        driver_user_id=driver_user_id,
        planning_date=planning_date,
        exclude_plan_id=plan_id,
    )
    actor_id = actor.get("id") or actor.get("uid")
    events_repo.insert_order_event(
        cur,
        plan_id=plan_id,
        action=ACTION_ASSIGN_DRIVER,
        user_name=str(actor.get("email") or actor.get("nombre_usuario") or actor_id or "staff"),
        reason="Asignación al confirmar el camión desde Pre-despacho OC",
        payload={
            "source": "ors_confirm",
            "actor_user_id": actor_id,
            "previous_driver_user_id": None,
            "previous_driver_name": None,
            "new_driver_user_id": driver_user_id,
            "new_driver_name": driver_name,
            "same_day_conflicts": [
                {"id": c.get("id"), "status": c.get("status")} for c in conflicts
            ],
        },
    )
    return conflicts


def get_plan_driver(plan_id: int) -> dict[str, Any]:
    conn = get_connection()
    try:
        cur = conn.cursor()
        plan = plan_repo.get_plan_by_id(cur, int(plan_id))
        if not plan:
            raise DriverAssignError("Plan no encontrado", code="plan_not_found", http_status=404)
        driver_user_id = plan.get("driver_user_id")
        driver = None
        if driver_user_id is not None:
            row = _load_user_row(cur, int(driver_user_id))
            if row:
                driver = {
                    "user_id": int(row["id"]),
                    "email": row.get("email"),
                    "nombre_usuario": row.get("nombre_usuario"),
                    "display_name": _display_name(row),
                    "active": bool(row.get("active")),
                }
        history = _list_driver_events(cur, int(plan_id))
        peonetas_history = _list_peonetas_events(cur, int(plan_id))
        company_id, office_id = resolve_plan_company_office(cur, int(plan_id))
        origin = str(plan.get("planning_origin") or "").strip().lower() or None
        from backend.services.distribuidora.logistics_cost_service import (
            get_logistics_cost_settings,
        )
        from backend.services.distribuidora.peonetas import format_peonetas_display

        settings = get_logistics_cost_settings()
        settings_rate = int(round(settings.assistant_cost_clp_per_trip))
        rate, rate_source = resolve_peonetas_unit_rate_clp(
            plan.get("assistant_cost_clp"), settings_rate
        )
        recorded = (
            bool(plan.get("peonetas_recorded"))
            if "peonetas_recorded" in plan
            else None
        )
        count = int(plan.get("assistant_count") or 0)
        peonetas_cost = None
        if recorded is True or count > 0:
            peonetas_cost = count * rate
        cur.close()
        return {
            "plan_id": int(plan_id),
            "planning_date": plan.get("planning_date"),
            "status": plan.get("status"),
            "planning_origin": origin,
            "company_id": company_id,
            "office_id": office_id,
            "driver_user_id": int(driver_user_id) if driver_user_id is not None else None,
            "driver_name": plan.get("driver_name"),
            "assistant_count": plan.get("assistant_count"),
            "peonetas_recorded": recorded,
            "peonetas_label": format_peonetas_display(
                assistant_count=count, peonetas_recorded=recorded
            ),
            "peonetas_unit_cost_clp": rate,
            "peonetas_cost_clp": peonetas_cost,
            "peonetas_cost_source": rate_source,
            "driver_pending": driver_user_id is None,
            "driver": driver,
            "history": history,
            "peonetas_history": peonetas_history,
            "peonetas_editable": str(plan.get("status") or "") in ASSIGNABLE_PLAN_STATUSES,
        }
    finally:
        conn.close()


def _list_driver_events(cur, plan_id: int) -> list[dict[str, Any]]:
    rows = events_repo.list_order_events(cur, int(plan_id), limit=100)
    out = []
    for row in rows:
        if str(row.get("action") or "") != ACTION_ASSIGN_DRIVER:
            continue
        payload = row.get("payload") or {}
        if isinstance(payload, str):
            import json

            try:
                payload = json.loads(payload)
            except Exception:
                payload = {}
        out.append(
            {
                "id": row.get("id"),
                "created_at": row.get("created_at"),
                "actor_name": row.get("user_name"),
                "reason": row.get("reason"),
                "previous_driver_user_id": payload.get("previous_driver_user_id"),
                "previous_driver_name": payload.get("previous_driver_name"),
                "new_driver_user_id": payload.get("new_driver_user_id"),
                "new_driver_name": payload.get("new_driver_name"),
            }
        )
    return out


def _list_peonetas_events(cur, plan_id: int) -> list[dict[str, Any]]:
    rows = events_repo.list_order_events(cur, int(plan_id), limit=100)
    out = []
    for row in rows:
        if str(row.get("action") or "") != ACTION_UPDATE_PEONETAS:
            continue
        payload = row.get("payload") or {}
        if isinstance(payload, str):
            import json

            try:
                payload = json.loads(payload)
            except Exception:
                payload = {}
        out.append(
            {
                "id": row.get("id"),
                "created_at": row.get("created_at"),
                "actor_name": row.get("user_name"),
                "reason": row.get("reason"),
                "previous_assistant_count": payload.get("previous_assistant_count"),
                "new_assistant_count": payload.get("new_assistant_count"),
                "peonetas_unit_cost_clp": payload.get("peonetas_unit_cost_clp"),
                "peonetas_unit_cost_source": payload.get("peonetas_unit_cost_source"),
                "peonetas_cost_clp": payload.get("peonetas_cost_clp"),
                "cost_delta_clp": payload.get("cost_delta_clp"),
                "margin_updated": payload.get("margin_updated"),
            }
        )
    return out


def update_peonetas_on_plan(
    *,
    plan_id: int,
    assistant_count: Any,
    reason: str,
    actor: dict[str, Any],
) -> dict[str, Any]:
    """Actualiza cantidad de peonetas (assistant_count) con auditoría y costo.

    ``assistant_cost_clp`` del plan = tarifa unitaria congelada (CLP/peoneta/viaje).
    Precedencia: snapshot del plan si >0; si no, ``assistant_cost_clp_per_trip``.
    Al cambiar solo la cantidad se conserva la tarifa histórica (incl. count=0).

    Con ORS completo: recalcula crew/total vía ``compute_route_costs`` (sin sumar
    deltas) y margen con ``compute_plan_margin``. Sin ORS: persiste cantidad y
    tarifa aplicable sin inventar margen post-transporte.
    """
    from backend.services.distribuidora.dispatch_plan_access import (
        user_can_assign_driver_on_plan,
    )
    from backend.services.distribuidora.logistics_cost_service import (
        compute_route_costs,
        get_logistics_cost_settings,
    )
    from backend.services.distribuidora.peonetas import (
        PeonetasValidationError,
        mark_peonetas_recorded,
        parse_peonetas_count,
    )

    reason_n = (reason or "").strip()
    if len(reason_n) < 3:
        raise DriverAssignError(
            "Motivo obligatorio (mínimo 3 caracteres)",
            code="reason_required",
        )
    try:
        new_count = parse_peonetas_count(assistant_count)
    except PeonetasValidationError as exc:
        raise DriverAssignError(str(exc), code=exc.code) from exc

    if not user_can_assign_driver_on_plan(actor, int(plan_id)):
        raise DriverAssignError(
            "Sin permiso para modificar peonetas",
            code="forbidden",
            http_status=403,
        )

    actor_name = str(
        actor.get("email") or actor.get("nombre_usuario") or actor.get("id") or "staff"
    )
    settings = get_logistics_cost_settings()
    settings_assistant_rate = int(round(settings.assistant_cost_clp_per_trip))
    settings_driver_rate = int(round(settings.driver_cost_clp_per_trip))

    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT id, status, assistant_count, driver_count, peonetas_recorded,
                   crew_cost_clp, assistant_cost_clp, driver_cost_clp,
                   total_route_cost_clp, fuel_cost_clp, ferry_cost_clp, toll_cost_clp,
                   extras_cost_clp, km_total, duration_min, truck_id,
                   ors_metrics_calculated, planning_origin
            FROM distribuidora.dispatch_plan
            WHERE id = %s
            FOR UPDATE
            """,
            (int(plan_id),),
        )
        row = cur.fetchone()
        if not row:
            raise DriverAssignError("Plan no encontrado", code="plan_not_found", http_status=404)
        cols = [d[0] for d in cur.description]
        plan = dict(zip(cols, row))
        status = str(plan.get("status") or "")
        if status not in ASSIGNABLE_PLAN_STATUSES:
            raise DriverAssignError(
                f"Plan en estado '{status}' no admite cambio de peonetas",
                code="plan_not_assignable",
                http_status=409,
            )

        rate, rate_source = resolve_peonetas_unit_rate_clp(
            plan.get("assistant_cost_clp"), settings_assistant_rate
        )
        driver_rate = resolve_driver_unit_rate_clp(
            plan.get("driver_cost_clp"), settings_driver_rate
        )

        prev_count = int(plan.get("assistant_count") or 0)
        prev_recorded = bool(plan.get("peonetas_recorded")) if "peonetas_recorded" in plan else False
        if prev_recorded and prev_count == new_count:
            conn.commit()
            return {
                "status": "unchanged",
                "plan_id": int(plan_id),
                "assistant_count": new_count,
                "peonetas_recorded": True,
                "peonetas_cost_clp": new_count * rate,
                "peonetas_unit_cost_clp": rate,
                "peonetas_unit_cost_source": rate_source,
            }

        prev_peonetas_cost = prev_count * rate if prev_recorded or prev_count > 0 else 0
        new_peonetas_cost = new_count * rate
        cost_delta = new_peonetas_cost - prev_peonetas_cost

        ors_ok = plan.get("ors_metrics_calculated") is True
        margin_updated = False
        new_crew = None
        new_total = None

        if ors_ok and plan.get("km_total") is not None and plan.get("duration_min") is not None:
            truck = None
            if plan.get("truck_id") is not None:
                cur.execute(
                    "SELECT id, name, km_per_liter, fuel_type FROM distribuidora.trucks WHERE id = %s",
                    (int(plan["truck_id"]),),
                )
                trow = cur.fetchone()
                if trow:
                    truck = {
                        "id": trow[0],
                        "name": trow[1],
                        "km_per_liter": trow[2],
                        "fuel_type": trow[3],
                    }
            breakdown = compute_route_costs(
                distance_km=float(plan["km_total"]),
                duration_min=float(plan["duration_min"]),
                truck=truck,
                truck_id=int(plan["truck_id"]) if plan.get("truck_id") else None,
                driver_count=int(plan.get("driver_count") or 1),
                assistant_count=new_count,
                driver_cost_clp_per_trip=driver_rate,
                assistant_cost_clp_per_trip=rate,
                settings=settings,
            )
            new_crew = int(breakdown.crew_cost_clp)
            # Preservar ferry/toll/extras del plan; reemplazar crew en total (no delta).
            fuel = int(plan.get("fuel_cost_clp") or breakdown.fuel_cost_clp or 0)
            ferry = int(plan.get("ferry_cost_clp") or 0)
            toll = int(plan.get("toll_cost_clp") or 0)
            extras = int(plan.get("extras_cost_clp") or 0)
            new_total = fuel + ferry + toll + extras + new_crew
            cur.execute(
                """
                UPDATE distribuidora.dispatch_plan
                SET assistant_count = %s,
                    assistant_cost_clp = %s,
                    driver_cost_clp = %s,
                    crew_cost_clp = %s,
                    total_route_cost_clp = %s,
                    updated_at = NOW()
                WHERE id = %s
                """,
                (
                    new_count,
                    rate,
                    driver_rate,
                    new_crew,
                    new_total,
                    int(plan_id),
                ),
            )
        else:
            # Congela tarifa unitaria aplicable; no inventa km/combustible/margen.
            cur.execute(
                """
                UPDATE distribuidora.dispatch_plan
                SET assistant_count = %s,
                    assistant_cost_clp = %s,
                    updated_at = NOW()
                WHERE id = %s
                """,
                (new_count, rate, int(plan_id)),
            )

        mark_peonetas_recorded(cur, plan_id=int(plan_id), assistant_count=new_count)

        events_repo.insert_order_event(
            cur,
            plan_id=int(plan_id),
            action=ACTION_UPDATE_PEONETAS,
            user_name=actor_name,
            reason=reason_n,
            payload={
                "previous_assistant_count": prev_count,
                "previous_peonetas_recorded": prev_recorded,
                "new_assistant_count": new_count,
                "peonetas_unit_cost_clp": rate,
                "peonetas_unit_cost_source": rate_source,
                "peonetas_cost_clp": new_peonetas_cost,
                "previous_peonetas_cost_clp": prev_peonetas_cost,
                "cost_delta_clp": cost_delta,
                "ors_metrics_calculated": ors_ok,
                "margin_updated": False,  # se actualiza tras commit si ORS ok
                "crew_cost_clp": new_crew,
                "total_route_cost_clp": new_total,
                "actor_user_id": actor.get("id") or actor.get("uid"),
                "source": "chofer_auditoria",
            },
        )
        conn.commit()
        cur.close()
    except DriverAssignError:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    if ors_ok:
        try:
            from backend.services.distribuidora.dispatch_plan_service import (
                compute_plan_margin,
            )

            compute_plan_margin(int(plan_id), persist=True)
            margin_updated = True
        except Exception:
            logger.exception("margin_recompute_after_peonetas plan_id=%s", plan_id)

    rate_note = (
        "tarifa histórica del despacho"
        if rate_source == PEONETAS_RATE_SOURCE_SNAPSHOT
        else "tarifa configurada vigente"
    )
    return {
        "status": "updated",
        "plan_id": int(plan_id),
        "assistant_count": new_count,
        "peonetas_recorded": True,
        "previous_assistant_count": prev_count,
        "peonetas_unit_cost_clp": rate,
        "peonetas_unit_cost_source": rate_source,
        "peonetas_cost_clp": new_peonetas_cost,
        "previous_peonetas_cost_clp": prev_peonetas_cost,
        "cost_delta_clp": cost_delta,
        "crew_cost_clp": new_crew,
        "total_route_cost_clp": new_total,
        "margin_updated": margin_updated,
        "ors_metrics_calculated": ors_ok,
        "cost_note_es": (
            None
            if ors_ok
            else (
                f"Costo de peonetas con {rate_note}; "
                "el margen post-transporte no se actualiza porque este plan "
                "no tiene métricas ORS completas."
            )
        ),
    }


def assign_driver_to_plan(
    *,
    plan_id: int,
    driver_user_id: int,
    reason: str,
    actor: dict[str, Any],
    company_id: int | None = None,
    office_id: int | None = None,
) -> dict[str, Any]:
    reason_n = (reason or "").strip()
    if len(reason_n) < 3:
        raise DriverAssignError(
            "Motivo obligatorio (mínimo 3 caracteres)",
            code="reason_required",
        )
    from backend.services.distribuidora.dispatch_plan_access import (
        user_can_assign_driver_on_plan,
    )

    if not user_can_assign_driver_on_plan(actor, int(plan_id)):
        raise DriverAssignError(
            "Sin permiso para asignar choferes",
            code="forbidden",
            http_status=403,
        )

    actor_name = (
        str(actor.get("email") or actor.get("nombre_usuario") or actor.get("id") or "staff")
    )
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT id, status, planning_date, driver_user_id, driver_name, truck_id, planning_origin
            FROM distribuidora.dispatch_plan
            WHERE id = %s
            FOR UPDATE
            """,
            (int(plan_id),),
        )
        row = cur.fetchone()
        if not row:
            raise DriverAssignError("Plan no encontrado", code="plan_not_found", http_status=404)
        cols = [d[0] for d in cur.description]
        plan = dict(zip(cols, row))
        status = str(plan.get("status") or "")
        if status not in ASSIGNABLE_PLAN_STATUSES:
            raise DriverAssignError(
                f"Plan en estado '{status}' no admite asignación de chofer",
                code="plan_not_assignable",
                http_status=409,
            )

        if plan.get("planning_origin") == "ors":
            company, office = _ors_order_scope(cur, plan_id)
            if company is not None and office is not None:
                company_id, office_id = company, office

        eligible = assert_user_is_eligible_driver(
            cur,
            int(driver_user_id),
            company_id=company_id,
            office_id=office_id,
        )
        prev_id = plan.get("driver_user_id")
        prev_name = plan.get("driver_name")
        if prev_id is not None and int(prev_id) == int(driver_user_id):
            conn.commit()
            return {
                "status": "unchanged",
                "plan_id": int(plan_id),
                "driver_user_id": int(driver_user_id),
                "driver_name": prev_name,
                "same_day_conflicts": [],
            }

        pdate = plan.get("planning_date")
        conflicts = []
        if isinstance(pdate, date):
            conflicts = find_same_day_driver_conflicts(
                cur,
                driver_user_id=int(driver_user_id),
                planning_date=pdate,
                exclude_plan_id=int(plan_id),
            )

        new_name = eligible["display_name"]
        cur.execute(
            """
            UPDATE distribuidora.dispatch_plan
            SET driver_user_id = %s,
                driver_name = %s,
                updated_at = NOW()
            WHERE id = %s
            """,
            (int(driver_user_id), new_name, int(plan_id)),
        )
        events_repo.insert_order_event(
            cur,
            plan_id=int(plan_id),
            action=ACTION_ASSIGN_DRIVER,
            user_name=actor_name,
            reason=reason_n,
            payload={
                "previous_driver_user_id": int(prev_id) if prev_id is not None else None,
                "previous_driver_name": prev_name,
                "new_driver_user_id": int(driver_user_id),
                "new_driver_name": new_name,
                "actor_user_id": actor.get("id") or actor.get("uid"),
            },
        )
        conn.commit()
        cur.close()
        return {
            "status": "assigned" if prev_id is None else "reassigned",
            "plan_id": int(plan_id),
            "driver_user_id": int(driver_user_id),
            "driver_name": new_name,
            "previous_driver_user_id": int(prev_id) if prev_id is not None else None,
            "previous_driver_name": prev_name,
            "same_day_conflicts": conflicts,
            "same_day_conflict_policy": "warning_only_no_schedules",
            "notes": {
                "picking_unchanged": True,
                "orders_unchanged": True,
                "legacy_without_driver_allowed": True,
            },
        }
    except DriverAssignError:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _picking_totals_from_current_snapshot(
    cur, plan_ids: list[int]
) -> dict[int, dict[str, Any]]:
    """Totales del picking vigente: Σ document_total 1 vez por related_document_id.

    Fuente operativa PWA: ``dispatch_plan_picking_clients`` del picking ``is_current``.
    Evita depender de vistas de facturación (permisos/joins) para el monto del día.
    """
    ids = sorted({int(x) for x in plan_ids if x is not None})
    if not ids:
        return {}
    cur.execute(
        """
        SELECT
            x.dispatch_plan_id,
            COUNT(*)::int AS document_count,
            COALESCE(SUM(x.document_total), 0)::float AS amount_total
        FROM (
            SELECT DISTINCT ON (pk.dispatch_plan_id, pc.related_document_id)
                pk.dispatch_plan_id,
                pc.related_document_id,
                pc.document_total
            FROM distribuidora.dispatch_plan_pickings pk
            INNER JOIN distribuidora.dispatch_plan_picking_clients pc
                ON pc.picking_id = pk.id
            WHERE pk.dispatch_plan_id = ANY(%s)
              AND pk.is_current = TRUE
              AND pc.related_document_id IS NOT NULL
              AND EXISTS (SELECT 1 FROM distribuidora.dispatch_plan_orders o
                          WHERE o.dispatch_plan_id=pk.dispatch_plan_id
                            AND o.oc_document_id=pc.oc_document_id
                            AND to_jsonb(o)->>'excluded_at' IS NULL)
            ORDER BY pk.dispatch_plan_id, pc.related_document_id, pc.id
        ) x
        GROUP BY x.dispatch_plan_id
        """,
        (ids,),
    )
    out: dict[int, dict[str, Any]] = {}
    for plan_id, document_count, amount_total in cur.fetchall():
        docs = int(document_count or 0)
        out[int(plan_id)] = {
            "document_count": docs,
            "amount_total": float(amount_total or 0) if docs > 0 else None,
            "amounts_basis": "picking_document_total_with_tax",
        }
    return out


def _picking_totals_from_invoicing_views(
    cur, plan_ids: list[int]
) -> dict[int, dict[str, Any]]:
    """Fallback: Σ documents.total_amount (c/IVA) por factura confirmada de OC del plan."""
    ids = sorted({int(x) for x in plan_ids if x is not None})
    if not ids:
        return {}
    cur.execute(
        """
        SELECT
            x.dispatch_plan_id,
            COUNT(*)::int AS document_count,
            COALESCE(SUM(x.total_amount), 0)::float AS amount_total
        FROM (
            SELECT DISTINCT
                dpo.dispatch_plan_id,
                st.invoicing_document_id AS related_document_id,
                d.total_amount
            FROM distribuidora.dispatch_plan_orders dpo
            INNER JOIN distribuidora.v_orders_purchase_status st
                ON st.document_id = dpo.oc_document_id
               AND COALESCE(st.is_invoiced, FALSE) = TRUE
               AND st.invoicing_document_id IS NOT NULL
            INNER JOIN distribuidora.v_documents_latest d
                ON d.document_id = st.invoicing_document_id
            WHERE dpo.dispatch_plan_id = ANY(%s) AND to_jsonb(dpo)->>'excluded_at' IS NULL
        ) x
        GROUP BY x.dispatch_plan_id
        """,
        (ids,),
    )
    out: dict[int, dict[str, Any]] = {}
    for plan_id, document_count, amount_total in cur.fetchall():
        docs = int(document_count or 0)
        out[int(plan_id)] = {
            "document_count": docs,
            "amount_total": float(amount_total or 0) if docs > 0 else None,
            "amounts_basis": "document_total_with_tax",
        }
    return out


def _picking_totals_by_plan_ids(cur, plan_ids: list[int]) -> dict[int, dict[str, Any]]:
    """Totales de picking por plan para la PWA del chofer.

    Prioridad: snapshot de picking actual (monto operativo). Fallback: vistas de
    facturación. Dedup por identificador único de factura.
    """
    if not plan_ids:
        return {}
    # Instalaciones previas a picking/vistas: omitir la fuente ausente sin abortar la transacción.
    cur.execute("""SELECT to_regclass('distribuidora.dispatch_plan_pickings') IS NOT NULL
                      AND to_regclass('distribuidora.dispatch_plan_picking_clients') IS NOT NULL,
                          to_regclass('distribuidora.v_orders_purchase_status') IS NOT NULL
                      AND to_regclass('distribuidora.v_documents_latest') IS NOT NULL""")
    has_picking, has_views = cur.fetchone()
    snap = _picking_totals_from_current_snapshot(cur, plan_ids) if has_picking else {}
    missing = [int(x) for x in plan_ids if x is not None and int(x) not in snap]
    if missing and has_views:
        snap.update(_picking_totals_from_invoicing_views(cur, missing))
    return snap


def _attach_picking_totals(cur, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    totals = _picking_totals_by_plan_ids(cur, [int(r["id"]) for r in rows if r.get("id")])
    for r in rows:
        t = totals.get(int(r["id"]))
        if t:
            r["document_count"] = t["document_count"]
            r["amount_total"] = t["amount_total"]
            r["amounts_basis"] = t["amounts_basis"]
        else:
            r["document_count"] = 0
            r["amount_total"] = None
            r["amounts_basis"] = "picking_document_total_with_tax"
    return rows


def list_plans_for_driver_user(driver_user_id: int, *, limit: int = 50) -> list[dict[str, Any]]:
    """Despachos operativos del chofer (solo ``driver_user_id``; nunca por nombre)."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT
                dp.id,
                dp.planning_code,
                dp.planning_name,
                dp.planning_date,
                dp.truck_id,
                dp.truck_name,
                t.plate AS truck_plate,
                dp.route_name,
                dp.status,
                dp.driver_user_id,
                dp.driver_name,
                dp.confirmed_at,
                (
                    SELECT COUNT(*)::int
                    FROM distribuidora.dispatch_plan_orders o
                    WHERE o.dispatch_plan_id = dp.id AND to_jsonb(o)->>'excluded_at' IS NULL
                ) AS order_count,
                (
                    SELECT COUNT(DISTINCT o.client_id)::int
                    FROM distribuidora.dispatch_plan_orders o
                    WHERE o.dispatch_plan_id = dp.id AND to_jsonb(o)->>'excluded_at' IS NULL
                      AND o.client_id IS NOT NULL
                ) AS client_count
            FROM distribuidora.dispatch_plan dp
            LEFT JOIN distribuidora.trucks t ON t.id = dp.truck_id
            WHERE dp.driver_user_id = %s
              AND dp.status = ANY(%s)
            ORDER BY dp.planning_date DESC, dp.id DESC
            LIMIT %s
            """,
            (
                int(driver_user_id),
                list(SAME_DAY_ACTIVE_STATUSES),
                max(1, min(int(limit), 200)),
            ),
        )
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        _attach_picking_totals(cur, rows)
        cur.close()
        return rows
    finally:
        conn.close()


def current_helper_names(cur, plan_id: int) -> list[str]:
    """Nombres vigentes solo si la dotación y el chofer siguen siendo los confirmados."""
    cur.execute("SELECT to_regclass('distribuidora.transport_event')")
    if not cur.fetchone()[0]:
        return []
    cur.execute("""
        SELECT e.payload->'helpers', p.assistant_count, p.driver_user_id
          FROM distribuidora.dispatch_plan p
          JOIN distribuidora.transport_event e ON e.plan_id=p.id
           AND e.period=date_trunc('month',p.planning_date)::date AND e.kind='crew'
         WHERE p.id=%s AND p.assistant_count>0
           AND NOT EXISTS (SELECT 1 FROM distribuidora.dispatch_plan_order_events a
               WHERE a.dispatch_plan_id=p.id AND a.action IN ('assign_driver','update_peonetas')
                 AND a.created_at>=e.happened_at)
         ORDER BY e.id DESC LIMIT 1""", (plan_id,))
    row = cur.fetchone()
    if not row:
        return []
    helpers, count, driver = row
    keys = {h["key"] for h in helpers}
    if len(helpers) != count or len(keys) != count or f"u:{driver}" in keys:
        return []
    return [h["name"] for h in helpers]


def _departure_check(cur, plan: dict[str, Any]) -> dict[str, Any] | None:
    """Control informativo sobre el picking vigente, sin modificar el despacho o las visitas."""
    cur.execute("SELECT to_regclass('distribuidora.dispatch_plan_pickings')")
    if not cur.fetchone()[0]:
        return None
    cur.execute("""
        SELECT k.version, p.needs_recalculation OR p.invalidated_at IS NOT NULL,
               CASE WHEN p.peonetas_recorded OR p.assistant_count>0 THEN p.assistant_count END,
               (SELECT count(*) FROM distribuidora.dispatch_plan_orders o
                  WHERE o.dispatch_plan_id=p.id AND o.excluded_at IS NULL AND NOT EXISTS (
                    SELECT 1 FROM distribuidora.dispatch_plan_picking_clients pc
                     WHERE pc.picking_id=k.id AND pc.oc_document_id=o.oc_document_id
                       AND pc.related_document_id IS NOT NULL)),
               (SELECT count(*) FROM distribuidora.dispatch_plan_picking_clients pc
                  WHERE pc.picking_id=k.id AND pc.is_probable_included),
               (SELECT count(*) FROM distribuidora.dispatch_plan_picking_products pr
                  WHERE pr.picking_id=k.id AND (pr.sin_unidad_caja OR COALESCE(pr.units_per_box,0)<=0)),
               (SELECT count(*) FROM distribuidora.dispatch_plan_picking_products pr WHERE pr.picking_id=k.id),
               (SELECT count(*) FROM distribuidora.dispatch_plan_picking_clients pc
                    WHERE pc.picking_id=k.id AND pc.related_document_id IS NOT NULL),
               (SELECT count(*) FROM distribuidora.dispatch_plan_picking_clients pc
                    WHERE pc.picking_id=k.id AND NOT EXISTS (
                       SELECT 1 FROM distribuidora.dispatch_plan_orders o
                        WHERE o.dispatch_plan_id=p.id AND o.oc_document_id=pc.oc_document_id
                          AND o.excluded_at IS NULL))
          FROM distribuidora.dispatch_plan p
          LEFT JOIN distribuidora.dispatch_plan_pickings k ON k.dispatch_plan_id=p.id AND k.is_current
         WHERE p.id=%s AND p.driver_user_id=%s""", (plan["id"], plan["driver_user_id"]))
    result = cur.fetchone()
    if not result:
        return None
    version, stale, count, missing, probable, no_factor, lines, documents, extra = result
    alerts = []
    if not version:
        alerts.append("Falta el picking vigente. Confirma la carga con bodega.")
    elif not lines or not documents:
        alerts.append("Picking sin productos o documentos. Revisa la carga con bodega.")
    if extra:
        alerts.append(f"Documentos fuera del plan activo: {extra}. Revisa la carga con bodega.")
    if stale:
        alerts.append("La planificación cambió. Confirma la versión con bodega.")
    if missing and version:
        alerts.append(f"Órdenes sin documento en el picking: {missing}.")
    if probable:
        alerts.append(f"Documentos por confirmar: {probable}.")
    if no_factor:
        alerts.append(f"Productos sin conversión a cajas: {no_factor}. Revisa las unidades.")
    helpers = current_helper_names(cur, plan["id"]) if count else []
    if count is None or len(helpers) != count:
        alerts.append("Falta confirmar la tripulación con bodega.")
        helpers = []
    return dict(version=version, assistant_count=count, helpers=helpers, alerts=alerts)


def get_plan_summary_for_driver(
    driver_user_id: int, plan_id: int
) -> dict[str, Any] | None:
    """Ficha read-only si y solo si el plan está asignado al chofer."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT
                dp.id,
                dp.planning_code,
                dp.planning_name,
                dp.planning_date,
                dp.truck_id,
                dp.truck_name,
                t.plate AS truck_plate,
                dp.route_name,
                dp.status,
                dp.driver_user_id,
                dp.driver_name,
                dp.confirmed_at,
                (
                    SELECT COUNT(*)::int
                    FROM distribuidora.dispatch_plan_orders o
                    WHERE o.dispatch_plan_id = dp.id AND to_jsonb(o)->>'excluded_at' IS NULL
                ) AS order_count,
                (
                    SELECT COUNT(DISTINCT o.client_id)::int
                    FROM distribuidora.dispatch_plan_orders o
                    WHERE o.dispatch_plan_id = dp.id AND to_jsonb(o)->>'excluded_at' IS NULL
                      AND o.client_id IS NOT NULL
                ) AS client_count
            FROM distribuidora.dispatch_plan dp
            LEFT JOIN distribuidora.trucks t ON t.id = dp.truck_id
            WHERE dp.id = %s
              AND dp.driver_user_id = %s
              AND dp.status = ANY(%s)
            LIMIT 1
            """,
            (int(plan_id), int(driver_user_id), list(SAME_DAY_ACTIVE_STATUSES)),
        )
        row = cur.fetchone()
        if not row:
            cur.close()
            return None
        cols = [d[0] for d in cur.description]
        plan = dict(zip(cols, row))
        _attach_picking_totals(cur, [plan])
        plan["departure"] = _departure_check(cur, plan)
        cur.close()
        return plan
    finally:
        conn.close()


def driver_has_access_to_plan(driver_user_id: int, plan_id: int) -> bool:
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT 1
            FROM distribuidora.dispatch_plan
            WHERE id = %s
              AND driver_user_id = %s
              AND status = ANY(%s)
            LIMIT 1
            """,
            (int(plan_id), int(driver_user_id), list(SAME_DAY_ACTIVE_STATUSES)),
        )
        ok = cur.fetchone() is not None
        cur.close()
        return ok
    finally:
        conn.close()
