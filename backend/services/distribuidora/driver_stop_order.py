"""Secuencia del chofer por cliente. Mantiene intactos el picking y la ruta de costos."""
from __future__ import annotations

from typing import Any

from fastapi import HTTPException
from psycopg2.extras import Json, RealDictCursor

from backend.auth.multiapp import get_scope, office_allowed
from backend.auth.permissions import has_management_access
from backend.db import get_connection
from backend.repositories.distribuidora.delivery_visit_repo import is_admin_voided_row
from backend.services.distribuidora.oc_source_resolver import COMPANY_ID, OFFICE_ID

ACTION = "driver_stop_order"
EDITABLE = frozenset({"planned", "invoicing", "ready_for_picking", "picking_generated"})


def _latest(cur, plan_id: int):
    cur.execute("""
        SELECT id, payload FROM distribuidora.dispatch_plan_order_events
         WHERE dispatch_plan_id=%s AND action=%s ORDER BY id DESC LIMIT 1
    """, (plan_id, ACTION))
    row = cur.fetchone()
    return (int(row["id"]), row["payload"].get("customer_keys")) if row else (0, None)


def _matches(keys, current: list[str]) -> bool:
    return (isinstance(keys, list) and len(keys) == len(current)
            and all(isinstance(key, str) for key in keys) and set(keys) == set(current))


def apply_latest(cur, plan_id: int, stops: list[dict]) -> dict:
    """Si cambió la composición, mostrar la secuencia base completa, nunca omitir paradas."""
    revision, keys = _latest(cur, plan_id)
    original = [s["customer_key"] for s in stops]
    manual = False
    stale = False
    if revision and keys is not None:
        if _matches(keys, original):
            positions = {key: i for i, key in enumerate(keys)}
            stops.sort(key=lambda s: positions[s["customer_key"]])
            manual = keys != original
        else:
            stale = True
    return {"revision": revision, "manual": manual, "stale": stale}


def save_order(plan_id: int, keys: list[str], revision: int, actor: dict[str, Any]) -> dict:
    from backend.services.distribuidora.delivery_map_service import _customer_key

    uid = int(actor.get("id") or actor.get("uid") or 0)
    if not uid or not has_management_access(actor):
        raise HTTPException(403, "Solo gerencia puede publicar el orden de reparto.")
    scope = get_scope(actor)
    if scope.load_failed or scope.companies_unverified or scope.offices_unverified or not office_allowed(
        scope, company_id=COMPANY_ID, office_id=OFFICE_ID, require_assignment=False
    ):
        raise HTTPException(403, "Sin acceso a la oficina del despacho.")
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            # Serializa publicaciones y protege la composición hasta insertar el evento.
            cur.execute("SELECT status FROM distribuidora.dispatch_plan WHERE id=%s FOR UPDATE", (plan_id,))
            plan = cur.fetchone()
            if not plan:
                raise HTTPException(404, "No se encontró la planificación.")
            if plan["status"] not in EDITABLE:
                raise HTTPException(409, "El despacho ya salió o está cerrado.")
            cur.execute("""
                SELECT o.client_id, o.client_name, o.route_order, d.company_id, d.office_id
                  FROM distribuidora.dispatch_plan_orders o
                  LEFT JOIN distribuidora.documents d ON d.document_id=o.oc_document_id
                 WHERE o.dispatch_plan_id=%s AND o.excluded_at IS NULL
                 ORDER BY o.route_order NULLS LAST, o.id FOR SHARE OF o
            """, (plan_id,))
            orders = cur.fetchall()
            if not orders or any((o["company_id"], o["office_id"]) != (COMPANY_ID, OFFICE_ID) for o in orders):
                raise HTTPException(403, "No se pudo confirmar la oficina de todos los pedidos.")
            current = list(dict.fromkeys(_customer_key(o["client_id"], o["client_name"]) for o in orders))
            if len(set(keys)) != len(keys) or not _matches(keys, current):
                raise HTTPException(409, "Cambió la lista de clientes. Recarga antes de ordenar.")
            last_id, previous = _latest(cur, plan_id)
            if last_id != revision:
                raise HTTPException(409, "Otra persona cambió el orden. Recarga para ver su versión.")
            cur.execute("""
                SELECT * FROM distribuidora.delivery_visits
                 WHERE dispatch_plan_id=%s AND status <> 'cancelled' FOR SHARE
            """, (plan_id,))
            if any(not is_admin_voided_row(row) for row in cur.fetchall()):
                raise HTTPException(409, "Hay visitas registradas. Solo puedes ordenar antes de comenzar.")
            cur.execute("""
                INSERT INTO distribuidora.dispatch_plan_order_events
                    (dispatch_plan_id, action, user_name, reason, payload)
                VALUES (%s, %s, %s, %s, %s) RETURNING id
            """, (plan_id, ACTION, actor.get("email") or str(uid), "Orden de reparto publicado",
                  Json({"customer_keys": keys, "previous": previous if _matches(previous, current) else current,
                        "actor_user_id": uid})))
            new_id = int(cur.fetchone()["id"])
        conn.commit()
        return {"revision": new_id, "customers": len(keys)}
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
