"""Protección transaccional de OC en confirmación de dispatch_plan (ORS y simple).

No introduce UNIQUE global: el historial permanece. Sin evidencia de cantidad
reprogramable, se bloquea cualquier plan no-draft y cualquier señal de entrega.
"""

from __future__ import annotations

from typing import Any

# Namespace int4 para pg_advisory_xact_lock(key1, key2).
ADVISORY_LOCK_NS_DISPATCH_OC = 192_718_050
# Segundo namespace para source_document_id Bsale (reemisiones).
ADVISORY_LOCK_NS_DISPATCH_OC_SOURCE = 192_718_051
ADVISORY_LOCK_NS_ORS_TRUCK_SESSION = 192_718_052

# Cualquier plan confirmado/cerrado bloquea hasta existir saldo de reprogramación.
# Solo ``draft`` no bloquea (borrador no operativo).
CONFIRM_BLOCKING_PLAN_STATUSES = frozenset(
    {
        "planned",
        "invoicing",
        "ready_for_picking",
        "picking_generated",
        "dispatched",
        "delivered",
        "closed",
        "squared",
    }
)

# Unicamente borradores; closed/squared NO son reprogramables sin modelo de saldos.
REPROGRAMMABLE_PLAN_STATUSES = frozenset({"draft"})

DELIVERY_EVENT_ACTION = "delivery_stop_status"


class OcConfirmConflictError(ValueError):
    """OC no disponible para confirmar en otro plan."""

    def __init__(
        self,
        message: str,
        *,
        conflicts: list[dict[str, Any]] | None = None,
        code: str = "oc_plan_conflict",
    ):
        super().__init__(message)
        self.conflicts = conflicts or []
        self.code = code


class OcDocumentStateError(ValueError):
    """OC cancelada/reemplazada o inexistente."""

    def __init__(self, message: str, *, code: str = "oc_document_invalid"):
        super().__init__(message)
        self.code = code


def _unique_ids(document_ids: list[int]) -> list[int]:
    return sorted({int(d) for d in document_ids if d is not None})


def _documents_and_sources(cur, document_ids: list[int]) -> tuple[list[int], list[int]]:
    """Busca la identidad Bsale en las OC solicitadas, si el esquema la registra."""
    ids = _unique_ids(document_ids)
    if not ids:
        return [], []
    # No convertir documents a JSON para detectar una columna opcional: incluye
    # raw_data de Bsale. Consultar el esquema sin abortar la transacción.
    cur.execute(
        """
        SELECT EXISTS (
            SELECT 1 FROM pg_catalog.pg_attribute
            WHERE attrelid = 'distribuidora.documents'::regclass
              AND attname = 'source_document_id' AND NOT attisdropped
        )
        """
    )
    if not cur.fetchone()[0]:
        return ids, []
    cur.execute(
        """
        SELECT DISTINCT d2.document_id, d2.source_document_id
        FROM distribuidora.documents d
        JOIN distribuidora.documents d2 ON d2.source_document_id = d.source_document_id
        WHERE d.document_id = ANY(%s)
        """,
        (ids,),
    )
    links = cur.fetchall()
    return _unique_ids(ids + [doc for doc, _ in links]), _unique_ids([src for _, src in links])


def expand_document_ids_for_reissue(cur, document_ids: list[int]) -> list[int]:
    """Incluye hermanos por source_document_id sin requerirlo en esquemas antiguos."""
    ids, _ = _documents_and_sources(cur, document_ids)
    return ids


def acquire_oc_confirm_locks(cur, document_ids: list[int]) -> list[int]:
    """Advisory xact locks (document_id + source) + FOR UPDATE de filas origen.

    Usado por ORS y simple_list. Retorna el set expandido de document_ids.
    """
    ids, sources = _documents_and_sources(cur, document_ids)
    for doc_id in ids:
        key2 = int(doc_id) & 0x7FFFFFFF
        cur.execute(
            "SELECT pg_advisory_xact_lock(%s, %s)",
            (ADVISORY_LOCK_NS_DISPATCH_OC, key2),
        )
    for source_id in sources:
        cur.execute(
            "SELECT pg_advisory_xact_lock(%s, %s)",
            (ADVISORY_LOCK_NS_DISPATCH_OC_SOURCE, source_id & 0x7FFFFFFF),
        )

    if ids:
        cur.execute(
            """
            SELECT document_id
            FROM distribuidora.documents
            WHERE document_id = ANY(%s)
            ORDER BY document_id
            FOR UPDATE
            """,
            (ids,),
        )
    return ids


def acquire_ors_truck_session_lock(cur, *, plan_session_id: str, truck_id: int) -> None:
    """Serializa un único cierre ORS aunque dos pestañas envíen OC distintas.

    Se toma después de los locks ordenados de OC, antes de consultar el plan.
    El bloqueo termina con la transacción y no bloquea la fila de la flota.
    """
    cur.execute(
        "SELECT pg_advisory_xact_lock(%s, hashtext(%s))",
        (ADVISORY_LOCK_NS_ORS_TRUCK_SESSION, f"{plan_session_id.strip()}:{truck_id}"),
    )


def find_blocking_oc_assignments(
    cur,
    document_ids: list[int],
    *,
    exclude_plan_id: int | None = None,
) -> list[dict[str, Any]]:
    """OC con plan en estado que impide otra confirmación."""
    ids = _unique_ids(document_ids)
    if not ids:
        return []
    params = (
        ids,
        list(CONFIRM_BLOCKING_PLAN_STATUSES),
        exclude_plan_id,
        exclude_plan_id,
    )
    # Una columna ausente equivale a una OC activa. Nunca hacer rollback de la
    # transacción del llamador: se perderían los locks de OC y la escritura previa.
    cur.execute(
        """
        SELECT
            dpo.oc_document_id,
            p.id AS dispatch_plan_id,
            p.planning_code,
            p.status,
            p.planning_date,
            p.truck_id,
            p.plan_session_id,
            'plan_status'::text AS block_reason
        FROM distribuidora.dispatch_plan_orders dpo
        INNER JOIN distribuidora.dispatch_plan p ON p.id = dpo.dispatch_plan_id
        WHERE dpo.oc_document_id = ANY(%s)
          AND p.status = ANY(%s)
          AND (%s::bigint IS NULL OR p.id <> %s::bigint)
          AND (to_jsonb(dpo)->>'excluded_at') IS NULL
        ORDER BY dpo.oc_document_id, p.id DESC
        """,
        params,
    )
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def find_delivery_evidence(
    cur,
    document_ids: list[int],
    *,
    exclude_plan_id: int | None = None,
) -> list[dict[str, Any]]:
    """Evidencia de entrega (evento delivery_stop_status=delivered).

    No calcula saldos: cualquier entrega registrada bloquea reprogramación.
    """
    ids = _unique_ids(document_ids)
    if not ids:
        return []
    # Compatibilidad anterior a la migración 037. Si la consulta falla por
    # otro motivo, propagar el error en vez de asumir que no hubo entregas.
    cur.execute("SELECT to_regclass('distribuidora.dispatch_plan_order_events') IS NOT NULL")
    if not cur.fetchone()[0]:
        return []
    cur.execute(
        """
        SELECT
            e.oc_document_id,
            e.dispatch_plan_id,
            p.planning_code,
            p.status,
            e.action,
            e.payload->>'status' AS delivery_status,
            'delivery_event'::text AS block_reason
        FROM distribuidora.dispatch_plan_order_events e
        INNER JOIN distribuidora.dispatch_plan p ON p.id = e.dispatch_plan_id
        WHERE e.action = %s
          AND lower(COALESCE(e.payload->>'status', '')) = 'delivered'
          AND (
                e.oc_document_id = ANY(%s)
                OR e.dispatch_plan_id IN (
                    SELECT dpo.dispatch_plan_id
                    FROM distribuidora.dispatch_plan_orders dpo
                    WHERE dpo.oc_document_id = ANY(%s)
                )
          )
          AND (%s::bigint IS NULL OR e.dispatch_plan_id <> %s::bigint)
        ORDER BY e.id DESC
        """,
        (
            DELIVERY_EVENT_ACTION,
            ids,
            ids,
            exclude_plan_id,
            exclude_plan_id,
        ),
    )
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def pre_dispatch_scope(cur, document_ids: list[int]) -> tuple[int, int]:
    """Comprueba las OC seleccionadas bajo lock con el alcance de Pre-despacho."""
    from backend.services.distribuidora.oc_source_resolver import (
        COMPANY_ID,
        OC_DOCUMENT_TYPE_ID,
        OFFICE_ID,
    )

    cur.execute(
        """
        SELECT document_id FROM distribuidora.documents
        WHERE document_id = ANY(%s)
          AND company_id = %s AND office_id = %s AND document_type_id = %s
        """,
        (document_ids, COMPANY_ID, OFFICE_ID, OC_DOCUMENT_TYPE_ID),
    )
    if {int(row[0]) for row in cur.fetchall()} != set(document_ids):
        raise OcDocumentStateError(
            "Hay documentos que no corresponden a las OC de Pre-despacho de Bodega Central.",
            code="oc_scope_mismatch",
        )
    return COMPANY_ID, OFFICE_ID


def assert_documents_active_for_confirm(cur, document_ids: list[int]) -> None:
    """Rechaza OC inexistentes o state != 0 (cancelada/reemplazada)."""
    ids = _unique_ids(document_ids)
    if not ids:
        raise OcDocumentStateError("Sin document_ids para confirmar")
    cur.execute(
        """
        SELECT document_id, COALESCE(state, 0) AS state
        FROM distribuidora.documents
        WHERE document_id = ANY(%s)
        """,
        (ids,),
    )
    found = {int(r[0]): int(r[1] or 0) for r in cur.fetchall()}
    missing = [i for i in ids if i not in found]
    if missing:
        raise OcDocumentStateError(
            f"OC document_id inexistente(s): {missing[:8]}",
            code="oc_not_found",
        )
    bad = [i for i, st in found.items() if st != 0]
    if bad:
        raise OcDocumentStateError(
            f"OC cancelada/reemplazada (state!=0): {bad[:8]}",
            code="oc_cancelled_or_replaced",
        )


def assert_ocs_available_for_confirm(
    cur,
    document_ids: list[int],
    *,
    exclude_plan_id: int | None = None,
) -> None:
    """Validación segura compartida por ORS y simple_list.

    Política (sin inventar saldos):
    - Bloquea planes en CONFIRM_BLOCKING (incluye closed/squared/delivered).
    - Bloquea si hay evento de entrega delivered ligado a la OC/plan.
    - No permite reprogramar solo porque el plan esté cerrado/cuadrado.
    """
    ids = _unique_ids(document_ids)
    conflicts = find_blocking_oc_assignments(
        cur, ids, exclude_plan_id=exclude_plan_id
    )
    if conflicts:
        sample = conflicts[0]
        raise OcConfirmConflictError(
            (
                f"OC {sample.get('oc_document_id')} ya está en plan "
                f"{sample.get('planning_code') or sample.get('dispatch_plan_id')} "
                f"(estado={sample.get('status')}). "
                "Reprogramación bloqueada: el modelo no expone saldos "
                "entregados/pendientes confiables."
            ),
            conflicts=conflicts,
            code="oc_plan_conflict",
        )

    deliveries = find_delivery_evidence(
        cur, ids, exclude_plan_id=exclude_plan_id
    )
    if deliveries:
        sample = deliveries[0]
        raise OcConfirmConflictError(
            (
                f"OC {sample.get('oc_document_id') or ids[0]} tiene evidencia de "
                f"entrega en plan {sample.get('dispatch_plan_id')}. "
                "No se reprograma mercadería posiblemente entregada."
            ),
            conflicts=deliveries,
            code="oc_delivery_evidence",
        )


# Trabajo futuro documentado (no inventar saldos):
REPLAN_MODEL_GAP = (
    "Para reprogramar con seguridad hace falta: (1) cantidad entregada vs pendiente "
    "por OC/línea, (2) vínculo explícito devolución→replan, (3) override auditado. "
    "Hasta entonces closed/squared/delivered bloquean."
)
