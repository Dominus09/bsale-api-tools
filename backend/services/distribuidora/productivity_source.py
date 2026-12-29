"""Productividad de reparto en Bodega Central. Solo lectura, sin inferir entregas.

El mes se determina por planning_date del despacho. Se consulta por lotes, dentro
de la transacción del llamante. El cálculo de cajas usa fracciones exactas y el
factor del picking, nunca el maestro de productos actual.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from datetime import date
from fractions import Fraction
from typing import Any

from backend.services.distribuidora.delivery_map_service import _customer_key
from backend.services.distribuidora.oc_source_resolver import COMPANY_ID, OFFICE_ID

Row = dict[str, Any]
_RESULTS = {"completed": "entregado", "partial": "parcial", "not_delivered": "no_entregado"}
_REASONS = {
    "closed_store": "Local cerrado", "not_found": "No encontrado",
    "rejected_order": "Pedido rechazado", "absent_customer": "Cliente ausente",
    "physical_shortage": "Faltante", "damaged": "Deterioro",
    "customer_rejection": "Rechazo del cliente", "prep_error": "Error de preparación",
    "other": "Otro motivo",
}


def _rows(cur, sql: str, *args) -> list[Row]:
    cur.execute(sql, args)
    keys = [col[0] for col in cur.description]
    return [dict(row) if isinstance(row, dict) else dict(zip(keys, row)) for row in cur.fetchall()]


def _index(rows: list[Row], column: str) -> dict[Any, list[Row]]:
    groups = defaultdict(list)
    for row in rows:
        groups[row[column]].append(row)
    return groups


def load_routes(cur, start: date, end: date, *, plan_id: int | None = None) -> list[Row]:
    """Intervalo semiabierto, con alcance BC incluso si se solicita un solo plan.

    El llamante valida permisos del usuario y filtra su participación. No se
    acepta un despacho mixto o con origen de las OC indeterminado.
    """
    plans = _rows(cur, """
        SELECT p.id AS plan_id, p.planning_code, p.planning_date, p.status,
               p.truck_id, p.truck_name, p.driver_user_id, p.driver_name,
               CASE WHEN p.peonetas_recorded OR p.assistant_count > 0
                    THEN p.assistant_count END AS assistant_count,
               (p.needs_recalculation OR p.invalidated_at IS NOT NULL) AS needs_recalculation,
               (SELECT max(a.id) FROM distribuidora.dispatch_plan_order_events a
                 WHERE a.dispatch_plan_id=p.id AND a.action IN ('assign_driver','update_peonetas')) AS crew_version,
               k.id AS picking_id, k.version, k.generated_at,
               EXISTS (SELECT 1 FROM distribuidora.dispatch_plan_picking_clients pc
                  WHERE pc.picking_id=k.id AND NOT EXISTS (
                    SELECT 1 FROM distribuidora.dispatch_plan_orders o
                     WHERE o.dispatch_plan_id=p.id AND o.oc_document_id=pc.oc_document_id
                       AND o.excluded_at IS NULL)) AS extra_docs,
               q.updated_at AS settlement_revision,
               (q.not_loaded <> '[]'::jsonb OR q.not_loaded_v2 <> '[]'::jsonb
                OR q.credit_notes <> '[]'::jsonb OR q.credit_notes_v2 <> '[]'::jsonb)
                    AS settlement_discrepancy,
               EXISTS (SELECT 1 FROM distribuidora.delivery_offline_ops op
                       WHERE op.dispatch_plan_id=p.id AND op.company_id=%s
                         AND op.status <> 'completed') AS offline_pending
          FROM distribuidora.dispatch_plan p
          LEFT JOIN distribuidora.dispatch_plan_pickings k
            ON k.dispatch_plan_id=p.id AND k.is_current
          LEFT JOIN distribuidora.dispatch_plan_cuadratura q ON q.dispatch_plan_id=p.id
         WHERE p.planning_date >= %s AND p.planning_date < %s
           AND (%s::bigint IS NULL OR p.id=%s)
           AND p.status IN ('planned','invoicing','ready_for_picking','picking_generated','dispatched',
                            'closed','delivered','squared')
           AND (k.id IS NOT NULL OR p.driver_user_id IS NOT NULL OR p.status='dispatched'
                OR EXISTS (SELECT 1 FROM distribuidora.delivery_visits v
                            WHERE v.dispatch_plan_id=p.id AND v.company_id=%s))
           AND (SELECT bool_and(d.company_id IS NOT DISTINCT FROM %s AND
                                d.office_id IS NOT DISTINCT FROM %s)
                  FROM distribuidora.dispatch_plan_orders o
                  LEFT JOIN distribuidora.documents d ON d.document_id=o.oc_document_id
                 WHERE o.dispatch_plan_id=p.id)
           AND NOT EXISTS (SELECT 1 FROM distribuidora.simple_planning_sessions s
                            WHERE s.confirmed_plan_id=p.id AND
                                  (s.company_id IS DISTINCT FROM %s OR s.office_id IS DISTINCT FROM %s))
         ORDER BY p.planning_date DESC, p.id DESC
        """, COMPANY_ID, start, end, plan_id, plan_id, COMPANY_ID,
        COMPANY_ID, OFFICE_ID, COMPANY_ID, OFFICE_ID)
    if not plans:
        return []
    ids = [p["plan_id"] for p in plans]
    picks = [p["picking_id"] for p in plans if p["picking_id"] is not None]
    orders = _index(_rows(cur, """
        SELECT o.dispatch_plan_id, o.oc_document_id, o.client_id, o.client_name,
               o.excluded_at, d.state AS oc_state, c.related_document_id, c.is_probable_included,
               sale.document_id AS sale_id, sale.state AS sale_state, sale.number
          FROM distribuidora.dispatch_plan_orders o
          JOIN distribuidora.documents d ON d.document_id=o.oc_document_id
          LEFT JOIN distribuidora.dispatch_plan_picking_clients c
            ON c.dispatch_plan_id=o.dispatch_plan_id AND c.oc_document_id=o.oc_document_id
           AND c.picking_id=ANY(%s)
          LEFT JOIN distribuidora.documents sale ON sale.document_id=c.related_document_id
           AND sale.company_id=%s AND sale.office_id=%s
         WHERE o.dispatch_plan_id=ANY(%s)
         ORDER BY o.dispatch_plan_id, o.route_order, o.id, c.id
        """, picks, COMPANY_ID, OFFICE_ID, ids), "dispatch_plan_id")
    products = _index(_rows(cur, """
        SELECT picking_id, variant_id, codigo_barras, unidades, units_per_box, sin_unidad_caja
          FROM distribuidora.dispatch_plan_picking_products
         WHERE picking_id=ANY(%s) AND dispatch_plan_id=ANY(%s) ORDER BY id
        """, picks, ids), "picking_id")

    # Un documento local conserva su identidad en las reemisiones. Exigir sus
    # detail_id vigentes evita sumar la versión reemplazada a la actual.
    docs = sorted({o["sale_id"] for group in orders.values() for o in group if o["sale_id"]})
    details = _index(_rows(cur, """
        SELECT document_id, detail_id, variant_id, variant_code, quantity
          FROM distribuidora.document_details WHERE document_id=ANY(%s)
         ORDER BY document_id, detail_id
        """, docs), "document_id")
    # Se busca el primer cierre con entrega incluso fuera del mes consultado.
    # Tras una parcial no se puede inferir que una segunda visita sea el saldo.
    visits = _index(_rows(cur, """
        WITH first_delivery AS (
            SELECT DISTINCT ON (r.related_document_id)
                   r.related_document_id, r.id AS first_result
              FROM distribuidora.delivery_document_results r
              JOIN distribuidora.delivery_visits v ON v.id=r.visit_id
             WHERE r.related_document_id=ANY(%s) AND v.company_id=%s
               AND v.status IN ('completed','partial') AND v.ended_at IS NOT NULL
               AND v.admin_classification='operational' AND r.result_status IN ('full','partial')
               AND EXISTS (SELECT 1 FROM distribuidora.delivery_line_results l
                            WHERE l.document_result_id=r.id AND l.source_detail_id IS NOT NULL
                              AND l.delivered_units > 0)
             ORDER BY r.related_document_id, v.ended_at, v.id, r.id
        )
        SELECT v.dispatch_plan_id, v.customer_key, v.id AS visit_id, v.driver_user_id,
               v.status, v.version, v.result_reason, v.ended_at, v.closure_review_status,
               v.admin_classification, r.id AS result_id, r.related_document_id, r.result_status,
               f.first_result, l.source_detail_id, l.variant_id, l.undelivered_reason, l.planned_units,
               l.delivered_units, l.undelivered_units
          FROM distribuidora.delivery_visits v
          LEFT JOIN distribuidora.delivery_document_results r ON r.visit_id=v.id
          LEFT JOIN first_delivery f ON f.related_document_id=r.related_document_id
          LEFT JOIN distribuidora.delivery_line_results l
            ON l.document_result_id=r.id AND l.visit_id=v.id
         WHERE v.dispatch_plan_id=ANY(%s) AND v.company_id=%s
           AND v.status <> 'cancelled' AND v.admin_classification <> 'voided_admin'
         ORDER BY v.id, r.id, l.id
        """, docs, COMPANY_ID, ids, COMPANY_ID), "dispatch_plan_id")

    result = []
    for p in plans:
        pid = p["plan_id"]
        plan_docs = {o["sale_id"]: details[o["sale_id"]] for o in orders[pid] if o["sale_id"]}
        result.append(_route(p, orders[pid], products[p["picking_id"]], plan_docs, visits[pid]))
    return result


def _route(plan: Row, orders: list[Row], products: list[Row],
           details: dict[int, list[Row]], visits: list[Row]) -> Row:
    source = json.dumps([plan, orders, products, details, visits], sort_keys=True, default=str)
    flags: set[str] = set()
    unresolved_volume = False
    boxes = Fraction()
    stops = []
    names = {}
    expected = defaultdict(set)
    active_docs = set()
    for row in orders:
        if row["excluded_at"] or row["oc_state"]:
            continue
        key = _customer_key(row["client_id"], row["client_name"])
        names[key] = row["client_name"] or "Sin nombre"
        doc = row["sale_id"]
        if not doc or row["sale_state"] != 0 or (row["number"] or 0) <= 0:
            flags.add("Documento ausente o anulado")
            unresolved_volume = True
            continue
        if row["client_id"] is None:
            flags.add("Cliente sin identificación")
        if row["oc_state"] is None:
            flags.add("Estado de OC desconocido")
        if row["is_probable_included"]:
            flags.add("Documento por confirmar")
        expected[key].add(doc)
        active_docs.add(doc)

    # Los factores se congelaron al generar el picking. Un SKU sin conversión
    # o con factores contradictorios nunca se interpreta como una caja por unidad.
    factors = defaultdict(set)
    loaded = Counter()
    for product in products:
        variant = product["variant_id"]
        loaded[variant] += product["unidades"]
        factor = product["units_per_box"]
        if product["sin_unidad_caja"] or not factor or factor <= 0:
            factor = None
        if variant:
            factors["id", variant].add(factor)
        if product["codigo_barras"]:
            factors["sku", product["codigo_barras"].strip()].add(factor)

    if plan["settlement_discrepancy"]:
        flags.add("Cuadratura con diferencias de carga o NC")
        unresolved_volume = True
    if plan["offline_pending"]:
        flags.add("Sincronización por revisar")
        unresolved_volume = True
    if plan["extra_docs"]:
        flags.add("El picking contiene documentos fuera del plan activo")
        unresolved_volume = True
    if plan["needs_recalculation"]:
        flags.add("Carga por recalcular")
    if not plan["picking_id"]:
        flags.add("Sin picking vigente")
    if not plan["driver_user_id"]:
        flags.add("Sin chofer identificado")

    grouped = _index(visits, "customer_key")
    if grouped.keys() - names.keys():
        flags.add("Visita fuera de la carga activa")
        unresolved_volume = True
    planned = Counter()
    for doc in active_docs:
        for detail in details[doc]:
            planned[detail["variant_id"]] += detail["quantity"] or 0
    if loaded != planned:
        flags.add("La carga difiere del picking")
        unresolved_volume = True

    missing_factor = False
    credited: set[int] = set()
    for key, name in names.items():
        by_visit = _index(grouped[key], "visit_id")
        closed = [rows for rows in by_visit.values() if rows[0]["status"] in _RESULTS
                  and rows[0]["ended_at"] and rows[0]["admin_classification"] == "operational"]
        if len(by_visit) > 1 or any(v[0]["admin_classification"] != "operational" for v in by_visit.values()):
            flags.add("Visita duplicada o de prueba")
            unresolved_volume = True
        if not closed:
            flags.add("Falta cierre de visita")
            unresolved_volume = True
            stops.append(dict(client=name, status="pendiente", reason=None, boxes=None))
            continue
        rows = min(closed, key=lambda r: (
            r[0]["status"] == "not_delivered", r[0]["ended_at"], r[0]["visit_id"]
        ))
        visit = rows[0]
        state = visit["status"]
        if visit["closure_review_status"] != "verified":
            flags.add("Cierre por validar")
        if state != "completed":
            flags.add("Entrega parcial" if state == "partial" else "Sin entrega")
        stop_boxes = Fraction()
        valid = True
        stop_missing_factor = False
        by_doc = _index(rows, "related_document_id")
        if plan["generated_at"] and plan["generated_at"] > visit["ended_at"]:
            flags.add("Picking regenerado tras la entrega")
            valid = False
            by_doc = {}
        if visit["driver_user_id"] != plan["driver_user_id"]:
            flags.add("Cambio de chofer por revisar")
            valid = False
            by_doc = {}
        if set(by_doc) != expected[key] or not by_doc:
            valid = False
        for doc, lines in by_doc.items():
            if doc not in expected[key] or doc in credited:
                valid = False
                continue
            first = lines[0]
            result = first["result_status"]
            if result == "none" and state != "completed" and not any(l["delivered_units"] for l in lines):
                continue
            if state == "completed" and result != "full":
                flags.add("Resultado de documento inconsistente")
            if state == "not_delivered" or result not in ("full", "partial"):
                valid = False
                continue
            if result == "partial" and all(l["source_detail_id"] is None for l in lines):
                flags.add("Cantidades de entrega parcial por revisar")
                valid = False
                continue
            if first["result_id"] != first["first_result"]:
                flags.add("Posible reentrega")
                valid = False
                continue
            source_lines = {d["detail_id"]: d for d in details[doc]}
            if len(lines) != len(source_lines) or set(source_lines) != {l["source_detail_id"] for l in lines}:
                valid = False
                continue
            credited.add(doc)
            for line in lines:
                detail = source_lines[line["source_detail_id"]]
                qty, units = detail["quantity"], line["delivered_units"]
                variant = detail["variant_id"]
                if (not qty or qty < 0 or units is None or units < 0 or units > qty
                        or line["planned_units"] != qty or units + line["undelivered_units"] != qty
                        or (line["variant_id"] and variant and line["variant_id"] != variant)
                        or ((state == "completed" or result == "full") and units != qty)):
                    valid = False
                    continue
                if not units:
                    continue
                # El código de la línea enviada por el móvil no determina la conversión.
                identity = ("id", variant) if variant else ("sku", (detail["variant_code"] or "").strip())
                candidates = factors[identity]
                if len(candidates) != 1 or None in candidates:
                    stop_missing_factor = True
                    continue
                stop_boxes += Fraction(units) / Fraction(next(iter(candidates)))
        if not valid:
            flags.add("Volumen por conciliar")
            unresolved_volume = True
        missing_factor |= stop_missing_factor
        boxes += stop_boxes
        reasons = sorted({_REASONS[r["undelivered_reason"]] for r in rows
                          if r["undelivered_reason"] in _REASONS})
        stops.append(dict(client=name, status=_RESULTS[state],
                          reason=_REASONS.get(visit["result_reason"]) or ", ".join(reasons) or None,
                          boxes=float(stop_boxes) if valid and not stop_missing_factor else None))

    counts = Counter(s["status"] for s in stops)
    status = "pending" if flags or not stops else "met"
    if not stops and not visits and not plan["offline_pending"]:
        status = "excluded"
        unresolved_volume = False
    # La falta de conversión no invalida una ruta íntegramente entregada.
    if missing_factor:
        flags.add("Falta factor de caja confiable")
    pid = plan["plan_id"]
    return {
        "plan_id": pid, "code": plan["planning_code"] or f"PLAN-{pid:05d}",
        "date": plan["planning_date"].isoformat(), "truck": plan["truck_name"] or "Sin camión",
        "driver_user_id": plan["driver_user_id"], "driver_name": plan["driver_name"],
        "assistant_count": plan["assistant_count"], "clients": len(stops),
        "delivered": counts["entregado"], "partial": counts["parcial"],
        "failed": counts["no_entregado"], "missing": counts["pendiente"],
        "boxes": boxes, "boxes_pending": unresolved_volume or missing_factor,
        "status": status, "flags": sorted(flags), "stops": stops,
        "_source_revision": hashlib.sha256(source.encode()).hexdigest(),
    }
