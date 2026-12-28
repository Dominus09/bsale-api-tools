"""Simulación de productividad por participante. Nunca autoriza ni ejecuta pagos."""
from __future__ import annotations

from contextlib import closing
from datetime import date, datetime
from fractions import Fraction
import hashlib
import json
from typing import Any
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import Json
from fastapi import HTTPException

from backend.auth.multiapp import load_multiapp_scope, office_allowed
from backend.db import get_connection
from backend.services.distribuidora.productivity_source import load_routes

SANTIAGO = ZoneInfo("America/Santiago")
ACTIONS = {
    "crew": "Tripulación actualizada", "workers": "Alta de peoneta",
    "review": "Revisión individual", "boxes": "Conciliación de cajas",
    "close": "Cierre de simulación", "reopen": "Reapertura de simulación",
}
Dict = dict[str, Any]


def _digest(value: Any) -> str:
    raw = json.dumps(value, default=str, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


def _policy(cur, period: date) -> Dict:
    cur.execute("""SELECT version, routes, boxes FROM distribuidora.transport_policy
                   WHERE effective_month <= %s ORDER BY effective_month DESC LIMIT 1""", (period,))
    row = cur.fetchone()
    if not row:
        raise HTTPException(503, "Este mes aún no tiene una escala de simulación configurada.")
    for n, tiers in enumerate(row[1:]):
        previous, amount = -1, -1
        for tier in tiers:
            if (not isinstance(tier, dict) or set(tier) != {"min", "amount"}
                    or type(tier["min"]) is not int or type(tier["amount"]) is not int
                    or not previous < tier["min"] <= (100 if n == 0 else 10**9)
                    or not amount <= tier["amount"] <= 10**9 or tier["amount"] < 0):
                raise HTTPException(503, "Escala de simulación inválida. Revisar tramos.")
            previous, amount = tier["min"], tier["amount"]
    return {"version": row[0], "routes": row[1], "boxes": row[2]}


def _tier(tiers: list[Dict], value: Fraction | None) -> int | None:
    if value is None:
        return None
    return max((tier["amount"] for tier in tiers if value >= tier["min"]), default=0)


def summarize(routes: list[Dict], policy: Dict) -> list[Dict]:
    """Cada integrante real recibe el volumen una vez. Los cortes usan fracciones exactas."""
    people: dict[str, Dict] = {}
    for route in routes:
        for member in route["crew"]:
            key = member["key"]
            person = people.setdefault(key, dict(key=key, name=member["name"], met=0, evaluable=0,
                excluded=0, pending=0, boxes=Fraction(), boxes_pending=False))
            status = member["status"]
            if status == "excluded":
                person["excluded"] += 1
                continue
            if status == "pending":
                person["pending"] += 1
            else:
                person["evaluable"] += 1
                person["met"] += int(status == "met")
            person["boxes"] += Fraction(route["boxes"])
            person["boxes_pending"] |= route["boxes_pending"]
    for p in people.values():
        pct = Fraction(100*p["met"], p["evaluable"]) if p["evaluable"] else None
        a = _tier(policy["routes"], pct)
        b = _tier(policy["boxes"], None if p["boxes_pending"] else p["boxes"])
        p.update(percent=None if pct is None else float(pct), boxes=float(p["boxes"]),
                 route_bonus=a, box_bonus=b, total=None if a is None or b is None else a+b)
    return sorted(people.values(), key=lambda p: (p["name"].casefold(), p["key"]))


def _workers(cur) -> list[Dict]:
    # Nunca se crea una cuenta de acceso al dar de alta a un peoneta sin usuario.
    cur.execute("""
        SELECT 'u:'||u.id, COALESCE(NULLIF(trim(u.nombre_usuario),''),'Operativo #'||u.id)
        FROM bsale.users u
        WHERE u.active AND lower(trim(u.role))='operativo'
        AND EXISTS (SELECT 1 FROM app.user_operational_profiles p WHERE p.user_id=u.id
                    AND p.active AND p.profile_code IN ('bodega','chofer'))
        AND (NOT EXISTS (SELECT 1 FROM app.user_companies c WHERE c.user_id=u.id)
             OR EXISTS (SELECT 1 FROM app.user_companies c WHERE c.user_id=u.id AND c.company_id=3))
        AND (NOT EXISTS (SELECT 1 FROM app.user_offices o WHERE o.user_id=u.id)
             OR EXISTS (SELECT 1 FROM app.user_offices o WHERE o.user_id=u.id AND o.company_id=3 AND o.office_id=1))
        UNION ALL SELECT 'p:'||id, name FROM distribuidora.transport_helper ORDER BY 2,1
    """)
    return [{"key": key, "name": name} for key, name in cur.fetchall()]


def _events(cur, period: date) -> list[Dict]:
    cur.execute("""
        SELECT e.id,e.kind,e.plan_id,e.worker_key,e.reason,
               CASE WHEN e.kind='crew' AND EXISTS (
                    SELECT 1 FROM distribuidora.dispatch_plan_order_events a
                     WHERE a.dispatch_plan_id=e.plan_id AND a.action IN ('assign_driver','update_peonetas')
                       AND a.created_at>=e.happened_at)
                    THEN e.payload - 'helpers' ELSE e.payload END, e.happened_at,
               COALESCE(NULLIF(trim(u.nombre_usuario),''),'Usuario #'||e.actor_id)
          FROM distribuidora.transport_event e JOIN bsale.users u ON u.id=e.actor_id
         WHERE e.period=%s ORDER BY e.id DESC""", (period,))
    return [dict(id=i, kind=k, plan_id=p, key=w, reason=r, data=d, at=t.isoformat(), actor=a)
            for i,k,p,w,r,d,t,a in cur.fetchall()]


def _history(events: list[Dict]) -> list[Dict]:
    return [dict(at=e["at"], actor=e["actor"], action=ACTIONS[e["kind"]] + e["data"].get("label",""),
                 plan_id=e["plan_id"], reason=e["reason"]) for e in events]


def _prepare(route: Dict, latest: dict, problems: list[str]) -> None:
    pid, driver = route["plan_id"], route["driver_user_id"]
    code = route["code"] or str(pid)
    assignment = latest.get(("crew", pid, None), {})
    helpers = assignment.get("data", {}).get("helpers", [])
    crew = []
    if driver:
        crew.append(dict(key=f"u:{driver}", name=route["driver_name"] or f"Chofer #{driver}", role="chofer"))
    else:
        problems.append(f"{code} · Falta asignar chofer.")
    if route["assistant_count"] is None:
        problems.append(f"{code} · Confirma la cantidad de peonetas, incluso si es cero.")
    elif len(helpers) != route["assistant_count"]:
        route["flags"].append("Confirma los nombres de los peonetas.")
        problems.append(f"{code} · Identifica a los {route['assistant_count']} peonetas del plan.")
    if len(helpers) != route["assistant_count"]:
        helpers = []
    for person in helpers:
        if person["key"] == f"u:{driver}":
            route["flags"].append("Reasigna los peonetas. El chofer ya figura como peoneta.")
            problems.append(f"{code} · Corrige la tripulación. El chofer ya figura como peoneta.")
            continue
        crew.append(dict(**person, role="peoneta"))
    route["crew"] = crew
    # Una regeneración del picking o cambio de asignación invalida una validación anterior.
    signature = _digest([route.pop("_source_revision"), pid, driver, route["assistant_count"], assignment.get("id"),
                         [(m["key"], m["role"]) for m in crew]])
    route["_signature"] = signature
    decision = latest.get(("boxes", pid, None))
    route.update(boxes_override=None, box_reason=None)
    if decision and decision["data"]["boxes"] is not None:
        if decision["data"]["signature"] == signature and route["boxes_pending"]:
            qty = Fraction(decision["data"]["boxes"])
            route.update(boxes=qty, boxes_pending=False, boxes_override=float(qty),
                         box_reason=decision["reason"])
        else:
            route["flags"].append("La conciliación anterior quedó sin efecto por cambios en el despacho.")
    for person in crew:
        status, reason = route["status"], None
        review = latest.get(("review", pid, person["key"]))
        if review:
            if review["data"]["signature"] == signature:
                status, reason = review["data"]["status"], review["reason"]
            else:
                status = "pending"
                reason = "La ruta cambió después de la revisión."
        if status == "pending":
            problems.append(f"{code} · Revisar la ruta de {person['name']}.")
        person.update(status=status, reason=reason)
    if crew and all(m["status"] == "excluded" for m in crew):
        route.update(boxes=Fraction(), boxes_pending=False, status="excluded")
    elif route["boxes_pending"]:
        problems.append(f"{code} · Falta conciliar el volumen entregado.")


def _report(cur, period: date, *, lock: bool = False) -> Dict:
    events = _events(cur, period)
    history = _history(events)
    event_id = events[0]["id"] if events else 0
    if events and events[0]["kind"] == "close":
        # Una liquidación simulada cerrada nunca cambia al consultar ni por una sincronización tardía.
        closed = events[0]
        return {**closed["data"]["snapshot"], "closed": True, "closed_at": closed["at"],
                "revision": _digest([period, event_id]), "history": history}
    end = date(period.year + int(period.month == 12), period.month % 12 + 1, 1)
    policy = _policy(cur, period)
    workers = _workers(cur)
    routes = load_routes(cur, period, end)
    latest = {(e["kind"], e["plan_id"], e["key"]): e for e in reversed(events)}
    problems: list[str] = []
    if not routes:
        problems.append("No hay despachos para evaluar.")
    for route in routes:
        _prepare(route, latest, problems)
    signatures = {r["plan_id"]: r.pop("_signature") for r in routes}
    people = summarize(routes, policy)
    for route in routes:
        route["boxes"] = float(route["boxes"])
    report = dict(month=period.strftime("%Y-%m"), policy=policy, workers=workers, routes=routes,
                  people=people, problems=problems, closed=False, closed_at=None, history=history)
    report["revision"] = _digest([event_id, signatures, report])
    if lock:
        report["_signatures"] = signatures
    return report


def _change(cur, uid: int, period: date, report: Dict, action: str, fields: Dict) -> None:
    if fields.get("revision") != report["revision"]:
        raise HTTPException(409, "Los datos cambiaron. Actualiza el informe antes de guardar.")
    if report["closed"] != (action == "reopen"):
        raise HTTPException(409, "Estado de cierre incompatible. Revisa el mes seleccionado.")
    reason = " ".join(fields.get("reason", "").split())
    if action != "workers" and not 5 <= len(reason) <= 300:
        raise HTTPException(422, "Indica un motivo entre 5 y 300 caracteres.")
    pid, key = fields.get("plan_id"), fields.get("key")
    payload: Dict = {}
    if action == "close":
        if report["problems"]:
            raise HTTPException(409, "Resuelve las observaciones antes de cerrar.")
        if period > datetime.now(SANTIAGO).date().replace(day=1):
            raise HTTPException(409, "No se pueden cerrar meses futuros.")
        payload["snapshot"] = {k:v for k,v in report.items() if k not in
                               ("_signatures","revision","history","workers")}
        payload["snapshot"]["workers"] = []
    elif action == "workers":
        name = " ".join(fields["name"].split())
        if not 3 <= len(name) <= 80:
            raise HTTPException(422, "Nombre de peoneta inválido.")
        if any(w["name"].casefold() == name.casefold() for w in report["workers"]):
            raise HTTPException(409, "Ya existe una persona con ese nombre. Usa el registro existente.")
        cur.execute("""INSERT INTO distribuidora.transport_helper(name,created_by)
                       VALUES (%s,%s) RETURNING id""", (name,uid))
        payload["worker"] = {"key":f"p:{cur.fetchone()[0]}", "name":name}
        reason = "Registro de peoneta · " + name
    elif action != "reopen":
        route = next((r for r in report["routes"] if r["plan_id"] == pid), None)
        if not route:
            raise HTTPException(404, "Despacho fuera del período o del ámbito autorizado.")
        signature = report["_signatures"][pid]
        if action == "crew":
            keys = fields["keys"]
            if len(keys) != route["assistant_count"] or len(keys) != len(set(keys)):
                raise HTTPException(422, "La cantidad debe coincidir con el plan sin repetir personas.")
            workers = {w["key"]:w for w in report["workers"]}
            if any(k not in workers or k == f"u:{route['driver_user_id']}" for k in keys):
                raise HTTPException(422, "Elige peonetas habilitados distintos del chofer.")
            payload["helpers"] = [workers[k] for k in sorted(keys)]
            payload["label"] = " · " + (", ".join(h["name"] for h in payload["helpers"]) or "Sin peonetas")
        elif action == "review":
            person = next((m for m in route["crew"] if m["key"] == key), None)
            if not person:
                raise HTTPException(404, "La persona no integra el despacho.")
            status = fields["status"]
            labels = {"met":"Cumplida", "failed":"Incumplida", "excluded":"No evaluable", "pending":"Pendiente"}
            payload = dict(signature=signature, status=status, label=f" · {person['name']} · {labels[status]}")
        elif action == "boxes":
            qty = fields["boxes"]
            if route["boxes_override"] is None and not route["boxes_pending"]:
                raise HTTPException(409, "El volumen ya se concilió con el picking.")
            payload = dict(signature=signature, boxes=str(qty) if qty is not None else None,
                           label=f" · {qty} cajas" if qty is not None else " · Restablecido")
        else:
            raise HTTPException(422, "Acción inválida.")
    cur.execute("""INSERT INTO distribuidora.transport_event
                   (period,kind,plan_id,worker_key,actor_id,reason,payload,previous_id)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,
                           (SELECT coalesce(max(id),0) FROM distribuidora.transport_event WHERE period=%s))""",
                (period,action,pid,key,uid,reason,Json(payload),period))


def _individual(report: Dict, uid: int) -> Dict:
    # Construir una respuesta permitida explícitamente. Sin nómina, clientes ni texto libre de RRHH.
    key = f"u:{uid}"
    person = next((p for p in report["people"] if p["key"] == key), None)
    routes = []
    for r in report["routes"]:
        me = next((m for m in r["crew"] if m["key"] == key), None)
        if me is None:
            continue
        routes.append(dict(code=r["code"], date=r["date"], truck=r["truck"],
                           role=me["role"], status=me["status"], reviewed=bool(me["reason"]),
                           boxes=None if me["status"]=="excluded" else r["boxes"],
                           boxes_pending=me["status"]!="excluded" and r["boxes_pending"],
                           clients=r["clients"], delivered=r["delivered"], partial=r["partial"],
                           failed=r["failed"], missing=r["missing"]))
    return dict(month=report["month"], closed=report["closed"], closed_at=report["closed_at"],
                person=person, routes=routes, policy=report["policy"] if person else None)


def run(user: Dict, month: str, *, own=False, action=None, fields=None) -> Dict:
    raw = user.get("id") or user.get("uid")
    if not raw:
        raise HTTPException(401, "Sesión inválida.")
    uid = int(raw)
    try:
        period = date.fromisoformat(month + "-01")
        if len(month) != 7 or not 2000 <= period.year <= 2100:
            raise ValueError
    except ValueError as exc:
        raise HTTPException(422, "Mes inválido. Usa AAAA-MM.") from exc
    try:
        with closing(get_connection()) as conn:
            conn.set_session(isolation_level="REPEATABLE READ", readonly=not action)
            with conn, conn.cursor() as cur:
                cur.execute("SET LOCAL lock_timeout='3s'")
                cur.execute("SET LOCAL statement_timeout='8s'")
                scope = load_multiapp_scope(uid, cur=cur, always_load_companies=True)
                if scope.load_failed or scope.companies_unverified or scope.offices_unverified:
                    raise HTTPException(503, "No se pudo comprobar el acceso a la sucursal.")
                if not office_allowed(scope, company_id=3, office_id=1, require_assignment=False):
                    raise HTTPException(403, "Sin acceso a Bodega Central.")
                report = _report(cur, period, lock=bool(action))
                if own:
                    return _individual(report, uid)
                if action:
                    _change(cur, uid, period, report, action, fields)
                    report = _report(cur, period)
                return report
    except psycopg2.errors.UndefinedTable as exc:
        raise HTTPException(503, "Productividad no disponible. Verifica la instalación de la migración 085.") from exc
    except (psycopg2.errors.SerializationFailure, psycopg2.errors.UniqueViolation,
            psycopg2.errors.LockNotAvailable) as exc:
        raise HTTPException(409, "Hubo otra actualización. Recarga los datos e inténtalo otra vez.") from exc
    except psycopg2.Error as exc:
        raise HTTPException(503, "No fue posible consultar productividad en este momento.") from exc
