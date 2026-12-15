"""Sales PWA pilot: explicitly linked seller, live rutero agenda, immutable daily start.

No legacy visit writes, inferred identities, sales KPIs, attendance/payroll or
offline submissions. Every query is scoped to distribution company 3.
"""
from __future__ import annotations

from contextlib import closing
from datetime import date, datetime
import logging
import math
from zoneinfo import ZoneInfo

from fastapi import HTTPException
from psycopg2 import Error as PgError
from psycopg2.extras import RealDictCursor
from backend.auth.multiapp import load_multiapp_scope, has_app_access, has_profile
from backend.db import get_connection
from backend.utils.rutero_dia_sql import dia_atencion_desde_fecha, where_dia_operativo_r

logger = logging.getLogger(__name__)
COMPANY_ID = 3
OFFICE_ID = 1
_LINK_LOCK = 74301072


def today() -> date:
    return datetime.now(ZoneInfo("America/Santiago")).date()


def uid(user: dict) -> int:
    raw = user.get("id") if user.get("id") is not None else user.get("uid")
    try:
        value = int(raw)
        if value <= 0:
            raise ValueError()
        return value
    except (ValueError, TypeError):
        raise HTTPException(403, "Identidad de usuario no válida.") from None


def _scope(cur, user_id: int, *, seller: bool) -> None:
    """Explicit company and distribution office for sellers; ERP company for oversight."""
    scope = load_multiapp_scope(user_id, cur=cur, always_load_companies=True)
    if scope.load_failed or scope.companies_unverified or (seller and scope.offices_unverified):
        raise HTTPException(503, "No se pudo verificar el alcance de ventas.")
    cur.execute("SELECT active FROM bsale.users WHERE id=%s", (user_id,))
    row = cur.fetchone()
    if not row or row[0] is not True:
        raise HTTPException(403, "Cuenta inactiva.")
    if seller:
        if (not has_app_access(scope, "pwa") or not has_profile(scope, "vendedor")
                or scope.company_ids is None or COMPANY_ID not in scope.company_ids
                or (COMPANY_ID, OFFICE_ID) not in scope.offices):
            raise HTTPException(403, "Requiere perfil Vendedor, PWA y empresa 3 / Bodega Central autorizadas.")
    elif not has_app_access(scope, "erp") or (scope.company_ids is not None and COMPANY_ID not in scope.company_ids):
        raise HTTPException(403, "Sin acceso ERP a la distribuidora.")


def _ready(cur) -> bool:
    cur.execute("""
        SELECT to_regclass('sales.seller_links') IS NOT NULL,
               to_regclass('sales.seller_link_audit') IS NOT NULL,
               to_regclass('sales.journeys') IS NOT NULL,
               to_regclass('sales.journey_clients') IS NOT NULL,
               to_regclass('bsale.vendedores_app') IS NOT NULL,
               to_regclass('bsale.rutero') IS NOT NULL
    """)
    return all(cur.fetchone())


def _require_ready(cur):
    if not _ready(cur):
        raise HTTPException(503, "Falta la migración 072 o el rutero existente.")


def _seller_link(cur, user_id: int, *, lock: bool = False):
    cur.execute("""
        SELECT l.seller_code, v.nombre
        FROM sales.seller_links l
        JOIN bsale.vendedores_app v ON v.codigo=l.seller_code
        WHERE l.user_id=%s AND v.activo IS TRUE AND v.tipo_usuario='vendedor'
    """ + (" FOR UPDATE OF l" if lock else ""), (user_id,))
    return cur.fetchone()


def _coordinates(lat, lon):
    try:
        a, b = float(lat), float(lon)
        if math.isfinite(a) and math.isfinite(b) and -56 <= a <= -17 and -76 <= b <= -66:
            return a, b
    except (TypeError, ValueError):
        pass
    return None, None


def _agenda(cur, seller_code: str, day: date):
    from backend.services import sales_rutero
    skipped = sales_rutero.skipped_cities(cur, seller_code, day)
    where, params = where_dia_operativo_r(dia_atencion_desde_fecha(day))
    cur.execute(f"""
        SELECT r.bsale_id,
               COALESCE(NULLIF(BTRIM(r.nombre_fantasia), ''), NULLIF(BTRIM(r.company), ''),
                        NULLIF(BTRIM(CONCAT_WS(' ',r.first_name,r.last_name)), ''),
                        'Cliente ' || r.bsale_id::text) AS display_name,
               r.address, COALESCE(NULLIF(BTRIM(r.city), ''),r.municipality), r.phone,
               r.observaciones, r.lat, r.lon,
               CASE WHEN r.tipo_atencion='telefonico' THEN 'telefonico' ELSE 'terreno' END
        FROM bsale.rutero r
        WHERE r.company_id=%s AND r.activo IS TRUE
          AND LOWER(BTRIM(r.vendedor))=%s AND {where}
        ORDER BY COALESCE(r.orden_manual,r.orden_ruta,2147483647),r.bsale_id
    """, (COMPANY_ID, seller_code, *params))
    result = []
    for row in cur.fetchall():
        city = (row[3] or "").strip().lower().replace("é", "e")
        if city == "melinka" or (row[8] == "terreno" and city in skipped):
            continue
        i = len(result) + 1
        lat, lon = _coordinates(row[6], row[7])
        result.append(dict(client_bsale_id=int(row[0]), display_name=row[1], address=row[2],
                           city=row[3], phone=row[4], observations=row[5],
                           latitude=lat, longitude=lon, attention_type=row[8], position=i))
    return result


def _legacy_active(cur, seller_code: str, day: date) -> bool:
    """Do not start a second process when legacy actual activity is already present."""
    cur.execute("SELECT to_regclass('bsale.rutas_dia') IS NOT NULL, to_regclass('bsale.visitas') IS NOT NULL")
    routes, visits = cur.fetchone()
    if routes != visits:
        raise HTTPException(503, "No se pudo verificar la jornada anterior.")
    if not routes:
        return False
    cur.execute("""
        SELECT EXISTS (
          SELECT 1 FROM bsale.rutas_dia r
          WHERE r.vendedor=%s AND r.fecha=%s
          AND (r.hora_inicio IS NOT NULL OR r.hora_fin IS NOT NULL
               OR r.estado IN ('completada','incompleta')
               OR EXISTS (SELECT 1 FROM bsale.visitas v WHERE v.ruta_id=r.id AND v.estado <> 'pendiente'))
        )
    """, (seller_code, day))
    return bool(cur.fetchone()[0])


def _journey(cur, seller_code: str, day: date):
    cur.execute("""
        SELECT id, user_id, started_at FROM sales.journeys
        WHERE company_id=%s AND seller_code=%s AND work_date=%s
    """, (COMPANY_ID, seller_code, day))
    return cur.fetchone()


def _snapshot(cur, journey_id: int):
    cur.execute("""
        SELECT client_bsale_id, display_name, address, city, phone, observations,
               latitude, longitude, attention_type, position
        FROM sales.journey_clients WHERE journey_id=%s ORDER BY position
    """, (journey_id,))
    keys = ("client_bsale_id","display_name","address","city","phone","observations",
            "latitude","longitude","attention_type","position")
    return [dict(zip(keys,row)) for row in cur.fetchall()]


def _day_state(cur, user_id: int, day: date, *, link=None):
    link = link or _seller_link(cur, user_id)
    response = {"date": day.isoformat(), "seller": None, "journey": None,
                "items": [], "planned": 0, "legacy_activity": False, "can_start": False}
    from backend.services import sales_attention
    if not link:
        return sales_attention.enrich(cur,response)
    code, name = link
    response["seller"] = {"code": code, "name": name}
    current = _journey(cur, code, day)
    if current:
        if current[1] != user_id:
            raise HTTPException(409, "Existe una jornada de este vendedor con otra cuenta. Revisión de gerencia.")
        response["journey"] = {"id": current[0], "started_at": current[2].isoformat()}
        items = _snapshot(cur, current[0])
    else:
        items = _agenda(cur, code, day)
        response["legacy_activity"] = _legacy_active(cur, code, day)
        response["can_start"] = bool(items and not response["legacy_activity"])
    response["items"] = items
    response["planned"] = len(items)
    return sales_attention.enrich(cur,response)


def get_today(user: dict):
    user_id = uid(user)
    try:
        with closing(get_connection()) as conn, conn.cursor() as cur:
            _scope(cur,user_id,seller=True)
            _require_ready(cur)
            return _day_state(cur,user_id,today())
    except PgError:
        logger.warning("sales_today_database_error")
        raise HTTPException(503,"No se pudo consultar la agenda comercial.") from None


def start_today(user: dict, expected_date: date):
    user_id = uid(user)
    try:
        with closing(get_connection()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute("SET LOCAL lock_timeout = '5s'")
                _scope(cur,user_id,seller=True)
                _require_ready(cur)
                # Serialize assignments and start; lock is transaction scoped.
                cur.execute("SELECT pg_advisory_xact_lock(%s)", (_LINK_LOCK,))
                day = today()
                if day != expected_date:
                    raise HTTPException(409,"Cambió la fecha operativa. Actualiza tu agenda.")
                link = _seller_link(cur,user_id,lock=True)
                if not link:
                    raise HTTPException(409,"Gerencia debe vincular tu cuenta con un vendedor.")
                state = _day_state(cur,user_id,day,link=link)
                if state["journey"] is not None:
                    return state
                if not state["can_start"]:
                    raise HTTPException(409,"Sin agenda programada o con actividad en la aplicación anterior.")
                cur.execute("""
                    INSERT INTO sales.journeys(company_id,seller_code,user_id,work_date)
                    VALUES (%s,%s,%s,%s) RETURNING id
                """,(COMPANY_ID,link[0],user_id,day))
                journey_id=cur.fetchone()[0]
                for client in state["items"]:
                    cur.execute("""
                        INSERT INTO sales.journey_clients
                          (journey_id,company_id,client_bsale_id,position,display_name,address,city,phone,observations,latitude,longitude,attention_type)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    """,(journey_id,COMPANY_ID,client["client_bsale_id"],client["position"],
                         client["display_name"],client["address"],client["city"],client["phone"],
                         client["observations"],client["latitude"],client["longitude"],client["attention_type"]))
                return _day_state(cur,user_id,day,link=link)
    except PgError:
        logger.warning("sales_start_database_error")
        raise HTTPException(503,"No se pudo confirmar el inicio. Actualiza antes de reintentar.") from None


def _eligible_users(cur):
    # Only explicitly authorized staff. Do not expose hashes or legacy login credentials.
    cur.execute("""
        SELECT u.id,COALESCE(NULLIF(BTRIM(u.nombre_usuario),''),u.email)
        FROM bsale.users u
        WHERE u.active IS TRUE
        AND EXISTS (SELECT 1 FROM app.user_apps a WHERE a.user_id=u.id AND a.app_code='pwa' AND a.active IS TRUE)
        AND EXISTS (SELECT 1 FROM app.user_operational_profiles p WHERE p.user_id=u.id AND p.profile_code='vendedor' AND p.active IS TRUE)
        AND EXISTS (SELECT 1 FROM app.user_companies c WHERE c.user_id=u.id AND c.company_id=3)
        AND EXISTS (SELECT 1 FROM app.user_offices o WHERE o.user_id=u.id AND o.company_id=3 AND o.office_id=1)
        ORDER BY 2,u.id
    """)
    return [{"id": r[0],"name":r[1]} for r in cur.fetchall()]


def _management_state(cur, *, owner: bool, day: date):
    cur.execute("""
        SELECT v.codigo,v.nombre,l.user_id,
               COALESCE(NULLIF(BTRIM(u.nombre_usuario),''),u.email),
               j.id,j.started_at,
               (SELECT count(*) FROM sales.journey_clients jc WHERE jc.journey_id=j.id)
        FROM bsale.vendedores_app v
        LEFT JOIN sales.seller_links l ON l.seller_code=v.codigo
        LEFT JOIN bsale.users u ON u.id=l.user_id
        LEFT JOIN sales.journeys j ON j.company_id=3 AND j.seller_code=v.codigo AND j.work_date=%s
        WHERE v.activo IS TRUE AND v.tipo_usuario='vendedor'
        ORDER BY v.codigo
    """,(day,))
    rows = cur.fetchall()
    items = []
    for code,name,user_id,user_name,journey_id,started,count in rows:
        items.append({"code":code,"name":name,"user_id":user_id,"user_name":user_name,
                      "journey_id":journey_id,"started_at":started.isoformat() if started else None,
                      "planned":int(count) if journey_id else len(_agenda(cur,code,day)),
                      "legacy_activity":_legacy_active(cur,code,day)})
    from backend.services import sales_attention
    enabled=sales_attention.available(cur)
    for item in items:
        item["attention_progress"]=(sales_attention.progress(cur,item["journey_id"],item["planned"])
                                    if enabled and item["journey_id"] else None)
    from backend.services import sales_rutero
    rule = sales_rutero.team(cur,items,day,owner)
    return {"achao":rule,"date":day.isoformat(),"items":items,"eligible_users":_eligible_users(cur) if owner else [],
            "can_assign":owner,"attention_enabled":enabled}


def get_management(user: dict, *, owner: bool):
    try:
        with closing(get_connection()) as conn, conn.cursor() as cur:
            _scope(cur,uid(user),seller=False)
            _require_ready(cur)
            return _management_state(cur,owner=owner,day=today())
    except PgError:
        logger.warning("sales_management_database_error")
        raise HTTPException(503,"No se pudo consultar el equipo comercial.") from None


def assign_seller(user: dict, code: str, new_user_id: int | None, expected_user_id: int | None):
    actor=uid(user)
    try:
        with closing(get_connection()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute("SET LOCAL lock_timeout = '5s'")
                _scope(cur,actor,seller=False)
                _require_ready(cur)
                cur.execute("SELECT pg_advisory_xact_lock(%s)",(_LINK_LOCK,))
                cur.execute("""SELECT 1 FROM bsale.vendedores_app
                    WHERE codigo=%s AND activo IS TRUE AND tipo_usuario='vendedor'""",(code,))
                if not cur.fetchone():
                    raise HTTPException(404,"Vendedor no encontrado.")
                cur.execute("SELECT user_id FROM sales.seller_links WHERE seller_code=%s",(code,))
                row=cur.fetchone()
                previous=row[0] if row else None
                if previous != expected_user_id:
                    raise HTTPException(409,"La vinculación cambió. Actualiza la pantalla.")
                if previous != new_user_id:
                    cur.execute("""SELECT 1 FROM sales.journeys WHERE company_id=3 AND work_date=%s
                        AND (seller_code=%s OR user_id=%s OR user_id=%s) LIMIT 1""",
                        (today(),code,previous,new_user_id))
                    if cur.fetchone():
                        raise HTTPException(409,"Ya existe una jornada hoy. No se puede reasignar durante la jornada.")
                    if new_user_id is not None:
                        _scope(cur,new_user_id,seller=True)
                        cur.execute("SELECT 1 FROM sales.seller_links WHERE user_id=%s AND seller_code<>%s",(new_user_id,code))
                        if cur.fetchone():
                            raise HTTPException(409,"La cuenta ya está vinculada a otro vendedor.")
                        cur.execute("""
                            INSERT INTO sales.seller_links(seller_code,user_id,updated_by)
                            VALUES (%s,%s,%s) ON CONFLICT(seller_code) DO UPDATE
                            SET user_id=EXCLUDED.user_id,updated_by=EXCLUDED.updated_by,updated_at=now()
                        """,(code,new_user_id,actor))
                    else:
                        cur.execute("DELETE FROM sales.seller_links WHERE seller_code=%s",(code,))
                    cur.execute("""INSERT INTO sales.seller_link_audit
                        (seller_code,previous_user_id,new_user_id,actor_user_id) VALUES (%s,%s,%s,%s)""",
                        (code,previous,new_user_id,actor))
                return _management_state(cur,owner=True,day=today())
    except PgError:
        logger.warning("sales_assignment_database_error")
        raise HTTPException(503,"No se pudo guardar la vinculación. Actualiza antes de reintentar.") from None
