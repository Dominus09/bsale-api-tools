"""BC route adjustments. Keep original route data and started journeys intact."""
from contextlib import closing
from datetime import date, timedelta
from typing import Literal
from uuid import UUID

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field
from psycopg2 import Error as PgError

from backend.services import sales_journey as j


class Schedule(BaseModel):
    model_config = ConfigDict(extra="forbid")
    revision: int = Field(ge=0)
    anchor_day: date | None


class PhoneCall(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: UUID
    expected_date: date
    client_id: int = Field(strict=True, gt=0, le=9223372036854775807)
    status: Literal["done", "not_done"]


def enabled(cur):
    cur.execute("""SELECT to_regclass('sales.achao_schedule') IS NOT NULL
                   AND to_regclass('sales.phone_contacts') IS NOT NULL""")
    return cur.fetchone()[0]


def schedule(cur):
    cur.execute("""SELECT revision,anchor_day FROM sales.achao_schedule
                   ORDER BY revision DESC LIMIT 1""")
    revision, anchor = cur.fetchone() or (0, None)
    return dict(revision=revision, anchor_day=anchor)


def skipped_cities(cur, code, day):
    if code != "vendedor_3" or day.weekday() != 3 or not enabled(cur):
        return ()
    rule = schedule(cur)
    anchor = rule["anchor_day"]
    if not anchor or (day-anchor).days % 14 == 0:
        return ()
    return ("achao", "curaco de velez")


def save_schedule(user, body):
    from backend.auth.hierarchy import is_owner
    if not is_owner(user):
        raise HTTPException(403, "Solo el propietario puede cambiar la quincena.")
    if body.anchor_day and body.anchor_day.weekday() != 3:
        raise HTTPException(422, "Selecciona un jueves de visita a Achao.")
    actor = j.uid(user)
    try:
        with closing(j.get_connection()) as conn, conn, conn.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout = '5s'")
            j._scope(cur, actor, seller=False)
            j._require_ready(cur)
            if not enabled(cur):
                raise HTTPException(503, "Falta actualizar la migración 073.")
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (j._LINK_LOCK,))
            if schedule(cur)["revision"] != body.revision:
                raise HTTPException(409, "Cambió la quincena. Actualiza la pantalla.")
            cur.execute("""INSERT INTO sales.achao_schedule(anchor_day,actor_user_id)
                           VALUES (%s,%s)""", (body.anchor_day, actor))
            return j._management_state(cur, owner=True, day=j.today())
    except PgError:
        raise HTTPException(503, "No se confirmó la programación.") from None


def team(cur, items, day, owner):
    if not enabled(cur):
        return None
    cur.execute("""SELECT seller_code, count(*), count(*) FILTER(WHERE status='done')
                   FROM sales.phone_contacts WHERE work_date=%s AND company_id=3 GROUP BY seller_code""", (day,))
    counts = {code: (n, reached) for code, n, reached in cur.fetchall()}
    for item in items:
        item["calls"], item["reached"] = counts.get(item["code"], (0, 0))
    return schedule(cur) if owner else None


def calls(user, body=None):
    actor = j.uid(user)
    try:
        with closing(j.get_connection()) as conn, conn, conn.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout = '5s'")
            j._scope(cur, actor, seller=True)
            j._require_ready(cur)
            if not enabled(cur):
                raise HTTPException(503, "Falta actualizar la migración 073.")
            if body:
                cur.execute("SELECT pg_advisory_xact_lock(%s)", (j._LINK_LOCK,))
            link = j._seller_link(cur, actor, lock=bool(body))
            if not link:
                raise HTTPException(403, "Cuenta sin vendedor vinculado.")
            code, day = link[0], j.today()
            if body:
                if day != body.expected_date:
                    raise HTTPException(409, "Actualiza la fecha de la agenda.")
                if j._legacy_active(cur, code, day):
                    raise HTTPException(409, "Ya hay actividad en la aplicación anterior.")
                cur.execute("""SELECT 1 FROM bsale.rutero WHERE company_id=3 AND activo
                               AND lower(trim(vendedor))=%s AND bsale_id=%s FOR SHARE""",
                            (code, body.client_id))
                if not cur.fetchone():
                    raise HTTPException(404, "Cliente fuera de tu cartera.")
                values = (str(body.request_id), code, actor, body.client_id, day, body.status)
                cur.execute("""INSERT INTO sales.phone_contacts
                    (request_id,company_id,seller_code,actor_user_id,client_bsale_id,work_date,status)
                    VALUES (%s,3,%s,%s,%s,%s,%s) ON CONFLICT(request_id) DO NOTHING""", values)
                if not cur.rowcount:
                    cur.execute("""SELECT seller_code,actor_user_id,client_bsale_id,work_date,status
                                   FROM sales.phone_contacts WHERE request_id=%s""", (values[0],))
                    if cur.fetchone() != values[1:]:
                        raise HTTPException(409, "Identificador de gestión ya utilizado.")
            cur.execute("""WITH calls AS (
                SELECT client_bsale_id,count(*) AS attempts,
                    count(*) FILTER(WHERE status='done') AS reached,
                    (array_agg(status ORDER BY recorded_at DESC))[1] AS last_result,
                    max(recorded_at) AS last_at
                FROM sales.phone_contacts WHERE company_id=3 AND seller_code=%s AND actor_user_id=%s
                    AND work_date BETWEEN %s AND %s GROUP BY client_bsale_id)
                SELECT r.bsale_id, coalesce(nullif(trim(r.nombre_fantasia),''),nullif(trim(r.company),''),
                       nullif(trim(concat_ws(' ',r.first_name,r.last_name)),''),'Cliente '||r.bsale_id),
                       r.city,r.phone,(r.tipo_atencion='telefonico' OR lower(trim(r.city))='melinka'),
                       coalesce(c.attempts,0),coalesce(c.reached,0),c.last_result,c.last_at
                FROM bsale.rutero r LEFT JOIN calls c ON c.client_bsale_id=r.bsale_id
                WHERE r.company_id=3 AND r.activo AND lower(trim(r.vendedor))=%s
                ORDER BY 5 DESC NULLS LAST, 2, 1""", (code,actor,day-timedelta(days=day.weekday()),day,code))
            fields = ("id","name","city","phone","phone_only","attempts","reached","last_result","last_at")
            return {"date": day, "items": [dict(zip(fields,row)) for row in cur.fetchall()]}
    except PgError:
        raise HTTPException(503, "Actualiza las llamadas antes de reintentar.") from None


def candidates(user):
    """Owner review only. Never assign or reactivate customers based on a sale."""
    from backend.auth.hierarchy import is_owner
    if not is_owner(user):
        raise HTTPException(403, "Solo el propietario puede revisar incorporaciones.")
    try:
        with closing(j.get_connection()) as conn, conn, conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            cur.execute("SET LOCAL statement_timeout = '8s'")
            j._scope(cur, j.uid(user), seller=False)
            end = j.today()
            start = end - timedelta(days=90)
            cur.execute("""WITH routes(bsale_id,code) AS (VALUES
                    (85,'vendedor_1'),(80,'vendedor_2'),(59,'vendedor_3'),(89,'vendedor_4')),
                buyers AS (
                    SELECT d.client_id, max(d.emission_date) AS last_sale,
                           count(DISTINCT d.bsale_id) AS purchases,
                           array_agg(DISTINCT routes.code ORDER BY routes.code) AS codes
                    FROM bsale_raw.documents d JOIN bsale_raw.document_sellers s
                      ON s.company_id=d.company_id AND s.document_id=d.bsale_id
                    JOIN routes ON routes.bsale_id=s.user_id
                    WHERE d.company_id=3 AND d.office_id=1 AND d.document_type_id IN (1,6)
                      AND d.state=0 AND d.missing_since IS NULL AND d.client_id>0
                      AND d.emission_date >= %s AND d.emission_date < %s
                      AND NOT EXISTS (SELECT 1 FROM bsale.rutero r WHERE r.company_id=3
                                       AND r.bsale_id=d.client_id AND r.activo)
                    GROUP BY d.client_id)
                SELECT b.client_id, coalesce(nullif(trim(c.nombre_fantasia),''),
                           nullif(trim(c.company),''),nullif(trim(concat_ws(' ',c.first_name,c.last_name)),''),
                           'Cliente '||b.client_id), c.city, b.last_sale, b.purchases,b.codes,
                       EXISTS (SELECT 1 FROM bsale.rutero r WHERE r.company_id=3 AND r.bsale_id=b.client_id)
                FROM buyers b LEFT JOIN bsale.clients c ON c.company_id=3 AND c.bsale_id=b.client_id
                ORDER BY b.last_sale DESC, b.client_id""", (start,end))
            fields = ("id","name","city","last_sale","purchases","codes","inactive")
            return {"start":start, "end":end-timedelta(days=1),
                    "items":[dict(zip(fields,row)) for row in cur.fetchall()]}
    except PgError:
        raise HTTPException(503, "No se pudo consultar el histórico de ventas RAW.") from None


def quellon(user):
    """Only compare consecutive certified calendar months. Use current client municipality."""
    from backend.auth.hierarchy import is_owner
    if not is_owner(user):
        raise HTTPException(403, "Solo el propietario puede consultar este resumen.")
    end = j.today().replace(day=1)
    start = end
    for _ in range(3):
        start = (start - timedelta(days=1)).replace(day=1)
    try:
        with closing(j.get_connection()) as conn, conn, conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            cur.execute("SET LOCAL statement_timeout = '8s'")
            j._scope(cur, j.uid(user), seller=False)
            cur.execute("""SELECT emission_date FROM bsale_raw.sales_sync_windows
                WHERE company_id=3 AND office_id=1 AND document_type_id IN (1,6,9)
                AND emission_date>=%s AND emission_date<%s AND status='complete'
                GROUP BY emission_date HAVING count(DISTINCT document_type_id)=3""",(start,end))
            days = {r[0] for r in cur.fetchall()}
            cur.execute("""SELECT date_trunc('month',d.emission_date)::date, d.client_id,
                bool_or(d.document_type_id<>9),
                sum(CASE WHEN d.document_type_id=9 THEN -d.total_amount ELSE d.total_amount END),
                sum((CASE WHEN d.document_type_id=9 THEN -1 ELSE 1 END) *
                    NULLIF(d.payload->>'netAmount','')::numeric),
                bool_and(NULLIF(d.payload->>'netAmount','') IS NOT NULL)
                FROM bsale_raw.documents d
                WHERE d.company_id=3 AND d.office_id=1 AND d.document_type_id IN (1,6,9)
                  AND d.state=0 AND d.missing_since IS NULL AND d.emission_date>=%s AND d.emission_date<%s
                  AND EXISTS (SELECT 1 FROM bsale.clients c WHERE c.company_id=3 AND c.bsale_id=d.client_id
                    AND translate(lower(trim(c.municipality)),'ó','o')='quellon')
                  AND EXISTS (SELECT 1 FROM bsale_raw.document_sellers s
                    WHERE s.company_id=d.company_id AND s.document_id=d.bsale_id
                    AND s.user_id IN (85,80,59,89))
                GROUP BY 1,2""",(start,end))
            rows = cur.fetchall()
            cur.execute("""SELECT c.bsale_id,COALESCE(NULLIF(trim(c.nombre_fantasia),''),c.company,'Cliente '||c.bsale_id),
                  translate(lower(trim(COALESCE(NULLIF(r.city,''),c.city,''))),'ó','o'),r.vendedor
                FROM bsale.clients c
                LEFT JOIN LATERAL (SELECT city,vendedor FROM bsale.rutero r WHERE r.company_id=3
                    AND r.activo AND r.bsale_id=c.bsale_id ORDER BY vendedor,city LIMIT 1) r ON true
                WHERE c.company_id=3 AND translate(lower(trim(c.municipality)),'ó','o')='quellon'""")
            info = {cid:(name,city,route) for cid,name,city,route in cur.fetchall()}
    except PgError:
        raise HTTPException(503, "No se pudo consultar la cobertura de Quellón.") from None
    months = []
    previous = None
    prior = {}
    while start < end:
        stop = (start + timedelta(days=32)).replace(day=1)
        n = sum(start <= day < stop for day in days)
        result = {"month":start.isoformat()[:7],"closed":n,"expected":(stop-start).days}
        if n == result["expected"]:
            group = [r for r in rows if r[0]==start]
            buyers = {r[1] for r in group if r[2]}
            result.update(buyers=len(buyers),gross=sum(r[3] for r in group),
                          net=sum(r[4] for r in group) if all(r[5] for r in group) else None)
            sectors = {}
            current = {}
            for _,cid,bought,gross,net,complete in group:
                name,city,route = info.get(cid,("Cliente","",None))
                sector = ("Carretera" if "carretera" in city else "Rural" if "rural" in city
                          else "Urbano" if city=="quellon" else "Otro o sin sector")
                item = sectors.setdefault(sector,{"buyers":0,"gross":0,"net":0})
                item["buyers"] += int(bought)
                item["gross"] += gross
                item["net"] = item["net"]+net if complete and item["net"] is not None else None
                current[cid] = {"id":cid,"name":name,"route":route,"sector":sector,
                                "gross":gross,"net":net if complete else None}
            result["sectors"]=sectors
            if previous is not None:
                losses=[]
                for cid in previous:
                    before=prior[cid]
                    after=current.get(cid,{"gross":0,"net":0})
                    loss={k:before[k]-after[k] if before[k] is not None and after[k] is not None else None
                          for k in ("gross","net")}
                    if any(v is not None and v>0 for v in loss.values()):
                        losses.append({**before,**loss,"stopped":cid not in buyers})
                result["losses"]=losses
                result.update(retained=len(buyers & previous), left=len(previous-buyers),
                              added=len(buyers-previous))
            prior = current
            previous = buyers
        else:
            previous = None
        months.append(result)
        start = stop
    return {"months":months}
