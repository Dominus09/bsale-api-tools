"""Recovery follows the current route, irrespective of who invoiced the sale."""
from datetime import date, timedelta, datetime, timezone
from zoneinfo import ZoneInfo
from typing import Literal
from uuid import UUID

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, model_validator

from backend.services import sales_journey as j
from backend.services.sales_client_tools import NAME, CITY, SCOPE, NET
from backend.services.sales_contacts import session

CHILE = ZoneInfo("America/Santiago")
LOST = 45
CONTACTED = ("Tiene stock", "Precio", "Compra a competencia", "Sin presupuesto",
             "Problema de despacho", "Baja venta", "Solicita llamada", "Pedido tomado", "Otro")
MISSED = ("No responde", "Local cerrado", "Número incorrecto", "Sin contacto")


class Result(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: UUID
    expected_date: date
    seller: str
    channel: Literal["terreno", "telefonico", "whatsapp"]
    status: Literal["done", "not_done"]
    reason: str
    note: str = Field(max_length=400)
    follow_up: date | None = None

    occurred_at: datetime | None = None
    follow_up_at: datetime | None = None

    @model_validator(mode="after")
    def valid(self):
        options = CONTACTED if self.status == "done" else MISSED
        if self.reason not in options or (self.reason == "Otro" and not self.note.strip()):
            raise ValueError("Revisa el motivo de la gestión.")
        if self.follow_up and self.follow_up < self.expected_date:
            raise ValueError("Revisa la fecha del próximo contacto.")
        at, retry = self.occurred_at, self.follow_up_at
        if at and (not at.tzinfo or at.astimezone(CHILE).date() != self.expected_date):
            raise ValueError("Revisa la hora del contacto.")
        if retry and (not retry.tzinfo or not at or retry <= at or
                      retry.astimezone(CHILE).date() != self.follow_up):
            raise ValueError("Revisa la hora del reintento.")
        return self


def record(user, client, body):
    with session(user, True) as (db, actor, code):
        day, at = body.expected_date, body.occurred_at
        if code != body.seller:
            raise HTTPException(409, "Cambió el vendedor.")
        values = (str(body.request_id), code, actor, client, day, body.channel,
                  body.status, body.reason, body.note.strip(), body.follow_up, body.follow_up_at)
        def replay():
            db.execute("""SELECT seller_code,actor,client_id,work_date,channel,status,reason,note,follow_up,
                       follow_up_at,recorded_at FROM sales.recovery_contacts WHERE request_id=%s""", (values[0],))
            row = db.fetchone()
            if not row:
                return False
            if tuple(row.values())[:-1] != values[1:] or (at and row["recorded_at"] != at):
                raise HTTPException(409, "La gestión ya se registró con otros datos.")
            return True

        if replay():
            return {"saved": True}
        if (not at and day != j.today()) or (at and (day > j.today() or
                at > datetime.now(timezone.utc)+timedelta(minutes=2))):
            raise HTTPException(409, "Revisa la fecha y hora del equipo.")
        db.execute("""SELECT 1 FROM bsale.rutero WHERE company_id=3 AND activo
            AND lower(trim(vendedor))=%s AND bsale_id=%s FOR SHARE""", (code, client))
        if not db.fetchone():
            raise HTTPException(404, "Cliente fuera de tu cartera.")
        db.execute("""INSERT INTO sales.recovery_contacts
            (company_id,request_id,seller_code,actor,client_id,work_date,channel,status,reason,note,follow_up,
             follow_up_at,recorded_at,received_at)
            VALUES (3,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,COALESCE(%s,clock_timestamp()),clock_timestamp())
            ON CONFLICT DO NOTHING""", values+(at,))
        if not db.rowcount and not replay():
            raise HTTPException(409, "No se pudo confirmar la gestión.")
        return {"saved": True}


def report(user, seller=None):
    with session(user, seller is None) as (db, _, code):
        code = code or seller
        day = j.today()
        db.execute("SET LOCAL statement_timeout='12s'")
        db.execute("""SELECT 1 FROM bsale.vendedores_app WHERE codigo=%s AND activo
                      AND tipo_usuario='vendedor'""", (code,))
        if not db.fetchone():
            raise HTTPException(404, "Vendedor no disponible.")
        db.execute(f"""WITH assigned AS (
            SELECT r.bsale_id AS id,{NAME} AS name,{CITY} AS city,r.rut_clean AS rut
            FROM bsale.rutero r WHERE r.company_id=3 AND r.activo AND lower(trim(r.vendedor))=%s
        ), daily AS (
            SELECT v.client_id AS id,v.emission_date AS sold,sum({NET}) AS amount,
                   count(*)=count({NET}) AS known
            FROM bsale_raw.documents v JOIN assigned a ON a.id=v.client_id
            WHERE {SCOPE} AND v.document_type_id<>9 AND v.emission_date<=%s
            GROUP BY v.client_id,v.emission_date
        ), intervals AS (
            SELECT *, sold-lag(sold) OVER (PARTITION BY id ORDER BY sold) AS gap,
                row_number() OVER (PARTITION BY id ORDER BY sold DESC) AS pos FROM daily
        ), stats AS (
            SELECT id,max(sold) AS last,
                max(amount) FILTER(WHERE pos=1 AND known) AS net,
                CASE WHEN count(gap)>=2 THEN percentile_disc(0.5) WITHIN GROUP(ORDER BY gap) END AS cadence
            FROM intervals WHERE pos<=6 GROUP BY id
        ), orders AS (
            SELECT DISTINCT client_id AS id FROM distribuidora.documents WHERE company_id=3
            AND office_id=1 AND state=0 AND document_type_id=33 AND emission_date>=%s AND emission_date<%s
        )
        SELECT a.*,s.last,s.net,s.cadence,o.id IS NOT NULL AS ordered
        FROM assigned a LEFT JOIN stats s USING(id) LEFT JOIN orders o USING(id)
        WHERE s.last IS NULL OR s.last<=%s""", (code, day, day, day+timedelta(days=1), day-timedelta(days=4)))
        rows = db.fetchall()
        db.execute("""SELECT emission_date FROM bsale_raw.sales_sync_windows
            WHERE company_id=3 AND office_id=1 AND document_type_id IN (1,6) AND status='complete'
            AND emission_date<%s AND emission_date>=%s GROUP BY emission_date
            HAVING count(DISTINCT document_type_id)=2""", (day, day-timedelta(days=180)))
        closed = {r["emission_date"] for r in db.fetchall()}
        gap = next((n for n in range(1,181) if day-timedelta(days=n) not in closed),181)
        db.execute("""SELECT DISTINCT ON (id) * FROM (
            SELECT client_id AS id,work_date AS day,channel,status,reason,note,follow_up,recorded_at,follow_up_at
            FROM sales.recovery_contacts WHERE company_id=3 AND seller_code=%s
            UNION ALL
            SELECT jc.client_bsale_id,sj.work_date,jc.attention_type,a.status,n.reason,n.note,NULL,a.recorded_at,NULL
            FROM sales.journeys sj JOIN sales.journey_clients jc ON jc.journey_id=sj.id
            JOIN sales.client_attentions a ON a.journey_client_id=jc.id
            LEFT JOIN sales.attention_notes n ON n.journey_client_id=jc.id
            WHERE sj.company_id=3 AND sj.seller_code=%s
            UNION ALL
            SELECT client_bsale_id,work_date,'telefonico',status,NULL,NULL,NULL,recorded_at,NULL
            FROM sales.phone_contacts WHERE company_id=3 AND seller_code=%s
        ) t ORDER BY id,recorded_at DESC""", (code,code,code))
        latest = {r["id"]:r for r in db.fetchall()}
        for row in rows:
            last = row["last"]
            days = (day-last).days if last else None
            contact = latest.get(row["id"])
            row.update(days=days, uncertain=bool(days and gap<=min(days,180)),
                       contact=contact if contact and (not last or contact["day"]>last) else None)
        return dict(items=rows, date=day, seller=code, lost=LOST, reached=CONTACTED, missed=MISSED)


def board(user):
    """Owner's shareable BC summary. Never include private notes, RUT or phones."""
    day = j.today()
    with session(user, False) as (db, _, _):
        return board_data(db, day)


def board_data(db, day):
    start = day - timedelta(days=180)
    db.execute("SET LOCAL statement_timeout='12s'")
    db.execute(f"""WITH assigned AS (
        SELECT r.bsale_id AS id, {NAME} AS name, {CITY} AS city, s.codigo AS seller
        FROM bsale.rutero r JOIN bsale.vendedores_app s ON s.codigo=lower(trim(r.vendedor))
        WHERE r.company_id=3 AND r.activo AND s.activo AND s.tipo_usuario='vendedor'
    ), history AS (
        SELECT v.client_id AS id, v.emission_date AS sold, v.document_type_id AS kind,
               {NET} AS net FROM bsale_raw.documents v JOIN assigned a ON a.id=v.client_id
        WHERE {SCOPE} AND v.emission_date<=%(day)s
    ), totals AS (
        SELECT id, max(sold) FILTER(WHERE kind<>9) AS last,
               min(sold) FILTER(WHERE kind<>9 AND sold>=%(start)s) AS first_day,
               count(DISTINCT sold) FILTER(WHERE kind<>9 AND sold>=%(start)s) AS visits,
               sum(CASE WHEN kind=9 THEN -net ELSE net END)
                   FILTER(WHERE sold>=%(start)s) AS amount,
               bool_and(net IS NOT NULL) FILTER(WHERE sold>=%(start)s) AS known
        FROM history GROUP BY id
    ), closed AS (
        SELECT emission_date,count(DISTINCT document_type_id) AS kinds,
               count(DISTINCT document_type_id) FILTER(WHERE document_type_id<>9) AS sales
        FROM bsale_raw.sales_sync_windows
        WHERE company_id=3 AND office_id=1 AND document_type_id IN (1,6,9)
          AND status='complete' AND emission_date>=%(start)s AND emission_date<%(day)s
        GROUP BY emission_date
    ), coverage AS (
        SELECT count(*) FILTER(WHERE kinds=3)=180 AS complete,
               max(%(day)s::date-d) FILTER(WHERE coalesce(sales,0)<2) AS missing
        FROM generate_series(1,180) d
        LEFT JOIN closed ON emission_date=%(day)s::date-d
    )
    SELECT a.*, t.last, %(day)s::date-t.last AS days, t.visits,
        CASE WHEN t.visits>=2 AND (missing IS NULL OR missing<t.first_day)
             THEN round((t.last-t.first_day)::numeric/(t.visits-1),1) END AS average_days,
        CASE WHEN t.visits>=2 AND t.known AND complete
             THEN greatest(0,round(t.amount/t.visits)) END AS estimate
    FROM assigned a JOIN totals t USING(id) CROSS JOIN coverage
    WHERE t.last<=%(day)s::date-4 AND (missing IS NULL OR missing<t.last)
      AND NOT EXISTS (SELECT 1 FROM distribuidora.documents o
        WHERE o.company_id=3 AND o.office_id=1 AND o.document_type_id=33 AND o.state=0
          AND o.client_id=a.id AND o.emission_date>=%(day)s AND o.emission_date<%(day)s::date+1)
    ORDER BY estimate DESC NULLS LAST, days DESC, a.name, a.id""", {"day":day, "start":start})
    return {"date":day,"items":db.fetchall()}
