"""Minimal, correctable, online visit/contact status; no GPS, evidence or sales declaration."""
from contextlib import closing
from datetime import date, datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from typing import Literal
from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field
from psycopg2 import Error as PgError
from backend.services import sales_journey as j

class AttentionInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    reason: str | None = Field(default=None,max_length=60)
    note: str | None = Field(default=None,max_length=400)
    occurred_at: datetime | None = None
    expected_date: date
    status: Literal["done", "not_done"]
    expected_status: Literal["done", "not_done"] | None

def available(cur):
    cur.execute("SELECT to_regclass('sales.client_attentions') IS NOT NULL")
    return bool(cur.fetchone()[0])

def marks(cur,jid):
    cur.execute("""SELECT jc.client_bsale_id,jc.attention_type,a.status,a.recorded_at
        FROM sales.journey_clients jc JOIN sales.client_attentions a ON a.journey_client_id=jc.id
        WHERE jc.journey_id=%s AND jc.company_id=3""",(jid,))
    return {int(r[0]):{"channel":r[1],"status":r[2],"recorded_at":r[3].isoformat()} for r in cur.fetchall()}

def progress(cur,jid,planned,rows=None):
    rows=marks(cur,jid) if rows is None else rows
    return {"visited":sum(r["channel"]=="terreno" and r["status"]=="done" for r in rows.values()),
            "not_visited":sum(r["channel"]=="terreno" and r["status"]=="not_done" for r in rows.values()),
            "contacted":sum(r["channel"]=="telefonico" and r["status"]=="done" for r in rows.values()),
            "not_contacted":sum(r["channel"]=="telefonico" and r["status"]=="not_done" for r in rows.values()),
            "pending":planned-len(rows)}

def enrich(cur,state):
    state["attention_enabled"]=available(cur)
    cur.execute("SELECT to_regclass('sales.attention_notes') IS NOT NULL")
    state["notes_enabled"]=cur.fetchone()[0]
    state["attention_progress"]=None
    if state["attention_enabled"] and state["journey"]:
        jid=state["journey"]["id"]
        rows=marks(cur,jid)
        if state["notes_enabled"]:
            cur.execute("""SELECT jc.client_bsale_id,n.reason,n.note FROM sales.journey_clients jc
                JOIN sales.attention_notes n ON n.journey_client_id=jc.id
                WHERE jc.company_id=3 AND jc.journey_id=%s""",(jid,))
            for cid,reason,note in cur.fetchall():
                if cid in rows:
                    rows[cid].update(reason=reason,note=note)
        for item in state["items"]:
            item["attention"]=rows.get(item["client_bsale_id"])
        state["attention_progress"]=progress(cur,jid,state["planned"],rows)
    return state

def record(user,jid,client_id,body:AttentionInput):
    actor=j.uid(user)
    try:
        with closing(j.get_connection()) as conn, conn, conn.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout = '5s'")
            j._scope(cur,actor,seller=True)
            j._require_ready(cur)
            if not available(cur):
                raise HTTPException(503,"Falta la migración 073 simplificada.")
            cur.execute("SELECT pg_advisory_xact_lock(%s)",(j._LINK_LOCK,))
            link=j._seller_link(cur,actor,lock=True)
            if not link:
                raise HTTPException(403,"Cuenta sin vendedor vinculado.")
            today=j.today()
            at=body.occurred_at
            day=body.expected_date if at else today
            if at and (day>today or body.reason is not None or body.note is not None or not at.tzinfo or at.astimezone(ZoneInfo("America/Santiago")).date()!=day or
                       at>datetime.now(timezone.utc)+timedelta(minutes=2) or body.expected_status is not None):
                raise HTTPException(409,"Revisa la hora de la atención.")
            if day!=body.expected_date:
                raise HTTPException(409,"Cambió el día operativo. Actualiza la agenda.")
            cur.execute("""SELECT jc.id FROM sales.journeys sj JOIN sales.journey_clients jc
                ON jc.journey_id=sj.id AND jc.company_id=3
                WHERE sj.id=%s AND sj.company_id=3 AND sj.user_id=%s AND sj.seller_code=%s
                AND sj.work_date=%s AND jc.client_bsale_id=%s FOR UPDATE OF sj""",
                (jid,actor,link[0],day,client_id))
            row=cur.fetchone()
            if not row:
                raise HTTPException(404,"Cliente no programado en tu jornada de hoy.")
            item_id=row[0]
            cur.execute("SELECT status FROM sales.client_attentions WHERE journey_client_id=%s",(item_id,))
            old=cur.fetchone()
            current=old[0] if old else None
            editing=body.note is not None or body.reason is not None
            if current==body.status and not editing:
                return j._day_state(cur,actor,day,link=link)
            if current!=body.expected_status:
                raise HTTPException(409,"La gestión cambió. Actualiza antes de modificarla.")
            if j._legacy_active(cur,link[0],day):
                raise HTTPException(409,"Ya existe actividad en la aplicación anterior. Consulta a gerencia.")
            cur.execute("""INSERT INTO sales.client_attentions(journey_client_id,actor_user_id,status,recorded_at)
                VALUES (%s,%s,%s,COALESCE(%s,clock_timestamp())) ON CONFLICT(journey_client_id) DO UPDATE SET
                status=EXCLUDED.status,actor_user_id=EXCLUDED.actor_user_id,recorded_at=CASE
                  WHEN sales.client_attentions.status=EXCLUDED.status THEN sales.client_attentions.recorded_at
                  ELSE clock_timestamp() END""",
                (item_id,actor,body.status,at))
            if editing:
                cur.execute("SELECT to_regclass('sales.attention_notes') IS NOT NULL")
                if not cur.fetchone()[0]:
                    raise HTTPException(409,"Actualiza la agenda para comprobar las notas.")
                cur.execute("""INSERT INTO sales.attention_notes(journey_client_id,reason,note)
                    VALUES(%s,%s,%s) ON CONFLICT(journey_client_id) DO UPDATE SET
                    reason=excluded.reason,note=excluded.note,recorded_at=clock_timestamp()""",
                    (item_id,(body.reason or "").strip(),(body.note or "").strip()))
            return j._day_state(cur,actor,day,link=link)
    except PgError:
        raise HTTPException(503,"No se confirmó el cambio. Actualiza y reintenta.") from None
