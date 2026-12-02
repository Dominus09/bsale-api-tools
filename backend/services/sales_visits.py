"""Online commercial visit results, separately from legacy and Bsale sales."""
from __future__ import annotations

import base64
import binascii
from contextlib import closing, contextmanager
from datetime import date
import hashlib
import io
import json
import logging
import math
from typing import Literal
from uuid import UUID

from fastapi import HTTPException
from PIL import Image
from pydantic import BaseModel, ConfigDict, Field
from psycopg2 import Error as PgError
from backend.services import sales_journey as journey
from backend.services import object_storage_service as storage

logger = logging.getLogger(__name__)
MAX_PHOTO_BYTES = 1024 * 1024
MAX_DISTANCE_M = 250
MAX_ACCURACY_M = 100

class GpsReading(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    accuracy_m: float = Field(ge=0, le=100000)

class VisitInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expected_date: date
    request_id: UUID
    result: Literal["order_declared", "no_order", "unavailable"]
    reason: str | None = Field(default=None, max_length=500)
    observations: str | None = Field(default=None, max_length=1000)
    gps: GpsReading | None = None
    location_note: str | None = Field(default=None, max_length=500)
    photo_base64: str | None = Field(default=None, max_length=1398104)

class CloseInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expected_date: date
    pending_reason: str | None = Field(default=None, max_length=500)

def clean(value):
    return (value or "").strip() or None

def available(cur):
    cur.execute("""SELECT to_regclass('sales.visit_results') IS NOT NULL
                    AND to_regclass('sales.journey_closures') IS NOT NULL""")
    return bool(cur.fetchone()[0])

def require_available(cur):
    if not available(cur):
        raise HTTPException(503, "Falta la migración 073 de gestión de visitas.")

def distance_m(lat1, lon1, lat2, lon2):
    a, b, c, d = map(math.radians, (lat1, lon1, lat2, lon2))
    h = math.sin((c-a)/2)**2 + math.cos(a)*math.cos(c)*math.sin((d-b)/2)**2
    return 6371000 * 2 * math.asin(math.sqrt(min(1, max(0, h))))

def locate(channel, client_lat, client_lon, gps):
    if channel == "telefonico":
        return "not_required", None, None
    if gps is None:
        return "review", "gps_missing", None
    if client_lat is None or client_lon is None:
        return "review", "client_coordinates_missing", None
    distance = distance_m(client_lat, client_lon, gps.latitude, gps.longitude)
    if gps.accuracy_m > MAX_ACCURACY_M:
        return "review", "gps_accuracy", distance
    if distance > MAX_DISTANCE_M:
        return "review", "outside_radius", distance
    return "validated", None, distance

def jpeg_bytes(encoded):
    """Accept only bounded JPEG; decode, strip metadata, and validate actual pixels."""
    if not encoded:
        raise HTTPException(422, "La fotografía es obligatoria en terreno.")
    try:
        raw = base64.b64decode(encoded, validate=True)
        if not 0 < len(raw) <= MAX_PHOTO_BYTES:
            raise ValueError("size")
        with Image.open(io.BytesIO(raw)) as im:
            if im.format != "JPEG" or max(im.size) > 1600 or min(im.size) < 1:
                raise ValueError("format or dimensions")
            im.load()
            out = io.BytesIO()
            im.convert("RGB").save(out, "JPEG", quality=82, optimize=True)
        data = out.getvalue()
        if len(data) > MAX_PHOTO_BYTES:
            raise ValueError("size")
        return data, hashlib.sha256(raw).hexdigest()
    except (ValueError, OSError, binascii.Error, Image.DecompressionBombError):
        raise HTTPException(422, "Fotografía JPEG inválida o mayor a 1 MB. Vuelve a capturarla.") from None

def records(cur, journey_id):
    cur.execute("""
        SELECT jc.client_bsale_id, r.result, r.reason, r.observations, r.channel,
               r.location_status, r.location_reason, r.location_note, r.distance_m,
               r.gps_accuracy_m, r.photo_key IS NOT NULL, r.recorded_at
        FROM sales.journey_clients jc
        JOIN sales.visit_results r ON r.journey_client_id=jc.id
        WHERE jc.journey_id=%s AND jc.company_id=3 ORDER BY jc.position
    """, (journey_id,))
    keys=("result","reason","observations","channel","location_status","location_reason",
          "location_note","distance_m","gps_accuracy_m","has_photo","recorded_at")
    return {int(r[0]): {**dict(zip(keys,r[1:])), "recorded_at":r[-1].isoformat()} for r in cur.fetchall()}

def progress(cur, journey_id, planned, visits=None):
    visits = records(cur, journey_id) if visits is None else visits
    cur.execute("""SELECT closed_at,pending_count,pending_reason FROM sales.journey_closures
                   WHERE journey_id=%s""", (journey_id,))
    closed=cur.fetchone()
    rows=list(visits.values())
    return {
        "planned":planned, "managed":len(rows), "pending":planned-len(rows),
        "field":sum(r["channel"]=="terreno" for r in rows),
        "field_validated":sum(r["location_status"]=="validated" for r in rows),
        "telephone":sum(r["channel"]=="telefonico" for r in rows),
        "review":sum(r["location_status"]=="review" for r in rows),
        "order_declared":sum(r["result"]=="order_declared" for r in rows),
        "no_order":sum(r["result"]=="no_order" for r in rows),
        "unavailable":sum(r["result"]=="unavailable" for r in rows),
        "closed_at":closed[0].isoformat() if closed else None,
        "pending_reason":closed[2] if closed else None,
    }

def enrich(cur, response):
    response["visits_enabled"]=available(cur)
    response["progress"]=None
    if not response["visits_enabled"] or not response["journey"]:
        return response
    jid=response["journey"]["id"]
    visits=records(cur,jid)
    for client in response["items"]:
        client["visit"]=visits.get(client["client_bsale_id"])
    response["progress"]=progress(cur,jid,response["planned"],visits)
    return response

@contextmanager
def seller_transaction(user, jid, expected_date):
    actor=journey.uid(user)
    try:
        with closing(journey.get_connection()) as conn, conn, conn.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout = '5s'")
            cur.execute("SET LOCAL statement_timeout = '30s'")
            journey._scope(cur,actor,seller=True)
            journey._require_ready(cur)
            require_available(cur)
            link=journey._seller_link(cur,actor)
            if not link:
                raise HTTPException(403,"Cuenta sin vendedor vinculado.")
            cur.execute("""SELECT id,work_date FROM sales.journeys
                WHERE id=%s AND company_id=3 AND user_id=%s AND seller_code=%s FOR UPDATE""",
                (jid,actor,link[0]))
            row=cur.fetchone()
            if not row:
                raise HTTPException(404,"Jornada no encontrada.")
            day=journey.today()
            if row[1]!=expected_date or day!=expected_date:
                raise HTTPException(409,"La jornada no corresponde al día operativo actual.")
            yield cur,actor,link,day
    except PgError:
        logger.warning("sales_visit_database_error")
        raise HTTPException(503,"No se confirmó la gestión. Actualiza antes de reintentar.") from None

def ensure_writable(cur,jid,link,day):
    cur.execute("SELECT 1 FROM sales.journey_closures WHERE journey_id=%s",(jid,))
    if cur.fetchone():
        raise HTTPException(409,"La jornada ya está cerrada.")
    if journey._legacy_active(cur,link[0],day):
        raise HTTPException(409,"Se detectó actividad en la aplicación anterior. Consulta a gerencia.")

def submit(user,jid,client_id,body: VisitInput):
    reason=clean(body.reason)
    notes=clean(body.observations)
    location_note=clean(body.location_note)
    if body.result!="order_declared" and not reason:
        raise HTTPException(422,"Indica el motivo del resultado.")
    # Hash original normalized input (not re-encoded image) for stable retries.
    digest=hashlib.sha256(json.dumps(body.model_dump(mode="json",exclude={"request_id"}),
                        sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()).hexdigest()
    with seller_transaction(user,jid,body.expected_date) as (cur,actor,link,day):
        cur.execute("""SELECT id,attention_type,latitude,longitude FROM sales.journey_clients
                       WHERE journey_id=%s AND company_id=3 AND client_bsale_id=%s""",(jid,client_id))
        item=cur.fetchone()
        if not item:
            raise HTTPException(404,"Cliente no programado en esta jornada.")
        item_id,channel,lat,lon=item
        cur.execute("SELECT payload_sha256 FROM sales.visit_results WHERE journey_client_id=%s",(item_id,))
        old=cur.fetchone()
        if old:
            if old[0]!=digest:
                raise HTTPException(409,"La gestión ya fue registrada. Actualiza la agenda; no se sobrescribirá.")
            return journey._day_state(cur,actor,day,link=link)
        ensure_writable(cur,jid,link,day)
        status,location_reason,distance=locate(channel,lat,lon,body.gps)
        photo_key=photo_hash=None
        if channel=="telefonico":
            if body.gps is not None or body.photo_base64 or location_note:
                raise HTTPException(422,"La atención telefónica no registra GPS ni fotografía.")
        else:
            if status=="review" and not location_note:
                raise HTTPException(422,"La ubicación requiere revisión. Indica el motivo.")
            image,raw_hash=jpeg_bytes(body.photo_base64)
            photo_hash=hashlib.sha256(image).hexdigest()
            photo_key=f"operaciones/ventas/3/{jid}/{item_id}/{body.request_id.hex}-{raw_hash[:24]}.jpg"
            try:
                storage.put_bytes(object_key=photo_key,body=image,content_type="image/jpeg")
            except Exception:
                logger.warning("sales_photo_upload_failed")
                raise HTTPException(503,"No se pudo guardar la fotografía. Conserva el formulario y reintenta.") from None
        gps=body.gps
        cur.execute("""
            INSERT INTO sales.visit_results
              (journey_client_id,actor_user_id,request_id,payload_sha256,result,reason,observations,
               channel,gps_lat,gps_lon,gps_accuracy_m,distance_m,location_status,location_reason,
               location_note,photo_key,photo_sha256)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """,(item_id,actor,str(body.request_id),digest,body.result,reason,notes,channel,
             gps.latitude if gps else None,gps.longitude if gps else None,gps.accuracy_m if gps else None,
             distance,status,location_reason,location_note,photo_key,photo_hash))
        return journey._day_state(cur,actor,day,link=link)

def close_journey(user,jid,body: CloseInput):
    reason=clean(body.pending_reason)
    with seller_transaction(user,jid,body.expected_date) as (cur,actor,link,day):
        cur.execute("SELECT pending_reason FROM sales.journey_closures WHERE journey_id=%s",(jid,))
        old=cur.fetchone()
        if old:
            if old[0]!=reason:
                raise HTTPException(409,"La jornada ya está cerrada.")
            return journey._day_state(cur,actor,day,link=link)
        ensure_writable(cur,jid,link,day)
        cur.execute("""SELECT count(*) FROM sales.journey_clients jc
            WHERE jc.journey_id=%s AND jc.company_id=3
            AND NOT EXISTS (SELECT 1 FROM sales.visit_results r WHERE r.journey_client_id=jc.id)""",(jid,))
        pending=int(cur.fetchone()[0])
        if pending and not reason:
            raise HTTPException(422,"Indica por qué quedan clientes pendientes.")
        cur.execute("""INSERT INTO sales.journey_closures(journey_id,actor_user_id,pending_count,pending_reason)
                        VALUES (%s,%s,%s,%s)""",(jid,actor,pending,reason))
        return journey._day_state(cur,actor,day,link=link)

def management_detail(user,jid):
    try:
        with closing(journey.get_connection()) as conn, conn.cursor() as cur:
            journey._scope(cur,journey.uid(user),seller=False)
            require_available(cur)
            cur.execute("SELECT work_date,seller_code FROM sales.journeys WHERE id=%s AND company_id=3",(jid,))
            row=cur.fetchone()
            if not row:
                raise HTTPException(404,"Jornada no encontrada.")
            items=journey._snapshot(cur,jid)
            visits=records(cur,jid)
            for item in items:
                item["visit"]=visits.get(item["client_bsale_id"])
            return {"journey_id":jid,"date":row[0].isoformat(),"seller_code":row[1],
                    "items":items,"progress":progress(cur,jid,len(items),visits)}
    except PgError:
        raise HTTPException(503,"No se pudo consultar el detalle de la jornada.") from None

def management_photo(user,jid,client_id):
    try:
        with closing(journey.get_connection()) as conn, conn.cursor() as cur:
            journey._scope(cur,journey.uid(user),seller=False)
            require_available(cur)
            cur.execute("""SELECT r.photo_key,r.photo_sha256 FROM sales.visit_results r
                JOIN sales.journey_clients jc ON jc.id=r.journey_client_id
                JOIN sales.journeys j ON j.id=jc.journey_id
                WHERE j.id=%s AND j.company_id=3 AND jc.company_id=3 AND jc.client_bsale_id=%s""",(jid,client_id))
            row=cur.fetchone()
            if not row or not row[0]:
                raise HTTPException(404,"No hay fotografía de esta gestión.")
        data,_,_=storage.get_object_bytes(row[0],max_bytes=MAX_PHOTO_BYTES)
        if hashlib.sha256(data).hexdigest()!=row[1]:
            raise HTTPException(503,"La evidencia no coincide con el registro.")
        return data
    except HTTPException:
        raise
    except Exception:
        logger.warning("sales_photo_read_failed")
        raise HTTPException(503,"No se pudo recuperar la evidencia.") from None
