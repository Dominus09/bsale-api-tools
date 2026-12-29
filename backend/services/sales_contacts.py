"""Local contact register. Never change the source rutero or call Bsale."""
from contextlib import closing, contextmanager
from hashlib import sha256
import json
import re

from fastapi import HTTPException
from psycopg2 import Error as PgError
from psycopg2.extras import Json, RealDictCursor
from pydantic import BaseModel, ConfigDict, Field, model_validator

from backend.services import sales_journey as j
from backend.services.sales_client_tools import NAME, CITY

PHONE = r"^[2-9][0-9]{8}$"


def national(raw):
    value = re.sub(r"[ ()-]", "", (raw or "").strip())
    if re.fullmatch(r"\+?56[2-9][0-9]{8}", value):
        value = value[-9:]
    return value if re.fullmatch(PHONE, value) else ""


class Edit(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)
    seller: str = Field(min_length=1, max_length=80)
    version: str = Field(pattern=r"^[a-f0-9]{64}$")
    phone: str = Field(pattern=r"^([2-9][0-9]{8})?$")
    alternate: str = Field(pattern=r"^([2-9][0-9]{8})?$")
    whatsapp: str = Field(pattern=r"^(phone|alternate|none)$")
    verified: bool
    geo_verified: bool = False
    person: str = Field(max_length=100)
    schedule: str = Field(max_length=120)
    note: str = Field(max_length=500)
    # Phone-only edits leave location untouched. Older offline entries include both.
    lat: float | None = Field(default=None, ge=-56, le=-17)
    lon: float | None = Field(default=None, ge=-76, le=-66)

    @model_validator(mode="after")
    def consistent(self):
        if self.alternate and (not self.phone or self.alternate == self.phone):
            raise ValueError("Se requieren teléfonos distintos.")
        if (self.verified and not self.phone) or (self.whatsapp!="none" and not getattr(self,self.whatsapp)):
            raise ValueError("Falta el teléfono seleccionado.")
        if ("lat" in self.model_fields_set) != ("lon" in self.model_fields_set) or (self.lat is None) != (self.lon is None):
            raise ValueError("Falta una coordenada.")
        if "geo_verified" in self.model_fields_set and "lat" not in self.model_fields_set:
            raise ValueError("La confirmación de ubicación requiere ambas coordenadas.")
        if self.geo_verified and self.lat is None:
            raise ValueError("Falta la ubicación del local.")
        return self


def digest(value):
    return sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


@contextmanager
def session(user, seller):
    actor = j.uid(user)
    try:
        with closing(j.get_connection()) as conn, conn, conn.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout = '4s'")
            j._scope(cur, actor, seller=seller)
            cur.execute("SELECT to_regclass('sales.contact_edits')")
            if not cur.fetchone()[0]:
                raise HTTPException(503, "Falta aplicar la migración 078 de contactos.")
            link = j._seller_link(cur, actor, lock=True) if seller else None
            if seller and not link:
                raise HTTPException(403, "Cuenta sin vendedor vinculado.")
            with conn.cursor(cursor_factory=RealDictCursor) as db:
                yield db, actor, link[0] if link else None
    except PgError:
        raise HTTPException(503, "Contactos no disponibles. Vuelve a intentar.") from None


READ = f"""
    SELECT r.bsale_id AS id, {NAME} AS name, {CITY} AS city, r.rut_clean AS rut,
           COALESCE(NULLIF(trim(r.company),''),
                    NULLIF(trim(concat_ws(' ',r.first_name,r.last_name)),'')) AS registered_name,
           lower(trim(r.vendedor)) AS seller, r.phone, r.lat, r.lon,
           e.version, e.overrides, e.after_data, e.ticket, e.created_at,
           e.pending AND e.processed_at IS NULL AS pending
      FROM bsale.rutero r
      LEFT JOIN LATERAL (
          SELECT * FROM sales.contact_edits x
          WHERE x.company_id=r.company_id AND x.client_id=r.bsale_id
          ORDER BY x.version DESC LIMIT 1
      ) e ON true
     WHERE r.company_id=3 AND r.activo IS TRUE AND lower(trim(r.vendedor))=%s
"""


def contact(row):
    point = j._coordinates(row["lat"], row["lon"])
    old = row["after_data"] or {}
    raw = row["phone"] or ""
    current = dict(phone=national(raw), alternate="", person="", note="", schedule="",
                   whatsapp="none", lat=point[0] if point else None, lon=point[1] if point else None)
    current.update(row["overrides"] or {})
    current["verified"] = bool(current["phone"] and old.get("verified") and old.get("phone")==current["phone"])
    current["geo_verified"] = bool(current["lat"] is not None and old.get("geo_verified")
                                   and all(old.get(k) == current[k] for k in ("lat", "lon")))
    version = digest([row["id"], row["seller"], row["version"], raw, point])
    return dict(id=row["id"], name=row["name"], registered_name=row["registered_name"],
                city=row["city"], rut=row["rut"],
                seller=row["seller"], version=version, data=current, original=raw,
                updated=row["created_at"], pending=bool(row["pending"]))


def directory(user):
    with session(user, True) as (db, _, seller):
        db.execute(READ+" ORDER BY name, id", (seller,))
        return dict(seller=seller, items=[contact(r) for r in db.fetchall()])


def update(user, client, ticket, edit):
    with session(user, True) as (db, actor, seller):
        if edit.seller != seller:
            raise HTTPException(403, "Cambió la cartera asignada.")
        db.execute("""SELECT bsale_id FROM bsale.rutero WHERE company_id=3 AND activo
                      AND bsale_id=%s AND lower(trim(vendedor))=%s FOR UPDATE""", (client,seller))
        if not db.fetchone():
            raise HTTPException(403, "Cliente fuera de cartera.")
        db.execute(READ+" AND r.bsale_id=%s", (seller,client))
        row = db.fetchone()
        current = contact(row)
        signature = digest([actor,client,edit.model_dump(exclude_unset=True)])
        db.execute("SELECT fingerprint FROM sales.contact_edits WHERE ticket=%s", (str(ticket),))
        prior = db.fetchone()
        if prior:
            if prior["fingerprint"] != signature:
                raise HTTPException(409, "Solicitud distinta con el mismo identificador.")
            return current
        if current["version"] != edit.version:
            raise HTTPException(409, "El contacto cambió. Revisa la versión actual.")
        before = current["data"]
        after = edit.model_dump(exclude={"seller","version"})
        if "lat" not in edit.model_fields_set:
            after.update({k: before[k] for k in ("lat", "lon", "geo_verified")})
        elif "geo_verified" not in edit.model_fields_set:
            # Older offline edits did not carry an explicit location confirmation.
            after["geo_verified"] = before["geo_verified"] and all(before[k] == after[k] for k in ("lat", "lon"))
        if (before["phone"] and not after["phone"]) or (before["lat"] is not None and after["lat"] is None):
            raise HTTPException(422, "Reemplaza el teléfono o ubicación existente sin borrarlo.")
        if before["phone"] != after["phone"] and not after["verified"]:
            raise HTTPException(422, "Confirma el nuevo teléfono con el cliente.")
        changes = {k:v for k,v in after.items() if before[k] != v}
        if not changes:
            raise HTTPException(422, "No hay cambios para guardar.")
        overrides = dict(row["overrides"] or {})
        for key in ("alternate","whatsapp","person","note","schedule"):
            overrides[key] = after[key]
        if after["phone"] and after["verified"]:
            overrides["phone"] = after["phone"]
        if {"lat","lon"} & changes.keys():
            overrides.update(lat=after["lat"],lon=after["lon"])
        pending = current["pending"] or bool({"phone","alternate","lat","lon"} & changes.keys())
        db.execute("""INSERT INTO sales.contact_edits
            (ticket,company_id,client_id,seller_code,author,fingerprint,before_data,after_data,overrides,pending)
            VALUES (%s,3,%s,%s,%s,%s,%s,%s,%s,%s)""",
            (str(ticket),client,seller,actor,signature,Json(dict(before,source_phone=row["phone"])),
             Json(after),Json(overrides),pending))
        db.execute(READ+" AND r.bsale_id=%s", (seller,client))
        return contact(db.fetchone())


def _pending_fields(edits):
    """A newer note can inherit outstanding Bsale changes from earlier revisions."""
    by_client = {}
    # The inbox query orders versions newest first. Restart at each completed review.
    for edit in reversed(edits):
        client = edit["client_id"]
        if edit["processed_at"] or not edit["pending"]:
            by_client.pop(client, None)
        else:
            fields = by_client.setdefault(client, set())
            fields.update(k for k in ("phone", "alternate", "lat", "lon")
                          if edit["before_data"].get(k) != edit["after_data"].get(k))
        fields = by_client.get(client, set())
        edit["phone_pending"] = bool(fields & {"phone", "alternate"})
        edit["geo_pending"] = bool(fields & {"lat", "lon"})
    return {e["client_id"]: (e["phone_pending"], e["geo_pending"]) for e in edits if e["latest"]}


def inbox(user):
    with session(user, False) as (db, _, _):
        db.execute(f"""SELECT e.ticket,e.client_id,e.seller_code,coalesce(v.nombre,e.seller_code) AS seller,
            {NAME} AS name,r.rut_clean AS rut, e.created_at,e.before_data,e.after_data,
            e.processed_at,e.pending, e.version=max(e.version) OVER (PARTITION BY e.client_id) AS latest
            FROM sales.contact_edits e
            LEFT JOIN bsale.rutero r ON r.company_id=e.company_id AND r.bsale_id=e.client_id
            LEFT JOIN bsale.vendedores_app v ON v.codigo=e.seller_code
            WHERE e.company_id=3 ORDER BY e.version DESC""")
        edits = db.fetchall()
        pending = _pending_fields(edits)
        db.execute("SELECT codigo,nombre FROM bsale.vendedores_app WHERE activo AND tipo_usuario='vendedor' ORDER BY nombre")
        sellers = db.fetchall()
        items = []
        for rep in sellers:
            db.execute(READ+" ORDER BY name,id", (rep["codigo"],))
            clients = [contact(row) for row in db.fetchall()]
            for client in clients:
                client["phone_pending"], client["geo_pending"] = pending.get(client["id"], (False, False))
            items.extend(clients)
            rows = [c["data"] for c in clients]
            verified = sum(r["verified"] for r in rows)
            rep.update(total=len(rows), complete=verified,
                       geo_verified=sum(r["geo_verified"] for r in rows), verified=verified,
                       missing=sum(not r["phone"] for r in rows), no_geo=sum(r["lat"] is None for r in rows))
        return dict(edits=edits, sellers=sellers, items=items)


def processed(user, ticket):
    with session(user, False) as (db, actor, _):
        db.execute("""SELECT r.bsale_id FROM bsale.rutero r JOIN sales.contact_edits e
            ON r.company_id=e.company_id AND r.bsale_id=e.client_id
            WHERE e.company_id=3 AND e.ticket=%s FOR UPDATE OF r""",(str(ticket),))
        if not db.fetchone():
            raise HTTPException(404, "Contacto no disponible.")
        db.execute("""UPDATE sales.contact_edits e SET processed_at=now(), processed_by=%s
            WHERE ticket=%s AND pending AND processed_at IS NULL AND NOT EXISTS (
              SELECT 1 FROM sales.contact_edits x WHERE x.company_id=e.company_id
              AND x.client_id=e.client_id AND x.version>e.version) RETURNING processed_at""",
            (actor,str(ticket)))
        result = db.fetchone()
        if not result:
            raise HTTPException(409, "Actualiza la bandeja antes de confirmar.")
        return result


def management_clients(user):
    """Compact list only. Purchase lines and notes load on opening a record."""
    from backend.services.sales_client_tools import SCOPE, NET, coverage
    from datetime import timedelta
    day = j.today()
    with session(user, False) as (db, _, _):
        db.execute("SET LOCAL statement_timeout='8s'")
        db.execute("SELECT codigo FROM bsale.vendedores_app WHERE activo AND tipo_usuario='vendedor'")
        codes = [s["codigo"] for s in db.fetchall()]
        db.execute(READ.replace("lower(trim(r.vendedor))=%s", "lower(trim(r.vendedor))=ANY(%s)")+
                   " ORDER BY name,id", (codes,))
        items = []
        for record in db.fetchall():
            row = contact(record)
            data = row["data"]
            items.append(dict(id=row["id"], name=row["name"], city=row["city"], rut=row["rut"],
                              seller=row["seller"], phone=data["phone"], verified=data["verified"],
                              geo=data["lat"] is not None, pending=row["pending"]))
        db.execute(f"""SELECT v.client_id, max(v.emission_date) FILTER (WHERE v.document_type_id<>9) AS last,
            CASE WHEN bool_and({NET} IS NOT NULL) THEN
            sum(CASE WHEN v.document_type_id=9 THEN -1 ELSE 1 END * {NET}) END AS net
            FROM bsale_raw.documents v WHERE {SCOPE}
            AND v.emission_date >= %s AND v.emission_date < %s GROUP BY v.client_id""",
            (day-timedelta(days=180),day))
        stats = {r["client_id"]:r for r in db.fetchall()}
        for row in items:
            info = stats.get(row["id"], {})
            last = info.get("last")
            row.update(last=last, days=(day-last).days if last else None, net=info.get("net"))
        return dict(items=items,coverage=coverage(db,day-timedelta(days=180),day))
