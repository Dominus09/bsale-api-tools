"""BC commercial publications, no Bsale writes and no external image URLs."""
import base64
import binascii
from contextlib import closing, contextmanager
from datetime import date, timedelta
from typing import Literal, Annotated

from fastapi import HTTPException
from psycopg2 import Error as PgError
from psycopg2.extras import Json, RealDictCursor
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from backend.services import sales_journey as j
from backend.services.sales_orders import SELLERS
from backend.services.route_rules import attach

Threshold = Annotated[int, Field(strict=True, gt=0, le=100000)]
Rate = Annotated[int, Field(strict=True, gt=0, le=99)]
Label = Annotated[str, Field(min_length=1, max_length=100)]


class DiscountPolicy(BaseModel):
    """Each threshold index + 1 represents one percentage point."""
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    boxes: list[Threshold] = Field(min_length=2, max_length=30)
    bottles: list[Threshold] = Field(min_length=2, max_length=30)
    flour: list[Threshold] = Field(min_length=1, max_length=30)
    bonus: list[Threshold] = Field(min_length=1, max_length=29)
    bonus_label: Label
    bonus_cap: Rate
    pack_cap: Rate
    seller_cap: Rate
    volume_label: Label
    volume_min: Threshold
    volume_rate: Rate
    volume_enabled: bool = Field(strict=True)
    recovery_days: int = Field(strict=True, ge=1, le=180)
    recovery_rate: Rate
    recovery_enabled: bool = Field(strict=True)

    @model_validator(mode="after")
    def verify(self):
        if any(sorted(set(t)) != t for t in (self.boxes, self.bottles, self.flour)):
            raise ValueError("Los tramos deben ser crecientes y sin duplicados.")
        if len(self.boxes) != len(self.bottles) or len(self.bonus)+1 != len(self.boxes):
            raise ValueError("Faltan tramos o requisitos del comodín.")
        if self.pack_cap > len(self.boxes) or self.seller_cap > len(self.boxes) or self.bonus_cap > self.seller_cap:
            raise ValueError("Verifica los topes de descuento.")
        if self.recovery_enabled and self.recovery_rate > self.seller_cap:
            raise ValueError("Recuperación supera el máximo del vendedor.")
        return self


class Action(BaseModel):
    model_config = ConfigDict(extra="forbid")
    variant: int = Field(strict=True, gt=0, le=9007199254740991)
    minimum: Threshold
    rate: int = Field(strict=True, ge=1, le=12)
    preapproved: bool = Field(default=False,strict=True)

    @model_validator(mode="after")
    def confirm(self):
        if self.rate>10 and not self.preapproved:
            raise ValueError("Confirma la preautorización excepcional de gerencia.")
        return self


class Strategy(BaseModel):
    action: Action | None = None
    policy: DiscountPolicy | None = None
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    title: str = Field(min_length=1,max_length=120)
    description: str = Field(min_length=1,max_length=3000)
    flyer: str = Field(default="",max_length=600000)
    starts_on: date
    ends_on: date
    seller_codes: list[str] = Field(default_factory=list,max_length=4)
    highlighted: bool = False
    status: Literal["draft","published","suspended"]="draft"
    revision: int = Field(default=0,ge=0)

    @field_validator("flyer")
    @classmethod
    def image(cls, value):
        if not value:
            return value
        prefix, sep, payload=value.partition(",")
        if not sep or prefix not in ("data:image/webp;base64","data:image/jpeg;base64","data:image/png;base64"):
            raise ValueError("Solo imágenes WebP, JPEG o PNG")
        try:
            raw=base64.b64decode(payload,validate=True)
        except (ValueError,binascii.Error):
            raise ValueError("Imagen inválida") from None
        valid=(prefix.endswith("webp;base64") and raw[:4]==b"RIFF" and raw[8:12]==b"WEBP"
               or prefix.endswith("jpeg;base64") and raw[:3]==b"\xff\xd8\xff"
               or prefix.endswith("png;base64") and raw[:8]==b"\x89PNG\r\n\x1a\n")
        if not valid or len(raw)>450000:
            raise ValueError("Imagen inválida o demasiado grande")
        return value

    @model_validator(mode="after")
    def verify(self):
        if self.policy and (self.action or self.policy.volume_enabled):
            raise ValueError("Guarda la tabla y la acción por producto por separado.")
        if self.policy and max(len(self.policy.boxes), len(self.policy.flour)) > 10:
            raise ValueError("La tabla admite hasta 10 tramos.")
        if self.status == "published" and self.policy and max(self.policy.seller_cap, self.policy.pack_cap) > 8:
            raise ValueError("Los topes de vendedor y maletas no pueden superar el 8%.")
        if self.ends_on<self.starts_on or any(c not in SELLERS for c in self.seller_codes) or len(set(self.seller_codes))!=len(self.seller_codes):
            raise ValueError("Vigencia o vendedores inválidos")
        return self

class FocusItem(BaseModel):
    model_config=ConfigDict(extra="forbid",str_strip_whitespace=True)
    id: int=Field(gt=0,strict=True)
    reason: str=Field(min_length=1,max_length=200)

class Focus(BaseModel):
    model_config=ConfigDict(extra="forbid")
    week_start: date
    revision: int=Field(ge=0)
    items: list[FocusItem]=Field(max_length=30)

    @model_validator(mode="after")
    def verify(self):
        if self.week_start.weekday()!=0 or len({x.id for x in self.items})!=len(self.items):
            raise ValueError("Semana debe iniciar el lunes y productos no deben repetirse")
        return self

@contextmanager
def connection(user, seller=False):
    try:
        with closing(j.get_connection()) as conn, conn, conn.cursor() as guard, conn.cursor(cursor_factory=RealDictCursor) as cur:
            guard.execute("SET LOCAL statement_timeout='8s'")
            actor=j.uid(user)
            j._scope(guard,actor,seller=seller)
            code=None
            if seller:
                link=j._seller_link(guard,actor)
                if not link or link[0] not in SELLERS:
                    raise HTTPException(403,"Sin vendedor vinculado.")
                code=link[0]
            guard.execute("SELECT to_regclass('sales.strategies') IS NOT NULL AND to_regclass('sales.weekly_focus') IS NOT NULL")
            if not guard.fetchone()[0]:
                raise HTTPException(503,"Publicaciones pendientes de migración 075.")
            yield cur,actor,code
    except PgError:
        raise HTTPException(503,"No se pudo confirmar la publicación.") from None

STRATEGY_FIELDS="id,title,description,flyer,starts_on,ends_on,seller_codes,highlighted,status,revision,updated_at,policy"
# A tagged JSON object in the existing policy column is an independent
# publication. Never expose that object as a pricing matrix to older clients.
def unpack(row):
    value = row["policy"] or {}
    if "action" in value:
        return {**row, "policy": None, "action": value["action"]}
    return dict(row)


def effective(table, action):
    if not action or table["volume_enabled"]:
        return table
    return {**table, "volume_enabled": True, "volume_label": action["label"],
            "volume_min": action["minimum"], "volume_rate": action["rate"],
            "volume_variant": action["variant"], "volume_box": action["box"]}


def strategies(user):
    with connection(user) as (cur,_,__):
        cur.execute(f"SELECT {STRATEGY_FIELDS} FROM sales.strategies ORDER BY ends_on DESC,id DESC")
        return {"items":[unpack(r) for r in cur.fetchall()],"date":j.today()}


def save_strategy(user, body, ident=None):
    with connection(user) as (cur,actor,_):
        return _save(cur, actor, body, ident)


class Split(BaseModel):
    model_config = ConfigDict(extra="forbid")
    revision: int = Field(strict=True, ge=1)
    action: Action
    title: str = Field(min_length=1, max_length=120)
    description: str = Field(min_length=1, max_length=3000)


def split_strategy(user, ident, change):
    """Replace the legacy embedded promotion and create its successor atomically."""
    with connection(user) as (cur,actor,_):
        cur.execute("SELECT pg_advisory_xact_lock(5076, 1)")
        cur.execute(f"SELECT {STRATEGY_FIELDS} FROM sales.strategies WHERE id=%s FOR UPDATE", (ident,))
        old=cur.fetchone()
        if not old or old["revision"]!=change.revision or not (old["policy"] or {}).get("volume_enabled"):
            raise HTTPException(409,"La tabla cambió o ya fue separada. Actualiza la pantalla.")
        common={k:old[k] for k in ("starts_on","ends_on","seller_codes","highlighted","status")}
        cur.execute(PRODUCTS+" AND v.bsale_id=%s",(change.action.variant,))
        product=cur.fetchone()
        if not product:
            raise HTTPException(409,"Ese formato ya no está disponible.")
        label=" · ".join(filter(None,[product["name"],product["description"]]))
        note=" Requiere factura y autorización de gerencia." if change.action.rate in (9,10) else " Sujeto a revisión de la OC."
        try:
            table=Strategy(**common,title=change.title,description=change.description,flyer=old["flyer"] or "",
                           revision=change.revision,policy={**old["policy"],"volume_enabled":False})
            action=Strategy(**common,title=("Acción · "+label)[:120],action=change.action,
                description=f"{change.action.rate}% desde {change.action.minimum} cajas de {label}. Se aplica el mejor descuento sin acumular."+note)
        except ValueError:
            raise HTTPException(422,"Revisa los textos, los tramos y los topes de la tabla original.") from None
        saved=_save(cur,actor,table,ident)
        return {"table":saved,"action":_save(cur,actor,action,None)}


def _save(cur, actor, body, ident):
    cur.execute("SELECT pg_advisory_xact_lock(5076, 1)")
    if ident:
        cur.execute("SELECT policy FROM sales.strategies WHERE id=%s FOR UPDATE", (ident,))
        old = cur.fetchone()
        if old and (bool(old["policy"]) != bool(body.action or body.policy)
                    or ("action" in (old["policy"] or {})) != bool(body.action)):
            raise HTTPException(409,"Crea una publicación nueva para cambiar el tipo.")
    data = body.policy.model_dump() if body.policy else None
    if data:
        data.update(volume_label="Sin acción", volume_min=1, volume_rate=1)
    if body.action:
        cur.execute(PRODUCTS+" AND v.bsale_id=%s", (body.action.variant,))
        product = cur.fetchone()
        if product:
            attach(cur,[product],j.today())
        if body.status=="published" and product and (product.get("special") or product.get("mode","boxes")!="boxes"):
            raise HTTPException(409,"Se requiere una variante 01 por caja sin otra acción fija. Revisa el maestro.")
        if not product or (product["units_per_box"] or 0) < 1:
            raise HTTPException(422,"Elige un formato activo con unidades por caja.")
        label = " · ".join(filter(None,[product["name"],product["description"]]))
        data = {"action":dict(**body.action.model_dump(), label=label, box=product["units_per_box"])}
    if data and body.status=="published":
        cur.execute("""SELECT policy FROM sales.strategies WHERE status='published' AND policy IS NOT NULL
            AND id<>%s AND starts_on<=%s AND ends_on>=%s AND
            (cardinality(seller_codes)=0 OR %s OR seller_codes && %s::text[])""",
            (ident or 0, body.ends_on, body.starts_on, not body.seller_codes, body.seller_codes))
        overlap = [r["policy"] for r in cur.fetchall()]
        if body.action:
            if any(r.get("action",{}).get("variant")==body.action.variant or r.get("volume_enabled") for r in overlap):
                raise HTTPException(409,"Ya hay una acción para este formato para estos vendedores y fechas. Revisa también la tabla anterior.")
            for code in body.seller_codes or SELLERS:
                cur.execute("""SELECT 1 FROM sales.strategies WHERE status='published'
                    AND policy->>'seller_cap'='8' AND starts_on<=%s AND ends_on>=%s
                    AND (cardinality(seller_codes)=0 OR %s=ANY(seller_codes))""",
                    (body.starts_on,body.ends_on,code))
                if not cur.fetchone():
                    raise HTTPException(409,"Publica primero una tabla con tope de 8% que cubra toda la vigencia y el equipo elegido.")
        elif any("action" not in r for r in overlap):
            raise HTTPException(409,"Ya hay una tabla publicada para estos vendedores y fechas.")
    if ident and body.policy:
        cur.execute("""SELECT 1 FROM sales.strategies a JOIN sales.strategies t ON t.id=%s
            WHERE a.status='published' AND a.policy ? 'action' AND a.ends_on>=%s
            AND t.starts_on<=a.starts_on AND t.ends_on>=a.ends_on
            AND (cardinality(t.seller_codes)=0 OR cardinality(a.seller_codes)=0 OR a.seller_codes && t.seller_codes)
            AND (%s OR %s>a.starts_on OR %s<a.ends_on OR %s::text[]<>t.seller_codes) LIMIT 1""",
            (ident,j.today(),body.status!="published" or body.policy.seller_cap!=8,
             body.starts_on,body.ends_on,body.seller_codes))
        if cur.fetchone():
            raise HTTPException(409,"Suspende primero la acción que depende de esta tabla.")
    policy = Json(data) if data else None
    params=(body.title,body.description,body.flyer,body.starts_on,body.ends_on,body.seller_codes,body.highlighted,body.status,actor,policy)
    if ident is None:
        if body.revision!=0:
            raise HTTPException(409,"Revisa la versión.")
        cur.execute(f"""INSERT INTO sales.strategies (title,description,flyer,starts_on,ends_on,seller_codes,highlighted,status,actor_user_id,policy)
          VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING {STRATEGY_FIELDS}""",params)
    else:
        cur.execute(f"""UPDATE sales.strategies SET title=%s,description=%s,flyer=%s,starts_on=%s,ends_on=%s,seller_codes=%s,
          highlighted=%s,status=%s,actor_user_id=%s,policy=%s,revision=revision+1,updated_at=clock_timestamp()
          WHERE id=%s AND revision=%s RETURNING {STRATEGY_FIELDS}""",(*params,ident,body.revision))
    row=cur.fetchone()
    if not row:
        raise HTTPException(409,"Otra sesión modificó esta estrategia. Recarga antes de guardar.")
    return unpack(row)

def monday(day):
    return day-timedelta(days=day.weekday())

def focus_row(cur,week):
    cur.execute("SELECT week_start,items,revision FROM sales.weekly_focus WHERE week_start=%s",(week,))
    return cur.fetchone() or {"week_start":week,"items":[],"revision":0}

PRODUCTS="""SELECT v.bsale_id AS id,p.name,v.description,v.bar_code,t.name AS category,v.units_per_box,
 CASE WHEN s.api_fetched_at BETWEEN now()-interval '2 hours' AND now() THEN s.quantity_available END AS stock
 FROM bsale.variants v JOIN bsale.products p ON p.company_id=3 AND p.bsale_id=v.product_id
 JOIN bsale_raw.variants rv ON rv.company_id=3 AND rv.bsale_id=v.bsale_id
 LEFT JOIN bsale_raw.stocks s ON s.company_id=3 AND s.office_id=1 AND s.variant_id=v.bsale_id
 LEFT JOIN bsale.product_types t ON t.company_id=3 AND t.bsale_id=p.product_type_id
 WHERE v.company_id=3 AND rv.state=0 AND rv.missing_since IS NULL"""

def products(user,q):
    with connection(user) as (cur,_,__):
        cur.execute(PRODUCTS+" AND concat_ws(' ',p.name,v.description,v.bar_code) ILIKE %s ORDER BY p.name,v.description,v.bsale_id LIMIT 40",("%"+q.strip()+"%",))
        rows=cur.fetchall()
        attach(cur,rows,j.today())
        return {"items":rows}

def enrich(cur,row):
    ids=[x["id"] for x in row["items"]]
    if not ids:
        return row
    cur.execute(PRODUCTS+" AND v.bsale_id=ANY(%s)",(ids,))
    catalog={x["id"]:dict(x) for x in cur.fetchall()}
    return {**row,"items":[{**x,**catalog.get(x["id"],{})} for x in row["items"]]}

def focus(user,week=None,body=None):
    with connection(user) as (cur,actor,_):
        week=week or monday(j.today())
        if body:
            if week!=body.week_start:
                raise HTTPException(422,"Semana inconsistente.")
            ids=[x.id for x in body.items]
            cur.execute(PRODUCTS+" AND v.bsale_id=ANY(%s)",(ids,))
            if {r["id"] for r in cur.fetchall()}!=set(ids):
                raise HTTPException(422,"Hay productos que ya no están activos.")
            items=Json([x.model_dump() for x in body.items])
            if body.revision==0:
                cur.execute("INSERT INTO sales.weekly_focus(week_start,items,actor_user_id) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING RETURNING revision",(week,items,actor))
            else:
                cur.execute("UPDATE sales.weekly_focus SET items=%s,actor_user_id=%s,revision=revision+1,updated_at=clock_timestamp() WHERE week_start=%s AND revision=%s RETURNING revision",(items,actor,week,body.revision))
            if not cur.fetchone():
                raise HTTPException(409,"El foco fue modificado. Recarga antes de guardar.")
        return enrich(cur,focus_row(cur,week))

def seller_publications(user):
    with connection(user,seller=True) as (cur,_,code):
        day=j.today()
        cur.execute(f"""SELECT {STRATEGY_FIELDS} FROM sales.strategies
           WHERE status='published' AND ends_on>=%s AND starts_on<=%s
           AND (cardinality(seller_codes)=0 OR %s=ANY(seller_codes))
           ORDER BY highlighted DESC,starts_on,id DESC""",(day,day+timedelta(days=14),code))
        items=[unpack(r) for r in cur.fetchall()]
        active = [r["action"] for r in items if r.get("action") and r["starts_on"]<=day<=r["ends_on"]]
        for row in items:
            if row["policy"] and row["starts_on"]<=day<=row["ends_on"]:
                if active:
                    row["policy"] = {**effective(row["policy"],active[0]),"actions":active}
        return {"seller":code,"date":day,"strategies":items,"focus":enrich(cur,focus_row(cur,monday(day)))}


class RecoveryCheck(BaseModel):
    model_config = ConfigDict(extra="forbid")
    strategy_id: int = Field(gt=0, strict=True)
    revision: int = Field(gt=0, strict=True)
    last_purchase: date
    expected_date: date
    confirm: bool = Field(default=False, strict=True)


def recovery(user, client_id, request: RecoveryCheck):
    """Validate against BC mirrors on both preview and confirmation. Never write an order."""
    from backend.services.sales_client_tools import coverage, SCOPE
    with connection(user, seller=True) as (cur, actor, code):
        day = j.today()
        cur.execute("""SELECT policy,revision FROM sales.strategies WHERE id=%s
            AND policy->>'seller_cap' IS NOT NULL AND status='published' AND %s BETWEEN starts_on AND ends_on
            AND (cardinality(seller_codes)=0 OR %s=ANY(seller_codes)) FOR SHARE""",
            (request.strategy_id, day, code))
        row = cur.fetchone()
        if not row or request.expected_date != day or request.revision != row["revision"]:
            raise HTTPException(409, "Actualiza las estrategias del día.")
        policy = DiscountPolicy.model_validate(row["policy"])
        if not policy.recovery_enabled:
            raise HTTPException(409, "Recuperación no habilitada.")
        cur.execute("""SELECT 1 FROM bsale.rutero WHERE company_id=3 AND activo IS TRUE
            AND LOWER(BTRIM(vendedor))=%s AND bsale_id=%s FOR SHARE""", (code, client_id))
        if not cur.fetchone():
            raise HTTPException(404, "Cliente fuera de cartera.")
        cur.execute(f"""SELECT MAX(v.emission_date) AS last FROM bsale_raw.documents v
            WHERE {SCOPE} AND v.document_type_id<>9 AND v.client_id=%s AND v.emission_date<=%s""",
            (client_id, day))
        last = cur.fetchone()["last"]
        if not last or last != request.last_purchase or (day-last).days < policy.recovery_days:
            raise HTTPException(409, "Última compra no elegible. Actualiza la ficha.")
        history = coverage(cur, day-timedelta(days=policy.recovery_days), day)
        if history["closed"] != policy.recovery_days:
            raise HTTPException(409, "Faltan cierres por conciliar.")
        cur.execute("""SELECT 1 FROM distribuidora.documents WHERE company_id=3 AND office_id=1
            AND client_id=%s AND document_type_id=33 AND state=0 AND emission_date>=%s
            AND emission_date<%s LIMIT 1""", (client_id, last+timedelta(days=1), day+timedelta(days=1)))
        if cur.fetchone():
            raise HTTPException(409, "Existe una OC posterior a la última compra. Revisa el pedido.")
        if request.confirm:
            cur.execute("""INSERT INTO sales.recovery_uses
                (client_id,last_purchase,strategy_id,strategy_revision,seller_code,actor_user_id,rate)
                VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING client_id""",
                (client_id, last, request.strategy_id, request.revision, code, actor, policy.recovery_rate))
            used = not cur.fetchone()
        else:
            cur.execute("SELECT 1 FROM sales.recovery_uses WHERE client_id=%s AND last_purchase=%s",
                        (client_id, last))
            used = bool(cur.fetchone())
        if used:
            raise HTTPException(409, "Beneficio ya registrado para este período de inactividad.")
        return {"registered":request.confirm, "rate":policy.recovery_rate}
