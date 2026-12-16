"""BC commercial publications, no Bsale writes and no external image URLs."""
import base64
import binascii
from contextlib import closing, contextmanager
from datetime import date, timedelta
from typing import Literal

from fastapi import HTTPException
from psycopg2 import Error as PgError
from psycopg2.extras import Json, RealDictCursor
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from backend.services import sales_journey as j
from backend.services.sales_orders import SELLERS

class Strategy(BaseModel):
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

STRATEGY_FIELDS="id,title,description,flyer,starts_on,ends_on,seller_codes,highlighted,status,revision,updated_at"
def strategies(user):
    with connection(user) as (cur,_,__):
        cur.execute(f"SELECT {STRATEGY_FIELDS} FROM sales.strategies ORDER BY ends_on DESC,id DESC")
        return {"items":cur.fetchall(),"date":j.today()}

def save_strategy(user, body, ident=None):
    with connection(user) as (cur,actor,_):
        params=(body.title,body.description,body.flyer,body.starts_on,body.ends_on,body.seller_codes,body.highlighted,body.status,actor)
        if ident is None:
            if body.revision!=0:
                raise HTTPException(409,"Revisa la versión.")
            cur.execute(f"""INSERT INTO sales.strategies (title,description,flyer,starts_on,ends_on,seller_codes,highlighted,status,actor_user_id)
              VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING {STRATEGY_FIELDS}""",params)
        else:
            cur.execute(f"""UPDATE sales.strategies SET title=%s,description=%s,flyer=%s,starts_on=%s,ends_on=%s,seller_codes=%s,
              highlighted=%s,status=%s,actor_user_id=%s,revision=revision+1,updated_at=clock_timestamp()
              WHERE id=%s AND revision=%s RETURNING {STRATEGY_FIELDS}""",(*params,ident,body.revision))
        row=cur.fetchone()
        if not row:
            raise HTTPException(409,"Otra sesión modificó esta estrategia. Recarga antes de guardar.")
        return row

def monday(day):
    return day-timedelta(days=day.weekday())

def focus_row(cur,week):
    cur.execute("SELECT week_start,items,revision FROM sales.weekly_focus WHERE week_start=%s",(week,))
    return cur.fetchone() or {"week_start":week,"items":[],"revision":0}

PRODUCTS="""SELECT v.bsale_id AS id,p.name,v.description,v.bar_code,t.name AS category
 FROM bsale.variants v JOIN bsale.products p ON p.company_id=3 AND p.bsale_id=v.product_id
 JOIN bsale_raw.variants rv ON rv.company_id=3 AND rv.bsale_id=v.bsale_id
 LEFT JOIN bsale.product_types t ON t.company_id=3 AND t.bsale_id=p.product_type_id
 WHERE v.company_id=3 AND rv.state=0 AND rv.missing_since IS NULL"""

def products(user,q):
    with connection(user) as (cur,_,__):
        cur.execute(PRODUCTS+" AND concat_ws(' ',p.name,v.description,v.bar_code) ILIKE %s ORDER BY p.name,v.description,v.bsale_id LIMIT 40",("%"+q.strip()+"%",))
        return {"items":cur.fetchall()}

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
        items=cur.fetchall()
        return {"seller":code,"date":day,"strategies":items,"focus":enrich(cur,focus_row(cur,monday(day)))}
