"""Owner-maintained route exceptions and permanent SKU group. No Bsale writes."""
from datetime import date
from typing import Literal

from fastapi import HTTPException
from psycopg2.extras import Json
from pydantic import BaseModel, ConfigDict, Field, model_validator
from backend.services import sales_journey as j


class Target(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: int = Field(strict=True, gt=0)
    revision: int = Field(strict=True, ge=0)


class Change(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    targets: list[Target] = Field(min_length=1, max_length=500)
    field: Literal["mode","restriction","joker","sec","stop_special"]
    value: str
    reason: str = Field(default="",max_length=180)
    start: date | None = None
    end: date | None = None

    @model_validator(mode="after")
    def verify(self):
        options = {"mode":{"boxes","sacks","packs","flour","bottles","pending"},
                   "restriction":{"total","volume","off"},"joker":{"on","off"}}
        if self.field=="sec" and self.value.isascii() and self.value.isdecimal() and 1<=len(self.value)<=4 and int(self.value)>0 and len(self.targets)==1:
            return self
        options.update(sec=set(),stop_special={"off"})
        if len({t.id for t in self.targets})!=len(self.targets) or self.value not in options[self.field]:
            raise ValueError("Selección inválida.")
        if self.field=="restriction" and self.value!="off" and not self.reason:
            raise ValueError("Indica el motivo del bloqueo.")
        if self.field=="joker" and self.value=="on" and not (self.start and self.end and self.start<=self.end):
            raise ValueError("Indica inicio y término del comodín.")
        if self.end and self.end<j.today():
            raise ValueError("La fecha de término ya pasó.")
        return self


def ready(cur):
    cur.execute("SELECT to_regclass('sales.route_variants') IS NOT NULL AS installed")
    return cur.fetchone()["installed"]


def attach(cur, items, day):
    if not items or not ready(cur):
        return
    cur.execute("""SELECT v.id,CASE WHEN v.master_sec IS NOT DISTINCT FROM r.confirmed_sec OR v.master_id IS NULL THEN coalesce(r.confirmed_sec,v.sec) ELSE v.sec END AS sec,
                   v.conflict AND (r.confirmed_sec IS NULL OR (v.master_id IS NOT NULL AND v.master_sec IS DISTINCT FROM r.confirmed_sec)) AS conflict,r.special_min,r.special_rate,r.special_box,coalesce(r.mode,'pending') AS mode,
                   CASE WHEN r.until_day IS NULL OR r.until_day >= %s THEN r.restriction END AS restriction,
                   CASE WHEN r.joker_from IS NOT NULL THEN %s BETWEEN r.joker_from AND r.joker_to END AS joker
                   FROM sales.route_variants v LEFT JOIN sales.route_rules r ON r.variant_id=v.id
                   WHERE v.id=ANY(%s)""",(day,day,[x["id"] for x in items]))
    rules={r["id"]:r for r in cur.fetchall()}
    for item in items:
        rule=rules.get(item["id"])
        if not rule:
            item.update(mode="pending", units_per_box=None)
            continue
        # The special action has its own eligibility size. It must never
        # replace the operational SEC or erase it for all ordinary variants.
        item.update(mode=rule["mode"], units_per_box=None if rule["conflict"] else rule["sec"],
                    conflict=rule["conflict"],
                    restriction=rule["restriction"], joker=rule["joker"])
        if rule["special_rate"]:
            item["special"] = dict(minimum=rule["special_min"],rate=rule["special_rate"],box=rule["special_box"])


def manage(user, change=None, sync=False):
    from backend.services.sales_publications import connection
    with connection(user) as (cur,actor,_):
        if not ready(cur):
            raise HTTPException(503,"Aplica la migración 079 en analytics.")
        added=0
        if sync or change:
            cur.execute("SELECT pg_advisory_xact_lock(5079,1)")
        if sync:
            cur.execute("SELECT sales.add_missing_route_products() AS added")
            added=cur.fetchone()["added"]
        if change:
            cur.execute("""SELECT v.id,v.master_id,r.revision,to_jsonb(r) AS previous FROM sales.route_variants v
                LEFT JOIN sales.route_rules r ON v.id=r.variant_id WHERE v.id=ANY(%s)""",
                ([t.id for t in change.targets],))
            found={x["id"]:x for x in cur.fetchall()}
            for t in change.targets:
                if t.id not in found or (found[t.id]["revision"] or 0)!=t.revision:
                    raise HTTPException(409,"El catálogo cambió. Recarga antes de guardar.")
                old=found[t.id]["previous"] or {}
                row={k:old.get(k) for k in ["mode","restriction","reason","until_day","joker_from","joker_to","confirmed_sec","special_min","special_rate","special_box"]}
                row["mode"]=row["mode"] or "pending"
                if change.field=="sec":
                    row["confirmed_sec"]=int(change.value)
                    if found[t.id]["master_id"]:
                        cur.execute("UPDATE bsale.products_master SET units_per_box=%s,updated_at=now() WHERE id=%s",
                                    (int(change.value),found[t.id]["master_id"]))
                elif change.field=="stop_special":
                    row.update(special_min=None,special_rate=None,special_box=None)
                elif change.field=="mode":
                    row["mode"]=change.value
                elif change.field=="restriction":
                    enabled=change.value!="off"
                    row.update(restriction=change.value if enabled else None,reason=change.reason if enabled else None,
                               until_day=change.end if enabled else None)
                else:
                    row.update(joker_from=change.start if change.value=="on" else None,
                               joker_to=change.end if change.value=="on" else None)
                if row["joker_from"] and row["mode"]!="boxes" and str(row["joker_to"])>=str(j.today()):
                    raise HTTPException(422,"El comodín debe ser 01 por caja. Desactívalo antes de cambiar su grupo.")
                cur.execute("""INSERT INTO sales.route_rules AS r
                    (variant_id,mode,restriction,reason,until_day,joker_from,joker_to,confirmed_sec,special_min,special_rate,special_box,actor_id)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (variant_id) DO UPDATE SET
                    mode=excluded.mode,restriction=excluded.restriction,reason=excluded.reason,
                    until_day=excluded.until_day,joker_from=excluded.joker_from,joker_to=excluded.joker_to,
                    confirmed_sec=excluded.confirmed_sec,special_min=excluded.special_min,special_rate=excluded.special_rate,special_box=excluded.special_box,
                    actor_id=excluded.actor_id,revision=r.revision+1,changed_at=now() RETURNING to_jsonb(r) AS saved""",
                    (t.id,*row.values(),actor))
                cur.execute("""INSERT INTO sales.route_rule_audit(variant_id,actor_id,before_data,after_data)
                               VALUES (%s,%s,%s,%s)""",(t.id,actor,Json(old),Json(cur.fetchone()["saved"])))
        cur.execute("""SELECT v.id,v.name,v.description,v.code,v.category,v.barcode,v.master_id,v.master_sec,
            v.source_sec,v.text_sec,CASE WHEN v.master_sec IS NOT DISTINCT FROM r.confirmed_sec OR v.master_id IS NULL THEN coalesce(r.confirmed_sec,v.sec) ELSE v.sec END AS sec,
            v.conflict AND (r.confirmed_sec IS NULL OR (v.master_id IS NOT NULL AND v.master_sec IS DISTINCT FROM r.confirmed_sec)) AS conflict,r.special_min,r.special_rate,r.special_box,coalesce(r.mode,'pending') AS mode,
            r.restriction,r.reason,r.until_day,r.joker_from,r.joker_to,coalesce(r.revision,0) AS revision
            FROM sales.route_variants v LEFT JOIN sales.route_rules r ON r.variant_id=v.id
            ORDER BY v.name,v.description,v.id""")
        return dict(items=cur.fetchall(),date=j.today(),added=added)
