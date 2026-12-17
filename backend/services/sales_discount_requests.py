"""Invoice-only exceptions for one seller, customer, day and exact BC proposal."""
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
import re
import unicodedata
from uuid import UUID

from fastapi import HTTPException
from psycopg2 import Error as PgError
from psycopg2.extras import Json
from pydantic import BaseModel, ConfigDict, Field, model_validator

from backend.services import sales_journey as journey
from backend.services.sales_client_tools import CITY, NAME
from backend.services.sales_publications import connection, DiscountPolicy, effective


class Item(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    id: int = Field(gt=0, le=9007199254740991)
    count: int = Field(gt=0, le=999999)
    excluded: bool
    eligible: int = Field(ge=0, le=999999)
    rate: int = Field(ge=0, le=99)
    requested: int = Field(ge=0, le=99)
    price: float = Field(gt=0, allow_inf_nan=False)
    net: float | None = Field(default=None, gt=0, allow_inf_nan=False)


class Proposal(BaseModel):
    model_config = ConfigDict(extra="forbid")
    client_id: int = Field(strict=True, gt=0, le=9007199254740991)
    strategy_id: int = Field(strict=True, gt=0, le=9007199254740991)
    revision: int = Field(strict=True, gt=0, le=2147483647)
    day: date
    store: str = Field(max_length=100)
    payment: str = Field(max_length=60)
    delivery: date | None
    invoice: bool = Field(strict=True)
    island: bool = Field(strict=True)
    lines: list[Item] = Field(min_length=1, max_length=500)

    @model_validator(mode="after")
    def check(self):
        if not self.invoice or len({line.id for line in self.lines}) != len(self.lines):
            raise ValueError("Se requiere factura y una línea por variante.")
        if self.delivery and self.delivery < self.day:
            raise ValueError("Revisa la fecha de entrega.")
        return self


def _conflict():
    raise HTTPException(409, "Cambió el pedido, la matriz, el precio o el stock. Actualiza y vuelve a solicitar.")


def _fold(value):
    return "".join(c for c in unicodedata.normalize("NFD", (value or "").strip().lower())
                   if not unicodedata.combining(c))


def _words(value):
    return re.sub(r"[^a-z0-9]+", " ", _fold(value)).strip()


def _ml(text):
    m = re.search(r"\b(\d+(?:[.,]\d+)?)\s*(cc|ml|lt|l|litros?)\b", text)
    return float(m[1].replace(",", ".")) * (1000 if m[2].startswith("l") else 1) if m else None


def _format(label):
    text = _fold(label)
    count = re.search(r"[x×]\s*(\d+)\s*$", text)
    return _words(re.split(r"\b\d", text)[0]), _ml(text), int(count[1]) if count else 0


# Keep these rules equivalent to productLine / orderCatalog. A discrepancy with
# the submitted quantities or rates rejects the whole request.
def _group(row, p):
    name = _words(row["name"])
    desc = _fold(row["description"])
    text = _fold(row["name"]) + " " + desc
    cat = _words(row["category"])
    title = _words(text)
    box = row["units_per_box"] or 0
    if not name or re.search(r"\b(ofertas?|remates?|promo(?:cion(?:es)?)?|sin (?:descuento|dcto)|excluid[oa]s?|combo)\b", cat+" "+title):
        return None, 0
    mode = row.get("mode")
    if mode:
        if row.get("restriction")=="total" or row.get("conflict") or mode=="pending":
            return None,0
        if mode=="boxes" and row.get("joker") and not row.get("restriction"):
            return "bonus",box
        if mode!="boxes" or getattr(p,"actions",None) or row.get("special") or row.get("restriction") or not p.volume_enabled:
            return {"packs":("packs",1),"bottles":("bottles",1),"flour":("flour",1),
                    "sacks":("boxes",1),"boxes":("boxes",box)}.get(mode,(None,0))
    key, size, n = _format(p.bonus_label)
    sec = re.search(r"\bsec\s*(\d+)", text)
    def tokens(s):
        return sorted(t for t in s.split() if t != "lata")
    if (not mode and key and n and size and tokens(name) == tokens(key) and _ml(text) == size
            and (not sec or int(sec[1]) == n)
            and not re.search(r"\b(packs?|maletas?|remates?|ofertas?|promo(?:cion(?:es)?)?|sin (?:descuento|dcto)|combos?|botellas?|retornable|display)\b|\+|[x×]\s*\d+", text+" "+cat)):
        if box == n or (row["units_per_box"] is None and re.search(r"\(sec\s*"+str(n)+r"\)\s*$", desc)):
            return "bonus", n
        return None, 0
    if not mode and key and re.sub(r"\s+lata$", "", key) in title:
        return None, 0
    beer = cat in ("cerveza", "cervezas")
    if not mode and re.search(r"\b(packs?|maletas?|displays?)\b", title):
        if beer and re.search(r"\b(?:pack|maleta|x)\s*(?:x\s*)?(?:12|18|24)\b", title):
            return "packs", 1
        return None, 0
    key, size, n = _format(p.volume_label)
    variant = getattr(p, "volume_variant", None)
    if variant and row.get("id") == variant:
        return ("volume", box) if box == p.volume_box else (None, 0)
    if not variant and p.volume_enabled and name == key and size and size == _ml(text):
        if (n and n == box and (not sec or int(sec[1]) == n) and not re.search(r"(?:x|×)\s*\d+|\+", text)
                and not re.sub(r"\b(?:desechable|botella|cc|ml|sec|\d+)\b", "", _words(desc)).strip()):
            return "volume", n
        return None, 0
    if mode=="boxes":
        return "boxes",box
    if cat in ("harina", "harinas"):
        return None, 0
    if (beer or re.fullmatch(r"abarrotes|bebidas?|aguas?|jugos?|energeticas?|espumantes?|sidras?|granadinas?", cat)
            or re.search(r"\b(tetra|garrafas?|botellon|sidra|granadina)\b", title)):
        return "boxes", box
    if (187 <= (_ml(text) or 0) <= 1500 and not re.search(r"\b(ice|lata)\b", title)
            and re.fullmatch(r"vinos?|licores?|piscos?|whisk[ey]+|ron|vodka|gin|tequila", cat)):
        return "bottles", 1
    return None, 0


def _amount(price, count, eligible, rate):
    return int((Decimal(price) * (100*count-eligible*rate) / 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _calculate(items, products, p):
    counts = dict(boxes=0, packs=0, volume=0, bonus=0, bottles=0, flour=0)
    entries = []
    for item in items:
        row = products.get(item.id)
        if (not row or (row["stock"] or 0) < item.count or not row["price"]
                or float(row["price"]) != item.price
                or (float(row["net"]) if row["net"] and row["net"] > 0 else None) != item.net):
            _conflict()
        group, factor = (None, 0) if item.excluded else _group(row, p)
        n = item.count // factor if factor > 0 else 0
        if group:
            counts[group] += n
        entries.append((item, row, group, 0 if row.get("restriction")=="volume" else n*factor))
    if max(counts.values()) > 99999 or p.seller_cap != 8:
        _conflict()

    def tier(n, minima):
        base = sum(n >= minimum for minimum in minima)
        return base + int(0 < base <= len(p.bonus) and counts["bonus"] >= p.bonus[base-1])

    boxes = tier(counts["boxes"]+counts["packs"]+counts["volume"], p.boxes)
    special = p.volume_enabled and counts["volume"] >= p.volume_min
    rates = {"boxes": boxes, "packs": min(8, p.pack_cap, boxes), "volume": max(p.volume_rate, boxes) if special else boxes,
             "bottles": tier(counts["bottles"], p.bottles),
             "flour":sum(counts["flour"]>=n for n in p.flour)}
    lines = []
    for item, row, group, eligible in entries:
        requested = rates.get(group, 0) if eligible else 0
        exempt = group == "volume" and special and requested == p.volume_rate and requested not in (9, 10)
        deal = row.get("special") or next((a for a in getattr(p,"actions",[]) if a["variant"]==item.id),None)
        if (deal and group=="boxes" and row.get("mode")=="boxes" and eligible and
                row["units_per_box"]==deal["box"] and eligible>=deal["minimum"]*deal["box"]):
            requested=max(requested,deal["rate"])
            exempt=requested>10 and requested==deal["rate"]
        authorized = requested if exempt else min(requested, 8)
        if (not exempt and requested > 10) or (item.eligible, item.rate, item.requested) != (eligible, authorized, requested):
            _conflict()
        lines.append(dict(id=item.id, name=row["name"], description=row["description"], code=row["code"],
                          count=item.count, eligible=eligible, rate=authorized, requested=requested,
                          box=row["units_per_box"], price=float(row["price"]),
                          base=_amount(row["price"], item.count, eligible, authorized),
                          gross=_amount(row["price"], item.count, eligible, requested),
                          net=_amount(row["net"], item.count, eligible, requested) if item.net else None))
    if not any(r["requested"] > r["rate"] for r in lines):
        _conflict()
    return dict(lines=lines, base=sum(r["base"] for r in lines), gross=sum(r["gross"] for r in lines),
                net=sum(r["net"] for r in lines) if all(r["net"] is not None for r in lines) else None)


def _snapshot(cur, actor, code, body):
    if body.day != journey.today():
        _conflict()
    cur.execute(f"""SELECT {NAME} AS customer, {CITY} AS city, v.nombre AS seller
                   FROM bsale.rutero r
                   JOIN sales.seller_links l ON l.seller_code=%s AND l.user_id=%s
                   JOIN bsale.vendedores_app v ON v.codigo=l.seller_code AND v.activo AND v.tipo_usuario='vendedor'
                   JOIN bsale.users u ON u.id=l.user_id AND u.active
                   WHERE r.company_id=3 AND r.activo AND lower(trim(r.vendedor))=l.seller_code
                   AND r.bsale_id=%s FOR SHARE OF l,r""", (code, actor, body.client_id))
    customer = cur.fetchone()
    if not customer:
        raise HTTPException(404, "El cliente no pertenece a la cartera activa.")
    if (_fold(customer["city"]) == "melinka") != body.island:
        _conflict()
    cur.execute("""SELECT policy FROM sales.strategies WHERE id=%s AND revision=%s AND status='published'
                AND %s BETWEEN starts_on AND ends_on AND policy->>'seller_cap' IS NOT NULL
                AND (cardinality(seller_codes)=0 OR %s=ANY(seller_codes)) FOR SHARE""",
                (body.strategy_id, body.revision, body.day, code))
    strategy = cur.fetchone()
    if not strategy:
        _conflict()
    cur.execute("""SELECT policy->'action' AS action FROM sales.strategies WHERE status='published'
                AND policy ? 'action' AND %s BETWEEN starts_on AND ends_on
                AND (cardinality(seller_codes)=0 OR %s=ANY(seller_codes)) FOR SHARE""", (body.day,code))
    actions=[x["action"] for x in cur.fetchall()]
    combined=effective(strategy["policy"],actions[0] if actions else None)
    policy = DiscountPolicy.model_validate(strategy["policy"]).model_copy(update={**combined,"actions":actions})
    cur.execute("""SELECT v.bsale_id AS id,p.name,v.description,v.code,t.name AS category,v.units_per_box,
            vp.variant_value_with_taxes AS price,vp.variant_value AS net,s.quantity_available AS stock
        FROM bsale.variants v
        JOIN bsale.products p ON p.company_id=3 AND p.bsale_id=v.product_id
        JOIN bsale_raw.variants rv ON rv.company_id=3 AND rv.bsale_id=v.bsale_id AND rv.state=0 AND rv.missing_since IS NULL
        LEFT JOIN bsale.product_types t ON t.company_id=3 AND t.bsale_id=p.product_type_id
        JOIN bsale_raw.variant_prices vp ON vp.company_id=3 AND vp.variant_id=v.bsale_id
            AND vp.price_list_id=%s AND vp.missing_since IS NULL
            AND vp.api_fetched_at BETWEEN now()-interval '24 hours' AND now()
        JOIN bsale_raw.price_lists pl ON pl.company_id=3 AND pl.bsale_id=vp.price_list_id
            AND pl.state=0 AND pl.missing_since IS NULL
        JOIN bsale_raw.stocks s ON s.company_id=3 AND s.office_id=1 AND s.variant_id=v.bsale_id
            AND s.api_fetched_at BETWEEN now()-interval '2 hours' AND now()
        WHERE v.company_id=3 AND v.bsale_id=ANY(%s)""",
        (16 if body.island else 13, [i.id for i in body.lines]))
    records = cur.fetchall()
    from backend.services.route_rules import attach
    attach(cur,records,body.day)
    if len(records) != len(body.lines):
        _conflict()
    return {**customer, **_calculate(body.lines, {r["id"]: r for r in records}, policy)}


def _ready(cur):
    cur.execute("SELECT to_regclass('sales.discount_requests') IS NOT NULL AS ready")
    if not cur.fetchone()["ready"]:
        raise HTTPException(409, "Falta habilitar las autorizaciones de descuentos (077).")


def _public(row):
    # Never include manager-only margins, other accounts, or unapproved prices in the response.
    return {"ticket": str(row["ticket"]), "status": row["status"],
            "gross": row["quote"]["gross"] if row["status"] == "approved" else row["quote"]["base"]}


def seller_ticket(user, ticket: UUID, body: Proposal, *, create=False):
    with connection(user, seller=True) as (cur, actor, code):
        _ready(cur)
        quote = _snapshot(cur, actor, code, body)
        payload = body.model_dump(mode="json")
        if create:
            cur.execute("""INSERT INTO sales.discount_requests
                (ticket,work_day,seller_code,seller_user_id,client_id,strategy_id,revision,proposal,quote)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (ticket) DO NOTHING""",
                (str(ticket), body.day, code, actor, body.client_id, body.strategy_id, body.revision,
                 Json(payload), Json(quote)))
        cur.execute("""SELECT ticket,status,proposal,quote,cancelled_at FROM sales.discount_requests
            WHERE ticket=%s AND seller_user_id=%s AND seller_code=%s FOR SHARE""", (str(ticket), actor, code))
        saved = cur.fetchone()
        if not saved or saved["cancelled_at"] or saved["proposal"] != payload or saved["quote"] != quote:
            _conflict()
        return _public(saved)


def cancel(user, ticket: UUID):
    with connection(user, seller=True) as (cur, actor, code):
        _ready(cur)
        cur.execute("""UPDATE sales.discount_requests SET cancelled_at=clock_timestamp(),
                   status=CASE WHEN status='pending' THEN 'cancelled' ELSE status END
                   WHERE ticket=%s AND seller_user_id=%s AND seller_code=%s AND cancelled_at IS NULL""",
                    (str(ticket), actor, code))
        return {"cancelled": True}


def _costs(cur, ids):
    # Some installations lack a cost mirror. Missing values must not imply a zero cost.
    cur.execute("SAVEPOINT optional_costs")
    try:
        cur.execute("""SELECT variant_id, average_cost_net FROM bsale.variant_cost
                   WHERE company_id=3 AND variant_id=ANY(%s) AND average_cost_net>0""", (list(ids),))
        return {r["variant_id"]: r["average_cost_net"] for r in cur.fetchall()}
    except PgError:
        cur.execute("ROLLBACK TO SAVEPOINT optional_costs")
        return {}
    finally:
        cur.execute("RELEASE SAVEPOINT optional_costs")


def queue(user):
    with connection(user) as (cur, _, __):
        _ready(cur)
        cur.execute("""SELECT ticket,client_id,requested_at,quote,status,decided_at,decided_by,
                       proposal->>'store' AS store,proposal->>'payment' AS payment,proposal->>'delivery' AS delivery,
                       proposal->'island' AS island
                       FROM sales.discount_requests WHERE work_day=%s AND cancelled_at IS NULL
                       ORDER BY (status='pending') DESC,requested_at DESC""", (journey.today(),))
        items = cur.fetchall()
        costs = _costs(cur, {line["id"] for item in items for line in item["quote"]["lines"]}) if items else {}
        for item in items:
            q = item["quote"]
            lines = q["lines"]
            item["margin"] = None
            if q["net"] and all(line["id"] in costs for line in lines):
                total = sum(costs[line["id"]]*line["count"] for line in lines)
                item["margin"] = round(100*(q["net"]-total)/q["net"], 2)
        return {"items": items}


def decide(user, ticket: UUID, approve: bool):
    with connection(user) as (cur, actor, _):
        _ready(cur)
        cur.execute("""SELECT * FROM sales.discount_requests WHERE ticket=%s AND work_day=%s
                     AND cancelled_at IS NULL FOR UPDATE""", (str(ticket), journey.today()))
        row = cur.fetchone()
        if not row or row["status"] != "pending":
            raise HTTPException(409, "La solicitud ya fue resuelta, cambió o venció.")
        if actor == row["seller_user_id"]:
            raise HTTPException(403, "No puedes autorizar tu propia propuesta.")
        if approve:
            quote = _snapshot(cur, row["seller_user_id"], row["seller_code"], Proposal.model_validate(row["proposal"]))
            if quote != row["quote"]:
                _conflict()
        status = "approved" if approve else "rejected"
        cur.execute("""UPDATE sales.discount_requests SET status=%s,decided_by=%s,decided_at=clock_timestamp()
                    WHERE ticket=%s""", (status, actor, str(ticket)))
        return {"status": status}
