"""Recovery cohorts. Attribute only a first return after a recorded conversation."""
from collections import defaultdict
from datetime import timedelta
from zoneinfo import ZoneInfo

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field

from backend.services import sales_journey as j
from backend.services.sales_client_tools import SCOPE, NET
from backend.services.sales_contacts import session
from backend.services.sales_recovery import board_data

CHILE = ZoneInfo("America/Santiago")


class Target(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: int = Field(gt=0, strict=True)
    seller: str = Field(min_length=1, max_length=100)


class Selection(BaseModel):
    model_config = ConfigDict(extra="forbid")
    items: list[Target] = Field(min_length=1, max_length=100)


def ready(db):
    db.execute("SELECT to_regclass('sales.recovery_assignments') AS ready")
    if not db.fetchone()["ready"]:
        raise HTTPException(503, "Falta aplicar la migración 081.")


def assign(user, selection):
    wanted = {r.id:r.seller for r in selection.items}
    if len(wanted) != len(selection.items):
        raise HTTPException(422, "Hay clientes repetidos.")
    with session(user, False) as (db, actor, _):
        ready(db)
        # Serialize small management batches. Recheck the current route and OC
        # after acquiring the lock so two supervisors cannot create duplicates.
        db.execute("SELECT pg_advisory_xact_lock(5081,3)")
        db.execute("""SELECT bsale_id FROM bsale.rutero WHERE company_id=3
                      AND bsale_id=ANY(%s) ORDER BY bsale_id FOR SHARE""",(list(wanted),))
        db.execute("""SELECT 1 FROM sales.recovery_assignments
            WHERE company_id=3 AND client_id=ANY(%s) AND deadline>clock_timestamp() LIMIT 1""",(list(wanted),))
        if db.fetchone():
            raise HTTPException(409, "Ya hay una asignación vigente. Actualiza el listado.")
        eligible = {r["id"]:r for r in board_data(db,j.today())["items"]}
        if any(eligible.get(cid,{}).get("seller")!=code for cid,code in wanted.items()):
            raise HTTPException(409, "Cambió la cartera o ya hay compra o pedido. Actualiza el listado.")
        db.execute("SELECT clock_timestamp() AS at")
        at = db.fetchone()["at"]
        for cid,code in wanted.items():
            row = eligible[cid]
            db.execute("""INSERT INTO sales.recovery_assignments
                (company_id,client_id,seller_code,client_name,city,last_purchase,assigned_by,assigned_at,deadline)
                VALUES (3,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (cid,code,row["name"],row["city"],row["last"],actor,at,at+timedelta(days=14)))
        return {"assigned":len(wanted)}


def evaluate(task, touches, docs, now):
    start,end = task["assigned_at"], task["deadline"]
    touches = sorted((t for t in touches if start<=t["at"]<end and t["at"]<=now),
                     key=lambda t:t["at"])
    reached = next((t for t in touches if t["status"]=="done"),None)
    first_day = start.astimezone(CHILE).date()
    last_day = min(end,now).astimezone(CHILE).date()
    sales,credits = [],[]
    ambiguous = False
    for doc in docs:
        at,day = doc["at"],doc["day"]
        if not first_day<=day<=last_day:
            continue
        if at and at.astimezone(CHILE).date()!=day:
            at=None
        if at and (at<start or at>=end or at>now):
            continue
        if doc["kind"]==9:
            credits.append(doc)
        elif not at and day in (first_day,end.astimezone(CHILE).date()):
            ambiguous = True
        else:
            sales.append((day,at,doc["net"]))
    sale = min((d for d,_,_ in sales),default=None)
    status = "expired" if now>=end else "open"
    net = None
    if sale:
        if not reached:
            status="unassisted"
        else:
            contact = reached["at"]
            contact_day = contact.astimezone(CHILE).date()
            times = [at for day,at,_ in sales if day==sale]
            if sale<contact_day or (sale==contact_day and any(t and t<=contact for t in times)):
                status="unassisted"
            elif sale==contact_day and None in times:
                ambiguous=True
            else:
                status="recovered"
    if ambiguous:
        status="review"
    if status=="recovered":
        amounts = [value for day,_,value in sales if day==sale]
        returns = [r["net"] for r in credits if r["day"]>=sale]
        if None not in amounts+returns:
            net = max(0,sum(amounts)-sum(returns))
    return dict(task, status=status, sale=sale, net=net, active=now<end,
                attempts=len(touches), reached_at=reached["at"] if reached else None,
                latest=touches[-1] if touches else None)


def tracking(user, *, management=False, days=30):
    with session(user, not management) as (db, _, code):
        ready(db)
        db.execute("SET LOCAL statement_timeout='10s'")
        db.execute("SELECT clock_timestamp() AS at")
        now = db.fetchone()["at"]
        db.execute("""SELECT a.id,a.client_id,a.seller_code AS seller,a.client_name AS name,a.city,
            a.assigned_at,a.deadline,a.last_purchase, r.bsale_id IS NOT NULL AS on_route
            FROM sales.recovery_assignments a LEFT JOIN bsale.rutero r
              ON r.company_id=a.company_id AND r.bsale_id=a.client_id AND r.activo
              AND lower(trim(r.vendedor))=a.seller_code
            WHERE a.company_id=3 AND a.assigned_at>=%s AND a.assigned_at<=%s
            AND (%s OR (a.seller_code=%s AND r.bsale_id IS NOT NULL AND a.deadline>%s))
            ORDER BY a.assigned_at DESC,a.client_name""",
            (now-timedelta(days=days),now,management,code,now))
        tasks=db.fetchall()
        if not tasks:
            return {"seller":code,"items":[]}
        ids=[t["client_id"] for t in tasks]
        since=min(t["assigned_at"] for t in tasks)
        db.execute("""SELECT client_id,seller_code,recorded_at AS at,channel,status,reason,note,follow_up
            FROM sales.recovery_contacts WHERE company_id=3 AND client_id=ANY(%s) AND recorded_at>=%s
            UNION ALL SELECT client_bsale_id,seller_code,recorded_at,'telefonico',status,NULL,NULL,NULL
            FROM sales.phone_contacts WHERE company_id=3 AND client_bsale_id=ANY(%s) AND recorded_at>=%s
            UNION ALL SELECT c.client_bsale_id,s.seller_code,a.recorded_at,c.attention_type,
                a.status,n.reason,n.note,NULL
            FROM sales.journeys s JOIN sales.journey_clients c ON c.journey_id=s.id
            JOIN sales.client_attentions a ON a.journey_client_id=c.id
            LEFT JOIN sales.attention_notes n ON n.journey_client_id=c.id
            WHERE s.company_id=3 AND c.company_id=3 AND c.client_bsale_id=ANY(%s)
              AND a.recorded_at>=%s AND s.work_date>=%s""",
            (ids,since,ids,since,ids,since,since.astimezone(CHILE).date()))
        events=defaultdict(list)
        for event in db.fetchall():
            events[event["client_id"],event["seller_code"]].append(event)
        db.execute(f"""SELECT v.client_id,v.emission_date AS day,v.document_type_id AS kind,{NET} AS net,
            CASE WHEN v.payload->>'generationDate' ~ '^[0-9]{{10}}$'
                THEN to_timestamp((v.payload->>'generationDate')::bigint) END AS at
            FROM bsale_raw.documents v WHERE {SCOPE} AND v.client_id=ANY(%s)
              AND v.emission_date BETWEEN %s AND %s""",
            (ids,since.astimezone(CHILE).date(),now.astimezone(CHILE).date()))
        documents=defaultdict(list)
        for doc in db.fetchall():
            documents[doc["client_id"]].append(doc)
        items=[evaluate(t,events[t["client_id"],t["seller"]],documents[t["client_id"]],now) for t in tasks]
        if not management:
            items=[{k:r[k] for k in ("client_id","deadline","attempts","reached_at")}
                   for r in items if r["status"]=="open"]
        return {"seller":code,"items":items}
