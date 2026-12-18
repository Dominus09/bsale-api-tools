"""Read the existing BC order mirror. No new Bsale calls or order writes."""
from contextlib import closing
from datetime import timedelta, datetime
from zoneinfo import ZoneInfo

from fastapi import HTTPException
from psycopg2 import Error as PgError
from backend.services import sales_journey as j

# Operational route codes, never PWA account IDs. Unmapped routes fail closed.
SELLERS = {"vendedor_1": 85, "vendedor_2": 80, "vendedor_3": 59, "vendedor_4": 89}

_QUERY = """
WITH daily AS (
 SELECT {dates}d.document_id,d.number,d.net_amount,d.client_id,d.last_synced_at,d.seller_id,
        count(*) OVER (PARTITION BY d.number) AS copies
 FROM distribuidora.documents d
 WHERE d.company_id=3 AND d.office_id=1 AND d.document_type_id=33
   AND d.state=0 AND d.emission_date >= %s AND d.emission_date < %s
)
SELECT d.number,d.net_amount,d.client_id,d.last_synced_at,
       CASE WHEN d.number IS NOT NULL AND d.copies=1 AND count(DISTINCT s.seller_id)=1
             AND min(s.seller_id)=d.seller_id THEN d.seller_id END AS attributed{fields}
FROM daily d LEFT JOIN distribuidora.document_sellers s USING(document_id)
GROUP BY {groups}d.document_id,d.number,d.net_amount,d.client_id,d.last_synced_at,d.seller_id,d.copies
ORDER BY d.number DESC
"""


ORDERS = _QUERY.format(dates="", fields="", groups="")
TREND = _QUERY.format(
    dates="""d.emission_date::date AS day,
    CASE WHEN d.raw_data->>'generationDate' ~ '^[0-9]{10}$'
         THEN to_timestamp((d.raw_data->>'generationDate')::bigint) AT TIME ZONE 'America/Santiago'
    END AS generated,""",
    fields=",d.day,d.generated", groups="d.day,d.generated,")


def report(user, *, management=False, period=None):
    day = j.today()
    try:
        with closing(j.get_connection()) as conn, conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            cur.execute("SET LOCAL statement_timeout = '5s'")
            actor = j.uid(user)
            j._scope(cur, actor, seller=not management)
            codes = SELLERS
            if not management:
                link = j._seller_link(cur, actor)
                if not link or link[0] not in SELLERS:
                    raise HTTPException(403, "Falta vinculación comercial.")
                codes = {link[0]: SELLERS[link[0]]}
            if management and period:
                now = datetime.now(ZoneInfo("America/Santiago"))
                start = now.date() - timedelta(days=7 + (now.weekday() if period == "week" else 0))
                cur.execute(TREND, (start, now.date() + timedelta(days=1)))
                return dashboard(cur.fetchall(), now, period == "week")
            cur.execute(ORDERS, (day, day + timedelta(days=1)))
            rows = cur.fetchall()
            result = {"date": day, "items": []}
            if management:
                result["excluded"] = sum(r[4] not in SELLERS.values() for r in rows)
            for code, seller in codes.items():
                own = [r for r in rows if r[4] == seller]
                item = {
                    "code": code, "orders": len(own),
                    "customers": len({r[2] for r in own if r[2]}),
                    "net": sum(r[1] for r in own) if all(r[1] is not None for r in own) else None,
                    "synced": max((r[3] for r in own if r[3]), default=None),
                }
                if not management:
                    item["details"] = [{"number": r[0], "net": r[1], "client": r[2]} for r in own]
                result["items"].append(item)
            return result
    except PgError:
        raise HTTPException(503, "Órdenes no disponibles. La ruta sigue activa.") from None


def metrics(rows):
    return dict(orders=len(rows), customers=len({r[2] for r in rows if r[2]}),
                net=sum(r[1] for r in rows) if all(r[1] is not None for r in rows) else None)


def dashboard(rows, now, weekly):
    day = now.date()
    start = day - timedelta(days=day.weekday() if weekly else 0)
    valid = [r for r in rows if r[4] in SELLERS.values()]
    current = [r for r in valid if start <= r[5] <= day]
    previous = [r for r in valid if start-timedelta(days=7) <= r[5] <= day-timedelta(days=7)]
    # Prior dates may have been reissued. Never discard today's series
    # because a historical order has no reliable generation hour.
    current_ok = weekly or all(r[6] and r[6].date() == day and r[6].time() <= now.time() for r in current)
    prior_day = day-timedelta(days=7)
    complete = current_ok and all(r[1] is not None and (r[5] < prior_day or
        (r[6] and r[6].date() == prior_day)) for r in previous)
    if complete:
        previous = [r for r in previous if r[5] < prior_day or r[6].time() <= now.time()]

    def series(group, first):
        if not current_ok:
            return []
        def bucket(r):
            return (r[5]-first).days if weekly else r[6].hour
        return [metrics([r for r in group if bucket(r) <= i])["net"]
                for i in range((day.weekday() if weekly else now.hour)+1)]

    def ranking_item(code, seller):
        own = [r for r in current if r[4] == seller]
        latest_day = max((r[5] for r in own), default=None)
        times = [r[6] for r in own if r[5] == latest_day]
        # A reissue or missing generation time on the latest day makes
        # the last OC ambiguous. Sync time is never a substitute.
        last = None
        if times and all(t and t.date() == latest_day and
                         (latest_day < day or t.time() <= now.time()) for t in times):
            last = max(times).strftime("%d/%m %H:%M" if weekly else "%H:%M")
        return dict(code=code, last_order=last, **metrics(own))

    return dict(date=day, cut=now.strftime("%H:%M"), complete=complete,
                excluded=sum(start <= r[5] <= day and r[4] not in SELLERS.values() for r in rows),
                totals=metrics(current), trend=series(current, start),
                previous=series(previous, start-timedelta(days=7)) if complete and previous else [],
                items=[ranking_item(code, seller) for code, seller in SELLERS.items()])
