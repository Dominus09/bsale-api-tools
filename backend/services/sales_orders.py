"""Read the existing BC order mirror. No new Bsale calls or order writes."""
from contextlib import closing
from datetime import timedelta

from fastapi import HTTPException
from psycopg2 import Error as PgError
from backend.services import sales_journey as j

# Operational route codes, never PWA account IDs. Unmapped routes fail closed.
SELLERS = {"vendedor_1": 85, "vendedor_2": 80, "vendedor_3": 59, "vendedor_4": 89}

ORDERS = """
WITH daily AS (
 SELECT d.document_id,d.number,d.net_amount,d.client_id,d.last_synced_at,d.seller_id,
        count(*) OVER (PARTITION BY d.number) AS copies
 FROM distribuidora.documents d
 WHERE d.company_id=3 AND d.office_id=1 AND d.document_type_id=33
   AND d.state=0 AND d.emission_date >= %s AND d.emission_date < %s
)
SELECT d.number,d.net_amount,d.client_id,d.last_synced_at,
       CASE WHEN d.number IS NOT NULL AND d.copies=1 AND count(DISTINCT s.seller_id)=1
             AND min(s.seller_id)=d.seller_id THEN d.seller_id END AS attributed
FROM daily d LEFT JOIN distribuidora.document_sellers s USING(document_id)
GROUP BY d.document_id,d.number,d.net_amount,d.client_id,d.last_synced_at,d.seller_id,d.copies
ORDER BY d.number DESC
"""


def report(user, *, management=False):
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
