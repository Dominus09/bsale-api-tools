"""Gerencia BC. Read only, using the cron's emission days and manifest."""
from contextlib import closing
from datetime import date
from fastapi import APIRouter, Depends, Response
from psycopg2.extras import RealDictCursor

from backend.auth.permissions import require_management_access
from backend.db import get_connection
from backend.services import sales_journey

router = APIRouter(tags=["Control de ventas"])
START = date(2025, 1, 1)

# Reconcile both states with the inventory. Monetary totals only include active
# documents. Generate every day/type so missing downloads cannot look like zero.
SQL = """
WITH slots AS (
    SELECT %s::date + n AS day, kind
    FROM generate_series(0, %s::date - %s::date) n CROSS JOIN (VALUES (1),(6),(9)) k(kind)
), raw AS (
    SELECT emission_date AS day, document_type_id AS kind, bsale_id, number, state,
           total_amount AS gross, details_complete, client_id,
           CASE WHEN payload->>'netAmount' ~ '^-?[0-9]+([.][0-9]+)?$'
                THEN (payload->>'netAmount')::numeric END AS net
    FROM bsale_raw.documents
    WHERE company_id=3 AND office_id=1 AND document_type_id IN (1,6,9)
      AND emission_date BETWEEN %s AND %s AND missing_since IS NULL
), amounts AS (
    SELECT day,kind,count(*) AS stored,count(*) FILTER (WHERE state=0) AS docs,
           sum(gross) FILTER (WHERE state=0) AS gross, sum(net) FILTER (WHERE state=0) AS net,
           count(*) FILTER (WHERE state=0 AND net IS NULL) AS missing_net,
           count(*) FILTER (WHERE state=0 AND gross IS NULL) AS missing_gross,
           count(*) FILTER (WHERE details_complete IS NOT TRUE) AS incomplete,
           array_agg(number ORDER BY number) FILTER (WHERE state=0 AND gross=0) AS zeros
    FROM raw GROUP BY day,kind
), audit AS (
    SELECT w.id,count(*) AS listed,
           count(*) FILTER (WHERE q.status<>'complete' OR r.bsale_id IS NULL
               OR q.expected_state IS DISTINCT FROM r.state
               OR q.expected_amount IS DISTINCT FROM r.gross
               OR q.expected_client_id IS DISTINCT FROM r.client_id) AS mismatch
    FROM bsale_raw.sales_sync_windows w
    JOIN bsale_raw.sales_sync_documents q ON q.window_id=w.id AND q.active
    LEFT JOIN raw r ON r.day=w.emission_date AND r.kind=w.document_type_id AND r.bsale_id=q.document_id
    WHERE w.company_id=3 AND w.office_id=1 AND w.document_type_id IN (1,6,9)
      AND w.emission_date BETWEEN %s AND %s GROUP BY w.id
)
SELECT s.day,s.kind,w.status,w.expected_count AS expected,
       COALESCE(w.completed_at,w.manifest_checked_at) AS checked,
       COALESCE(a.stored,0) AS stored,COALESCE(a.docs,0) AS docs,
       CASE WHEN a.missing_gross>0 THEN NULL ELSE COALESCE(a.gross,0) END AS gross,
       CASE WHEN a.missing_net>0 THEN NULL ELSE COALESCE(a.net,0) END AS net,
       a.zeros,COALESCE(a.incomplete,0) AS incomplete,
       COALESCE(t.listed,0) AS listed, COALESCE(t.mismatch,0) AS mismatch
FROM slots s LEFT JOIN amounts a USING(day,kind)
LEFT JOIN bsale_raw.sales_sync_windows w ON w.company_id=3 AND w.office_id=1
    AND w.emission_date=s.day AND w.document_type_id=s.kind
LEFT JOIN audit t ON t.id=w.id
ORDER BY s.day DESC,s.kind
"""


def snapshot(conn, today):
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(SQL, (START,today,START,START,today,START,today))
        return {"today": today, "start": START, "rows": cur.fetchall()}


@router.get("/analytics/sales-control")
def control(response: Response, user: dict = Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    with closing(get_connection()) as conn, conn:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            cur.execute("SET LOCAL statement_timeout='15s'")
            sales_journey._scope(cur, sales_journey.uid(user), seller=False)
        return snapshot(conn, sales_journey.today())
