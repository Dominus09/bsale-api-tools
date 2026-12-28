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
    FROM generate_series(0, %s::date - %s::date) n CROSS JOIN (VALUES (1),(6),(9),(10),(25)) k(kind)
), source AS (
    SELECT emission_date AS day, document_type_id AS kind, bsale_id, number, state, version_hash,
           total_amount AS gross, details_complete, client_id,
           CASE WHEN payload->>'netAmount' ~ '^-?[0-9]+([.][0-9]+)?$'
                THEN (payload->>'netAmount')::numeric END AS net
    FROM bsale_raw.documents
    WHERE company_id=3 AND office_id=1 AND document_type_id IN (1,6,9,10,25)
      AND emission_date BETWEEN %s AND %s AND missing_since IS NULL
), manual_review AS (
    SELECT number FROM source
    WHERE kind=10 AND state=0 GROUP BY number HAVING count(*)>1
), raw AS (
    SELECT d.*,
           CASE WHEN kind=10 AND d.state=0 AND (d.number IS NULL OR m.number IS NOT NULL)
                THEN 'review' ELSE v.disposition END AS disposition,
           d.state=0 AND (kind<>25 OR v.disposition='sale')
             AND (kind<>10 OR (d.number IS NOT NULL AND m.number IS NULL)) AS counted,
           p.document_id IS NOT NULL AND p.version_hash=d.version_hash AS matched,
           p.document_id IS NOT NULL AND p.version_hash IS DISTINCT FROM d.version_hash AS stale,
           p.report_gross, p.report_net,
           CASE WHEN kind=9 AND (n.price_adjustment OR n.edit_texts) THEN 0
                WHEN kind=9 AND n.price_adjustment IS NULL THEN NULL
                ELSE l.units END AS units,
           kind=9 AND (n.price_adjustment OR n.edit_texts) AS corrected
    FROM source d
    LEFT JOIN manual_review m ON d.kind=10 AND m.number=d.number
    LEFT JOIN bsale_raw.sales_report_precision p ON p.company_id=3 AND p.office_id=1
        AND p.document_id=d.bsale_id
    LEFT JOIN bsale_raw.bc_voucher_status v ON kind=25 AND v.bsale_id=d.bsale_id
    LEFT JOIN bsale_raw.sales_nc_flags n ON kind=9 AND n.company_id=3 AND n.office_id=1
        AND n.document_id=d.bsale_id AND n.version_hash=d.version_hash
    LEFT JOIN LATERAL (
        SELECT CASE WHEN count(*)=count(quantity) THEN sum(quantity) END AS units
        FROM bsale_raw.document_details WHERE company_id=3 AND document_id=d.bsale_id
    ) l ON true
), amounts AS (
    SELECT day,kind,count(*) AS stored,count(*) FILTER (WHERE counted) AS docs,
           sum(units) FILTER (WHERE counted) AS units,
           count(*) FILTER (WHERE counted AND units IS NULL) AS unknown_units,
           count(*) FILTER (WHERE counted AND corrected) AS adjustments,
           count(*) FILTER (WHERE disposition='linked') AS linked,
           count(*) FILTER (WHERE disposition='review') AS review,
           sum(gross) FILTER (WHERE counted) AS gross, sum(net) FILTER (WHERE counted) AS net,
           sum(CASE WHEN matched THEN report_gross ELSE gross END) FILTER (WHERE counted) AS commercial_gross,
           sum(CASE WHEN matched THEN report_net ELSE net END) FILTER (WHERE counted) AS commercial_net,
           count(*) FILTER (WHERE counted AND matched) AS precision_docs,
           count(*) FILTER (WHERE counted AND stale) AS stale_precision,
           count(*) FILTER (WHERE counted AND net IS NULL) AS missing_net,
           count(*) FILTER (WHERE counted AND gross IS NULL) AS missing_gross,
           count(*) FILTER (WHERE details_complete IS NOT TRUE) AS incomplete,
           array_agg(number ORDER BY number) FILTER (WHERE disposition='review'
               OR (counted AND units IS NULL)) AS pending_numbers,
           array_agg(number ORDER BY number) FILTER (WHERE counted AND gross=0) AS zeros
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
    WHERE w.company_id=3 AND w.office_id=1 AND w.document_type_id IN (1,6,9,10,25)
      AND w.emission_date BETWEEN %s AND %s GROUP BY w.id
)
SELECT s.day,s.kind,w.status,w.expected_count AS expected,
       COALESCE(w.completed_at,w.manifest_checked_at) AS checked,
       COALESCE(a.stored,0) AS stored,COALESCE(a.docs,0) AS docs,
       CASE WHEN a.missing_gross>0 THEN NULL ELSE COALESCE(a.gross,0) END AS gross,
       CASE WHEN a.missing_net>0 THEN NULL ELSE COALESCE(a.net,0) END AS net,
       CASE WHEN a.missing_gross>0 THEN NULL ELSE COALESCE(a.commercial_gross,0) END AS commercial_gross,
       CASE WHEN a.missing_net>0 THEN NULL ELSE COALESCE(a.commercial_net,0) END AS commercial_net,
       COALESCE(a.precision_docs,0) AS precision_docs,COALESCE(a.stale_precision,0) AS stale_precision,
       COALESCE(a.units,0) AS units,COALESCE(a.unknown_units,0) AS unknown_units,
       COALESCE(a.linked,0) AS linked,COALESCE(a.review,0) AS review,
       COALESCE(a.adjustments,0) AS adjustments,a.pending_numbers,a.zeros,COALESCE(a.incomplete,0) AS incomplete,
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
        rows = cur.fetchall()
        # Candidates from the company catalog only. Never enable a type
        # automatically or imply that a sale exists at this office.
        cur.execute("""SELECT bsale_id AS id, trim(payload->>'name') AS name
            FROM bsale_raw.document_types
            WHERE company_id=3 AND missing_since IS NULL AND payload->>'state'='0'
              AND payload->>'use'='0' AND payload->>'isSalesNote' IN ('0','false')
              AND bsale_id NOT IN (1,6,9,10,25) ORDER BY bsale_id""")
        return {"today": today, "start": START, "rows": rows, "untracked_types": cur.fetchall()}


@router.get("/analytics/sales-control")
def control(response: Response, user: dict = Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    with closing(get_connection()) as conn, conn:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            cur.execute("SET LOCAL statement_timeout='15s'")
            sales_journey._scope(cur, sales_journey.uid(user), seller=False)
        return snapshot(conn, sales_journey.today())
