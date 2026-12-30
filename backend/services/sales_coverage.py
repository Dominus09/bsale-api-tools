"""ERP-only planning. The cutoff dates the purchases, not the current route."""
from collections import defaultdict
from contextlib import closing
from datetime import date, timedelta

from fastapi import HTTPException
from psycopg2 import Error as PgError
from psycopg2.extras import RealDictCursor

from backend.services import sales_journey as journey
from backend.services.sales_client_tools import CITY, NAME
from backend.services.sales_contacts import national
from backend.utils.rutero_dia_sql import SQL_DIA_OPERATIVO_R


CLIENTS = f"""
    SELECT r.bsale_id AS id, {NAME} AS name, trim(coalesce({CITY},'')) AS city,
           coalesce(trim(r.address),'') AS address, {SQL_DIA_OPERATIVO_R} AS day,
           coalesce(r.tipo_atencion='telefonico',false) AS phone_only,
           coalesce(e.phone,r.phone) AS phone
    FROM bsale.rutero r
    LEFT JOIN LATERAL (
        SELECT x.overrides->>'phone' AS phone FROM sales.contact_edits x
        WHERE x.company_id=r.company_id AND x.client_id=r.bsale_id
        ORDER BY x.version DESC LIMIT 1
    ) e ON true
    WHERE r.company_id=3 AND r.activo AND r.bsale_id>0 AND lower(trim(r.vendedor))=%s
    ORDER BY city, name, id
"""

# Detect duplicate manual folios across BC before filtering by client.
SALES = """
    WITH manual_review AS (
        SELECT number FROM bsale_raw.documents
        WHERE company_id=3 AND office_id=1 AND state=0 AND missing_since IS NULL
          AND document_type_id=10 AND emission_date BETWEEN %(start)s AND %(cutoff)s
        GROUP BY number HAVING count(*)>1
    )
    SELECT d.client_id, d.emission_date, d.bsale_id,
           d.document_type_id AS kind, d.total_amount>0 AS positive,
           coalesce(p.report_net, CASE WHEN d.payload->>'netAmount' ~ '^-?[0-9]+([.][0-9]+)?$'
                    THEN (d.payload->>'netAmount')::numeric END) AS net,
           d.document_type_id=10 AND (d.number IS NULL OR m.number IS NOT NULL) AS ambiguous
    FROM bsale_raw.documents d
    LEFT JOIN manual_review m ON d.document_type_id=10 AND m.number=d.number
    LEFT JOIN bsale_raw.sales_report_precision p ON p.company_id=3 AND p.office_id=1
        AND p.document_id=d.bsale_id AND p.version_hash=d.version_hash
    WHERE d.company_id=3 AND d.office_id=1 AND d.state=0 AND d.missing_since IS NULL
      AND d.emission_date BETWEEN %(start)s AND %(cutoff)s
      AND d.document_type_id IN (1,6,9,10,25) AND d.client_id=ANY(%(clients)s)
"""

WINDOWS = """
    SELECT count(*) FILTER (WHERE core=3) AS closed,
           count(*) FILTER (WHERE extra=2) AS supplementary
    FROM (
        SELECT emission_date,
               count(DISTINCT document_type_id) FILTER (WHERE document_type_id IN (1,6,9)) AS core,
               count(DISTINCT document_type_id) FILTER (WHERE document_type_id IN (10,25)) AS extra
        FROM bsale_raw.sales_sync_windows
        WHERE company_id=3 AND office_id=1 AND status='complete'
          AND emission_date BETWEEN %s AND %s
        GROUP BY emission_date
    ) w
"""


def _purchases(db, clients, start, cutoff):
    db.execute(SALES, dict(clients=clients, start=start, cutoff=cutoff))
    docs = db.fetchall()
    # The fiscal linkage view checks earlier and later months. Avoid its cost
    # when this portfolio has no vouchers.
    vouchers = [d["bsale_id"] for d in docs if d["kind"] == 25]
    states = {}
    if vouchers:
        db.execute("""SELECT bsale_id,disposition FROM bsale_raw.bc_voucher_status
                      WHERE bsale_id=ANY(%s)""", (vouchers,))
        states = {v["bsale_id"]: v["disposition"] for v in db.fetchall()}
    dates = defaultdict(set)
    net = dict.fromkeys(clients, 0)
    resolved = True
    for doc in docs:
        client = doc["client_id"]
        status = states.get(doc["bsale_id"]) if doc["kind"] == 25 else "sale"
        if status == "linked":
            continue
        if doc["ambiguous"] or status != "sale":
            resolved = False
            net[client] = None
            continue
        credit = doc["kind"] == 9
        if not credit and doc["positive"]:
            dates[client].add(doc["emission_date"])
        if doc["net"] is None:
            net[client] = None
        elif net[client] is not None:
            net[client] += -doc["net"] if credit else doc["net"]
    return dates, net, resolved


def _read(db, seller, start, cutoff, today):
    db.execute("""SELECT 1 FROM bsale.vendedores_app
                  WHERE codigo=%s AND activo AND tipo_usuario='vendedor'""", (seller,))
    if not db.fetchone():
        raise HTTPException(404, "Vendedor no disponible.")
    through = min(cutoff, today - timedelta(days=1))
    expected = (through - start).days + 1
    db.execute(WINDOWS, (start, through))
    coverage = db.fetchone()
    db.execute(CLIENTS, (seller,))
    items = db.fetchall()
    dates, net, resolved = _purchases(db, [item["id"] for item in items], start, cutoff)
    recent = cutoff - timedelta(days=29)
    for item in items:
        sold = sorted(dates[item["id"]], reverse=True)
        item.update(
            has_phone=bool(national(item.pop("phone"))), net=net[item["id"]],
            days=len(sold), months=len({(d.year, d.month) for d in sold}),
            days30=sum(d >= recent for d in sold),
            last=sold[0] if sold else None,
            previous=sold[1] if len(sold) > 1 else None,
        )
    return dict(seller=seller, start=start, cutoff=cutoff, in_progress=cutoff == today,
                expected=expected, closed=coverage["closed"],
                supplementary_complete=resolved and coverage["supplementary"] == expected,
                items=items)


def report(user, seller, cutoff=None):
    today = journey.today()
    cutoff = cutoff or today
    if cutoff > today or cutoff < date(1, 4, 1):
        raise HTTPException(422, "Revisa la fecha de corte. Puede ser hasta hoy.")
    # Current calendar month to cutoff, plus three complete calendar months.
    start = cutoff.replace(day=1)
    for _ in range(3):
        start = (start - timedelta(days=1)).replace(day=1)
    actor = journey.uid(user)
    try:
        with closing(journey.get_connection()) as conn, conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            cur.execute("SET LOCAL statement_timeout='12s'")
            journey._scope(cur, actor, seller=False)
            with conn.cursor(cursor_factory=RealDictCursor) as db:
                return _read(db, seller, start, cutoff, today)
    except PgError:
        raise HTTPException(503, "No se pudo consultar la cobertura de Bodega Central.") from None
