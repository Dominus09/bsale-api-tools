"""Active BC customers with an unusual drop in value or in specific variants.

One read-only snapshot for the whole route, including the data used offline.
Sales belong to the current portfolio, irrespective of who invoiced them.
"""
from collections import defaultdict
from contextlib import closing
from datetime import timedelta

from fastapi import HTTPException
from psycopg2 import Error as PgError
from psycopg2.extras import RealDictCursor

from backend.services import route_rules, sales_journey as journey
from backend.services.sales_client_tools import CITY, NAME

WINDOW = 28

# Count days with all three core types, including correctly closed empty days.
# Historical manual receipts and vouchers may still be backfilling after 084.
COVERAGE = """
    WITH coverage AS (
        SELECT emission_date,
               count(DISTINCT document_type_id) FILTER (WHERE document_type_id IN (1,6,9))=3 AS core,
               count(DISTINCT document_type_id) FILTER (WHERE document_type_id IN (10,25))=2 AS extra
        FROM bsale_raw.sales_sync_windows
        WHERE company_id=3 AND office_id=1 AND status='complete'
          AND emission_date>=%(start)s AND emission_date<%(day)s
        GROUP BY emission_date
    )
    SELECT count(*) FILTER (WHERE core AND emission_date>=%(before)s) AS closed,
           count(*) FILTER (WHERE core AND emission_date<%(before)s) AS baseline,
           count(*) FILTER (WHERE extra) AS supplementary
    FROM coverage
"""

# Resolve manual duplicates across the office, before restricting to a seller.
# 084 report amounts are unsigned, valid only for the exact document version.
DOCUMENTS = f"""
    WITH assigned AS (
        SELECT r.bsale_id AS id, {NAME} AS name, {CITY} AS city, s.codigo AS seller
        FROM bsale.rutero r JOIN bsale.vendedores_app s ON s.codigo=lower(trim(r.vendedor))
        WHERE r.company_id=3 AND r.activo AND r.bsale_id>0 AND s.activo AND s.tipo_usuario='vendedor'
          AND (%(seller)s IS NULL OR s.codigo=%(seller)s)
          AND lower(trim(coalesce({CITY},'')))<>'melinka'
    ), manual_review AS (
        SELECT number FROM bsale_raw.documents
        WHERE company_id=3 AND office_id=1 AND state=0 AND missing_since IS NULL
          AND document_type_id=10 AND emission_date>=%(start)s AND emission_date<%(day)s
        GROUP BY number HAVING count(*)>1
    )
    SELECT a.*, d.bsale_id AS doc, d.emission_date AS sold, d.document_type_id AS kind,
           d.document_type_id=10 AND (d.number IS NULL OR m.number IS NOT NULL) AS ambiguous,
           coalesce(p.report_net, CASE WHEN d.payload->>'netAmount' ~ '^-?[0-9]+([.][0-9]+)?$'
                    THEN (d.payload->>'netAmount')::numeric END) AS net
    FROM assigned a JOIN bsale_raw.documents d ON d.client_id=a.id
    LEFT JOIN manual_review m ON d.document_type_id=10 AND d.number=m.number
    LEFT JOIN bsale_raw.sales_report_precision p ON p.company_id=3 AND p.office_id=1
      AND p.document_id=d.bsale_id AND p.version_hash=d.version_hash
    WHERE d.company_id=3 AND d.office_id=1 AND d.state=0 AND d.missing_since IS NULL
      AND d.document_type_id IN (1,6,9,10,25)
      AND d.emission_date>=%(start)s AND d.emission_date<%(day)s
"""

# A price/text correction changes the customer's net, never units. Missing
# detail, an unmatched version or a pending NC must not manufacture a lost SKU.
PRODUCTS = """
    WITH lines AS (
        SELECT d.client_id AS id, d.emission_date AS sold, d.document_type_id AS kind,
               l.variant_id, l.quantity, d.details_complete, d.details_count,
               count(l.document_id) OVER (PARTITION BY d.bsale_id) AS found,
               n.price_adjustment OR n.edit_texts AS correction
        FROM bsale_raw.documents d
        LEFT JOIN bsale_raw.sales_nc_flags n ON d.document_type_id=9 AND n.company_id=3
          AND n.office_id=1 AND n.document_id=d.bsale_id AND n.version_hash=d.version_hash
        LEFT JOIN bsale_raw.document_details l ON l.company_id=d.company_id
          AND l.document_id=d.bsale_id AND l.document_version_hash=d.version_hash
        WHERE d.company_id=3 AND d.office_id=1 AND d.bsale_id=ANY(%(docs)s)
    ), totals AS (
        SELECT id, variant_id,
               bool_and(details_complete IS TRUE AND details_count IS NOT DISTINCT FROM found
                        AND quantity IS NOT NULL AND variant_id IS NOT NULL
                        AND (kind<>9 OR correction IS NOT NULL)) AS ok,
               count(DISTINCT sold) FILTER (WHERE kind<>9 AND quantity>0 AND sold<%(recent)s) AS days,
               max(sold) FILTER (WHERE kind<>9 AND quantity>0) AS last_purchase,
               coalesce(sum(CASE WHEN kind=9 THEN -quantity ELSE quantity END)
                        FILTER (WHERE sold<%(recent)s),0) AS before_units,
               coalesce(sum(CASE WHEN kind=9 THEN -quantity ELSE quantity END)
                        FILTER (WHERE sold>=%(recent)s),0) AS recent_units
        FROM lines WHERE NOT (kind=9 AND correction IS TRUE)
        GROUP BY id,variant_id
    )
    SELECT t.*,v.product_id,p.name,coalesce(v.description,'') AS description,
           v.units_per_box,c.name AS category
    FROM totals t
    LEFT JOIN bsale.variants v ON v.company_id=3 AND v.bsale_id=t.variant_id
    LEFT JOIN bsale.products p ON p.company_id=3 AND p.bsale_id=v.product_id
    LEFT JOIN bsale.product_types c ON c.company_id=3 AND c.bsale_id=p.product_type_id
"""


def _declined(before, recent):
    return before > 0 and 0 <= recent * 10 <= before * 7


def _signals(lines, recent):
    # A shift to another format of the same product is not evidence of loss.
    growth = {p["product_id"] for p in lines if p["recent_units"] > max(0, p["before_units"])}
    products = []
    for p in sorted(lines, key=lambda x: (-x["days"], -x["before_units"], x["variant_id"])):
        if p["days"] < 2 or p["product_id"] in growth or not p["name"]:
            continue
        if not _declined(p["before_units"], p["recent_units"]):
            continue
        # A purchase fully returned in this period is not a missed purchase.
        if not p["recent_units"] and p["last_purchase"] >= recent:
            continue
        products.append({k: p[k] for k in (
            "variant_id", "name", "description", "category", "units_per_box",
            "before_units", "recent_units", "last_purchase"
        )} | {"status": "down" if p["recent_units"] else "lost"})
    return products


def _customer(docs, params, baseline_complete):
    periods = [set(), set(), set()]
    totals = [0, 0, 0]
    ids = []
    for doc in docs:
        period = int(doc["sold"] >= params["before"]) + int(doc["sold"] >= params["recent"])
        if doc["net"] is None:
            if period == 0:
                baseline_complete = False
                continue
            return None, []
        credit = doc["kind"] == 9
        totals[period] += -doc["net"] if credit else doc["net"]
        if not credit:
            periods[period].add(doc["sold"])
        if period:
            ids.append(doc["doc"])
    older, before, recent = totals
    if not periods[2] or recent <= 0 or not periods[1]:
        return None, []
    risk = len(periods[1]) >= 3 and _declined(before, recent)
    sustained = risk and baseline_complete and len(periods[0]) >= 2 and _declined(older, recent)
    row = {key: docs[0][key] for key in ("id", "seller", "name", "city")}
    row.update(before_net=before, recent_net=recent, before_days=len(periods[1]),
               recent_days=len(periods[2]), last_purchase=max(periods[2]),
               risk=risk, sustained=sustained, ordered_today=False, products=[])
    return row, ids


def _read(cur, day, seller):
    params = dict(seller=seller, day=day, recent=day-timedelta(days=WINDOW),
                  before=day-timedelta(days=2*WINDOW), start=day-timedelta(days=3*WINDOW))
    cur.execute(COVERAGE, params)
    coverage = cur.fetchone()
    data = dict(date=day, through=day-timedelta(days=1), seller=seller, items=[],
                complete=coverage["closed"] == 2*WINDOW, baseline_complete=coverage["baseline"] == WINDOW,
                supplementary_complete=coverage["supplementary"] == 3*WINDOW,
                products_complete=False, orders_complete=False, omitted_products=0)
    if not data["complete"]:
        return data

    cur.execute(DOCUMENTS, params)
    documents = cur.fetchall()
    # Avoid running the fiscal linkage view at all on routes with no vouchers.
    vouchers = [d["doc"] for d in documents if d["kind"] == 25]
    states = {}
    if vouchers:
        cur.execute("SELECT bsale_id,disposition FROM bsale_raw.bc_voucher_status WHERE bsale_id=ANY(%s)",
                    (vouchers,))
        states = {v["bsale_id"]: v["disposition"] for v in cur.fetchall()}
    groups = defaultdict(list)
    for d in documents:
        if d["ambiguous"] or (d["kind"] == 25 and states.get(d["doc"]) != "sale"):
            if d["ambiguous"] or states.get(d["doc"]) != "linked":
                data["supplementary_complete"] = False
            continue
        groups[d["id"]].append(d)

    clients = {}
    doc_ids = []
    for client, docs in groups.items():
        row, ids = _customer(docs, params, data["baseline_complete"])
        if row:
            clients[client] = row
            doc_ids.extend(ids)

    by_client = defaultdict(list)
    if doc_ids:
        cur.execute(PRODUCTS, dict(params, docs=doc_ids))
        for line in cur.fetchall():
            by_client[line["id"]].append(line)
    for client, row in clients.items():
        lines = by_client[client]
        if any(not p["ok"] or p["product_id"] is None for p in lines):
            data["omitted_products"] += 1
        else:
            row["products"] = _signals(lines, params["recent"])
        if row["risk"] or row["products"]:
            data["items"].append(row)
    # Resolve packing once for all signals, with exactly the same confirmed
    # SEC / conflict logic as the seller catalog. Never infer boxes from names here.
    changes = [p for row in data["items"] for p in row["products"]]
    formats = {p["variant_id"]: dict(id=p["variant_id"], units_per_box=p["units_per_box"]) for p in changes}
    route_rules.attach(cur, list(formats.values()), day)
    for p in changes:
        p["units_per_box"] = formats[p["variant_id"]]["units_per_box"]
    data["products_complete"] = not clients or data["omitted_products"] < len(clients)
    cur.execute("SELECT to_regclass('distribuidora.documents') IS NOT NULL AS ready")
    if cur.fetchone()["ready"]:
        cur.execute("""SELECT DISTINCT client_id FROM distribuidora.documents
            WHERE company_id=3 AND office_id=1 AND state=0 AND document_type_id=33
              AND emission_date>=%s AND emission_date<%s AND client_id=ANY(%s)""",
                    (day, day+timedelta(days=1), list(clients)))
        ordered = {o["client_id"] for o in cur.fetchall()}
        data["orders_complete"] = True
        for row in data["items"]:
            row["ordered_today"] = row["id"] in ordered
    data["items"].sort(key=lambda r: (r["ordered_today"], not r["sustained"], not r["risk"],
                                      r["recent_net"]-r["before_net"], r["id"]))
    return data


def report(user, *, management=False):
    try:
        with closing(journey.get_connection()) as conn, conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            cur.execute("SET LOCAL statement_timeout = '10s'")
            actor = journey.uid(user)
            journey._scope(cur, actor, seller=not management)
            seller = None
            if not management:
                link = journey._seller_link(cur, actor)
                if not link:
                    raise HTTPException(403, "Cuenta sin vendedor vinculado.")
                seller = link[0]
            with conn.cursor(cursor_factory=RealDictCursor) as db:
                return _read(db, journey.today(), seller)
    except PgError:
        raise HTTPException(503, "No se pudieron revisar las oportunidades de Bodega Central.") from None
