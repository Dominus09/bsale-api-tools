"""Separate closed sales from today's order book. No write access to Bsale."""
from collections import Counter, defaultdict
from contextlib import closing
from itertools import combinations
from datetime import date, timedelta

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field
from psycopg2 import Error as PgError
from psycopg2.extras import RealDictCursor

from backend.services import sales_journey as j
from backend.services.sales_orders import SELLERS
from backend.services.sales_client_tools import client_scope


class Plan(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    revision: int = Field(ge=0)
    day: date
    net_goal: int | None = Field(gt=0, le=10**12, strict=True)
    client_goal: int | None = Field(gt=0, le=100000, strict=True)
    focus: str = Field(max_length=1500)
    offers: str = Field(max_length=1500)


def plan(cur, code, day):
    cur.execute("SELECT to_regclass('sales.commercial_plan') IS NOT NULL AS ready")
    if not cur.fetchone()["ready"]:
        return None
    monday = day - timedelta(days=day.weekday())
    cur.execute("""SELECT net_goal,client_goal,revision FROM sales.commercial_plan
                   WHERE seller_code=%s AND month_start=%s""", (code, day.replace(day=1)))
    data = dict(cur.fetchone() or {"revision": 0, "net_goal": None, "client_goal": None})
    cur.execute("""SELECT focus,offers FROM sales.commercial_plan WHERE seller_code=%s
                   AND week_start=%s ORDER BY month_start DESC LIMIT 1""", (code, monday))
    return {**data, **(cur.fetchone() or {"focus": "", "offers": ""}), "day": day}


def manage(user, code, body=None):
    if code not in SELLERS:
        raise HTTPException(404, "Ruta no habilitada.")
    day = j.today()
    actor = j.uid(user)
    try:
        with closing(j.get_connection()) as conn, conn, conn.cursor() as guard, conn.cursor(cursor_factory=RealDictCursor) as cur:
            j._scope(guard, actor, seller=False)
            if body:
                guard.execute("SET LOCAL lock_timeout='4s'")
                guard.execute("SELECT pg_advisory_xact_lock(%s)", (j._LINK_LOCK,))
            current = plan(cur, code, day)
            if not body:
                return current
            if not current or current["revision"] != body.revision or day != body.day:
                raise HTTPException(409, "Actualiza el plan antes de guardar.")
            cur.execute("""INSERT INTO sales.commercial_plan AS cp
              (seller_code,month_start,net_goal,client_goal,focus,offers,week_start,actor_user_id)
              VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
              ON CONFLICT (seller_code,month_start) DO UPDATE SET
                net_goal=excluded.net_goal,client_goal=excluded.client_goal,
                focus=excluded.focus,offers=excluded.offers,week_start=excluded.week_start,
                actor_user_id=excluded.actor_user_id,updated_at=clock_timestamp(),revision=cp.revision+1""",
                (code,day.replace(day=1),body.net_goal,body.client_goal,body.focus,body.offers,
                 day-timedelta(days=day.weekday()),actor))
            return plan(cur, code, day)
    except PgError:
        raise HTTPException(503, "No se pudo confirmar el plan.") from None


def results(user):
    with client_scope(user) as (conn,code,day), conn.cursor(cursor_factory=RealDictCursor) as cur:
        if code not in SELLERS:
            raise HTTPException(403, "Sin vendedor comercial.")
        start = day.replace(day=1)
        cur.execute("""WITH closed AS (
              SELECT emission_date FROM bsale_raw.sales_sync_windows
              WHERE company_id=3 AND office_id=1 AND document_type_id IN (1,6,9)
                AND status='complete' AND emission_date>=%s AND emission_date<%s
              GROUP BY emission_date HAVING count(DISTINCT document_type_id)=3
            ), sales AS (
              SELECT d.client_id,d.document_type_id AS kind,NULLIF(d.payload->>'netAmount','')::numeric AS net
              FROM bsale_raw.documents d JOIN closed USING (emission_date)
              WHERE d.company_id=3 AND d.office_id=1 AND d.state=0 AND d.missing_since IS NULL
                AND d.document_type_id IN (1,6,9)
                AND (SELECT CASE WHEN count(DISTINCT s.user_id)=1 THEN min(s.user_id) END
                       FROM bsale_raw.document_sellers s
                       WHERE s.company_id=d.company_id AND s.document_id=d.bsale_id)=%s
            )
            SELECT (SELECT count(*) FROM closed) AS closed,
              count(DISTINCT client_id) FILTER(WHERE kind<>9 AND client_id>0) AS buyers,
              CASE WHEN count(net)=count(*) THEN coalesce(sum(CASE WHEN kind=9 THEN -net ELSE net END),0) END AS net
            FROM sales""", (start,day,SELLERS[code]))
        return {**cur.fetchone(), "expected":day.day-1, "date":day, "plan":plan(cur,code,day)}


def catalog(user, query):
    with client_scope(user) as (conn,_,day), conn.cursor(cursor_factory=RealDictCursor) as cur:
        term = "%"+query.strip()+"%"
        cur.execute("""SELECT v.bsale_id AS id,p.name,t.name AS category,v.description,v.code,
                v.units_per_box, s.api_fetched_at,
                (SELECT min(cv.image_url) FROM bsale.catalog_view cv WHERE cv.variant_id=v.bsale_id
                 AND cv.image_url='https://cat.quillotana.cl/products/'||trim(v.bar_code)||'.webp') AS photo, route.variant_value_with_taxes AS route_price,
                CASE WHEN s.api_fetched_at BETWEEN now()-interval '2 hours' AND now()
                     THEN s.quantity_available END AS available
            FROM bsale.variants v JOIN bsale.products p ON p.company_id=3 AND p.bsale_id=v.product_id
            JOIN bsale_raw.variants rv ON rv.company_id=3 AND rv.bsale_id=v.bsale_id
            LEFT JOIN bsale.product_types t ON t.company_id=3 AND t.bsale_id=p.product_type_id
            LEFT JOIN bsale_raw.variant_prices route ON route.company_id=3 AND route.variant_id=v.bsale_id AND route.price_list_id=13
                AND route.missing_since IS NULL
                AND route.api_fetched_at BETWEEN now()-interval '24 hours' AND now()
                AND EXISTS (SELECT 1 FROM bsale_raw.price_lists pl WHERE pl.company_id=3
                    AND pl.bsale_id=route.price_list_id AND pl.state=0 AND pl.missing_since IS NULL)
            LEFT JOIN bsale_raw.stocks s ON s.company_id=3 AND s.office_id=1 AND s.variant_id=v.bsale_id
            WHERE v.company_id=3 AND rv.state=0 AND rv.missing_since IS NULL
              AND concat_ws(' ',p.name,v.description,v.code,v.bar_code) ILIKE %s
            ORDER BY p.name,v.description,v.bsale_id LIMIT 51""",(term,))
        items = cur.fetchall()
        from backend.services.route_rules import attach
        attach(cur,items,day)
        return {"items": items[:50], "more":len(items)>50}


def _rotation(cur, day):
    """Only expose flags for stocked BC variants. No live requests or customer detail."""
    from backend.services.sales_client_tools import coverage, SCOPE
    cutoff = day - timedelta(days=30)
    if not coverage(cur, cutoff, day)["recent_complete"]:
        return {}
    cur.execute(f"""
        WITH invoices AS (
            SELECT v.bsale_id,v.version_hash,v.emission_date,v.details_complete
            FROM bsale_raw.documents v
            WHERE {SCOPE} AND v.document_type_id IN (1,6)
              AND v.emission_date >= %s AND v.emission_date < %s
        ), lines AS (
            SELECT v.emission_date,v.details_complete,d.variant_id,d.quantity
            FROM invoices v LEFT JOIN bsale_raw.document_details d
            ON d.company_id=3 AND d.document_id=v.bsale_id
              AND d.document_version_hash=v.version_hash
        ), movement AS (
            SELECT variant_id,COALESCE(SUM(quantity) FILTER (WHERE emission_date >= %s),0) AS volume
            FROM lines WHERE details_complete AND variant_id IS NOT NULL AND quantity>0
            GROUP BY variant_id
        )
        SELECT variant_id,volume FROM movement
        WHERE NOT EXISTS (SELECT 1 FROM lines WHERE emission_date >= %s AND
              (details_complete IS NOT TRUE OR quantity IS NULL OR (quantity>0 AND variant_id IS NULL)))
    """, (day - timedelta(days=90), day, cutoff, cutoff))
    return {r["variant_id"]: r["volume"] for r in cur.fetchall()}


def _market_signals(cur, day, code):
    """Compute anonymous evidence once per seller download, never per profile."""
    from backend.services.sales_client_tools import CITY, SCOPE, coverage
    cutoff = day - timedelta(days=30)
    if not coverage(cur, cutoff, day)["recent_complete"]:
        return []
    cur.execute(f"""
        SELECT lower(trim({CITY})) AS city, v.client_id, v.emission_date, v.bsale_id,
               array_agg(DISTINCT d.variant_id) AS variants
        FROM bsale_raw.documents v
        JOIN bsale.rutero r ON r.company_id=v.company_id AND r.bsale_id=v.client_id
        JOIN bsale_raw.document_details d ON d.company_id=v.company_id
            AND d.document_id=v.bsale_id AND d.document_version_hash=v.version_hash
        WHERE {SCOPE} AND v.document_type_id IN (1,6) AND v.details_complete
            AND v.emission_date >= %s AND v.emission_date < %s
            AND r.activo AND lower(trim(r.vendedor))=%s AND d.quantity>0
            AND d.variant_id IS NOT NULL
        GROUP BY 1, v.client_id, v.emission_date, v.bsale_id
    """, (cutoff, day, code))
    return _aggregate_markets(cur.fetchall())


def _aggregate_markets(receipts):
    markets = defaultdict(list)
    # All receipts already belong to the logged-in seller's active portfolio.
    # A blank city denotes aggregate route evidence, never a second city.
    for row in receipts:
        markets[""].append(row)
        if row["city"]:
            markets[row["city"]].append(row)
    result = []
    for city, rows in markets.items():
        stores = len({row["client_id"] for row in rows})
        if stores < 5:
            continue
        days = defaultdict(set)
        together = defaultdict(set)
        for row in rows:
            client = row["client_id"]
            variants = row["variants"]
            for variant in variants:
                days[variant, client].add(row["emission_date"])
            # Very large wholesale receipts are poor evidence of product affinity.
            if len(variants) <= 60:
                for pair in combinations(sorted(variants), 2):
                    together[pair].add(client)
        buyers = Counter(variant for variant, client in days)
        repeat = Counter(variant for (variant, client), dates in days.items() if len(dates)>1)
        for variant, count in buyers.items():
            if count >= 3:
                result.append(dict(city=city, variant=variant, buyers=count,
                                   repeat=repeat[variant], stores=stores))
        links = defaultdict(list)
        for (left, right), clients in together.items():
            if len(clients) < 3:
                continue
            for anchor, other in ((left,right), (right,left)):
                # Avoid recommending a ubiquitous SKU with everything. Require
                # both 20% support among buyers and lift >= 1.2 over baseline.
                hits = len(clients)
                if hits*5 >= buyers[anchor] and hits*stores*5 >= buyers[anchor]*buyers[other]*6:
                    links[anchor].append((hits, other))
        for anchor, matches in links.items():
            for hits, other in sorted(matches, reverse=True)[:6]:
                result.append(dict(city=city, anchor=anchor, variant=other,
                                   together=hits, buyers=buyers[anchor]))
    return result


def field_catalog(user):
    """One read-only BC snapshot. Include island prices only for assigned island routes."""
    from backend.services.sales_client_tools import CITY
    with client_scope(user) as (conn, code, day), conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(f"""SELECT DISTINCT r.bsale_id FROM bsale.rutero r
            WHERE r.company_id=3 AND r.activo AND lower(trim(r.vendedor))=%s
              AND lower(trim({CITY}))='melinka'""", (code,))
        island = [r["bsale_id"] for r in cur.fetchall()]
        cur.execute("""
            WITH photos AS (
                SELECT variant_id,image_url FROM bsale.catalog_view
                GROUP BY variant_id,image_url
            )
            SELECT v.bsale_id AS id,p.name,t.name AS category,v.description,v.code,
                   v.bar_code,v.units_per_box,s.api_fetched_at,photos.image_url AS photo,
                   route.api_fetched_at AS route_at,island.api_fetched_at AS island_at,
                   route.variant_value_with_taxes AS route_price,route.variant_value AS route_net,
                   island.variant_value_with_taxes AS island_price,island.variant_value AS island_net,
                   CASE WHEN s.api_fetched_at BETWEEN now()-interval '2 hours' AND now()
                        THEN s.quantity_available END AS available
            FROM bsale.variants v
            JOIN bsale.products p ON p.company_id=3 AND p.bsale_id=v.product_id
            JOIN bsale_raw.variants rv ON rv.company_id=3 AND rv.bsale_id=v.bsale_id
            LEFT JOIN bsale.product_types t ON t.company_id=3 AND t.bsale_id=p.product_type_id
            LEFT JOIN photos ON photos.variant_id=v.bsale_id
                AND photos.image_url='https://cat.quillotana.cl/products/'||trim(v.bar_code)||'.webp'
            LEFT JOIN bsale_raw.variant_prices route ON route.company_id=3
                AND route.variant_id=v.bsale_id AND route.price_list_id=13
                AND route.missing_since IS NULL
                AND route.api_fetched_at BETWEEN now()-interval '24 hours' AND now()
                AND EXISTS (SELECT 1 FROM bsale_raw.price_lists pl WHERE pl.company_id=3
                    AND pl.bsale_id=route.price_list_id AND pl.state=0 AND pl.missing_since IS NULL)
            LEFT JOIN bsale_raw.variant_prices island ON %s AND island.company_id=3
                AND island.variant_id=v.bsale_id AND island.price_list_id=16
                AND island.missing_since IS NULL
                AND island.api_fetched_at BETWEEN now()-interval '24 hours' AND now()
                AND EXISTS (SELECT 1 FROM bsale_raw.price_lists pl WHERE pl.company_id=3
                    AND pl.bsale_id=island.price_list_id AND pl.state=0 AND pl.missing_since IS NULL)
            LEFT JOIN bsale_raw.stocks s ON s.company_id=3 AND s.office_id=1 AND s.variant_id=v.bsale_id
            WHERE v.company_id=3 AND rv.state=0 AND rv.missing_since IS NULL
            ORDER BY p.name,v.description,v.bsale_id
        """, (bool(island),))
        items = cur.fetchall()
        from backend.services.route_rules import attach
        attach(cur,items,day)
        # A late reporting load must never prevent sellers downloading their catalog.
        cur.execute("SAVEPOINT rotation")
        try:
            movement = _rotation(cur, day)
        except PgError:
            cur.execute("ROLLBACK TO SAVEPOINT rotation")
            movement = {}
        cur.execute("RELEASE SAVEPOINT rotation")
        for product in items:
            sold = movement.get(product["id"])
            stock = product["available"]
            if sold is not None and stock and stock > 0 and stock >= sold * 3:
                product["rotation"] = "idle" if sold == 0 else "slow"
        cur.execute("SAVEPOINT market")
        try:
            market = _market_signals(cur, day, code)
        except PgError:
            cur.execute("ROLLBACK TO SAVEPOINT market")
            market = []
        cur.execute("RELEASE SAVEPOINT market")
        return {"seller": code, "date": day, "melinka": island, "items": items,
                "price_source": "raw-v2", "market": market}
