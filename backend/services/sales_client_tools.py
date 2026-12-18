"""Seller-scoped read-only client tools over the BC RAW documents.

No fixed sales-person IDs, inferred identity, costs/margins, RAW payload or sales writes.
The assigned active portfolio is the authorization boundary, including phone-only clients.
Purchase history follows the customer (not the historical invoice seller).
"""
from collections import Counter, defaultdict
from contextlib import closing, contextmanager
from datetime import timedelta
from itertools import combinations
import re
from fastapi import HTTPException
from psycopg2 import Error as PgError
from psycopg2.extras import RealDictCursor
from backend.services import sales_journey as j

HISTORY_DAYS=180
RECOVERY_DAYS=30
SOURCE="bsale_raw.documents"
NAME="""COALESCE(NULLIF(BTRIM(r.nombre_fantasia),''),NULLIF(BTRIM(r.company),''),
    NULLIF(BTRIM(CONCAT_WS(' ',r.first_name,r.last_name)),''),'Cliente '||r.bsale_id::text)"""
CITY="COALESCE(NULLIF(BTRIM(r.city),''),r.municipality)"
SCOPE = """v.company_id=3 AND v.office_id=1 AND v.state=0 AND v.missing_since IS NULL
    AND v.document_type_id IN (1,6,9)"""
NET = "NULLIF(v.payload->>'netAmount','')::numeric"


def coverage(cur, start, day):
    cur.execute("""SELECT count(*) AS days, count(*) FILTER (WHERE emission_date >= %s) AS recent, count(*) FILTER (WHERE emission_date >= %s) AS comparison
        FROM (SELECT emission_date FROM bsale_raw.sales_sync_windows
              WHERE company_id=3 AND office_id=1 AND document_type_id IN (1,6,9)
              AND status='complete' AND emission_date BETWEEN %s AND %s
              GROUP BY emission_date HAVING count(DISTINCT document_type_id)=3) w""",
                (day-timedelta(days=30),day-timedelta(days=60), start, day-timedelta(days=1)))
    row = cur.fetchone()
    return {"closed": row["days"], "expected": (day-start).days,
            "comparison_complete": row["comparison"]==60,"recent_complete": row["recent"] == 30}


# Use closed dates through yesterday. NC reduce values by emission date, never advance recency.
STATS = """
    MAX(emission_date) FILTER (WHERE kind<>9) AS last_purchase,
    COUNT(*) FILTER (WHERE kind<>9) AS purchases_180d,
    CASE WHEN COUNT(*) FILTER (WHERE kind IS NOT NULL AND net IS NULL)=0
        THEN SUM(CASE WHEN kind=9 THEN -net ELSE net END) END AS net_history,
    (ARRAY_AGG(net ORDER BY emission_date DESC,doc_id DESC) FILTER (WHERE kind<>9))[1] AS last_net,
    CASE WHEN count(*) FILTER(WHERE (recent OR prior) AND net IS NULL)=0
      THEN COALESCE(sum(CASE WHEN kind=9 THEN -net ELSE net END) FILTER(WHERE prior),0)
        - COALESCE(sum(CASE WHEN kind=9 THEN -net ELSE net END) FILTER(WHERE recent),0) END AS decline,
    COUNT(*) FILTER (WHERE kind<>9 AND recent) AS purchases_30d,
    COUNT(*) FILTER (WHERE kind=9 AND recent) AS credits_30d,
    CASE WHEN COUNT(*) FILTER (WHERE recent AND net IS NULL)=0 THEN
        COALESCE(SUM(CASE WHEN kind=9 THEN -net ELSE net END) FILTER (WHERE recent),0)
    END AS net_30d,
    CASE WHEN COUNT(*) FILTER (WHERE recent AND kind=9 AND net IS NULL)=0 THEN
        COALESCE(SUM(net) FILTER (WHERE recent AND kind=9),0)
    END AS credit_net_30d,
    COALESCE(SUM(gross) FILTER (WHERE recent AND kind=9),0) AS credit_gross_30d,
    COALESCE(SUM(CASE WHEN kind=9 THEN -gross ELSE gross END) FILTER (WHERE recent),0) AS gross_30d
"""
DOCS = f"""SELECT v.bsale_id AS doc_id,v.client_id,v.emission_date,v.document_type_id AS kind,
                v.emission_date>=%s AS recent, v.emission_date >= %s AND v.emission_date < %s AS prior, {NET} AS net,v.total_amount AS gross
           FROM bsale_raw.documents v WHERE {SCOPE} AND v.emission_date >= %s AND v.emission_date < %s"""


@contextmanager
def client_scope(user, *, management_client=None):
    try:
        with closing(j.get_connection()) as conn, conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            cur.execute("SET LOCAL statement_timeout = '6s'")
            j._scope(cur,j.uid(user),seller=management_client is None)
            j._require_ready(cur)
            if management_client is None:
                link=j._seller_link(cur,j.uid(user))
            else:
                cur.execute("""SELECT v.codigo FROM bsale.rutero r JOIN bsale.vendedores_app v
                    ON lower(trim(r.vendedor))=v.codigo AND v.activo AND v.tipo_usuario='vendedor'
                    WHERE r.company_id=3 AND r.activo AND r.bsale_id=%s""",(management_client,))
                link=cur.fetchone()
                if not link:
                    raise HTTPException(404,"Cliente fuera de la cartera activa.")
            if not link:
                raise HTTPException(403,"Cuenta sin vendedor vinculado.")
            cur.execute("SELECT to_regclass('bsale_raw.documents') IS NOT NULL")
            if not cur.fetchone()[0]:
                raise HTTPException(503,"Historial de compras no disponible.")
            yield conn,link[0],j.today()
    except PgError:
        raise HTTPException(503,"No se pudo consultar el historial sincronizado de Bsale.") from None

def portfolio(user,mode="all",q="",offset=0,sort="oldest"):
    with client_scope(user) as (conn,code,day),conn.cursor(cursor_factory=RealDictCursor) as cur:
        start=day-timedelta(days=HISTORY_DAYS)
        cutoff=day-timedelta(days=RECOVERY_DAYS)
        search="%"+q.strip()+"%"
        # Keep names and Bsale IDs searchable as written. Only RUT-like input
        # may match an identifier, including a prefix without its check digit.
        digits=re.sub(r"[.\s-]", "", q).upper()
        rut_prefix=digits+"%" if re.fullmatch(r"[0-9]{1,8}[0-9K]?", digits) else None
        conditions={"all":"TRUE","inactive":"last_purchase <= %s","no_history":"last_purchase IS NULL","no_geo":"no_geo","no_phone":"no_phone"}
        order={"oldest":"last_purchase ASC NULLS LAST","value":"net_history DESC NULLS LAST",
               "city":"city ASC NULLS LAST","drop":"decline DESC NULLS LAST"}
        if sort not in order:
            raise HTTPException(422,"Orden no válido.")
        if mode not in conditions:
            raise HTTPException(422,"Filtro no válido.")
        cur.execute(f"""
            WITH assigned AS (
                SELECT r.bsale_id AS client_id,{NAME} AS display_name,{CITY} AS city,r.phone,
                    NULLIF(UPPER(regexp_replace(r.rut_clean,'[.[:space:]-]','','g')),'') AS rut,
                    NOT (COALESCE(r.lat BETWEEN -56 AND -17,false) AND COALESCE(r.lon BETWEEN -76 AND -66,false)) AS no_geo,
                    COALESCE(length(regexp_replace(r.phone,'[^0-9]','','g'))<7,true) AS no_phone
                FROM bsale.rutero r WHERE r.company_id=3 AND r.activo IS TRUE
                    AND LOWER(BTRIM(r.vendedor))=%s
            ), portfolio AS (
                SELECT * FROM assigned WHERE display_name ILIKE %s OR city ILIKE %s
                    OR client_id::text ILIKE %s OR rut LIKE %s
            ), docs AS ({DOCS}), data AS (
                SELECT p.*, {STATS} FROM portfolio p LEFT JOIN docs d USING(client_id)
                GROUP BY p.client_id,p.display_name,p.city,p.phone,p.rut,p.no_geo,p.no_phone
            )
            SELECT * FROM data WHERE {conditions[mode]}
            ORDER BY {order[sort]},display_name,client_id LIMIT 101 OFFSET %s
        """,(code,search,search,search,rut_prefix,cutoff,cutoff-timedelta(days=30),cutoff,start,day,*([cutoff] if mode=="inactive" else []),offset))
        rows=[dict(r) for r in cur.fetchall()]
        for row in rows:
            last=row["last_purchase"]
            row["days_without_purchase"]=(day-last).days if last else None
        cov=coverage(cur,start,day)
        if sort=="drop" and not cov["comparison_complete"]:
            raise HTTPException(409,"Faltan cierres para comparar dos períodos de 30 días.")
        return {"items":rows[:100],"has_more":len(rows)>100,"offset":offset,"date":day,
                "coverage":cov,"history_from":start,"source":SOURCE,"recovery_days":RECOVERY_DAYS}

def _buying_signals(products):
    """Keep invoice identifiers inside the service. Only pass repeated combinations."""
    baskets = defaultdict(list)
    for row in products:
        for receipt in row.pop("receipts"):
            baskets[receipt].append(row["variant_id"])
    pairs = defaultdict(Counter)
    for basket in baskets.values():
        if len(basket) <= 60:
            for left, right in combinations(sorted(basket), 2):
                pairs[left][right] += 1
                pairs[right][left] += 1
    signals = []
    for row in products:
        signal = {key: row[key] for key in (
            "variant_id", "last_purchase", "purchases", "last_paid", "last_units",
            "typical_units", "interval_days"
        )}
        linked = [dict(variant=variant, together=count)
                  for variant, count in pairs[row["variant_id"]].most_common(6) if count >= 2]
        if linked:
            signal["linked"] = linked
        signals.append(signal)
    return signals


def profile(user,client_id,*,management=False):
    with client_scope(user,management_client=client_id if management else None) as (conn,code,day),conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(f"""SELECT r.bsale_id AS client_id,{NAME} AS display_name,{CITY} AS city,
                    r.phone,r.observaciones AS observations FROM bsale.rutero r
                    WHERE r.company_id=3 AND r.activo IS TRUE AND LOWER(BTRIM(r.vendedor))=%s AND r.bsale_id=%s""",
                    (code,client_id))
        item=cur.fetchone()
        if not item:
            raise HTTPException(404,"Cliente no pertenece a tu cartera activa.")
        if management:
            from backend.services.sales_contacts import READ, contact
            cur.execute(READ+" AND r.bsale_id=%s",(code,client_id))
            entry = contact(cur.fetchone())
            cur.execute("""SELECT address, dia_atencion, dia_extra, tipo_atencion FROM bsale.rutero
                           WHERE company_id=3 AND bsale_id=%s""",(client_id,))
            item.update(cur.fetchone())
            item.update(contact=entry["data"],updated=entry["updated"],pending=entry["pending"],
                        rut=entry["rut"],seller=entry["seller"])
        start=day-timedelta(days=HISTORY_DAYS)
        cutoff=day-timedelta(days=RECOVERY_DAYS)
        cur.execute(f"""WITH docs AS ({DOCS}) SELECT {STATS} FROM docs WHERE client_id=%s""",
                    (cutoff,cutoff-timedelta(days=30),cutoff,start,day,client_id))
        stats=dict(cur.fetchone())
        last=stats["last_purchase"]
        stats["days_without_purchase"]=(day-last).days if last else None
        cur.execute(f"""SELECT v.emission_date AS purchase_date,v.document_type_id,v.number,
                     v.total_amount AS amount,{NET} AS net
            FROM bsale_raw.documents v WHERE v.client_id=%s AND {SCOPE}
            AND v.emission_date >= %s AND v.emission_date < %s
            ORDER BY v.emission_date DESC,v.bsale_id DESC LIMIT 10""",(client_id,start,day))
        recent=[dict(r) for r in cur.fetchall()]
        # Stable SKU identity; catalog labels enrich actual purchase lines. No payload exposed.
        cur.execute(f"""WITH purchases AS (
            SELECT dd.variant_id, v.emission_date, v.bsale_id,
                   MAX(dd.payload->>'variantDescription') AS history_label,
                   MAX(dd.payload->>'variantCode') AS history_code,
                   SUM(dd.quantity) AS quantity,
                   CASE WHEN bool_and(COALESCE(dd.payload->>'totalAmount','') ~ '^[0-9]+([.][0-9]+)?$')
                        THEN SUM(CASE WHEN dd.payload->>'totalAmount' ~ '^[0-9]+([.][0-9]+)?$'
                                      THEN (dd.payload->>'totalAmount')::numeric END) / SUM(dd.quantity)
                   END AS paid
            FROM bsale_raw.documents v
            JOIN bsale_raw.document_details dd ON dd.company_id=v.company_id AND dd.document_id=v.bsale_id
                AND dd.document_version_hash=v.version_hash
            WHERE v.client_id=%s AND {SCOPE} AND v.details_complete AND v.document_type_id IN (1,6)
                AND v.emission_date >= %s AND v.emission_date < %s AND dd.variant_id IS NOT NULL AND dd.quantity>0
            GROUP BY dd.variant_id,v.emission_date,v.bsale_id
        ), intervals AS (
            SELECT *, emission_date - lag(emission_date) OVER (
                PARTITION BY variant_id ORDER BY emission_date,bsale_id
            ) AS gap FROM purchases
        ), lines AS (
            SELECT variant_id, MAX(history_label) AS history_label, MAX(history_code) AS history_code,
                   array_agg(bsale_id) AS receipts, COUNT(*) AS purchases, SUM(quantity) AS units, MAX(emission_date) AS last_purchase,
                   (array_agg(quantity ORDER BY emission_date DESC,bsale_id DESC))[1] AS last_units,
                   (array_agg(paid ORDER BY emission_date DESC,bsale_id DESC))[1] AS last_paid,
                   percentile_disc(0.5) WITHIN GROUP (ORDER BY quantity) AS typical_units,
                   CASE WHEN count(*) FILTER (WHERE gap>0)>=2
                        THEN percentile_cont(0.5) WITHIN GROUP (ORDER BY gap) FILTER (WHERE gap>0)
                   END AS interval_days
            FROM intervals GROUP BY variant_id
        ), enriched AS (
            SELECT l.*,p.name AS product_name,pt.name AS product_type,
                COALESCE(NULLIF(bv.description,''),l.history_label) AS variant,
                COALESCE(NULLIF(bv.code,''),l.history_code) AS sku
            FROM lines l
            LEFT JOIN bsale.variants bv ON bv.company_id=3 AND bv.bsale_id=l.variant_id
            LEFT JOIN bsale.products p ON p.company_id=3 AND p.bsale_id=bv.product_id
            LEFT JOIN bsale.product_types pt ON pt.company_id=3 AND pt.bsale_id=p.product_type_id
        )
        SELECT * FROM enriched ORDER BY purchases DESC,units DESC,variant_id""",(client_id,start,day))
        products=[dict(r) for r in cur.fetchall()]
        # The guide also needs less frequent purchases outside the top ten.
        signals = _buying_signals(products)
        products = products[:30]
        if products:
            cur.execute("SELECT to_regclass('bsale.catalog_view') IS NOT NULL AS ready")
            if cur.fetchone()["ready"]:
                cur.execute("""SELECT v.bsale_id, v.units_per_box, vp.variant_value_with_taxes AS price_gross,
                    (SELECT min(cv.image_url) FROM bsale.catalog_view cv WHERE cv.variant_id=v.bsale_id
                     AND cv.image_url='https://cat.quillotana.cl/products/'||trim(v.bar_code)||'.webp') AS photo,
                    CASE WHEN s.api_fetched_at BETWEEN now()-interval '2 hours' AND now()
                         THEN s.quantity_available END AS available
                    FROM bsale.variants v LEFT JOIN bsale_raw.variant_prices vp
                        ON vp.company_id=3 AND vp.variant_id=v.bsale_id AND vp.price_list_id=%s
                AND vp.missing_since IS NULL
                AND vp.api_fetched_at BETWEEN now()-interval '24 hours' AND now()
                AND EXISTS (SELECT 1 FROM bsale_raw.price_lists pl WHERE pl.company_id=3
                    AND pl.bsale_id=vp.price_list_id AND pl.state=0 AND pl.missing_since IS NULL)
                    LEFT JOIN bsale_raw.stocks s ON s.company_id=3 AND s.variant_id=v.bsale_id AND s.office_id=1
                    WHERE v.company_id=3 AND v.bsale_id=ANY(%s)""",(16 if (item["city"] or "").strip().lower()=="melinka" else 13, [p["variant_id"] for p in products]))
                extra={r["bsale_id"]:r for r in cur.fetchall()}
                for product in products:
                    product.update(extra.get(product["variant_id"],{}))
        # Show only the most frequently purchased SKUs as suggestions, not assumed lost sales.
        habitual=products[:10]
        cov=coverage(cur,start,day)
        discontinued=[p for p in products if p["purchases"]>=2 and p["last_purchase"]<cutoff][:10] if cov["recent_complete"] else []
        cur.execute("SELECT to_regclass('sales.attention_notes') IS NOT NULL AS ready")
        notes=cur.fetchone()["ready"]
        history=[]
        if notes:
            cur.execute("""SELECT sj.work_date AS day,jc.attention_type AS channel,a.status,n.reason,n.note,a.recorded_at
                FROM sales.journeys sj JOIN sales.journey_clients jc ON jc.journey_id=sj.id
                JOIN sales.client_attentions a ON a.journey_client_id=jc.id
                LEFT JOIN sales.attention_notes n ON n.journey_client_id=jc.id
                WHERE sj.company_id=3 AND sj.seller_code=%s AND jc.client_bsale_id=%s
                UNION ALL SELECT work_date,'telefonico',status,NULL,NULL,recorded_at FROM sales.phone_contacts
                WHERE company_id=3 AND seller_code=%s AND client_bsale_id=%s
                ORDER BY recorded_at DESC LIMIT 20""",(code,client_id,code,client_id))
            history=cur.fetchall()
            cur.execute("SELECT to_regclass('sales.recovery_contacts') IS NOT NULL AS ready")
            if cur.fetchone()["ready"]:
                cur.execute("""SELECT work_date AS day,channel,status,reason,note,recorded_at
                    FROM sales.recovery_contacts
                    WHERE company_id=3 AND seller_code=%s AND client_id=%s
                    ORDER BY recorded_at DESC LIMIT 20""",(code,client_id))
                history=sorted(history+cur.fetchall(),key=lambda r:r["recorded_at"],reverse=True)[:20]
        return {"buying_signals":signals,"history":history,"coverage":cov,"client":dict(item),"stats":stats,"recent_purchases":recent,"habitual":habitual,
                "not_recent":discontinued,"date":day,"history_from":start,"source":SOURCE}


def route_summary(user):
    """One request for the active portfolio, independent of order refresh and visit writes."""
    with client_scope(user) as (conn,code,day), conn.cursor(cursor_factory=RealDictCursor) as cur:
        start = day-timedelta(days=HISTORY_DAYS)
        cur.execute(f"""SELECT DISTINCT ON (v.client_id) v.client_id,v.emission_date AS last_purchase,
                   {NET} AS last_net
            FROM bsale_raw.documents v
            WHERE {SCOPE} AND v.document_type_id IN (1,6) AND v.emission_date>=%s AND v.emission_date<%s
              AND EXISTS (SELECT 1 FROM bsale.rutero r WHERE r.company_id=3 AND r.activo
                  AND lower(trim(r.vendedor))=%s AND r.bsale_id=v.client_id)
            ORDER BY v.client_id,v.emission_date DESC,v.bsale_id DESC""",(start,day,code))
        items={r["client_id"]:{"days":(day-r["last_purchase"]).days,"net":r["last_net"]} for r in cur.fetchall()}
        return {"date":day,"items":items,"coverage":coverage(cur,start,day)}
