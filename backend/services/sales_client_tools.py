"""Seller-scoped read-only client tools over the established synchronized sales view.

No fixed sales-person IDs, inferred identity, costs/margins, RAW payload or sales writes.
The assigned active portfolio is the authorization boundary, including phone-only clients.
Purchase history follows the customer (not the historical invoice seller).
"""
from contextlib import closing, contextmanager
from datetime import timedelta
from fastapi import HTTPException
from psycopg2 import Error as PgError
from psycopg2.extras import RealDictCursor
from backend.services import sales_journey as j

HISTORY_DAYS=180
RECOVERY_DAYS=30
SOURCE="distribuidora.v_sales"
NAME="""COALESCE(NULLIF(BTRIM(r.nombre_fantasia),''),NULLIF(BTRIM(r.company),''),
    NULLIF(BTRIM(CONCAT_WS(' ',r.first_name,r.last_name)),''),'Cliente '||r.bsale_id::text)"""
CITY="COALESCE(NULLIF(BTRIM(r.city),''),r.municipality)"
DAY="(v.emission_date AT TIME ZONE 'UTC')::date"

@contextmanager
def client_scope(user):
    try:
        with closing(j.get_connection()) as conn, conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            cur.execute("SET LOCAL statement_timeout = '6s'")
            j._scope(cur,j.uid(user),seller=True)
            j._require_ready(cur)
            link=j._seller_link(cur,j.uid(user))
            if not link:
                raise HTTPException(403,"Cuenta sin vendedor vinculado.")
            cur.execute("SELECT to_regclass('distribuidora.v_sales') IS NOT NULL")
            if not cur.fetchone()[0]:
                raise HTTPException(503,"Historial de compras no disponible.")
            yield conn,link[0],j.today()
    except PgError:
        raise HTTPException(503,"No se pudo consultar el historial sincronizado de Bsale.") from None

def portfolio(user,mode="all",q="",offset=0):
    with client_scope(user) as (conn,code,day),conn.cursor(cursor_factory=RealDictCursor) as cur:
        start=day-timedelta(days=HISTORY_DAYS-1)
        cutoff=day-timedelta(days=RECOVERY_DAYS)
        search="%"+q.strip()+"%"
        conditions={"all":"TRUE","inactive":"last_purchase <= %s","no_history":"last_purchase IS NULL"}
        if mode not in conditions:
            raise HTTPException(422,"Filtro no válido.")
        cur.execute(f"""
            WITH portfolio AS (
                SELECT r.bsale_id AS client_id,{NAME} AS display_name,{CITY} AS city,r.phone
                FROM bsale.rutero r WHERE r.company_id=3 AND r.activo IS TRUE
                    AND LOWER(BTRIM(r.vendedor))=%s
                    AND (COALESCE({NAME},'') ILIKE %s OR COALESCE({CITY},'') ILIKE %s
                         OR r.bsale_id::text ILIKE %s)
            ), history AS (
                SELECT p.client_id,MAX({DAY}) AS last_purchase,
                       COUNT(*) AS purchases_180d,
                       COUNT(*) FILTER (WHERE {DAY}>%s) AS purchases_30d,
                       COALESCE(SUM(v.total_amount_sales) FILTER(WHERE {DAY}>%s),0) AS billed_30d
                FROM portfolio p JOIN distribuidora.v_sales v ON v.client_id=p.client_id
                WHERE v.is_sale=1 AND v.document_type_id IN (1,6)
                    AND {DAY} BETWEEN %s AND %s
                GROUP BY p.client_id
            ), data AS (
                SELECT p.*,h.last_purchase,COALESCE(h.purchases_180d,0) AS purchases_180d,
                    COALESCE(h.purchases_30d,0) AS purchases_30d,COALESCE(h.billed_30d,0) AS billed_30d
                FROM portfolio p LEFT JOIN history h USING(client_id)
            )
            SELECT * FROM data WHERE {conditions[mode]}
            ORDER BY last_purchase ASC NULLS LAST,display_name,client_id LIMIT 101 OFFSET %s
        """,(code,search,search,search,cutoff,cutoff,start,day,*([cutoff] if mode=="inactive" else []),offset))
        rows=[dict(r) for r in cur.fetchall()]
        for row in rows:
            last=row["last_purchase"]
            row["days_without_purchase"]=(day-last).days if last else None
        return {"items":rows[:100],"has_more":len(rows)>100,"offset":offset,"date":day,
                "history_from":start,"source":SOURCE,"recovery_days":RECOVERY_DAYS}

def profile(user,client_id):
    with client_scope(user) as (conn,code,day),conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(f"""SELECT r.bsale_id AS client_id,{NAME} AS display_name,{CITY} AS city,
                    r.phone,r.observaciones AS observations FROM bsale.rutero r
                    WHERE r.company_id=3 AND r.activo IS TRUE AND LOWER(BTRIM(r.vendedor))=%s AND r.bsale_id=%s""",
                    (code,client_id))
        item=cur.fetchone()
        if not item:
            raise HTTPException(404,"Cliente no pertenece a tu cartera activa.")
        start=day-timedelta(days=HISTORY_DAYS-1)
        cutoff=day-timedelta(days=RECOVERY_DAYS)
        cur.execute(f"""SELECT MAX({DAY}) AS last_purchase,COUNT(*) AS purchases_180d,
            COUNT(*) FILTER(WHERE {DAY}>%s) AS purchases_30d,
            COALESCE(SUM(v.total_amount_sales) FILTER(WHERE {DAY}>%s),0) AS billed_30d
            FROM distribuidora.v_sales v WHERE v.client_id=%s AND v.is_sale=1
            AND v.document_type_id IN (1,6) AND {DAY} BETWEEN %s AND %s""",
            (cutoff,cutoff,client_id,start,day))
        stats=dict(cur.fetchone())
        last=stats["last_purchase"]
        stats["days_without_purchase"]=(day-last).days if last else None
        cur.execute(f"""SELECT {DAY} AS purchase_date,v.document_type_id,v.number,
                     v.total_amount_sales AS amount
            FROM distribuidora.v_sales v WHERE v.client_id=%s AND v.is_sale=1
            AND v.document_type_id IN (1,6) AND {DAY} BETWEEN %s AND %s
            ORDER BY v.emission_date DESC,v.document_id DESC LIMIT 10""",(client_id,start,day))
        recent=[dict(r) for r in cur.fetchall()]
        # Stable SKU identity; catalog labels enrich actual purchase lines. No payload exposed.
        cur.execute(f"""WITH lines AS (
            SELECT dd.variant_id,MAX(dd.variant_description) AS history_label,MAX(dd.variant_code) AS history_code,
                COUNT(DISTINCT v.document_id) AS purchases,COALESCE(SUM(dd.quantity),0) AS units,
                MAX({DAY}) AS last_purchase
            FROM distribuidora.v_sales v
            JOIN distribuidora.document_details dd ON dd.document_id=v.document_id
            WHERE v.client_id=%s AND v.is_sale=1 AND v.document_type_id IN (1,6)
                AND {DAY} BETWEEN %s AND %s AND dd.variant_id IS NOT NULL AND dd.quantity>0
            GROUP BY dd.variant_id
        ), enriched AS (
            SELECT l.*,p.name AS product_name,pt.name AS product_type,
                COALESCE(NULLIF(bv.description,''),l.history_label) AS variant,
                COALESCE(NULLIF(bv.code,''),l.history_code) AS sku
            FROM lines l
            LEFT JOIN bsale.variants bv ON bv.company_id=3 AND bv.bsale_id=l.variant_id
            LEFT JOIN bsale.products p ON p.company_id=3 AND p.bsale_id=bv.product_id
            LEFT JOIN bsale.product_types pt ON pt.company_id=3 AND pt.bsale_id=p.product_type_id
        )
        SELECT * FROM enriched ORDER BY purchases DESC,units DESC,variant_id LIMIT 30""",(client_id,start,day))
        products=[dict(r) for r in cur.fetchall()]
        # Show only the most frequently purchased SKUs as suggestions, not assumed lost sales.
        habitual=products[:10]
        discontinued=[p for p in products if p["purchases"]>=2 and p["last_purchase"]<=cutoff][:10]
        return {"client":dict(item),"stats":stats,"recent_purchases":recent,"habitual":habitual,
                "not_recent":discontinued,"date":day,"history_from":start,"source":SOURCE}
