"""Publish a complete catalog snapshot without contacting Bsale again."""
from contextlib import closing

from backend.services.bsale.product_master_mapping import refresh_all_mappings

# Resolve the SEC from an explicit token only. A split between the product name,
# description, saved variant or master is a review case, never an overwrite.
_STAGE = r"""
CREATE TEMP TABLE daily_variants ON COMMIT DROP AS
WITH variants AS (
    SELECT v.company_id, v.bsale_id, v.product_id, v.code, v.description,
        NULLIF(BTRIM(v.bar_code),'') AS barcode, p.name, p.bsale_id IS NULL AS orphan, t.name AS category,
        NULLIF(v.units_per_box,0) AS source_sec, token.lo, token.hi,
        count(*) OVER (PARTITION BY v.company_id,BTRIM(v.bar_code)) AS copies
    FROM unnest(%s::bigint[],%s::bigint[]) AS ids(company_id,variant_id)
    JOIN bsale.variants v ON v.company_id=ids.company_id AND v.bsale_id=ids.variant_id
    LEFT JOIN bsale.products p ON p.company_id=v.company_id AND p.bsale_id=v.product_id
    LEFT JOIN bsale.product_types t ON t.company_id=p.company_id AND t.bsale_id=p.product_type_id
    LEFT JOIN LATERAL (
        SELECT min(m[1]::int) lo, max(m[1]::int) hi
        FROM regexp_matches(concat_ws(' ',p.name,v.description),
            '\mSEC[[:space:]:.-]*([1-9][0-9]{0,3})\M','gi') m
    ) token ON true
), checked AS (
    SELECT variants.*,
        bool_or(copies>1 OR orphan) OVER (PARTITION BY barcode) AS ambiguous,
        min(least(lo,source_sec)) OVER (PARTITION BY barcode) AS low_sec,
        max(greatest(hi,source_sec)) OVER (PARTITION BY barcode) AS high_sec
    FROM variants
)
SELECT c.*, pm.id AS previous_id,
    coalesce(c.low_sec<>c.high_sec OR c.low_sec<=0 OR
             NULLIF(pm.units_per_box,0)<>c.low_sec,false) AS conflict
FROM checked c LEFT JOIN bsale.products_master pm ON pm.barcode=c.barcode
"""

_FILL = """
UPDATE bsale.variants v SET units_per_box=d.lo
FROM daily_variants d
WHERE v.company_id=d.company_id AND v.bsale_id=d.bsale_id
    AND NOT d.orphan AND coalesce(v.units_per_box,0)=0 AND d.lo IS NOT NULL AND d.lo=d.hi
    AND (d.barcode IS NULL OR (NOT d.ambiguous AND NOT d.conflict))
"""

_PUBLISH = """
WITH ranked AS (
    SELECT d.*, row_number() OVER (PARTITION BY barcode ORDER BY company_id,bsale_id) AS rank,
        jsonb_agg(company_id) OVER (
            PARTITION BY barcode ORDER BY company_id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS companies
    FROM daily_variants d WHERE barcode IS NOT NULL AND NOT ambiguous
)
INSERT INTO bsale.products_master AS pm
    (barcode,sku,product_id,variant_id,product_name,variant_name,product_type,
     companies,units_per_box,last_bsale_sync_at)
SELECT barcode,code,product_id,bsale_id,name,description,category,companies,
    CASE WHEN NOT conflict THEN low_sec END,now()
FROM ranked WHERE rank=1 ORDER BY barcode
ON CONFLICT (barcode) DO UPDATE SET
    product_id=CASE WHEN pm.variant_id IS NULL THEN excluded.product_id ELSE pm.product_id END,
    variant_id=coalesce(pm.variant_id,excluded.variant_id),
    product_name=coalesce(excluded.product_name,pm.product_name),
    variant_name=coalesce(excluded.variant_name,pm.variant_name),
    sku=coalesce(excluded.sku,pm.sku), product_type=coalesce(excluded.product_type,pm.product_type),
    companies=excluded.companies,
    units_per_box=coalesce(nullif(pm.units_per_box,0),excluded.units_per_box),
    last_bsale_sync_at=now(),updated_at=now()
"""

_AUDIT = """
SELECT count(*),count(*) FILTER(WHERE d.barcode IS NULL),
    count(DISTINCT d.barcode) FILTER(WHERE d.copies>1),
    count(DISTINCT d.barcode) FILTER(WHERE d.conflict),
    count(DISTINCT d.barcode) FILTER(WHERE previous_id IS NULL AND pm.id IS NOT NULL),
    count(DISTINCT d.barcode) FILTER(WHERE pm.id IS NULL AND NOT d.ambiguous),
    count(DISTINCT d.barcode) FILTER(WHERE pm.id IS NOT NULL AND coalesce(pm.units_per_box,0)=0)
FROM daily_variants d LEFT JOIN bsale.products_master pm ON pm.barcode=d.barcode
"""


def reconcile(connection_factory, snapshots):
    """One transaction for SEC, master and per-company links. No lifecycle deletes."""
    if not snapshots or not all(snapshots.values()):
        raise ValueError("Catálogo vacío. No se publicó el maestro.")
    pairs = [(cid, vid) for cid, ids in snapshots.items() for vid in ids]
    if len(set(pairs)) != len(pairs):
        raise ValueError("IDs de variantes repetidos en el catálogo.")
    companies, variants = zip(*pairs)
    with closing(connection_factory()) as conn, conn, conn.cursor() as cur:
        cur.execute("SET LOCAL lock_timeout='10s'")
        cur.execute("SET LOCAL statement_timeout='120s'")
        # Same lock as route_rules.manage and 079.
        cur.execute("SELECT pg_advisory_xact_lock(5079,1)")
        cur.execute(_STAGE, (list(companies), list(variants)))
        cur.execute("""SELECT count(*),count(*) FILTER(WHERE orphan),
                       count(DISTINCT company_id) FILTER(WHERE NOT orphan AND barcode IS NOT NULL)
                       FROM pg_temp.daily_variants""")
        staged, orphans, represented = cur.fetchone()
        if staged != len(pairs) or represented != len(snapshots):
            raise ValueError("Faltan variantes o una empresa sin datos válidos en la copia local.")
        cur.execute("""SELECT company_id,bsale_id FROM pg_temp.daily_variants
                       WHERE orphan ORDER BY company_id,bsale_id LIMIT 10""")
        sample = cur.fetchall()
        cur.execute(_FILL)
        filled = cur.rowcount
        cur.execute(_PUBLISH)
        written = cur.rowcount
        cur.execute(_AUDIT)
        total, blank, duplicates, conflicts, added, missing, no_sec = cur.fetchone()
        if missing or total != len(pairs):
            raise ValueError(f"Revisión del maestro fallida. Códigos sin ficha: {missing}")
        links = refresh_all_mappings(cur, active_snapshot=True)
    return dict(ok=True, variants=total, missing_product=orphans, missing_product_sample=sample, missing_barcode=blank, ambiguous_barcodes=duplicates,
                sec_conflicts=conflicts, sec_filled=filled, missing_sec=no_sec,
                master_added=added, master_synced=written, missing_master=missing, mappings=links)
