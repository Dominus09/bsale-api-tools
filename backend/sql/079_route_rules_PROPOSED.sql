-- analytics, después de 078. Mantiene cada variante por empresa e ID.
BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SELECT pg_advisory_xact_lock(5079,1);
CREATE TABLE IF NOT EXISTS sales.route_rules(
  variant_id bigint PRIMARY KEY,
  mode text NOT NULL CHECK(mode IN ('pending','boxes','packs','sacks','flour','bottles')),
  restriction text CHECK(restriction IN ('total','volume')),
  reason text, until_day date,
  confirmed_sec integer CHECK(confirmed_sec BETWEEN 1 AND 9999),
  special_box integer CHECK(special_box>0), special_min integer CHECK(special_min>0), special_rate integer CHECK(special_rate=12),
  CHECK ((special_min IS NULL)=(special_rate IS NULL) AND (special_min IS NULL)=(special_box IS NULL)),
  joker_from date, joker_to date,
  revision int NOT NULL DEFAULT 1,
  actor_id bigint, changed_at timestamptz NOT NULL DEFAULT now(),
  CHECK ((joker_from IS NULL AND joker_to IS NULL) OR (joker_from IS NOT NULL AND joker_to IS NOT NULL AND joker_from<=joker_to)),
  CHECK (restriction IS NULL OR nullif(btrim(reason),'') IS NOT NULL)
);
CREATE TABLE IF NOT EXISTS sales.route_rule_audit(
  id bigserial PRIMARY KEY,variant_id bigint NOT NULL,actor_id bigint NOT NULL,
  before_data jsonb,after_data jsonb NOT NULL,changed_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS sales.route_installations(key text PRIMARY KEY,installed_at timestamptz DEFAULT now());

CREATE OR REPLACE VIEW sales.route_variants AS
WITH raw AS (
 SELECT v.bsale_id AS id,p.name,v.description,v.code,t.name AS category,
   nullif(btrim(v.bar_code),'') AS barcode,v.product_id,v.units_per_box AS source_sec,
   count(*) OVER (PARTITION BY btrim(v.bar_code)) AS copies,
   concat_ws(' ',p.name,v.description) AS label
 FROM bsale.variants v JOIN bsale_raw.variants rv ON rv.company_id=3 AND rv.bsale_id=v.bsale_id
 JOIN bsale.products p ON p.company_id=3 AND p.bsale_id=v.product_id
 LEFT JOIN bsale.product_types t ON t.company_id=3 AND t.bsale_id=p.product_type_id
 WHERE v.company_id=3 AND rv.state=0 AND rv.missing_since IS NULL
), candidates AS (
 SELECT raw.*,m.id AS master_id,m.units_per_box AS master_sec,
   sec.lo AS text_sec,sec.hi AS other_sec
 FROM raw LEFT JOIN bsale.products_master m ON m.barcode=raw.barcode AND raw.copies=1
 LEFT JOIN LATERAL (
   SELECT min(hit[1]::int) lo,max(hit[1]::int) hi FROM
   regexp_matches(raw.label,'\mSEC[[:space:]:.-]*([1-9][0-9]{0,3})\M','gi') hit
 ) sec ON true
), checked AS (
 SELECT candidates.*, (copies>1 AND barcode IS NOT NULL OR
    coalesce(master_sec<>source_sec,false) OR coalesce(text_sec<>other_sec,false) OR
    coalesce(master_sec<>text_sec,false) OR coalesce(source_sec<>text_sec,false) OR
    coalesce(master_sec<=0,false) OR coalesce(source_sec<=0,false)) AS conflict
 FROM candidates
)
SELECT checked.*, CASE WHEN NOT conflict THEN coalesce(master_sec,source_sec,text_sec) END AS sec
FROM checked;

-- Completa solo códigos inequívocos. Nunca reemplaza un registro existente.
CREATE OR REPLACE FUNCTION sales.add_missing_route_products() RETURNS integer LANGUAGE plpgsql AS $$
DECLARE added integer;
BEGIN
 INSERT INTO bsale.products_master(barcode,sku,product_id,variant_id,product_name,variant_name,product_type,companies,units_per_box)
 SELECT barcode,code,product_id,id,name,description,category,'[3]'::jsonb,sec
 FROM sales.route_variants WHERE master_id IS NULL AND copies=1 AND barcode IS NOT NULL
 ON CONFLICT DO NOTHING;
 GET DIAGNOSTICS added=ROW_COUNT;
 RETURN added;
END $$;
SELECT sales.add_missing_route_products() AS altas_maestro;
-- LOCAL_SETUP
COMMIT;
SELECT count(*) AS activas,count(master_id) AS vinculadas,count(*) FILTER(WHERE conflict) AS sec_en_revision,
 count(*) FILTER(WHERE sec IS NULL AND NOT conflict) AS sin_sec FROM sales.route_variants;
