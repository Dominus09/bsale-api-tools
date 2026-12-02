-- READ ONLY. analytics / BC (company 3, office 1).
-- Coverage inventory, not proof of API completeness. No DDL, DML or sync triggers.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '60s';
SET LOCAL lock_timeout = '3s';

SELECT current_database() AS database, current_timestamp AS checked_at;

SELECT company_id,document_type_id,role,active
FROM distribuidora.document_type_roles
WHERE company_id=3
ORDER BY document_type_id;

WITH inventory AS (
    SELECT 'legacy' AS source,
        date_trunc('month', emission_date AT TIME ZONE 'UTC')::date AS month,
        document_type_id,state,COUNT(*) AS documents,
        COUNT(DISTINCT client_id) AS clients,SUM(total_amount) AS gross_document_amount
    FROM distribuidora.documents
    WHERE company_id=3 AND office_id=1 AND document_type_id IN (1,6,9)
      AND emission_date >= TIMESTAMPTZ '2026-01-01 00:00:00+00'
      AND emission_date < TIMESTAMPTZ '2027-01-01 00:00:00+00'
    GROUP BY 2,3,4
    UNION ALL
    SELECT 'raw',date_trunc('month', emission_date::timestamp)::date,
        document_type_id,state,COUNT(*),COUNT(DISTINCT client_id),SUM(total_amount)
    FROM bsale_raw.documents
    WHERE company_id=3 AND office_id=1 AND document_type_id IN (1,6,9)
      AND emission_date >= DATE '2026-01-01' AND emission_date < DATE '2027-01-01'
      AND missing_since IS NULL
    GROUP BY 2,3,4
)
SELECT * FROM inventory ORDER BY month,document_type_id,state,source;

-- Last completed month detail diagnostics; adjust dates only after verifying scope.
SELECT d.document_type_id,COUNT(*) AS documents,
    COUNT(*) FILTER (WHERE NOT EXISTS (
        SELECT 1 FROM distribuidora.document_details x WHERE x.document_id=d.document_id
    )) AS documents_without_any_lines
FROM distribuidora.documents d
WHERE d.company_id=3 AND d.office_id=1 AND d.document_type_id IN (1,6,9)
    AND d.emission_date >= TIMESTAMPTZ '2026-11-01 00:00:00+00'
    AND d.emission_date < TIMESTAMPTZ '2026-12-01 00:00:00+00'
GROUP BY d.document_type_id ORDER BY d.document_type_id;

SELECT d.document_type_id,COUNT(*) AS documents,
    COUNT(*) FILTER (WHERE NOT d.details_complete OR d.details_count IS NULL OR d.version_hash IS NULL
        OR d.details_count <> x.actual_lines OR x.incompatible_hashes > 0) AS incomplete_or_inconsistent
FROM bsale_raw.documents d
LEFT JOIN LATERAL (
    SELECT COUNT(*) AS actual_lines,
        COUNT(*) FILTER (WHERE l.document_version_hash IS DISTINCT FROM d.version_hash) AS incompatible_hashes
    FROM bsale_raw.document_details l WHERE l.company_id=d.company_id AND l.document_id=d.bsale_id
) x ON TRUE
WHERE d.company_id=3 AND d.office_id=1 AND d.document_type_id IN (1,6,9)
    AND d.emission_date >= DATE '2026-11-01' AND d.emission_date < DATE '2026-12-01'
    AND d.missing_since IS NULL
GROUP BY d.document_type_id ORDER BY d.document_type_id;

SELECT sync_type,mode,office_id,status,last_success_at,last_watermark,updated_at
FROM distribuidora.sync_state WHERE office_id=1 ORDER BY sync_type,mode;

SELECT resource,scope,status,last_success_at,updated_at
FROM bsale_raw.sync_state WHERE company_id=3 AND resource='documents' ORDER BY scope;

COMMIT;
