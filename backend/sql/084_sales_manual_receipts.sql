-- analytics · después de 083 y antes de desplegar el control de ventas.
-- La tabla es solo una referencia de precisión del informe comercial.
-- No crea ventas, no sustituye cabeceras y nunca alimenta la vista tributaria.
BEGIN;
SET LOCAL lock_timeout = '5s';
CREATE TABLE IF NOT EXISTS bsale_raw.sales_report_precision (
    company_id bigint NOT NULL,
    office_id bigint NOT NULL,
    document_id bigint NOT NULL,
    version_hash text NOT NULL,
    report_gross numeric(24,6) NOT NULL,
    report_net numeric(24,6) NOT NULL,
    source_sha256 text NOT NULL CHECK (source_sha256 ~ '^[a-f0-9]{64}$'),
    imported_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (company_id, office_id, document_id),
    CHECK (company_id=3 AND office_id=1 AND document_id>0),
    CHECK (length(version_hash)>0)
);
COMMENT ON TABLE bsale_raw.sales_report_precision IS
    'Detalle de ventas Bsale sumado por documento, sin signo de NC. Válido solo para su versión RAW verificada.';

-- Buscar el canje en todo el histórico, incluso si se facturó en otro mes.
-- Nunca unir por coincidencia de monto, cliente o folio entre tipos distintos.
CREATE OR REPLACE VIEW bsale_raw.bc_voucher_status AS
WITH vouchers AS (
    SELECT bsale_id,number,details_complete,
           count(*) OVER (PARTITION BY number) AS copies
    FROM bsale_raw.documents
    WHERE company_id=3 AND office_id=1 AND document_type_id=25
        AND state=0 AND missing_since IS NULL
), lines AS (
    SELECT d.document_id,d.bsale_id,d.related_detail_id,d.quantity
    FROM bsale_raw.document_details d JOIN vouchers v ON v.bsale_id=d.document_id
    WHERE d.company_id=3
), fiscal AS (
    SELECT d.bsale_id,d.related_detail_id,d.quantity
    FROM bsale_raw.document_details d JOIN bsale_raw.documents f
        ON f.company_id=d.company_id AND f.bsale_id=d.document_id
    WHERE f.company_id=3 AND f.office_id=1 AND f.document_type_id IN (1,6,10)
        AND f.state=0 AND f.missing_since IS NULL
), matches AS (
    SELECT l.document_id,l.bsale_id,f.bsale_id AS fiscal_line,f.quantity
    FROM lines l JOIN fiscal f ON f.related_detail_id=l.bsale_id AND f.related_detail_id>0
    UNION
    SELECT l.document_id,l.bsale_id,f.bsale_id,f.quantity
    FROM lines l JOIN fiscal f ON l.related_detail_id=f.bsale_id AND l.related_detail_id>0
), linked AS (
    SELECT document_id,bsale_id,sum(quantity) AS quantity
    FROM matches GROUP BY document_id,bsale_id
), shared_origin AS (
    SELECT DISTINCT l.document_id
    FROM lines l JOIN fiscal f ON f.related_detail_id=l.related_detail_id
    WHERE l.related_detail_id>0
)
SELECT v.bsale_id,
    CASE WHEN NOT v.details_complete OR v.number IS NULL OR v.copies>1
              OR count(l.bsale_id)=0 THEN 'review'
         WHEN count(k.bsale_id)=0 AND o.document_id IS NULL THEN 'sale'
         WHEN count(k.bsale_id)=count(l.bsale_id)
              AND bool_and(l.quantity IS NOT NULL AND k.quantity IS NOT DISTINCT FROM l.quantity)
              THEN 'linked'
         ELSE 'review' END AS disposition
FROM vouchers v LEFT JOIN lines l ON l.document_id=v.bsale_id
LEFT JOIN linked k ON k.document_id=l.document_id AND k.bsale_id=l.bsale_id
LEFT JOIN shared_origin o ON o.document_id=v.bsale_id
GROUP BY o.document_id,v.bsale_id,v.number,v.copies,v.details_complete;
COMMIT;
