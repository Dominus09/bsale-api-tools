-- SALES RAW pilot (manual approval required). Apply to analytics after QA.
-- Requires existing RAW 001,002,006. Additive: no rewrite of existing tables or OC.
-- Explicit CREATE: unexpected existing objects fail atomically instead of hiding drift.
BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

CREATE TABLE bsale_raw.sales_sync_windows (
    id BIGSERIAL PRIMARY KEY,
    company_id BIGINT NOT NULL REFERENCES bsale.companies(company_id) ON DELETE RESTRICT,
    office_id BIGINT NOT NULL CHECK (office_id > 0),
    document_type_id BIGINT NOT NULL CHECK (document_type_id > 0),
    emission_date DATE NOT NULL,
    generation INTEGER NOT NULL DEFAULT 1 CHECK (generation > 0),
    expected_count INTEGER NOT NULL CHECK (expected_count >= 0),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','loading','complete','blocked')),
    manifest_checked_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    completed_at TIMESTAMPTZ,
    last_error TEXT,
    UNIQUE (company_id,office_id,document_type_id,emission_date),
    CHECK ((status = 'complete') = (completed_at IS NOT NULL))
);

CREATE TABLE bsale_raw.sales_sync_documents (
    window_id BIGINT NOT NULL REFERENCES bsale_raw.sales_sync_windows(id) ON DELETE RESTRICT,
    document_id BIGINT NOT NULL CHECK (document_id > 0),
    active BOOLEAN NOT NULL DEFAULT true,
    expected_state SMALLINT NOT NULL CHECK (expected_state IN (0,1)),
    expected_client_id BIGINT,
    expected_amount NUMERIC NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','processing','complete','error')),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_attempt_at TIMESTAMPTZ,
    retry_at TIMESTAMPTZ,
    last_error TEXT,
    version_hash TEXT,
    completed_at TIMESTAMPTZ,
    PRIMARY KEY (window_id,document_id),
    CHECK ((status = 'complete') = (version_hash IS NOT NULL AND completed_at IS NOT NULL))
);
CREATE INDEX ix_sales_sync_claim ON bsale_raw.sales_sync_documents(window_id,status,retry_at,attempts,document_id)
    WHERE active AND status IN ('pending','error');

-- Taxes are not part of the OC bundle/version contract. This extension preserves
-- a full sales-specific hash over the existing base bundle and actual tax rows.
CREATE TABLE bsale_raw.sales_document_meta (
    company_id BIGINT NOT NULL,
    document_id BIGINT NOT NULL,
    base_version_hash TEXT NOT NULL CHECK (length(base_version_hash)=64),
    sales_version_hash TEXT NOT NULL CHECK (length(sales_version_hash)=64),
    details_count INTEGER NOT NULL CHECK (details_count>=0),
    references_count INTEGER NOT NULL CHECK (references_count>=0),
    sellers_count INTEGER NOT NULL CHECK (sellers_count>=0),
    attributes_count INTEGER NOT NULL CHECK (attributes_count>=0),
    taxes_count INTEGER NOT NULL CHECK (taxes_count>=0),
    taxes_payload JSONB NOT NULL CHECK (jsonb_typeof(taxes_payload)='array'),
    api_fetched_at TIMESTAMPTZ NOT NULL,
    verified_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (company_id,document_id),
    FOREIGN KEY (company_id,document_id)
        REFERENCES bsale_raw.documents(company_id,bsale_id) ON DELETE RESTRICT,
    CHECK (jsonb_array_length(taxes_payload)=taxes_count)
);

CREATE TABLE bsale_raw.sales_document_change_log (
    id BIGSERIAL PRIMARY KEY,
    company_id BIGINT NOT NULL,
    document_id BIGINT NOT NULL,
    previous_sales_version_hash TEXT,
    sales_version_hash TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    FOREIGN KEY (company_id,document_id)
        REFERENCES bsale_raw.documents(company_id,bsale_id) ON DELETE RESTRICT
);
CREATE INDEX ix_sales_document_change ON bsale_raw.sales_document_change_log(company_id,document_id,id);

REVOKE ALL ON bsale_raw.sales_sync_windows,bsale_raw.sales_sync_documents,
    bsale_raw.sales_document_meta,bsale_raw.sales_document_change_log FROM PUBLIC;
COMMENT ON TABLE bsale_raw.sales_sync_windows IS
    'Manifest coverage by company/office/type/closed UTC emission day. Completion requires API ID reconciliation and complete stored bundles.';
COMMENT ON TABLE bsale_raw.sales_sync_documents IS
    'Persistent discovered document queue. Single company worker guarded by a session advisory lock; interrupted claims recovered on next run.';
COMMENT ON TABLE bsale_raw.sales_document_meta IS
    'Sales taxes and full sales hash. Restricted raw data. No stock refresh or change to OC version semantics.';
COMMIT;
