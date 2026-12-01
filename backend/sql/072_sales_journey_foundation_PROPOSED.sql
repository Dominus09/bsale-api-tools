-- Proposed additive migration. Apply manually after approval, to analytics.
-- No changes to legacy routes, users, Bsale, driver tables or sync jobs.
BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
CREATE SCHEMA IF NOT EXISTS sales;

CREATE TABLE IF NOT EXISTS sales.seller_links (
    seller_code text PRIMARY KEY CHECK (seller_code = lower(btrim(seller_code)) AND length(seller_code) BETWEEN 1 AND 80),
    user_id integer NOT NULL UNIQUE REFERENCES bsale.users(id) ON DELETE RESTRICT,
    updated_by integer NOT NULL CHECK (updated_by > 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS sales.seller_link_audit (
    id bigserial PRIMARY KEY,
    seller_code text NOT NULL,
    previous_user_id integer,
    new_user_id integer,
    actor_user_id integer NOT NULL CHECK (actor_user_id > 0),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS sales.journeys (
    id bigserial PRIMARY KEY,
    company_id bigint NOT NULL CHECK (company_id = 3),
    seller_code text NOT NULL,
    user_id integer NOT NULL REFERENCES bsale.users(id) ON DELETE RESTRICT,
    work_date date NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (company_id, seller_code, work_date),
    UNIQUE (company_id, user_id, work_date)
);
CREATE TABLE IF NOT EXISTS sales.journey_clients (
    id bigserial PRIMARY KEY,
    journey_id bigint NOT NULL REFERENCES sales.journeys(id) ON DELETE RESTRICT,
    company_id bigint NOT NULL CHECK (company_id = 3),
    client_bsale_id bigint NOT NULL,
    position integer NOT NULL CHECK (position > 0),
    display_name text NOT NULL,
    address text,
    city text,
    phone text,
    observations text,
    latitude double precision,
    longitude double precision,
    attention_type text NOT NULL CHECK (attention_type IN ('terreno','telefonico')),
    UNIQUE (journey_id, company_id, client_bsale_id),
    UNIQUE (journey_id, position)
);
COMMENT ON TABLE sales.journeys IS 'PWA Vendedores pilot: server-timestamped start and immutable daily agenda. Separate from legacy rutas_dia.';
COMMENT ON TABLE sales.journey_clients IS 'Snapshot of planned visits at start. This slice does not record completed visits, sales or attendance hours.';
COMMIT;
