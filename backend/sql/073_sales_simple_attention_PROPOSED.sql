-- REPLACES the previous unapproved 073 draft. Do not apply the previous draft.
-- Additive, requires 072, manual apply to analytics after QA/approval.
BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
CREATE TABLE IF NOT EXISTS sales.client_attentions (
    journey_client_id bigint PRIMARY KEY REFERENCES sales.journey_clients(id) ON DELETE RESTRICT,
    actor_user_id integer NOT NULL REFERENCES bsale.users(id) ON DELETE RESTRICT,
    status text NOT NULL CHECK (status IN ('done','not_done')),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
COMMENT ON TABLE sales.client_attentions IS 'Simple declared visit/contact status; not a confirmed Bsale purchase or attendance record.';

-- Optional calls may occur independently of a field journey.
CREATE TABLE IF NOT EXISTS sales.phone_contacts (
    request_id uuid PRIMARY KEY,
    company_id integer NOT NULL CHECK(company_id=3),
    seller_code text NOT NULL,
    actor_user_id integer NOT NULL REFERENCES bsale.users(id),
    client_bsale_id bigint NOT NULL CHECK(client_bsale_id>0),
    work_date date NOT NULL,
    status text NOT NULL CHECK(status IN ('done','not_done')),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS phone_contacts_week
    ON sales.phone_contacts(seller_code, work_date, client_bsale_id);

-- Append-only history. No anchor means the weekly plan is unchanged.
CREATE TABLE IF NOT EXISTS sales.achao_schedule (
    revision bigserial PRIMARY KEY,
    anchor_day date CHECK(extract(isodow from anchor_day)=4),
    actor_user_id integer NOT NULL REFERENCES bsale.users(id),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
COMMIT;
