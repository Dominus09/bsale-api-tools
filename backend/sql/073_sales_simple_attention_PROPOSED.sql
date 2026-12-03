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
COMMIT;
