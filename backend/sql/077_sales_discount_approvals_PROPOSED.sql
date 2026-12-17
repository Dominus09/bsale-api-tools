-- analytics · ejecutar después de 076. Las propuestas no crean documentos en Bsale.
BEGIN;
SET LOCAL lock_timeout='5s';

CREATE TABLE IF NOT EXISTS sales.discount_requests (
    ticket uuid PRIMARY KEY,
    work_day date NOT NULL,
    seller_code text NOT NULL,
    seller_user_id integer NOT NULL REFERENCES bsale.users(id),
    client_id bigint NOT NULL,
    strategy_id bigint NOT NULL REFERENCES sales.strategies(id),
    revision integer NOT NULL,
    proposal jsonb NOT NULL,
    quote jsonb NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','approved','rejected','cancelled')),
    requested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    decided_by integer REFERENCES bsale.users(id),
    decided_at timestamptz,
    cancelled_at timestamptz,
    CHECK (decided_by IS NULL OR decided_by<>seller_user_id),
    CHECK ((status IN ('approved','rejected'))=(decided_by IS NOT NULL AND decided_at IS NOT NULL)),
    CHECK (status<>'cancelled' OR cancelled_at IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS sales_discount_requests_day ON sales.discount_requests(work_day,status,requested_at);

-- One-time change only for the current published 10-tier route matrices at 6%.
-- Keep a record of the old policy and invalidate old offline approvals by revision.
CREATE TABLE IF NOT EXISTS sales.discount_cap_077 (
    strategy_id bigint PRIMARY KEY REFERENCES sales.strategies(id),
    previous_revision integer NOT NULL,
    previous_policy jsonb NOT NULL,
    changed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    changed_by text NOT NULL DEFAULT current_user
);
WITH saved AS (
    INSERT INTO sales.discount_cap_077(strategy_id,previous_revision,previous_policy)
    SELECT id,revision,policy FROM sales.strategies
    WHERE status='published' AND (now() AT TIME ZONE 'America/Santiago')::date BETWEEN starts_on AND ends_on
      AND policy->>'seller_cap'='6' AND jsonb_array_length(policy->'boxes')=10
      AND jsonb_array_length(policy->'bottles')=10
    FOR UPDATE
    ON CONFLICT DO NOTHING RETURNING *
)
UPDATE sales.strategies s SET policy=jsonb_set(s.policy,'{seller_cap}','8'::jsonb),
    revision=s.revision+1,updated_at=clock_timestamp()
FROM saved WHERE s.id=saved.strategy_id AND s.revision=saved.previous_revision
RETURNING s.id,s.title,s.revision,s.policy->>'seller_cap' AS nuevo_tope;
COMMIT;
