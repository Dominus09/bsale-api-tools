-- analytics, after 075. No campaign or price data is seeded.
BEGIN;
SET LOCAL lock_timeout='5s';
ALTER TABLE sales.strategies ADD COLUMN IF NOT EXISTS policy jsonb;
CREATE TABLE IF NOT EXISTS sales.recovery_uses (
    client_id bigint NOT NULL,
    last_purchase date NOT NULL,
    strategy_id bigint NOT NULL REFERENCES sales.strategies(id),
    strategy_revision integer NOT NULL,
    seller_code text NOT NULL,
    actor_user_id integer NOT NULL REFERENCES bsale.users(id),
    rate integer NOT NULL CHECK(rate BETWEEN 1 AND 99),
    registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (client_id,last_purchase)
);
COMMIT;
