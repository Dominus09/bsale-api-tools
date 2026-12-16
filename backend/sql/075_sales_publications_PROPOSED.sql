-- analytics · additive · after 074. Apply manually before redeploy.
BEGIN;
SET LOCAL lock_timeout='5s';
CREATE TABLE IF NOT EXISTS sales.strategies (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 title text NOT NULL CHECK(length(title) BETWEEN 1 AND 120),
 description text NOT NULL CHECK(length(description) BETWEEN 1 AND 3000),
 flyer text NOT NULL CHECK(length(flyer)<=600000),
 starts_on date NOT NULL,
 ends_on date NOT NULL CHECK(ends_on>=starts_on),
 seller_codes text[] NOT NULL DEFAULT '{}',
 highlighted boolean NOT NULL DEFAULT false,
 status text NOT NULL CHECK(status IN ('draft','published','suspended')),
 revision integer NOT NULL DEFAULT 1,
 actor_user_id integer NOT NULL REFERENCES bsale.users(id),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS sales_strategies_dates ON sales.strategies(starts_on,ends_on) WHERE status='published';
CREATE TABLE IF NOT EXISTS sales.weekly_focus (
 week_start date PRIMARY KEY CHECK(extract(isodow from week_start)=1),
 items jsonb NOT NULL CHECK(jsonb_typeof(items)='array' AND jsonb_array_length(items)<=30),
 revision integer NOT NULL DEFAULT 1,
 actor_user_id integer NOT NULL REFERENCES bsale.users(id),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
COMMIT;
