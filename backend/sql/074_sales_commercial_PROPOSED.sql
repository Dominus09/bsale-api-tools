-- analytics, after 073. Additive. Optional until enabled by the operator.
BEGIN;
SET LOCAL lock_timeout='5s';
CREATE TABLE IF NOT EXISTS sales.commercial_plan (
  seller_code text NOT NULL REFERENCES bsale.vendedores_app(codigo),
  month_start date NOT NULL CHECK (extract(day from month_start)=1),
  net_goal bigint CHECK (net_goal>0),
  client_goal integer CHECK (client_goal>0),
  focus text NOT NULL DEFAULT '',
  offers text NOT NULL DEFAULT '',
  week_start date NOT NULL,
  revision integer NOT NULL DEFAULT 1,
  actor_user_id integer NOT NULL REFERENCES bsale.users(id),
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY(seller_code,month_start)
);
CREATE TABLE IF NOT EXISTS sales.attention_notes (
  journey_client_id bigint PRIMARY KEY REFERENCES sales.client_attentions(journey_client_id),
  reason text NOT NULL CHECK(length(reason)<=60),
  note text NOT NULL CHECK(length(note)<=400),
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
COMMIT;
