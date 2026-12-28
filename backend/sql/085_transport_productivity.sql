-- analytics · Adición para simulación, sin acceso a remuneraciones.
-- No modifica pedidos, picking, entregas, cuentas ni permisos.
-- Cada instalación define sus propios tramos y vigencia en una carga privada.
BEGIN;
SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS distribuidora.transport_policy (
    effective_month date PRIMARY KEY CHECK (extract(day FROM effective_month) = 1),
    version text UNIQUE NOT NULL CHECK (length(trim(version)) > 0),
    routes jsonb NOT NULL CHECK (jsonb_typeof(routes) = 'array' AND jsonb_array_length(routes)>0),
    boxes jsonb NOT NULL CHECK (jsonb_typeof(boxes) = 'array' AND jsonb_array_length(boxes)>0),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS distribuidora.transport_helper (
    id bigserial PRIMARY KEY,
    name text NOT NULL CHECK (length(trim(name)) BETWEEN 3 AND 80),
    created_by integer NOT NULL REFERENCES bsale.users(id),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS transport_helper_unique_name
    ON distribuidora.transport_helper(lower(trim(name)));

-- Diario de eventos. La última versión de cada decisión conserva la huella del
-- picking, las entregas y la tripulación que se revisaron. Las anteriores se preservan.
CREATE TABLE IF NOT EXISTS distribuidora.transport_event (
    id bigserial PRIMARY KEY,
    period date NOT NULL CHECK (extract(day FROM period)=1),
    -- Solo un escritor puede extender cada corte, incluso con transacciones simultáneas.
    previous_id bigint NOT NULL CHECK (previous_id>=0),
    UNIQUE (period, previous_id),
    kind text NOT NULL CHECK (kind IN ('workers','crew','review','boxes','close','reopen')),
    plan_id bigint REFERENCES distribuidora.dispatch_plan(id),
    worker_key text,
    actor_id integer NOT NULL REFERENCES bsale.users(id),
    reason text NOT NULL CHECK (length(trim(reason)) BETWEEN 5 AND 300),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    happened_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK ((kind IN ('crew','review','boxes')) = (plan_id IS NOT NULL)),
    CHECK ((kind='review') = (worker_key IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS transport_event_period_idx ON distribuidora.transport_event(period, id DESC);
COMMENT ON TABLE distribuidora.transport_event IS
    'Productividad de transporte. Revisiones individuales, dotación y cortes mensuales de simulación. No genera pagos.';
COMMIT;
