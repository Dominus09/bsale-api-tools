-- Additive migration. Apply manually only after QA and approval, to analytics.
-- Requires 072. No writes to legacy routes, Bsale or delivery tables.
BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

CREATE TABLE IF NOT EXISTS sales.visit_results (
    journey_client_id bigint PRIMARY KEY REFERENCES sales.journey_clients(id) ON DELETE RESTRICT,
    actor_user_id integer NOT NULL REFERENCES bsale.users(id) ON DELETE RESTRICT,
    request_id uuid NOT NULL,
    payload_sha256 text NOT NULL CHECK (length(payload_sha256) = 64),
    result text NOT NULL CHECK (result IN ('order_declared','no_order','unavailable')),
    reason text CHECK (length(btrim(reason)) BETWEEN 1 AND 500),
    observations text CHECK (length(observations) <= 1000),
    channel text NOT NULL CHECK (channel IN ('terreno','telefonico')),
    gps_lat double precision,
    gps_lon double precision,
    gps_accuracy_m double precision,
    distance_m double precision,
    location_status text NOT NULL CHECK (location_status IN ('validated','review','not_required')),
    location_reason text,
    location_note text CHECK (length(location_note) <= 500),
    photo_key text,
    photo_sha256 text,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (result = 'order_declared' OR reason IS NOT NULL),
    CHECK ((gps_lat IS NULL AND gps_lon IS NULL AND gps_accuracy_m IS NULL) OR
           (gps_lat IS NOT NULL AND gps_lon IS NOT NULL AND gps_accuracy_m IS NOT NULL AND
            gps_lat BETWEEN -90 AND 90 AND gps_lon BETWEEN -180 AND 180 AND gps_accuracy_m BETWEEN 0 AND 100000)),
    CHECK (distance_m IS NULL OR distance_m BETWEEN 0 AND 20100000),
    CHECK ((channel = 'terreno' AND photo_key IS NOT NULL AND photo_sha256 IS NOT NULL
            AND length(photo_sha256) = 64 AND location_status IN ('validated','review')) OR
           (channel = 'telefonico' AND photo_key IS NULL AND photo_sha256 IS NULL
            AND gps_lat IS NULL AND distance_m IS NULL AND location_status = 'not_required')),
    CHECK (location_status <> 'validated' OR (gps_lat IS NOT NULL AND distance_m IS NOT NULL
           AND distance_m <= 250 AND gps_accuracy_m <= 100)),
    CHECK (location_status <> 'review' OR (location_reason IS NOT NULL AND location_note IS NOT NULL
           AND length(btrim(location_note)) > 0))
);
CREATE TABLE IF NOT EXISTS sales.journey_closures (
    journey_id bigint PRIMARY KEY REFERENCES sales.journeys(id) ON DELETE RESTRICT,
    actor_user_id integer NOT NULL REFERENCES bsale.users(id) ON DELETE RESTRICT,
    pending_count integer NOT NULL CHECK (pending_count >= 0),
    pending_reason text CHECK (length(btrim(pending_reason)) BETWEEN 1 AND 500),
    closed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (pending_count = 0 OR pending_reason IS NOT NULL)
);
COMMENT ON TABLE sales.visit_results IS 'One immutable declared commercial result per planned client; not a Bsale sale. Evidence private in existing R2.';
COMMENT ON TABLE sales.journey_closures IS 'Server-confirmed daily commercial closure; remaining clients stay pending.';
COMMIT;
