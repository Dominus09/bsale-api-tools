-- analytics · después de 079. Solo gestiones de recuperación, sin escrituras en Bsale.
BEGIN;
SET LOCAL lock_timeout='5s';
CREATE TABLE IF NOT EXISTS sales.recovery_contacts (
    request_id uuid PRIMARY KEY,
    company_id integer NOT NULL CHECK (company_id=3),
    seller_code text NOT NULL,
    actor integer NOT NULL REFERENCES bsale.users(id),
    client_id bigint NOT NULL,
    work_date date NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    channel text NOT NULL CHECK (channel IN ('terreno','telefonico','whatsapp')),
    status text NOT NULL CHECK (status IN ('done','not_done')),
    reason text NOT NULL CHECK (length(trim(reason)) BETWEEN 1 AND 60),
    note text NOT NULL CHECK (length(note)<=400),
    follow_up date CHECK (follow_up >= work_date)
);
CREATE INDEX IF NOT EXISTS recovery_contacts_latest ON sales.recovery_contacts
    (company_id,seller_code,client_id,recorded_at DESC);
COMMIT;
