-- analytics · ejecutar después de 080_sales_recovery.sql. No modifica ruteros ni Bsale.
BEGIN;
SET LOCAL lock_timeout='5s';
DO $$
BEGIN
    IF to_regclass('sales.recovery_contacts') IS NULL THEN
        RAISE EXCEPTION 'Primero ejecute 080_sales_recovery.sql';
    END IF;
END $$;
CREATE TABLE IF NOT EXISTS sales.recovery_assignments (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    company_id integer NOT NULL CHECK (company_id=3),
    client_id bigint NOT NULL CHECK (client_id>0),
    seller_code text NOT NULL,
    client_name text NOT NULL,
    city text,
    last_purchase date NOT NULL,
    assigned_by integer NOT NULL REFERENCES bsale.users(id),
    assigned_at timestamptz NOT NULL,
    deadline timestamptz NOT NULL,
    CHECK (deadline=assigned_at+interval '336 hours')
);
CREATE INDEX IF NOT EXISTS recovery_assignment_history
    ON sales.recovery_assignments(company_id, seller_code, assigned_at DESC);
CREATE INDEX IF NOT EXISTS recovery_assignment_active
    ON sales.recovery_assignments(company_id, client_id, deadline DESC);
COMMIT;
