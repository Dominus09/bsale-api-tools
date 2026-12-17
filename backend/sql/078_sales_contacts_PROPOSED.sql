-- analytics · aplicar después de 077. Sin cambios a bsale.rutero ni envíos a Bsale.
BEGIN;
SET LOCAL lock_timeout='5s';
CREATE TABLE IF NOT EXISTS sales.contact_edits (
    ticket uuid PRIMARY KEY,
    version bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    company_id integer NOT NULL CHECK (company_id=3),
    client_id bigint NOT NULL,
    seller_code text NOT NULL,
    author integer NOT NULL REFERENCES bsale.users(id),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    fingerprint text NOT NULL,
    before_data jsonb NOT NULL,
    after_data jsonb NOT NULL,
    overrides jsonb NOT NULL,
    pending boolean NOT NULL,
    processed_by integer REFERENCES bsale.users(id),
    processed_at timestamptz,
    CHECK ((processed_by IS NULL)=(processed_at IS NULL)),
    CHECK (after_data->>'phone'='' OR after_data->>'phone' ~ '^[2-9][0-9]{8}$'),
    CHECK (after_data->>'alternate'='' OR after_data->>'alternate' ~ '^[2-9][0-9]{8}$')
);
CREATE INDEX IF NOT EXISTS sales_contacts_latest ON sales.contact_edits(company_id,client_id,version DESC);
COMMIT;
