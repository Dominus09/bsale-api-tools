-- analytics · después de 081. Conserva las gestiones existentes.
BEGIN;
SET LOCAL lock_timeout='5s';
ALTER TABLE sales.recovery_contacts
  ADD COLUMN IF NOT EXISTS follow_up_at timestamptz,
  ADD COLUMN IF NOT EXISTS received_at timestamptz;
COMMIT;
