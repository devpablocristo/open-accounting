-- Tenant schemas can contain immutable accounting records. Rolling this
-- migration back automatically would destroy ledgers, so downgrade is
-- deliberately refused and requires an explicit archival procedure.
DO $$
BEGIN
    RAISE EXCEPTION 'headless tenant schemas require an explicit archival downgrade';
END
$$;
