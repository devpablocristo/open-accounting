-- Removing immutable command claims or line identity would make safe replay
-- validation impossible. A downgrade requires an explicit archival procedure.
DO $$
BEGIN
    RAISE EXCEPTION 'headless open-item semantics require an explicit archival downgrade';
END
$$;
