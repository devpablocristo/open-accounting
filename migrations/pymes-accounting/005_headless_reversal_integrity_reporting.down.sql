-- reversal_reason_hash is part of the immutable reversal evidence. Removing it
-- automatically would make existing commands impossible to validate safely.
DO $$
BEGIN
    RAISE EXCEPTION 'headless reversal integrity requires an explicit archival downgrade';
END
$$;
