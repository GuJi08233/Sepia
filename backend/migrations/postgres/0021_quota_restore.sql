CREATE FUNCTION restore_quota_total() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM quota_token_totals WHERE client_key_id = NEW.client_key_id) THEN
    -- AFTER triggers run at statement end. Seed even an empty key so later
    -- rows in the same INSERT do not recount earlier rows from that statement.
    INSERT INTO quota_token_totals (client_key_id, tokens)
    SELECT NEW.client_key_id, COALESCE(SUM(tokens), 0) FROM quota_usage
    WHERE client_key_id = NEW.client_key_id
    ON CONFLICT (client_key_id) DO NOTHING;
  END IF;
  RETURN NEW;
END;
$$;

CREATE TRIGGER quota_usage_restore BEFORE INSERT ON quota_usage
FOR EACH ROW EXECUTE FUNCTION restore_quota_total();
