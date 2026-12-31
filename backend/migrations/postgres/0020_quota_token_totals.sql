CREATE TABLE quota_token_totals (
  client_key_id BIGINT PRIMARY KEY REFERENCES client_keys(id) ON DELETE CASCADE,
  tokens BIGINT NOT NULL
);

-- Keep bucket changes out until both the backfill and trigger are in place.
LOCK TABLE quota_usage IN SHARE ROW EXCLUSIVE MODE;
INSERT INTO quota_token_totals (client_key_id, tokens)
SELECT client_key_id, SUM(tokens) FROM quota_usage GROUP BY client_key_id;

CREATE FUNCTION maintain_quota_token_totals() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP <> 'INSERT' THEN
    UPDATE quota_token_totals SET tokens = tokens - OLD.tokens WHERE client_key_id = OLD.client_key_id;
  END IF;
  IF TG_OP <> 'DELETE' THEN
    INSERT INTO quota_token_totals VALUES (NEW.client_key_id, NEW.tokens)
    ON CONFLICT(client_key_id) DO UPDATE SET tokens = quota_token_totals.tokens + EXCLUDED.tokens;
  END IF;
  RETURN NULL;
END;
$$;

CREATE TRIGGER quota_usage_change AFTER INSERT OR UPDATE OF tokens, client_key_id OR DELETE ON quota_usage
FOR EACH ROW EXECUTE FUNCTION maintain_quota_token_totals();
