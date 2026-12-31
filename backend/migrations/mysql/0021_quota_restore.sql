CREATE TRIGGER quota_usage_restore BEFORE INSERT ON quota_usage FOR EACH ROW
BEGIN
  IF NOT EXISTS (SELECT 1 FROM quota_token_totals WHERE client_key_id = NEW.client_key_id) THEN
    INSERT INTO quota_token_totals (client_key_id, tokens)
    SELECT client_key_id, SUM(tokens) FROM quota_usage
    WHERE client_key_id = NEW.client_key_id GROUP BY client_key_id;
  END IF;
END;
