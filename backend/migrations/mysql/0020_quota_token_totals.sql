CREATE TABLE quota_token_totals (
  client_key_id BIGINT PRIMARY KEY,
  tokens BIGINT NOT NULL,
  FOREIGN KEY (client_key_id) REFERENCES client_keys(id) ON DELETE CASCADE
) ENGINE=InnoDB;

CREATE TRIGGER quota_usage_insert AFTER INSERT ON quota_usage FOR EACH ROW
  INSERT INTO quota_token_totals VALUES (NEW.client_key_id, NEW.tokens)
  ON DUPLICATE KEY UPDATE tokens = tokens + NEW.tokens;

CREATE TRIGGER quota_usage_update AFTER UPDATE ON quota_usage FOR EACH ROW
BEGIN
  IF OLD.tokens <> NEW.tokens OR OLD.client_key_id <> NEW.client_key_id THEN
    UPDATE quota_token_totals SET tokens = tokens - OLD.tokens WHERE client_key_id = OLD.client_key_id;
    INSERT INTO quota_token_totals VALUES (NEW.client_key_id, NEW.tokens)
    ON DUPLICATE KEY UPDATE tokens = tokens + NEW.tokens;
  END IF;
END;

CREATE TRIGGER quota_usage_delete AFTER DELETE ON quota_usage FOR EACH ROW
  UPDATE quota_token_totals SET tokens = tokens - OLD.tokens WHERE client_key_id = OLD.client_key_id;

INSERT INTO quota_token_totals (client_key_id, tokens)
SELECT client_key_id, SUM(tokens) FROM quota_usage GROUP BY client_key_id
ON DUPLICATE KEY UPDATE tokens = VALUES(tokens);
