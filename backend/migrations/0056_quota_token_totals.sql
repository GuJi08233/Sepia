-- Rebuild once on upgrade. Imports and restores insert the source buckets
-- only, so they populate the same totals as live reservations and refunds.
CREATE TABLE quota_token_totals (
  client_key_id INTEGER PRIMARY KEY REFERENCES client_keys(id) ON DELETE CASCADE,
  tokens INTEGER NOT NULL CHECK (typeof(tokens) = 'integer')
);

INSERT INTO quota_token_totals (client_key_id, tokens)
SELECT client_key_id, SUM(tokens) FROM quota_usage GROUP BY client_key_id;

CREATE TRIGGER quota_usage_insert AFTER INSERT ON quota_usage BEGIN
  INSERT INTO quota_token_totals VALUES (NEW.client_key_id, NEW.tokens)
  ON CONFLICT(client_key_id) DO UPDATE SET tokens = tokens + NEW.tokens;
END;

CREATE TRIGGER quota_usage_update AFTER UPDATE OF tokens, client_key_id ON quota_usage
WHEN OLD.tokens <> NEW.tokens OR OLD.client_key_id <> NEW.client_key_id BEGIN
  UPDATE quota_token_totals SET tokens = tokens - OLD.tokens WHERE client_key_id = OLD.client_key_id;
  INSERT INTO quota_token_totals VALUES (NEW.client_key_id, NEW.tokens)
  ON CONFLICT(client_key_id) DO UPDATE SET tokens = tokens + NEW.tokens;
END;

CREATE TRIGGER quota_usage_delete AFTER DELETE ON quota_usage BEGIN
  UPDATE quota_token_totals SET tokens = tokens - OLD.tokens WHERE client_key_id = OLD.client_key_id;
END;
