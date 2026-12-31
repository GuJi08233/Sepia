-- The optional submission claim expires with the request history row.
ALTER TABLE requests ADD COLUMN submission_hash VARCHAR(64);
ALTER TABLE requests ADD COLUMN payload_hash VARCHAR(64);
CREATE UNIQUE INDEX requests_submission ON requests (client_key_id, protocol, submission_hash);

-- Retry only the local settlement. Success consumes this reservation atomically.
ALTER TABLE quota_reservations ADD COLUMN pending_settlement TEXT;
