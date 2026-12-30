-- A backfill can reuse both the request id and its original creation time.
-- Existing rows keep the empty generation. SQLite cannot add a column with
-- a random default to a populated table, so stamp new rows on insertion.
ALTER TABLE requests ADD COLUMN row_generation TEXT NOT NULL DEFAULT '';
CREATE TRIGGER requests_row_generation AFTER INSERT ON requests
BEGIN
    UPDATE requests SET row_generation = lower(hex(randomblob(16))) WHERE rowid = NEW.rowid;
END;
