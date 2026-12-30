-- Leave existing rows untouched. Every subsequent insert gets a local identity
-- even if a backfill reuses the request id and creation time.
ALTER TABLE `requests` ADD COLUMN `row_generation` VARCHAR(36) NOT NULL DEFAULT '';
ALTER TABLE `requests` ALTER COLUMN `row_generation` SET DEFAULT (UUID());
