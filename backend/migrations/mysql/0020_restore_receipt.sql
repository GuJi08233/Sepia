-- Local bookkeeping. Never copied from the archive or a migration source.
CREATE TABLE sepia_restore_receipt (
    slot INTEGER PRIMARY KEY CHECK (slot = 1),
    restore_id VARCHAR(32) NOT NULL,
    phase VARCHAR(16) NOT NULL CHECK (phase IN ('committed', 'applied', 'ready'))
) ENGINE=InnoDB;
