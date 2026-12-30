-- Database-local progress only. The start time also bounds the clear.
CREATE TABLE request_clear_job (
    slot INTEGER PRIMARY KEY CHECK (slot = 1),
    job_id VARCHAR(36) NOT NULL,
    started_at VARCHAR(40) NOT NULL,
    phase VARCHAR(16) NOT NULL,
    deleted_rows BIGINT NOT NULL,
    failure TEXT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
