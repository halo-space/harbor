-- Upgrade the previous SQL Scheduler schema once, with all writers stopped.
-- Back up first. Use a client that stops on error. Existing queues become 'crawler'.

-- Check the old exclusions before any persistent DDL. MySQL DDL commits implicitly.
CREATE TEMPORARY TABLE check_completions (
    missing INT NOT NULL,
    CONSTRAINT no_missing_failed_completions CHECK (missing = 0)
);
INSERT INTO check_completions (missing)
SELECT 1
FROM failed_workers f
WHERE NOT EXISTS (
    SELECT 1 FROM completions c
    WHERE c.request_id = f.request_id AND c.worker_id = f.worker_id AND c.state = 3
)
LIMIT 1;
DROP TEMPORARY TABLE check_completions;

ALTER TABLE completions ADD INDEX idx_completions_worker (request_id, worker_id, state);
ALTER TABLE requests
    ADD COLUMN namespace VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL DEFAULT 'crawler' AFTER id,
    DROP INDEX idx_requests_state,
    DROP INDEX idx_requests_worker,
    ADD INDEX idx_requests_state (namespace, state, mode, created_time, id),
    ADD INDEX idx_requests_worker (state, leased_by, namespace, id);
ALTER TABLE queues
    ADD COLUMN namespace VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL DEFAULT 'crawler' AFTER sequence,
    DROP INDEX idx_queues_claim,
    DROP INDEX idx_queues_due,
    ADD INDEX idx_queues_claim (namespace, mode, priority DESC, sequence, next_time, request_id),
    ADD INDEX idx_queues_due (namespace, mode, next_time, priority DESC, sequence, request_id);
DROP TABLE failed_workers;
