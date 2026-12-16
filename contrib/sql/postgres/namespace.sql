-- Upgrade the previous SQL Scheduler schema once, with all writers stopped.
-- Back up first. Use a client that stops on error. Existing queues become 'crawler'.

BEGIN;
LOCK TABLE requests, queues, completions, failed_workers IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM failed_workers f
        WHERE NOT EXISTS (
            SELECT 1 FROM completions c
            WHERE c.request_id = f.request_id AND c.worker_id = f.worker_id AND c.state = 3
        )
    ) THEN
        RAISE EXCEPTION 'Missing failed completions; restore the history before upgrading';
    END IF;
END;
$$;

ALTER TABLE requests ADD COLUMN namespace VARCHAR(128) NOT NULL DEFAULT 'crawler';
ALTER TABLE queues ADD COLUMN namespace VARCHAR(128) NOT NULL DEFAULT 'crawler';
DROP INDEX idx_requests_state, idx_requests_worker, idx_queues_claim, idx_queues_due;
CREATE INDEX idx_requests_state ON requests (namespace, state, mode, created_time, id);
CREATE INDEX idx_requests_worker ON requests (state, leased_by, namespace, id);
CREATE INDEX idx_queues_claim ON queues (namespace, mode, priority DESC, sequence, next_time, request_id);
CREATE INDEX idx_queues_due ON queues (namespace, mode, next_time, priority DESC, sequence, request_id);
CREATE INDEX idx_completions_worker ON completions (request_id, worker_id, state);
DROP TABLE failed_workers;
COMMIT;
