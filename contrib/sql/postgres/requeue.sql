-- Offline upgrade for the previous Request schema. Run after namespace.sql,
-- not on a fresh installation. The v1 snapshot_hash remains unchanged.
BEGIN;
ALTER TABLE requests RENAME COLUMN retry_count TO requeue_count;
ALTER TABLE requests RENAME COLUMN max_retry_count TO requeue_limit;
ALTER TABLE requests RENAME CONSTRAINT chk_requests_retry TO chk_requests_requeue;

UPDATE requests
SET snapshot = (snapshot - 'retry_count' - 'max_retry_count') ||
    jsonb_build_object('requeue_count', snapshot->'retry_count',
                       'requeue_limit', snapshot->'max_retry_count')
WHERE snapshot ?& ARRAY['retry_count', 'max_retry_count'];

-- Keep array order, Item edges, nulls, and business fields unchanged.
UPDATE traces t
SET snapshot = jsonb_set(snapshot, '{dsl,spider,start}', (
    SELECT jsonb_agg(CASE WHEN entry ? 'max_retry_count'
        THEN (entry - 'max_retry_count') || jsonb_build_object('requeue_limit', entry->'max_retry_count')
        ELSE entry END ORDER BY pos)
    FROM jsonb_array_elements(t.snapshot #> '{dsl,spider,start}') WITH ORDINALITY AS s(entry, pos)
))
WHERE snapshot @? '$.dsl.spider.start[*].max_retry_count';

UPDATE traces t
SET snapshot = jsonb_set(snapshot, '{dsl,graph,edges}', (
    SELECT jsonb_agg(CASE WHEN (edge->'request') ? 'max_retry_count'
        THEN jsonb_set(edge #- '{request,max_retry_count}', '{request,requeue_limit}',
                       edge #> '{request,max_retry_count}')
        ELSE edge END ORDER BY pos)
    FROM jsonb_array_elements(t.snapshot #> '{dsl,graph,edges}') WITH ORDINALITY AS e(edge, pos)
))
WHERE snapshot @? '$.dsl.graph.edges[*].request.max_retry_count';
COMMIT;
