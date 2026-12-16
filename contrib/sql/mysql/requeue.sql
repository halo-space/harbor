-- Offline upgrade for the previous Request schema. Run with the mysql client
-- after namespace.sql, not on a fresh installation. DDL commits implicitly.
-- The v1 hash uses stable labels, so snapshot_hash must not be recomputed.
DELIMITER //
CREATE PROCEDURE harbor_rename_requeue_fields()
BEGIN
    DECLARE i INT DEFAULT 0;
    DECLARE n INT;
    DECLARE path VARCHAR(128);
    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        ROLLBACK;
        RESIGNAL;
    END;

    START TRANSACTION;
    UPDATE requests
    SET snapshot = JSON_REMOVE(JSON_SET(snapshot,
        '$.requeue_count', snapshot->'$.retry_count',
        '$.requeue_limit', snapshot->'$.max_retry_count'),
        '$.retry_count', '$.max_retry_count')
    WHERE JSON_CONTAINS_PATH(snapshot, 'all', '$.retry_count', '$.max_retry_count');

    -- Touch only Request configuration, never user data under vals, body or args.
    SELECT MAX(JSON_LENGTH(snapshot, '$.dsl.spider.start')) INTO n FROM traces;
    WHILE i < n DO
        SET path = CONCAT('$.dsl.spider.start[', i, ']');
        UPDATE traces SET snapshot = JSON_REMOVE(JSON_SET(snapshot,
            CONCAT(path, '.requeue_limit'), JSON_EXTRACT(snapshot, CONCAT(path, '.max_retry_count'))),
            CONCAT(path, '.max_retry_count'))
        WHERE JSON_CONTAINS_PATH(snapshot, 'one', CONCAT(path, '.max_retry_count'));
        SET i = i + 1;
    END WHILE;
    SET i = 0;
    SELECT MAX(JSON_LENGTH(snapshot, '$.dsl.graph.edges')) INTO n FROM traces;
    WHILE i < n DO
        SET path = CONCAT('$.dsl.graph.edges[', i, '].request');
        UPDATE traces SET snapshot = JSON_REMOVE(JSON_SET(snapshot,
            CONCAT(path, '.requeue_limit'), JSON_EXTRACT(snapshot, CONCAT(path, '.max_retry_count'))),
            CONCAT(path, '.max_retry_count'))
        WHERE JSON_CONTAINS_PATH(snapshot, 'one', CONCAT(path, '.max_retry_count'));
        SET i = i + 1;
    END WHILE;
    COMMIT;
END//
DELIMITER ;

ALTER TABLE requests
    DROP CHECK chk_requests_retry,
    RENAME COLUMN retry_count TO requeue_count,
    RENAME COLUMN max_retry_count TO requeue_limit,
    ADD CONSTRAINT chk_requests_requeue CHECK (
        requeue_count >= 0 AND requeue_limit BETWEEN 0 AND 128 AND requeue_count <= requeue_limit
    );
CALL harbor_rename_requeue_fields();
DROP PROCEDURE harbor_rename_requeue_fields;
