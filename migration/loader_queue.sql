-- MySQL 8. Stop Loader and back up the queue DB. Use a client without --force.
-- DDL commits implicitly. The two index changes are independently resumable.
DROP PROCEDURE IF EXISTS ow_upgrade_loader_queue;
DELIMITER //
CREATE PROCEDURE ow_upgrade_loader_queue()
BEGIN
    IF DATABASE() NOT LIKE 'ow\_dedup\_%'
       OR (SELECT COUNT(*) FROM ow_dedup_schema WHERE version=1) <> 1 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Unexpected Loader database';
    END IF;
    IF EXISTS (SELECT 1 FROM ow_dedup_job_notifications n
        JOIN ow_dedup_jobs j ON j.id=n.job_id
        WHERE (n.ack_attempt IS NULL) <> (n.ack_status IS NULL)
           OR n.ack_attempt>j.attempts) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Invalid acknowledgement. Review before migrating';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
        AND table_name='ow_dedup_job_notifications' AND column_name='retry_at') THEN
        ALTER TABLE ow_dedup_job_notifications
            ADD COLUMN retry_at DATETIME(6) NULL AFTER ack_status,
            ADD INDEX pending_delivery (ack_attempt,retry_at,job_id);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
        AND table_name='ow_dedup_chunks' AND index_name='by_pack_refs') THEN
        ALTER TABLE ow_dedup_chunks
            ADD INDEX by_pack_refs (pack_id,reference_count), DROP INDEX by_pack;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
        AND table_name='ow_dedup_job_notifications' AND index_name='pending_delivery'
        GROUP BY index_name HAVING GROUP_CONCAT(column_name ORDER BY seq_in_index)='ack_attempt,retry_at,job_id')
       OR NOT EXISTS (SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
        AND table_name='ow_dedup_chunks' AND index_name='by_pack_refs'
        GROUP BY index_name HAVING GROUP_CONCAT(column_name ORDER BY seq_in_index)='pack_id,reference_count') THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Unexpected Loader index definition';
    END IF;

    -- Old explicit retries left an acknowledgement from the previous attempt.
    -- The old and new queries must select the same unacknowledged results.
    UPDATE ow_dedup_job_notifications n JOIN ow_dedup_jobs j ON j.id=n.job_id
       SET n.ack_attempt=NULL,n.ack_status=NULL,n.retry_at=NULL
     WHERE n.ack_attempt IS NOT NULL AND (n.ack_attempt<>j.attempts OR n.ack_status<>j.status);
END//
DELIMITER ;
CALL ow_upgrade_loader_queue();
DROP PROCEDURE ow_upgrade_loader_queue;
