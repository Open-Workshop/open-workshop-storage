-- Stop both services first. Pending callbacks remain unacknowledged.
-- Rollback removes their deadlines. The old sender polls and retries them.
DROP PROCEDURE IF EXISTS ow_downgrade_loader_queue;
DELIMITER //
CREATE PROCEDURE ow_downgrade_loader_queue()
BEGIN
    IF DATABASE() NOT LIKE 'ow\_dedup\_%'
       OR (SELECT COUNT(*) FROM ow_dedup_schema WHERE version=1) <> 1 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Unexpected Loader database';
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
        AND table_name='ow_dedup_chunks' AND index_name='by_pack_refs') THEN
        ALTER TABLE ow_dedup_chunks
            ADD INDEX by_pack (pack_id), DROP INDEX by_pack_refs;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
        AND table_name='ow_dedup_job_notifications' AND column_name='retry_at') THEN
        ALTER TABLE ow_dedup_job_notifications
            DROP INDEX pending_delivery, DROP COLUMN retry_at;
    END IF;
END//
DELIMITER ;
CALL ow_downgrade_loader_queue();
DROP PROCEDURE ow_downgrade_loader_queue;
