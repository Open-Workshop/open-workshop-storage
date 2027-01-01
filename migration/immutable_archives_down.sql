-- Stop Manager and Loader first. Back up the queue DB and use a MySQL client
-- that stops on the first error. No catalog, pack, chunk or multipart data changes.
DROP PROCEDURE IF EXISTS ow_migrate_immutable_archives_down;
DELIMITER //
CREATE PROCEDURE ow_migrate_immutable_archives_down()
BEGIN
    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        ROLLBACK;
        RESIGNAL;
    END;
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns
        WHERE table_schema=DATABASE() AND table_name='ow_dedup_job_operations'
        AND column_name='kind' AND column_type IN ('enum(''delete'',''put_file'',''replace_file'',''delete_file'',''move_archive'',''move_file'')','enum(''delete'',''replace'',''put_file'',''replace_file'',''delete_file'',''move_archive'',''move_file'')')) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Unexpected queue schema';
    END IF;
    IF EXISTS (SELECT 1 FROM ow_dedup_jobs WHERE status IN ('queued','running'))
       OR EXISTS (SELECT 1 FROM ow_hot_admission WHERE state='stored') THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Drain queued work before switching Loader';
    END IF;
    IF EXISTS (SELECT 1 FROM ow_dedup_job_operations o JOIN ow_dedup_jobs j ON j.id=o.job_id
        WHERE CAST(o.kind AS CHAR)='replace'
           OR (o.kind='replace_file' AND j.object_key LIKE 'jar/%')
           OR ((o.kind='move_archive' OR (o.kind='move_file' AND j.object_key LIKE 'jar/%'))
               AND j.attributes NOT IN (JSON_OBJECT(),JSON_OBJECT('replace',false)))) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Unexpected historical mutations. Review the queue backup before proceeding';
    END IF;
    -- The DDL is atomic in MySQL 8. Both steps can be rerun after interruption.
    ALTER TABLE ow_dedup_job_operations MODIFY kind ENUM('delete','replace','put_file','replace_file','delete_file','move_archive','move_file') NOT NULL;
    START TRANSACTION;
    UPDATE ow_dedup_jobs j JOIN ow_dedup_job_operations o ON o.job_id=j.id
        SET j.attributes=JSON_OBJECT('replace',false)
        WHERE (o.kind='move_archive' OR (o.kind='move_file' AND j.object_key LIKE 'jar/%'))
          AND j.attributes=JSON_OBJECT();
    IF EXISTS (SELECT 1 FROM ow_dedup_job_operations o JOIN ow_dedup_jobs j ON j.id=o.job_id
        WHERE (o.kind='move_archive' OR (o.kind='move_file' AND j.object_key LIKE 'jar/%'))
        AND j.attributes<>JSON_OBJECT('replace',false)) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Post-migration verification failed';
    END IF;
    COMMIT;
END//
DELIMITER ;
CALL ow_migrate_immutable_archives_down();
DROP PROCEDURE ow_migrate_immutable_archives_down;
