use super::*;

impl Queue {
    pub(crate) fn read_pool(&self) -> MySqlPool {
        self.pool.clone()
    }
    /// Only a separately named database may be used. This prevents a typo from
    /// creating new tables in the old application database.
    pub async fn open(url: &str, expected_database: &str) -> anyhow::Result<Self> {
        Self::open_with_capacity(url, expected_database, 4).await
    }

    pub(crate) async fn open_with_capacity(
        url: &str,
        expected_database: &str,
        max_connections: u32,
    ) -> anyhow::Result<Self> {
        if !expected_database.starts_with("ow_dedup_")
            || expected_database.len() > 48
            || !expected_database
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            anyhow::bail!("dedup database name must start with ow_dedup_");
        }
        let pool = MySqlPoolOptions::new()
            .max_connections(max_connections)
            // Claims lock rows while API requests concurrently insert jobs.
            // Under MySQL's default REPEATABLE READ, the status-index range
            // acquires gap locks and can deadlock with those inserts.
            .after_connect(|conn, _| {
                Box::pin(async move {
                    sqlx::query("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
                        .execute(conn)
                        .await?;
                    Ok(())
                })
            })
            .connect(url)
            .await?;
        let actual: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
            .fetch_one(&pool)
            .await?;
        if actual.as_deref() != Some(expected_database) {
            anyhow::bail!("connected database does not match configured dedup database");
        }
        // Do not initialize any nonempty, unrelated database.
        let tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()",
        )
        .fetch_one(&pool)
        .await?;
        let marker: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'ow_dedup_schema'")
            .fetch_one(&pool).await?;
        if tables > 0 && marker == 0 {
            anyhow::bail!("refusing to initialize a nonempty database");
        }
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_schema (version INT UNSIGNED PRIMARY KEY) ENGINE=InnoDB")
            .execute(&pool).await?;
        let versions: Vec<u32> = sqlx::query_scalar("SELECT version FROM ow_dedup_schema")
            .fetch_all(&pool)
            .await?;
        if versions.is_empty() {
            sqlx::query("INSERT INTO ow_dedup_schema (version) VALUES (1)")
                .execute(&pool)
                .await?;
        } else if versions != [1] {
            anyhow::bail!("unsupported dedup schema version");
        }
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_jobs (\
            id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,\
            object_key VARBINARY(512) NOT NULL, source VARBINARY(2048) NOT NULL,\
            attributes JSON NOT NULL,\
            status ENUM('queued','running','complete','failed') NOT NULL DEFAULT 'queued',\
            attempts INT UNSIGNED NOT NULL DEFAULT 0, error TEXT NULL,\
            created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\
            started_at TIMESTAMP(6) NULL, finished_at TIMESTAMP(6) NULL,\
            KEY pending (status, created_at, id)\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // A job with an unresolved S3 outcome must not monopolize the queue.
        // Its resource intent remains held until the outcome is known.
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_retry_schedule (job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY, retry_at TIMESTAMP(6) NOT NULL, FOREIGN KEY(job_id) REFERENCES ow_dedup_jobs(id) ON DELETE CASCADE) ENGINE=InnoDB")
            .execute(&pool).await?;
        // A prepared archive is reusable after process or S3 failure. The
        // spool itself is a private file; all recovery metadata is in MySQL.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_prepared_archives (\
            job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,\
            spool_name VARCHAR(80) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,\
            spool_bytes BIGINT UNSIGNED NOT NULL, manifest LONGBLOB NOT NULL,\
            source_sha256 BINARY(32) NOT NULL, source_bytes BIGINT UNSIGNED NOT NULL,\
            metrics JSON NOT NULL, created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\
            FOREIGN KEY(job_id) REFERENCES ow_dedup_jobs(id) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_prepared_chunks (\
            job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,\
            digest BINARY(32) NOT NULL, spool_offset BIGINT UNSIGNED NOT NULL,\
            plain_bytes INT UNSIGNED NOT NULL, stored_bytes INT UNSIGNED NOT NULL,\
            PRIMARY KEY(job_id,digest), UNIQUE KEY by_offset(job_id,spool_offset),\
            FOREIGN KEY(job_id) REFERENCES ow_dedup_prepared_archives(job_id) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // A reclaimed frame invalidates the spool, not the identity of the
        // original archive. Keep that identity across retries and restarts.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_restage_sources (\
            job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,\
            source_sha256 BINARY(32) NOT NULL, source_bytes BIGINT UNSIGNED NOT NULL,\
            FOREIGN KEY(job_id) REFERENCES ow_dedup_jobs(id) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // Reservations are committed before touching S3.  A crashed process
        // must not silently release an operation whose outcome is unknown.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_operation_intents (\
            id BINARY(16) PRIMARY KEY,\
            phase ENUM('reserved','s3_pending','s3_complete') NOT NULL,\
            created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_operation_jobs (\
            intent_id BINARY(16) NOT NULL, job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,\
            PRIMARY KEY(intent_id,job_id), KEY by_job(job_id),\
            FOREIGN KEY(intent_id) REFERENCES ow_dedup_operation_intents(id) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_operation_archives (\
            intent_id BINARY(16) NOT NULL, job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,\
            ordinal INT UNSIGNED NOT NULL,\
            object_key VARBINARY(512) NOT NULL, manifest LONGBLOB NOT NULL,\
            source_sha256 BINARY(32) NOT NULL, source_bytes BIGINT UNSIGNED NOT NULL,\
            PRIMARY KEY(intent_id,job_id), UNIQUE KEY by_ordinal(intent_id,ordinal),\
            FOREIGN KEY(intent_id,job_id) REFERENCES ow_dedup_operation_jobs(intent_id,job_id) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_operation_resources (\
            kind ENUM('chunk','pack') NOT NULL, resource BINARY(32) NOT NULL,\
            intent_id BINARY(16) NOT NULL, PRIMARY KEY(kind,resource),\
            KEY by_intent(intent_id),\
            FOREIGN KEY(intent_id) REFERENCES ow_dedup_operation_intents(id) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_claim_lock (id TINYINT PRIMARY KEY) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        sqlx::query("INSERT IGNORE INTO ow_dedup_claim_lock (id) VALUES (1)")
            .execute(&pool)
            .await?;
        // A tombstone prevents reusing an upload ID after its source was
        // released. Enqueue and release coordinate by locking this row.
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_incoming (\
            id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,\
            size_bytes BIGINT UNSIGNED NOT NULL, sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,\
            state ENUM('ready','deleting','deleted') NOT NULL DEFAULT 'ready',\
            created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)\
            ) ENGINE=InnoDB").execute(&pool).await?;
        let source_index: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='ow_dedup_jobs' AND index_name='incoming_source'")
            .fetch_one(&pool).await?;
        if source_index == 0 {
            sqlx::query("ALTER TABLE ow_dedup_jobs ADD INDEX incoming_source (source(64),status)")
                .execute(&pool)
                .await?;
        }
        let object_index: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='ow_dedup_jobs' AND index_name='object_queue'")
            .fetch_one(&pool).await?;
        if object_index == 0 {
            sqlx::query("ALTER TABLE ow_dedup_jobs ADD INDEX object_queue (object_key,status,created_at,id)")
                .execute(&pool).await?;
        }
        // Results outlive the current logical object mapping. A caller can
        // reconcile a lost response even after a later replacement or delete.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_job_results (\
            job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,\
            result JSON NOT NULL,\
            FOREIGN KEY (job_id) REFERENCES ow_dedup_jobs(id) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // Only explicitly subscribed jobs participate: migration traffic must
        // not create a second unbounded queue of application notifications.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_job_notifications (\
            job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,\
            ack_attempt INT UNSIGNED NULL, ack_status ENUM('complete','failed') NULL,\
            retry_at DATETIME(6) NULL, KEY pending_delivery (ack_attempt,retry_at,job_id),\
            created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\
            FOREIGN KEY (job_id) REFERENCES ow_dedup_jobs(id) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // A failed job may be explicitly abandoned, without pretending that
        // publication succeeded or discarding its error and attempt history.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_job_abandoned (\
            job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,\
            abandoned_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\
            FOREIGN KEY (job_id) REFERENCES ow_dedup_jobs(id) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // An absent row means the original ingest operation. Keeping the
        // extension separate avoids rewriting the live queue during upgrade.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_job_operations (\
            job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,\
            kind ENUM('delete','put_file','replace_file','delete_file','move_archive','move_file') NOT NULL,\
            FOREIGN KEY (job_id) REFERENCES ow_dedup_jobs(id) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        let kind_type: String = sqlx::query_scalar("SELECT CAST(COLUMN_TYPE AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='ow_dedup_job_operations' AND column_name='kind'")
            .fetch_one(&pool).await?;
        if kind_type
            != "enum('delete','put_file','replace_file','delete_file','move_archive','move_file')"
        {
            anyhow::bail!(
                "unsupported dedup job operation schema; apply migration/immutable_archives.sql"
            );
        }
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_packs (\
            id BINARY(16) PRIMARY KEY, s3_key VARBINARY(512) NOT NULL UNIQUE,\
            state ENUM('pending','committed','uploaded') NOT NULL, stored_bytes BIGINT UNSIGNED NOT NULL,\
            frame_count BIGINT UNSIGNED NOT NULL, sha256 BINARY(32) NOT NULL,\
            created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\
            KEY pending_age (state,created_at)\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // A retried PUT may still be followed by the original in-flight PUT.
        // Keep the pack out of physical GC until that uncertainty is resolved.
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_late_put_guards (pack_id BINARY(16) PRIMARY KEY, created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), FOREIGN KEY(pack_id) REFERENCES ow_dedup_packs(id)) ENGINE=InnoDB")
            .execute(&pool).await?;
        let pack_state_type: String = sqlx::query_scalar("SELECT CAST(COLUMN_TYPE AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='ow_dedup_packs' AND column_name='state'")
            .fetch_one(&pool).await?;
        if pack_state_type == "enum('pending','committed')" {
            sqlx::query("ALTER TABLE ow_dedup_packs MODIFY state ENUM('pending','committed','uploaded') NOT NULL, ALGORITHM=INPLACE, LOCK=NONE")
                .execute(&pool).await?;
        } else if pack_state_type != "enum('pending','committed','uploaded')" {
            anyhow::bail!("unsupported dedup pack state schema");
        }
        // The exact newly allocated packs are persisted with their owner, so
        // a lost S3 response can be reconciled without guessing from age.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_operation_packs (\
            intent_id BINARY(16) NOT NULL, pack_id BINARY(16) NOT NULL,\
            state ENUM('pending','verified','ready') NOT NULL DEFAULT 'ready',\
            PRIMARY KEY(intent_id,pack_id), UNIQUE KEY by_pack(pack_id),\
            FOREIGN KEY(intent_id) REFERENCES ow_dedup_operation_intents(id) ON DELETE CASCADE,\
            FOREIGN KEY(pack_id) REFERENCES ow_dedup_packs(id)\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // Append the new variant so existing enum ordinals remain unchanged.
        let pack_action_type: String = sqlx::query_scalar("SELECT CAST(COLUMN_TYPE AS CHAR) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='ow_dedup_operation_packs' AND COLUMN_NAME='state'")
            .fetch_one(&pool).await?;
        if !pack_action_type.contains("'ready'") {
            sqlx::query("ALTER TABLE ow_dedup_operation_packs MODIFY state ENUM('pending','verified','ready') NOT NULL DEFAULT 'ready', ALGORITHM=INPLACE, LOCK=NONE")
                .execute(&pool).await?;
        }
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_operation_pack_chunks (\
            pack_id BINARY(16) NOT NULL, digest BINARY(32) NOT NULL,\
            plain_bytes INT UNSIGNED NOT NULL, pack_offset BIGINT UNSIGNED NOT NULL,\
            stored_bytes INT UNSIGNED NOT NULL, reference_count BIGINT UNSIGNED NOT NULL,\
            PRIMARY KEY(pack_id,digest), UNIQUE KEY by_offset(pack_id,pack_offset),\
            FOREIGN KEY(pack_id) REFERENCES ow_dedup_operation_packs(pack_id) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // Old distributors used durable pack pins. They must be drained
        // before switching GC to manifest leases; do not silently discard
        // evidence of an old download during a rolling upgrade.
        let legacy_pins: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='ow_dedup_pack_read_pins'")
            .fetch_one(&pool).await?;
        if legacy_pins != 0 {
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_pack_read_pins")
                .fetch_one(&pool)
                .await?;
            anyhow::ensure!(
                count == 0,
                "legacy pack readers must be drained before switching to manifest leases"
            );
        }
        // A zero-reference transition schedules the containing pack without
        // repeatedly scanning the full chunk catalog.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_pack_gc_queue (\
            pack_id BINARY(16) PRIMARY KEY,\
            queued_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\
            KEY by_queued_at(queued_at),\
            FOREIGN KEY(pack_id) REFERENCES ow_dedup_packs(id)\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // A task is an intention, not evidence that the S3 object was deleted.
        // Its pack reservation remains durable until deletion is confirmed.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_pack_gc_tasks (\
            pack_id BINARY(16) PRIMARY KEY, intent_id BINARY(16) NOT NULL UNIQUE,\
            s3_key VARBINARY(512) NOT NULL, cursor_digest BINARY(32) NULL,\
            phase ENUM('notifying','ready','delete_pending','confirmed') NOT NULL,\
            updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),\
            KEY by_update(updated_at),\
            FOREIGN KEY(pack_id) REFERENCES ow_dedup_packs(id),\
            FOREIGN KEY(intent_id) REFERENCES ow_dedup_operation_intents(id)\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // A durable, incremental one-time scan discovers old orphan packs that
        // predate the zero-reference candidate queue.
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_pack_gc_scan (id TINYINT PRIMARY KEY,last_pack BINARY(16) NULL,finished BOOLEAN NOT NULL) ENGINE=InnoDB")
            .execute(&pool).await?;
        sqlx::query(
            "INSERT IGNORE INTO ow_dedup_pack_gc_scan(id,last_pack,finished) VALUES (1,NULL,FALSE)",
        )
        .execute(&pool)
        .await?;
        // Historical rows have NULL: they predate per-pack verification
        // tracking and were uploaded using full readback.
        let verify_column: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='ow_dedup_packs' AND column_name='verification_method'")
            .fetch_one(&pool).await?;
        if verify_column == 0 {
            sqlx::query("ALTER TABLE ow_dedup_packs ADD COLUMN verification_method ENUM('readback','checksum','checksum_sample','readback_recovered') NULL")
                .execute(&pool).await?;
        }
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_chunks (\
            digest BINARY(32) PRIMARY KEY, plain_bytes INT UNSIGNED NOT NULL,\
            pack_id BINARY(16) NOT NULL, pack_offset BIGINT UNSIGNED NOT NULL,\
            stored_bytes INT UNSIGNED NOT NULL, reference_count BIGINT UNSIGNED NOT NULL,\
            KEY by_pack_refs (pack_id,reference_count), FOREIGN KEY (pack_id) REFERENCES ow_dedup_packs(id)\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // Never start a multi-million-row index rebuild in the Loader startup path.
        let indexes: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM (SELECT table_name,index_name FROM information_schema.statistics
             WHERE table_schema=DATABASE() AND (
               (table_name='ow_dedup_job_notifications' AND index_name='pending_delivery') OR
               (table_name='ow_dedup_chunks' AND index_name='by_pack_refs'))
             GROUP BY table_name,index_name HAVING GROUP_CONCAT(column_name ORDER BY seq_in_index)
             IN ('ack_attempt,retry_at,job_id','pack_id,reference_count')) AS ready",
        )
        .fetch_one(&pool)
        .await?;
        anyhow::ensure!(
            indexes == 2,
            "run migration/loader_queue.sql before switching Loader"
        );
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_archives (\
            object_key VARBINARY(512) PRIMARY KEY, source_sha256 BINARY(32) NOT NULL,\
            manifest LONGBLOB NOT NULL, attributes JSON NOT NULL, source_bytes BIGINT UNSIGNED NOT NULL,\
            logical_bytes BIGINT UNSIGNED NOT NULL, file_count BIGINT UNSIGNED NOT NULL,\
            chunk_occurrences BIGINT UNSIGNED NOT NULL, distinct_chunks BIGINT UNSIGNED NOT NULL,\
            new_chunks BIGINT UNSIGNED NOT NULL, new_plain_bytes BIGINT UNSIGNED NOT NULL,\
            new_stored_bytes BIGINT UNSIGNED NOT NULL, created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)\
            ) ENGINE=InnoDB").execute(&pool).await?;
        // Assigned lazily when a guarded delete is requested. Replacements
        // delete the archive row, cascading the generation automatically.
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_archive_generation (object_key VARBINARY(512) PRIMARY KEY,generation BINARY(16) NOT NULL,FOREIGN KEY(object_key) REFERENCES ow_dedup_archives(object_key) ON DELETE CASCADE) ENGINE=InnoDB")
            .execute(&pool).await?;
        // A live read protects the archive's existing chunk references. The
        // retirement marker prevents new readers while old readers drain.
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_manifest_readers (\
            reader_id BINARY(16) PRIMARY KEY, object_key VARBINARY(512) NOT NULL,\
            expires_at TIMESTAMP(6) NOT NULL, KEY by_archive (object_key,expires_at), KEY by_expiry (expires_at),\
            FOREIGN KEY (object_key) REFERENCES ow_dedup_archives(object_key) ON DELETE CASCADE\
            ) ENGINE=InnoDB").execute(&pool).await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_manifest_retirements (\
            object_key VARBINARY(512) NOT NULL, job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,\
            created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), PRIMARY KEY(object_key,job_id),\
            FOREIGN KEY (object_key) REFERENCES ow_dedup_archives(object_key) ON DELETE CASCADE,\
            FOREIGN KEY (job_id) REFERENCES ow_dedup_jobs(id) ON DELETE CASCADE\
            ) ENGINE=InnoDB").execute(&pool).await?;
        // Sparse logical positions contain no S3 locations or chunk bodies.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_archive_layout (\
            object_key VARBINARY(512) PRIMARY KEY, manifest_sha256 BINARY(32) NOT NULL,\
            format_revision INT UNSIGNED NOT NULL, zstd_version INT UNSIGNED NOT NULL,\
            representation_id BINARY(16) NOT NULL, total_bytes BIGINT UNSIGNED NOT NULL, torrent_bytes BIGINT UNSIGNED NULL,\
            checkpoints MEDIUMBLOB NOT NULL, checkpoints_sha256 BINARY(32) NOT NULL,\
            FOREIGN KEY (object_key) REFERENCES ow_dedup_archives(object_key) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        let torrent_column: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='ow_dedup_archive_layout' AND column_name='torrent_bytes'")
            .fetch_one(&pool).await?;
        if torrent_column == 0 {
            sqlx::query(
                "ALTER TABLE ow_dedup_archive_layout ADD COLUMN torrent_bytes BIGINT UNSIGNED NULL",
            )
            .execute(&pool)
            .await?;
        }
        // Whole resources use immutable S3 objects; metadata and the current
        // logical-key mapping remain in MySQL. Retired versions are retained
        // until a separate reader-safe reclamation protocol exists.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_file_versions (\
            id BINARY(16) PRIMARY KEY, s3_key VARBINARY(512) NOT NULL UNIQUE,\
            job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,\
            state ENUM('pending','live','retired') NOT NULL,\
            size_bytes BIGINT UNSIGNED NOT NULL, sha256 BINARY(32) NOT NULL,\
            content_type VARBINARY(255) NULL, verified_at TIMESTAMP(6) NULL,\
            created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\
            retired_at TIMESTAMP(6) NULL, KEY pending_age(state,created_at),\
            FOREIGN KEY (job_id) REFERENCES ow_dedup_jobs(id)\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // The S3 operation happens after recording the intent and before the
        // job is marked complete. Keep it across worker restarts and retries.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_file_delete_intents (\
            job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,\
            version_id BINARY(16) NOT NULL, s3_key VARBINARY(512) NOT NULL,\
            created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\
            completed_at TIMESTAMP(6) NULL,\
            FOREIGN KEY (job_id) REFERENCES ow_dedup_jobs(id) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_file_metrics (\
            version_id BINARY(16) PRIMARY KEY, upload_ms BIGINT UNSIGNED NOT NULL,\
            verify_ms BIGINT UNSIGNED NOT NULL, part_count INT UNSIGNED NOT NULL,\
            source_bytes BIGINT UNSIGNED NOT NULL, source_hash_ms BIGINT UNSIGNED NULL,\
            FOREIGN KEY (version_id) REFERENCES ow_dedup_file_versions(id) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_files (\
            object_key VARBINARY(512) PRIMARY KEY, version_id BINARY(16) NOT NULL UNIQUE,\
            attributes JSON NOT NULL, created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\
            updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),\
            FOREIGN KEY (version_id) REFERENCES ow_dedup_file_versions(id)\
            ) ENGINE=InnoDB").execute(&pool).await?;
        // The multipart ID is persisted before uploading any parts so a
        // later worker can abort an interrupted transfer without listing or
        // touching unrelated S3 uploads.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_file_uploads (\
            version_id BINARY(16) PRIMARY KEY, upload_id VARBINARY(2048) NOT NULL,\
            created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\
            FOREIGN KEY (version_id) REFERENCES ow_dedup_file_versions(id)\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // Per-ingest counters are small and remain separate from the compact
        // content manifest. Older archives legitimately have no metrics row.
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_ingest_metrics (\
            object_key VARBINARY(512) PRIMARY KEY, job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,\
            hash_ms BIGINT UNSIGNED NOT NULL, prepare_ms BIGINT UNSIGNED NOT NULL,\
            source_read_bytes BIGINT UNSIGNED NOT NULL, source_read_calls BIGINT UNSIGNED NOT NULL,\
            source_seek_calls BIGINT UNSIGNED NOT NULL, staged_bytes BIGINT UNSIGNED NOT NULL,\
            staged_chunks BIGINT UNSIGNED NOT NULL, manifest_bytes BIGINT UNSIGNED NOT NULL,\
            s3_put_ms BIGINT UNSIGNED NOT NULL, s3_verify_ms BIGINT UNSIGNED NOT NULL,\
            FOREIGN KEY (object_key) REFERENCES ow_dedup_archives(object_key) ON DELETE CASCADE\
            ) ENGINE=InnoDB").execute(&pool).await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_lookup_metrics (\
            object_key VARBINARY(512) PRIMARY KEY, batches BIGINT UNSIGNED NOT NULL,\
            checked_chunks BIGINT UNSIGNED NOT NULL, existing_chunks BIGINT UNSIGNED NOT NULL,\
            existing_plain_bytes BIGINT UNSIGNED NOT NULL, lookup_ms BIGINT UNSIGNED NOT NULL,\
            FOREIGN KEY (object_key) REFERENCES ow_dedup_archives(object_key) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_job_attempts (\
            job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, attempt INT UNSIGNED NOT NULL,\
            status ENUM('running','complete','failed','deferred','interrupted') NOT NULL,\
            started_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), finished_at TIMESTAMP(6) NULL,\
            error TEXT NULL, PRIMARY KEY(job_id,attempt), KEY by_status(status,started_at),\
            FOREIGN KEY (job_id) REFERENCES ow_dedup_jobs(id) ON DELETE CASCADE\
            ) ENGINE=InnoDB").execute(&pool).await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_batches (\
            id BINARY(16) PRIMARY KEY, archives INT UNSIGNED NOT NULL,\
            packs INT UNSIGNED NOT NULL, new_chunks BIGINT UNSIGNED NOT NULL,\
            new_stored_bytes BIGINT UNSIGNED NOT NULL, s3_put_ms BIGINT UNSIGNED NOT NULL,\
            s3_verify_ms BIGINT UNSIGNED NOT NULL, created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)\
            ) ENGINE=InnoDB").execute(&pool).await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_batch_items (\
            object_key VARBINARY(512) PRIMARY KEY, batch_id BINARY(16) NOT NULL,\
            batch_reused_chunks BIGINT UNSIGNED NOT NULL, batch_reused_plain_bytes BIGINT UNSIGNED NOT NULL,\
            KEY by_batch(batch_id), FOREIGN KEY (batch_id) REFERENCES ow_dedup_batches(id),\
            FOREIGN KEY (object_key) REFERENCES ow_dedup_archives(object_key) ON DELETE CASCADE\
            ) ENGINE=InnoDB").execute(&pool).await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_storage_identity (id TINYINT UNSIGNED PRIMARY KEY, endpoint VARBINARY(1024) NOT NULL, bucket VARBINARY(255) NOT NULL, region VARBINARY(255) NOT NULL) ENGINE=InnoDB")
            .execute(&pool).await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_control (id TINYINT UNSIGNED PRIMARY KEY, disk_paused BOOLEAN NOT NULL DEFAULT FALSE, updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP) ENGINE=InnoDB").execute(&pool).await?;
        sqlx::query("INSERT IGNORE INTO ow_dedup_control (id,disk_paused) VALUES (1,FALSE)")
            .execute(&pool)
            .await?;
        Ok(Self {
            pool,
            signals: Default::default(),
            lock_name: format!("ow_dedup_worker:{expected_database}"),
        })
    }
}
