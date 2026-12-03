//! Durable sequential ingest queue for the new, isolated storage database.

use sqlx::{mysql::MySqlPoolOptions, pool::PoolConnection, Acquire, MySql, MySqlPool, Row};

#[derive(Clone)]
pub struct Queue {
    pool: MySqlPool,
    lock_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Job {
    pub id: String,
    pub operation: String,
    pub object_key: String,
    pub source: String,
    pub status: String,
    pub attempts: u32,
    pub error: Option<String>,
    pub attributes: serde_json::Value,
}

/// The connection owns the MySQL advisory lock for the entire worker lifetime.
/// A worker must stop if the connection fails; only then may another take over.
pub struct Worker {
    pub(crate) connection: PoolConnection<MySql>,
    lock_name: String,
}

#[derive(Debug, thiserror::Error)]
#[error("dedup processing paused because the database server is low on disk space")]
pub struct StoragePaused;

#[derive(serde::Serialize)]
pub struct StorageStats {
    pub archives: u64,
    pub source_bytes: u64,
    pub logical_bytes: u64,
    pub chunk_occurrences: u64,
    pub unique_chunks: u64,
    pub unique_plain_bytes: u64,
    pub unique_stored_bytes: u64,
    /// Still physically stored; potentially recoverable only after safe pack compaction.
    pub unreferenced_chunks: u64,
    pub unreferenced_plain_bytes: u64,
    pub unreferenced_stored_bytes: u64,
    pub whole_files: u64,
    pub whole_live_bytes: u64,
    pub whole_pending_versions: u64,
    pub whole_retired_versions: u64,
    pub whole_retired_bytes: u64,
    pub whole_multipart_uploads: u64,
    pub committed_packs: u64,
    pub committed_pack_bytes: u64,
    pub pending_packs: u64,
    pub pending_pack_bytes: u64,
    pub queued_jobs: u64,
    pub running_jobs: u64,
    pub failed_jobs: u64,
}

#[derive(serde::Serialize)]
pub struct GameStats {
    pub game: Option<String>,
    pub archives: u64,
    pub source_bytes: u64,
    pub logical_bytes: u64,
    /// New unique bytes introduced while these archives were ingested. The
    /// allocation between games depends on processing order.
    pub new_stored_bytes: u64,
}

#[derive(serde::Serialize)]
pub struct QueueDepth {
    pub queued_jobs: u64,
    pub running_jobs: u64,
}

impl Queue {
    pub(crate) fn read_pool(&self) -> MySqlPool {
        self.pool.clone()
    }
    /// Only a separately named database may be used. This prevents a typo from
    /// creating new tables in the old application database.
    pub async fn open(url: &str, expected_database: &str) -> anyhow::Result<Self> {
        if !expected_database.starts_with("ow_dedup_")
            || expected_database.len() > 48
            || !expected_database
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            anyhow::bail!("dedup database name must start with ow_dedup_");
        }
        let pool = MySqlPoolOptions::new()
            .max_connections(4)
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
        // An absent row means the original ingest operation. Keeping the
        // extension separate avoids rewriting the live queue during upgrade.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_job_operations (\
            job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,\
            kind ENUM('delete','replace','put_file','replace_file','delete_file') NOT NULL,\
            FOREIGN KEY (job_id) REFERENCES ow_dedup_jobs(id) ON DELETE CASCADE\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        // Upgrade the delete-only operation table without rewriting the queue.
        let kind_type: String = sqlx::query_scalar("SELECT CAST(COLUMN_TYPE AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='ow_dedup_job_operations' AND column_name='kind'")
            .fetch_one(&pool).await?;
        if matches!(
            kind_type.as_str(),
            "enum('delete')" | "enum('delete','replace')"
        ) {
            sqlx::query(
                "ALTER TABLE ow_dedup_job_operations MODIFY kind ENUM('delete','replace','put_file','replace_file','delete_file') NOT NULL",
            )
            .execute(&pool)
            .await?;
        } else if kind_type != "enum('delete','replace','put_file','replace_file','delete_file')" {
            anyhow::bail!("unsupported dedup job operation schema");
        }
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_packs (\
            id BINARY(16) PRIMARY KEY, s3_key VARBINARY(512) NOT NULL UNIQUE,\
            state ENUM('pending','committed') NOT NULL, stored_bytes BIGINT UNSIGNED NOT NULL,\
            frame_count BIGINT UNSIGNED NOT NULL, sha256 BINARY(32) NOT NULL,\
            created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\
            KEY pending_age (state,created_at)\
            ) ENGINE=InnoDB",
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
            KEY by_pack (pack_id), FOREIGN KEY (pack_id) REFERENCES ow_dedup_packs(id)\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_dedup_archives (\
            object_key VARBINARY(512) PRIMARY KEY, source_sha256 BINARY(32) NOT NULL,\
            manifest LONGBLOB NOT NULL, attributes JSON NOT NULL, source_bytes BIGINT UNSIGNED NOT NULL,\
            logical_bytes BIGINT UNSIGNED NOT NULL, file_count BIGINT UNSIGNED NOT NULL,\
            chunk_occurrences BIGINT UNSIGNED NOT NULL, distinct_chunks BIGINT UNSIGNED NOT NULL,\
            new_chunks BIGINT UNSIGNED NOT NULL, new_plain_bytes BIGINT UNSIGNED NOT NULL,\
            new_stored_bytes BIGINT UNSIGNED NOT NULL, created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)\
            ) ENGINE=InnoDB").execute(&pool).await?;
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
            lock_name: format!("ow_dedup_worker:{expected_database}"),
        })
    }

    pub async fn enqueue(
        &self,
        object_key: &str,
        source: &str,
        attributes: &serde_json::Value,
    ) -> anyhow::Result<String> {
        self.enqueue_with_id(object_key, source, attributes, uuid::Uuid::new_v4())
            .await
    }

    pub async fn enqueue_with_id(
        &self,
        object_key: &str,
        source: &str,
        attributes: &serde_json::Value,
        request_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        if object_key.is_empty()
            || object_key.len() > 512
            || source.is_empty()
            || source.len() > 2048
            || object_key.contains('\0')
            || source.contains('\0')
        {
            anyhow::bail!("invalid object key or source");
        }
        if !attributes.is_object() || attributes.to_string().len() > 16 * 1024 {
            anyhow::bail!("attributes must be a JSON object up to 16 KiB");
        }
        let id = request_id.to_string();
        sqlx::query(
            "INSERT INTO ow_dedup_jobs (id, object_key, source, attributes) VALUES (?, ?, ?, ?) ON DUPLICATE KEY UPDATE id=id",
        )
        .bind(&id)
        .bind(object_key.as_bytes())
        .bind(source.as_bytes())
        .bind(attributes.to_string())
        .execute(&self.pool)
        .await?;
        let stored = self
            .get(&id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("enqueued job disappeared"))?;
        if stored.object_key != object_key
            || stored.source != source
            || stored.attributes != *attributes
            || stored.operation != "ingest"
        {
            anyhow::bail!("request ID already belongs to a different job");
        }
        Ok(id)
    }

    pub async fn get(&self, id: &str) -> anyhow::Result<Option<Job>> {
        let row = sqlx::query("SELECT CAST(j.id AS CHAR CHARACTER SET utf8mb4) AS id, j.object_key, j.source, CAST(j.status AS CHAR) AS status, j.attempts, CAST(j.error AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS error, CAST(j.attributes AS CHAR) AS attributes, COALESCE(CAST(o.kind AS CHAR),'ingest') AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.id = ?")
            .bind(id).fetch_optional(&self.pool).await?;
        row.map(row_to_job).transpose()
    }

    /// Queue metadata-only deletion alongside ingests. A stable request ID
    /// makes retries safe; the same ID cannot identify a different operation.
    pub async fn enqueue_delete(
        &self,
        object_key: &str,
        request_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        if object_key.is_empty() || object_key.len() > 512 || object_key.contains('\0') {
            anyhow::bail!("invalid object key");
        }
        let id = request_id.to_string();
        let mut tx = self.pool.begin().await?;
        sqlx::query("INSERT INTO ow_dedup_jobs (id,object_key,source,attributes) VALUES (?,?,'',JSON_OBJECT()) ON DUPLICATE KEY UPDATE id=id")
            .bind(&id).bind(object_key.as_bytes()).execute(&mut *tx).await?;
        let row = sqlx::query("SELECT j.object_key,j.source,CAST(j.attributes AS CHAR) AS attributes,CAST(o.kind AS CHAR) AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.id=? FOR UPDATE")
            .bind(&id).fetch_one(&mut *tx).await?;
        let key: Vec<u8> = row.try_get("object_key")?;
        let source: Vec<u8> = row.try_get("source")?;
        let attrs: String = row.try_get("attributes")?;
        let operation: Option<String> = row.try_get("operation")?;
        if key != object_key.as_bytes()
            || !source.is_empty()
            || serde_json::from_str::<serde_json::Value>(&attrs)? != serde_json::json!({})
            || operation.as_deref().is_some_and(|kind| kind != "delete")
        {
            tx.rollback().await?;
            anyhow::bail!("request ID already belongs to a different job");
        }
        sqlx::query("INSERT INTO ow_dedup_job_operations (job_id,kind) VALUES (?,'delete') ON DUPLICATE KEY UPDATE job_id=job_id")
            .bind(&id).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(id)
    }

    /// Atomically submit replacement as a distinct operation, so the worker
    /// cannot claim it as an ordinary create before its type is recorded.
    pub async fn enqueue_replace(
        &self,
        object_key: &str,
        source: &str,
        attributes: &serde_json::Value,
        request_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        if object_key.is_empty()
            || object_key.len() > 512
            || object_key.contains('\0')
            || source.is_empty()
            || source.len() > 2048
            || source.contains('\0')
        {
            anyhow::bail!("invalid object key or source");
        }
        if !attributes.is_object() || attributes.to_string().len() > 16 * 1024 {
            anyhow::bail!("attributes must be a JSON object up to 16 KiB");
        }
        let id = request_id.to_string();
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query("SELECT j.object_key,j.source,CAST(j.attributes AS CHAR) AS attributes,CAST(o.kind AS CHAR) AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.id=? FOR UPDATE")
            .bind(&id).fetch_optional(&mut *tx).await?;
        if let Some(row) = row {
            let key: Vec<u8> = row.try_get("object_key")?;
            let stored_source: Vec<u8> = row.try_get("source")?;
            let attrs: String = row.try_get("attributes")?;
            let operation: Option<String> = row.try_get("operation")?;
            if key != object_key.as_bytes()
                || stored_source != source.as_bytes()
                || serde_json::from_str::<serde_json::Value>(&attrs)? != *attributes
                || operation.as_deref() != Some("replace")
            {
                tx.rollback().await?;
                anyhow::bail!("request ID already belongs to a different job");
            }
        } else {
            sqlx::query(
                "INSERT INTO ow_dedup_jobs (id,object_key,source,attributes) VALUES (?,?,?,?)",
            )
            .bind(&id)
            .bind(object_key.as_bytes())
            .bind(source.as_bytes())
            .bind(attributes.to_string())
            .execute(&mut *tx)
            .await?;
            sqlx::query("INSERT INTO ow_dedup_job_operations (job_id,kind) VALUES (?,'replace')")
                .bind(&id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(id)
    }

    /// Submit a whole-resource operation. The operation row and job are
    /// committed together so the worker can never mistake one for an ingest.
    pub async fn enqueue_file(
        &self,
        operation: &str,
        object_key: &str,
        source: &str,
        attributes: &serde_json::Value,
        request_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        if !matches!(operation, "put_file" | "replace_file" | "delete_file")
            || object_key.is_empty()
            || object_key.len() > 512
            || object_key.contains('\0')
            || source.len() > 2048
            || source.contains('\0')
            || (operation == "delete_file") != source.is_empty()
            || !attributes.is_object()
            || attributes.to_string().len() > 16 * 1024
        {
            anyhow::bail!("invalid whole-resource operation");
        }
        let id = request_id.to_string();
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query("SELECT j.object_key,j.source,CAST(j.attributes AS CHAR) AS attributes,CAST(o.kind AS CHAR) AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.id=? FOR UPDATE")
            .bind(&id).fetch_optional(&mut *tx).await?;
        if let Some(row) = row {
            let key: Vec<u8> = row.try_get("object_key")?;
            let stored_source: Vec<u8> = row.try_get("source")?;
            let attrs: String = row.try_get("attributes")?;
            let stored_kind: Option<String> = row.try_get("operation")?;
            if key != object_key.as_bytes()
                || stored_source != source.as_bytes()
                || serde_json::from_str::<serde_json::Value>(&attrs)? != *attributes
                || stored_kind.as_deref() != Some(operation)
            {
                tx.rollback().await?;
                anyhow::bail!("request ID already belongs to a different job");
            }
        } else {
            sqlx::query(
                "INSERT INTO ow_dedup_jobs (id,object_key,source,attributes) VALUES (?,?,?,?)",
            )
            .bind(&id)
            .bind(object_key.as_bytes())
            .bind(source.as_bytes())
            .bind(attributes.to_string())
            .execute(&mut *tx)
            .await?;
            sqlx::query("INSERT INTO ow_dedup_job_operations (job_id,kind) VALUES (?,?)")
                .bind(&id)
                .bind(operation)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(id)
    }

    /// An explicit operator retry preserves the stable job ID and attempt
    /// history; it cannot change or republish a completed job.
    pub async fn retry_failed(&self, id: &str) -> anyhow::Result<Option<Job>> {
        sqlx::query("UPDATE ow_dedup_jobs SET status='queued',error=NULL,started_at=NULL,finished_at=NULL WHERE id=? AND status='failed'")
            .bind(id).execute(&self.pool).await?;
        self.get(id).await
    }

    /// Aggregate committed records; does not scan S3 or original archives.
    pub async fn stats(&self) -> anyhow::Result<StorageStats> {
        let archives = sqlx::query("SELECT COUNT(*) AS n, CAST(COALESCE(SUM(source_bytes),0) AS UNSIGNED) AS source, CAST(COALESCE(SUM(logical_bytes),0) AS UNSIGNED) AS logical, CAST(COALESCE(SUM(chunk_occurrences),0) AS UNSIGNED) AS occurrences FROM ow_dedup_archives").fetch_one(&self.pool).await?;
        let chunks = sqlx::query("SELECT COUNT(*) AS n, CAST(COALESCE(SUM(plain_bytes),0) AS UNSIGNED) AS plain_total, CAST(COALESCE(SUM(stored_bytes),0) AS UNSIGNED) AS stored_total, CAST(COALESCE(SUM(reference_count=0),0) AS UNSIGNED) AS unreferenced, CAST(COALESCE(SUM(IF(reference_count=0,plain_bytes,0)),0) AS UNSIGNED) AS unreferenced_plain, CAST(COALESCE(SUM(IF(reference_count=0,stored_bytes,0)),0) AS UNSIGNED) AS unreferenced_stored FROM ow_dedup_chunks").fetch_one(&self.pool).await?;
        let packs = sqlx::query("SELECT CAST(COALESCE(SUM(state='committed'),0) AS UNSIGNED) AS committed, CAST(COALESCE(SUM(IF(state='committed',stored_bytes,0)),0) AS UNSIGNED) AS committed_bytes, CAST(COALESCE(SUM(state='pending'),0) AS UNSIGNED) AS pending, CAST(COALESCE(SUM(IF(state='pending',stored_bytes,0)),0) AS UNSIGNED) AS pending_bytes FROM ow_dedup_packs").fetch_one(&self.pool).await?;
        let files = sqlx::query("SELECT CAST(COALESCE(SUM(state='live'),0) AS UNSIGNED) AS live, CAST(COALESCE(SUM(IF(state='live',size_bytes,0)),0) AS UNSIGNED) AS live_bytes, CAST(COALESCE(SUM(state='pending'),0) AS UNSIGNED) AS pending, CAST(COALESCE(SUM(state='retired'),0) AS UNSIGNED) AS retired, CAST(COALESCE(SUM(IF(state='retired',size_bytes,0)),0) AS UNSIGNED) AS retired_bytes FROM ow_dedup_file_versions").fetch_one(&self.pool).await?;
        let multipart: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_file_uploads")
            .fetch_one(&self.pool)
            .await?;
        let jobs = sqlx::query("SELECT CAST(COALESCE(SUM(status='queued'),0) AS UNSIGNED) AS queued, CAST(COALESCE(SUM(status='running'),0) AS UNSIGNED) AS running, CAST(COALESCE(SUM(status='failed'),0) AS UNSIGNED) AS failed FROM ow_dedup_jobs").fetch_one(&self.pool).await?;
        Ok(StorageStats {
            archives: archives.try_get::<i64, _>("n")? as u64,
            source_bytes: archives.try_get("source")?,
            logical_bytes: archives.try_get("logical")?,
            chunk_occurrences: archives.try_get("occurrences")?,
            unique_chunks: chunks.try_get::<i64, _>("n")? as u64,
            unique_plain_bytes: chunks.try_get("plain_total")?,
            unique_stored_bytes: chunks.try_get("stored_total")?,
            unreferenced_chunks: chunks.try_get("unreferenced")?,
            unreferenced_plain_bytes: chunks.try_get("unreferenced_plain")?,
            unreferenced_stored_bytes: chunks.try_get("unreferenced_stored")?,
            whole_files: files.try_get("live")?,
            whole_live_bytes: files.try_get("live_bytes")?,
            whole_pending_versions: files.try_get("pending")?,
            whole_retired_versions: files.try_get("retired")?,
            whole_retired_bytes: files.try_get("retired_bytes")?,
            whole_multipart_uploads: multipart as u64,
            committed_packs: packs.try_get("committed")?,
            committed_pack_bytes: packs.try_get("committed_bytes")?,
            pending_packs: packs.try_get("pending")?,
            pending_pack_bytes: packs.try_get("pending_bytes")?,
            queued_jobs: jobs.try_get("queued")?,
            running_jobs: jobs.try_get("running")?,
            failed_jobs: jobs.try_get("failed")?,
        })
    }

    /// The migrator polls this frequently. Use the status index and do not
    /// scan the potentially millions of archive, pack or chunk records.
    pub async fn queue_depth(&self) -> anyhow::Result<QueueDepth> {
        let rows = sqlx::query("SELECT CAST(status AS CHAR) AS status, COUNT(*) AS n FROM ow_dedup_jobs WHERE status IN ('queued','running') GROUP BY status")
            .fetch_all(&self.pool).await?;
        let mut depth = QueueDepth {
            queued_jobs: 0,
            running_jobs: 0,
        };
        for row in rows {
            let status: String = row.try_get("status")?;
            let count = row.try_get::<i64, _>("n")? as u64;
            match status.as_str() {
                "queued" => depth.queued_jobs = count,
                "running" => depth.running_jobs = count,
                _ => anyhow::bail!("unexpected queue status"),
            }
        }
        Ok(depth)
    }

    pub async fn game_stats(&self) -> anyhow::Result<Vec<GameStats>> {
        let rows = sqlx::query("SELECT CAST(JSON_UNQUOTE(JSON_EXTRACT(attributes,'$.game')) AS CHAR CHARACTER SET utf8mb4) AS game, COUNT(*) AS n, CAST(COALESCE(SUM(source_bytes),0) AS UNSIGNED) AS source_bytes, CAST(COALESCE(SUM(logical_bytes),0) AS UNSIGNED) AS logical_bytes, CAST(COALESCE(SUM(new_stored_bytes),0) AS UNSIGNED) AS new_stored_bytes FROM ow_dedup_archives GROUP BY game ORDER BY game").fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| {
                Ok(GameStats {
                    game: row.try_get("game")?,
                    archives: row.try_get::<i64, _>("n")? as u64,
                    source_bytes: row.try_get("source_bytes")?,
                    logical_bytes: row.try_get("logical_bytes")?,
                    new_stored_bytes: row.try_get("new_stored_bytes")?,
                })
            })
            .collect()
    }

    async fn acquire_worker(&self) -> anyhow::Result<Worker> {
        let mut connection = self.pool.acquire().await?;
        // Advisory locks belong to the connection. Never return this connection
        // to the pool with a lock held, even on an error or dropped worker.
        connection.close_on_drop();
        let result: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
            .bind(&self.lock_name)
            .fetch_one(&mut *connection)
            .await?;
        if result != Some(1) {
            anyhow::bail!("another dedup worker already owns the queue");
        }
        Ok(Worker {
            connection,
            lock_name: self.lock_name.clone(),
        })
    }

    pub async fn worker(&self) -> anyhow::Result<Worker> {
        let mut worker = self.acquire_worker().await?;
        worker.recover_interrupted().await?;
        Ok(worker)
    }

    /// Validate the database's S3 identity before recovering or claiming jobs.
    pub async fn worker_for_storage(
        &self,
        endpoint: &str,
        bucket: &str,
        region: &str,
    ) -> anyhow::Result<Worker> {
        let mut worker = self.acquire_worker().await?;
        worker.bind_storage(endpoint, bucket, region).await?;
        worker.recover_interrupted().await?;
        Ok(worker)
    }
}

fn row_to_job(row: sqlx::mysql::MySqlRow) -> anyhow::Result<Job> {
    Ok(Job {
        id: row.try_get("id")?,
        operation: row.try_get("operation")?,
        object_key: String::from_utf8(row.try_get("object_key")?)?,
        source: String::from_utf8(row.try_get("source")?)?,
        status: row.try_get("status")?,
        attempts: row.try_get("attempts")?,
        error: row.try_get("error")?,
        attributes: serde_json::from_str(row.try_get("attributes")?)?,
    })
}

impl Worker {
    async fn recover_interrupted(&mut self) -> anyhow::Result<()> {
        let mut tx = self.connection.begin().await?;
        sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='interrupted',a.finished_at=CURRENT_TIMESTAMP(6),a.error='worker interrupted' WHERE j.status='running' AND a.status='running'")
            .execute(&mut *tx).await?;
        // Transient S3 failures also increment attempts. Only consecutive
        // worker interruptions indicate a repeatedly crashing job.
        sqlx::query("UPDATE ow_dedup_jobs j SET status=IF(j.attempts>=3 AND (SELECT COUNT(*) FROM ow_dedup_job_attempts a WHERE a.job_id=j.id AND a.attempt>=GREATEST(CAST(j.attempts AS SIGNED)-2,1) AND a.status='interrupted')=3,'failed','queued'), error=IF(j.attempts>=3 AND (SELECT COUNT(*) FROM ow_dedup_job_attempts a WHERE a.job_id=j.id AND a.attempt>=GREATEST(CAST(j.attempts AS SIGNED)-2,1) AND a.status='interrupted')=3,'interrupted repeatedly; manual review required',error), started_at=NULL WHERE j.status='running'")
            .execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn bind_storage(
        &mut self,
        endpoint: &str,
        bucket: &str,
        region: &str,
    ) -> anyhow::Result<()> {
        let endpoint = endpoint.trim_end_matches('/');
        if endpoint.is_empty()
            || endpoint.len() > 1024
            || bucket.is_empty()
            || bucket.len() > 255
            || region.is_empty()
            || region.len() > 255
            || endpoint.contains(['@', '?', '#'])
        {
            anyhow::bail!("invalid S3 storage identity");
        }
        let current =
            sqlx::query("SELECT endpoint,bucket,region FROM ow_dedup_storage_identity WHERE id=1")
                .fetch_optional(&mut *self.connection)
                .await?;
        if let Some(row) = current {
            let stored_endpoint: Vec<u8> = row.try_get("endpoint")?;
            let stored_bucket: Vec<u8> = row.try_get("bucket")?;
            let stored_region: Vec<u8> = row.try_get("region")?;
            if stored_endpoint != endpoint.as_bytes()
                || stored_bucket != bucket.as_bytes()
                || stored_region != region.as_bytes()
            {
                anyhow::bail!("dedup database is bound to a different S3 storage identity");
            }
            return Ok(());
        }
        let nonempty: i8 = sqlx::query_scalar("SELECT (EXISTS(SELECT 1 FROM ow_dedup_archives LIMIT 1) OR EXISTS(SELECT 1 FROM ow_dedup_chunks LIMIT 1) OR EXISTS(SELECT 1 FROM ow_dedup_packs LIMIT 1) OR EXISTS(SELECT 1 FROM ow_dedup_files LIMIT 1) OR EXISTS(SELECT 1 FROM ow_dedup_file_versions LIMIT 1) OR EXISTS(SELECT 1 FROM ow_dedup_file_uploads LIMIT 1))")
            .fetch_one(&mut *self.connection).await?;
        if nonempty != 0 {
            anyhow::bail!("dedup database contains data but has no S3 identity; verify and bind it explicitly before use");
        }
        sqlx::query(
            "INSERT INTO ow_dedup_storage_identity (id,endpoint,bucket,region) VALUES (1,?,?,?)",
        )
        .bind(endpoint.as_bytes())
        .bind(bucket.as_bytes())
        .bind(region.as_bytes())
        .execute(&mut *self.connection)
        .await?;
        Ok(())
    }

    async fn disk_paused(&mut self) -> anyhow::Result<bool> {
        let value: i8 = sqlx::query_scalar("SELECT (disk_paused OR TIMESTAMPDIFF(SECOND,updated_at,CURRENT_TIMESTAMP()) > 90) FROM ow_dedup_control WHERE id=1")
            .fetch_one(&mut *self.connection)
            .await?;
        Ok(value != 0)
    }

    pub(crate) async fn assert_lock(&mut self) -> anyhow::Result<()> {
        let owns: Option<i64> = sqlx::query_scalar("SELECT IS_USED_LOCK(?) = CONNECTION_ID()")
            .bind(&self.lock_name)
            .fetch_one(&mut *self.connection)
            .await?;
        if owns != Some(1) {
            anyhow::bail!("dedup worker lost its database lock");
        }
        if self.disk_paused().await? {
            return Err(StoragePaused.into());
        }
        Ok(())
    }
    pub async fn next(&mut self) -> anyhow::Result<Option<Job>> {
        if self.disk_paused().await? {
            return Ok(None);
        }
        let mut tx = self.connection.begin().await?;
        let row = sqlx::query("SELECT CAST(j.id AS CHAR CHARACTER SET utf8mb4) AS id, j.object_key, j.source, CAST(j.status AS CHAR) AS status, j.attempts, CAST(j.error AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS error, CAST(j.attributes AS CHAR) AS attributes, COALESCE(CAST(o.kind AS CHAR),'ingest') AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.status='queued' ORDER BY j.created_at,j.id LIMIT 1 FOR UPDATE")
            .fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(None);
        };
        let mut job = row_to_job(row)?;
        sqlx::query("UPDATE ow_dedup_jobs SET status='running', attempts=attempts+1, started_at=CURRENT_TIMESTAMP(6), error=NULL WHERE id=?")
            .bind(&job.id).execute(&mut *tx).await?;
        sqlx::query(
            "INSERT INTO ow_dedup_job_attempts (job_id,attempt,status) VALUES (?,?,'running')",
        )
        .bind(&job.id)
        .bind(job.attempts + 1)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        job.status = "running".into();
        job.attempts += 1;
        job.error = None;
        Ok(Some(job))
    }

    pub async fn finish(&mut self, id: &str, error: Option<&str>) -> anyhow::Result<()> {
        let mut tx = self.connection.begin().await?;
        let result = sqlx::query("UPDATE ow_dedup_jobs SET status=?, error=?, finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running'")
            .bind(if error.is_some() { "failed" } else { "complete" }).bind(error).bind(id)
            .execute(&mut *tx).await?;
        if result.rows_affected() != 1 {
            anyhow::bail!("job is not running");
        }
        sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status=?,a.finished_at=CURRENT_TIMESTAMP(6),a.error=? WHERE j.id=? AND a.status='running'")
            .bind(if error.is_some() { "failed" } else { "complete" }).bind(error).bind(id).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn defer(&mut self, id: &str, reason: &str) -> anyhow::Result<()> {
        let mut tx = self.connection.begin().await?;
        let result = sqlx::query("UPDATE ow_dedup_jobs SET status='queued', error=?, started_at=NULL WHERE id=? AND status='running'")
            .bind(reason).bind(id).execute(&mut *tx).await?;
        if result.rows_affected() != 1 {
            anyhow::bail!("job is not running");
        }
        sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='deferred',a.finished_at=CURRENT_TIMESTAMP(6),a.error=? WHERE j.id=? AND a.status='running'")
            .bind(reason).bind(id).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn shutdown(mut self) -> anyhow::Result<()> {
        let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
            .bind(&self.lock_name)
            .fetch_one(&mut *self.connection)
            .await?;
        if released != Some(1) {
            anyhow::bail!("worker lock was not held");
        }
        Ok(())
    }
}
