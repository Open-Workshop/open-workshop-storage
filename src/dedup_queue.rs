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

impl Queue {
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
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_dedup_packs (\
            id BINARY(16) PRIMARY KEY, s3_key VARBINARY(512) NOT NULL UNIQUE,\
            state ENUM('pending','committed') NOT NULL, stored_bytes BIGINT UNSIGNED NOT NULL,\
            frame_count BIGINT UNSIGNED NOT NULL, sha256 BINARY(32) NOT NULL,\
            created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)\
            ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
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
        {
            anyhow::bail!("request ID already belongs to a different job");
        }
        Ok(id)
    }

    pub async fn get(&self, id: &str) -> anyhow::Result<Option<Job>> {
        let row = sqlx::query("SELECT CAST(id AS CHAR CHARACTER SET utf8mb4) AS id, object_key, source, CAST(status AS CHAR) AS status, attempts, CAST(error AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS error, CAST(attributes AS CHAR) AS attributes FROM ow_dedup_jobs WHERE id = ?")
            .bind(id).fetch_optional(&self.pool).await?;
        row.map(row_to_job).transpose()
    }

    /// Aggregate committed records; does not scan S3 or original archives.
    pub async fn stats(&self) -> anyhow::Result<StorageStats> {
        let archives = sqlx::query("SELECT COUNT(*) AS n, CAST(COALESCE(SUM(source_bytes),0) AS UNSIGNED) AS source, CAST(COALESCE(SUM(logical_bytes),0) AS UNSIGNED) AS logical, CAST(COALESCE(SUM(chunk_occurrences),0) AS UNSIGNED) AS occurrences FROM ow_dedup_archives").fetch_one(&self.pool).await?;
        let chunks = sqlx::query("SELECT COUNT(*) AS n, CAST(COALESCE(SUM(plain_bytes),0) AS UNSIGNED) AS plain_total, CAST(COALESCE(SUM(stored_bytes),0) AS UNSIGNED) AS stored_total FROM ow_dedup_chunks").fetch_one(&self.pool).await?;
        let packs = sqlx::query("SELECT CAST(COALESCE(SUM(state='committed'),0) AS UNSIGNED) AS committed, CAST(COALESCE(SUM(IF(state='committed',stored_bytes,0)),0) AS UNSIGNED) AS committed_bytes, CAST(COALESCE(SUM(state='pending'),0) AS UNSIGNED) AS pending, CAST(COALESCE(SUM(IF(state='pending',stored_bytes,0)),0) AS UNSIGNED) AS pending_bytes FROM ow_dedup_packs").fetch_one(&self.pool).await?;
        let jobs = sqlx::query("SELECT CAST(COALESCE(SUM(status='queued'),0) AS UNSIGNED) AS queued, CAST(COALESCE(SUM(status='running'),0) AS UNSIGNED) AS running, CAST(COALESCE(SUM(status='failed'),0) AS UNSIGNED) AS failed FROM ow_dedup_jobs").fetch_one(&self.pool).await?;
        Ok(StorageStats {
            archives: archives.try_get::<i64, _>("n")? as u64,
            source_bytes: archives.try_get("source")?,
            logical_bytes: archives.try_get("logical")?,
            chunk_occurrences: archives.try_get("occurrences")?,
            unique_chunks: chunks.try_get::<i64, _>("n")? as u64,
            unique_plain_bytes: chunks.try_get("plain_total")?,
            unique_stored_bytes: chunks.try_get("stored_total")?,
            committed_packs: packs.try_get("committed")?,
            committed_pack_bytes: packs.try_get("committed_bytes")?,
            pending_packs: packs.try_get("pending")?,
            pending_pack_bytes: packs.try_get("pending_bytes")?,
            queued_jobs: jobs.try_get("queued")?,
            running_jobs: jobs.try_get("running")?,
            failed_jobs: jobs.try_get("failed")?,
        })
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

    pub async fn worker(&self) -> anyhow::Result<Worker> {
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
        // Only the lock owner can recover jobs interrupted by a previous process.
        sqlx::query(
            "UPDATE ow_dedup_jobs SET status=IF(attempts>=3,'failed','queued'), error=IF(attempts>=3,'interrupted repeatedly; manual review required',error), started_at=NULL WHERE status='running'",
        )
        .execute(&mut *connection)
        .await?;
        Ok(Worker {
            connection,
            lock_name: self.lock_name.clone(),
        })
    }
}

fn row_to_job(row: sqlx::mysql::MySqlRow) -> anyhow::Result<Job> {
    Ok(Job {
        id: row.try_get("id")?,
        object_key: String::from_utf8(row.try_get("object_key")?)?,
        source: String::from_utf8(row.try_get("source")?)?,
        status: row.try_get("status")?,
        attempts: row.try_get("attempts")?,
        error: row.try_get("error")?,
        attributes: serde_json::from_str(row.try_get("attributes")?)?,
    })
}

impl Worker {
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
        let row = sqlx::query("SELECT CAST(id AS CHAR CHARACTER SET utf8mb4) AS id, object_key, source, CAST(status AS CHAR) AS status, attempts, CAST(error AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS error, CAST(attributes AS CHAR) AS attributes FROM ow_dedup_jobs WHERE status='queued' ORDER BY created_at,id LIMIT 1 FOR UPDATE")
            .fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(None);
        };
        let mut job = row_to_job(row)?;
        sqlx::query("UPDATE ow_dedup_jobs SET status='running', attempts=attempts+1, started_at=CURRENT_TIMESTAMP(6), error=NULL WHERE id=?")
            .bind(&job.id).execute(&mut *tx).await?;
        tx.commit().await?;
        job.status = "running".into();
        job.attempts += 1;
        job.error = None;
        Ok(Some(job))
    }

    pub async fn finish(&mut self, id: &str, error: Option<&str>) -> anyhow::Result<()> {
        let result = sqlx::query("UPDATE ow_dedup_jobs SET status=?, error=?, finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running'")
            .bind(if error.is_some() { "failed" } else { "complete" }).bind(error).bind(id)
            .execute(&mut *self.connection).await?;
        if result.rows_affected() != 1 {
            anyhow::bail!("job is not running");
        }
        Ok(())
    }

    pub async fn defer(&mut self, id: &str, reason: &str) -> anyhow::Result<()> {
        let result = sqlx::query("UPDATE ow_dedup_jobs SET status='queued', error=?, started_at=NULL WHERE id=? AND status='running'")
            .bind(reason).bind(id).execute(&mut *self.connection).await?;
        if result.rows_affected() != 1 {
            anyhow::bail!("job is not running");
        }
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
