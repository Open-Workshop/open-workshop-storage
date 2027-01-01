//! Durable records for staged uploads in the separate hot queue bucket.
//! Object keys are recorded before S3 is touched so an interrupted multipart
//! can be found even when initiation succeeds but its response is lost.
use sqlx::{MySqlPool, Row};

#[derive(Clone)]
pub struct HotUploads {
    pub(super) pool: MySqlPool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Attempt {
    pub upload: uuid::Uuid,
    pub attempt: uuid::Uuid,
    pub object_key: String,
    pub size: u64,
    pub multipart_id: Option<String>,
    pub sha256: Option<[u8; 32]>,
    pub state: String,
    pub admission_state: String,
}

impl HotUploads {
    pub async fn assert_storage(&self, identity: &str) -> anyhow::Result<()> {
        let stored: Vec<u8> =
            sqlx::query_scalar("SELECT storage_identity FROM ow_hot_admission_lock WHERE id=1")
                .fetch_one(&self.pool)
                .await?;
        if stored != identity.as_bytes() {
            anyhow::bail!("hot queue database belongs to a different S3 bucket");
        }
        Ok(())
    }
    /// The admission tables must already exist in the dedicated Loader DB.
    pub async fn open(pool: MySqlPool) -> anyhow::Result<Self> {
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_hot_uploads (\
            upload_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,\
            attempt_id BINARY(16) NOT NULL, object_key VARBINARY(200) NOT NULL UNIQUE,\
            multipart_id VARBINARY(1024) NULL, sha256 BINARY(32) NULL,\
            state ENUM('receiving','completing','stored','deleting') NOT NULL,\
            updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),\
            CONSTRAINT ow_hot_upload_admission FOREIGN KEY(upload_id) REFERENCES ow_hot_admission(upload_id)\
            ) ENGINE=InnoDB")
            .execute(&pool).await?;
        Self::open_parts(&pool).await?;
        Ok(Self { pool })
    }

    /// Claim a reserved upload before initiating S3. Concurrent attempts and
    /// released tickets cannot create or overwrite another object's data.
    pub async fn begin(
        &self,
        upload: uuid::Uuid,
        binding: [u8; 32],
        size: u64,
    ) -> anyhow::Result<Attempt> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT id FROM ow_hot_admission_lock WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        let row = sqlx::query("SELECT binding,size_bytes,CAST(state AS CHAR) AS state FROM ow_hot_admission WHERE upload_id=? FOR UPDATE")
            .bind(upload.to_string()).fetch_optional(&mut *tx).await?
            .ok_or_else(|| anyhow::anyhow!("upload admission not found"))?;
        let actual: Vec<u8> = row.try_get("binding")?;
        if actual.as_slice() != binding
            || row.try_get::<String, _>("state")? != "reserved"
            || row.try_get::<u64, _>("size_bytes")? != size
        {
            anyhow::bail!("upload is not reserved for these parameters");
        }
        let attempt = uuid::Uuid::new_v4();
        let object_key = format!("incoming/{upload}/{attempt}");
        sqlx::query("INSERT INTO ow_hot_uploads(upload_id,attempt_id,object_key,state) VALUES (?,?,?,'receiving')")
            .bind(upload.to_string()).bind(attempt.as_bytes().as_slice()).bind(object_key.as_bytes())
            .execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Attempt {
            upload,
            attempt,
            object_key,
            size,
            multipart_id: None,
            sha256: None,
            state: "receiving".into(),
            admission_state: "reserved".into(),
        })
    }

    pub async fn get(&self, upload: uuid::Uuid) -> anyhow::Result<Option<Attempt>> {
        let row = sqlx::query("SELECT u.attempt_id,u.object_key,u.multipart_id,u.sha256,a.size_bytes,CAST(u.state AS CHAR) AS state,CAST(a.state AS CHAR) AS admission_state FROM ow_hot_uploads u JOIN ow_hot_admission a ON a.upload_id=u.upload_id WHERE u.upload_id=?")
            .bind(upload.to_string()).fetch_optional(&self.pool).await?;
        let Some(row) = row else { return Ok(None) };
        let attempt: Vec<u8> = row.try_get("attempt_id")?;
        let key: Vec<u8> = row.try_get("object_key")?;
        let multipart: Option<Vec<u8>> = row.try_get("multipart_id")?;
        let sha: Option<Vec<u8>> = row.try_get("sha256")?;
        let object_key = String::from_utf8(key)?;
        let attempt = uuid::Uuid::from_slice(&attempt)?;
        if object_key != format!("incoming/{upload}/{attempt}") {
            anyhow::bail!("unexpected hot upload object key");
        }
        Ok(Some(Attempt {
            upload,
            attempt,
            object_key,
            size: row.try_get("size_bytes")?,
            multipart_id: multipart.map(String::from_utf8).transpose()?,
            sha256: sha
                .map(|v| {
                    <[u8; 32]>::try_from(v).map_err(|_| anyhow::anyhow!("invalid stored digest"))
                })
                .transpose()?,
            state: row.try_get("state")?,
            admission_state: row.try_get("admission_state")?,
        }))
    }

    /// Only unfinished or interrupted deletions are candidates. Stored files
    /// remain reserved until their processing job explicitly releases them.
    pub async fn pending(
        &self,
        min_age_seconds: u64,
        limit: u32,
    ) -> anyhow::Result<Vec<uuid::Uuid>> {
        if limit == 0 {
            anyhow::bail!("recovery batch size must be positive");
        }
        let rows: Vec<String> = sqlx::query_scalar("SELECT CAST(upload_id AS CHAR CHARACTER SET utf8mb4)
            FROM ow_hot_uploads WHERE state IN ('receiving','completing','deleting')
            AND TIMESTAMPDIFF(SECOND,updated_at,CURRENT_TIMESTAMP(6))>=?
            AND (state!='receiving' OR updated_at<=CURRENT_TIMESTAMP(6)-INTERVAL ? SECOND
                 OR NOT EXISTS (SELECT 1 FROM ow_hot_parts p WHERE p.upload_id=ow_hot_uploads.upload_id))
            ORDER BY updated_at LIMIT ?")
            .bind(min_age_seconds).bind(super::hot_resume::RESUME_SECONDS).bind(limit).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|value| Ok(uuid::Uuid::parse_str(&value)?))
            .collect()
    }

    pub async fn is_released(&self, upload: uuid::Uuid) -> anyhow::Result<bool> {
        let state: Option<String> = sqlx::query_scalar(
            "SELECT CAST(state AS CHAR) FROM ow_hot_admission WHERE upload_id=?",
        )
        .bind(upload.to_string())
        .fetch_optional(&self.pool)
        .await?;
        Ok(state.as_deref() == Some("released"))
    }

    /// Persist an S3 multipart identifier immediately after initiation.
    pub async fn set_multipart(&self, attempt: &Attempt, multipart_id: &str) -> anyhow::Result<()> {
        if multipart_id.is_empty() || multipart_id.len() > 1024 {
            anyhow::bail!("invalid multipart identifier");
        }
        let changed = sqlx::query("UPDATE ow_hot_uploads SET multipart_id=? WHERE upload_id=? AND attempt_id=? AND state='receiving' AND multipart_id IS NULL")
            .bind(multipart_id.as_bytes()).bind(attempt.upload.to_string()).bind(attempt.attempt.as_bytes().as_slice())
            .execute(&self.pool).await?.rows_affected();
        if changed != 1 {
            if self.get(attempt.upload).await?.is_some_and(|value| {
                value.attempt == attempt.attempt
                    && value.state == "receiving"
                    && value.multipart_id.as_deref() == Some(multipart_id)
            }) {
                return Ok(());
            }
            anyhow::bail!("upload attempt changed before multipart registration");
        }
        Ok(())
    }

    /// Persist the digest *before* asking S3 to complete. A lost response can
    /// then be reconciled by checking the object rather than overwriting it.
    pub async fn completing(&self, attempt: &Attempt, sha256: [u8; 32]) -> anyhow::Result<()> {
        let changed = sqlx::query("UPDATE ow_hot_uploads SET state='completing',sha256=? WHERE upload_id=? AND attempt_id=? AND state='receiving' AND multipart_id IS NOT NULL")
            .bind(sha256.as_slice()).bind(attempt.upload.to_string()).bind(attempt.attempt.as_bytes().as_slice())
            .execute(&self.pool).await?.rows_affected();
        if changed != 1 {
            if self.get(attempt.upload).await?.is_some_and(|value| {
                value.attempt == attempt.attempt
                    && value.state == "completing"
                    && value.sha256 == Some(sha256)
            }) {
                return Ok(());
            }
            anyhow::bail!("upload attempt changed before completion");
        }
        Ok(())
    }

    /// Only call after S3 completion has been confirmed or reconciled.
    pub async fn mark_stored(&self, attempt: &Attempt) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT id FROM ow_hot_admission_lock WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        let existing = sqlx::query("SELECT CAST(u.state AS CHAR) AS upload_state, CAST(a.state AS CHAR) AS admission_state, a.size_bytes, u.sha256 FROM ow_hot_uploads u JOIN ow_hot_admission a ON a.upload_id=u.upload_id WHERE u.upload_id=? AND u.attempt_id=? FOR UPDATE")
            .bind(attempt.upload.to_string()).bind(attempt.attempt.as_bytes().as_slice()).fetch_optional(&mut *tx).await?;
        let row = existing.ok_or_else(|| anyhow::anyhow!("upload attempt missing"))?;
        let upload_state: String = row.try_get("upload_state")?;
        let admission_state: String = row.try_get("admission_state")?;
        if !matches!(
            (upload_state.as_str(), admission_state.as_str()),
            ("completing", "reserved") | ("stored", "stored")
        ) {
            anyhow::bail!("upload attempt is not ready to commit");
        }
        let digest: Option<Vec<u8>> = row.try_get("sha256")?;
        let digest = digest
            .filter(|value| value.len() == 32)
            .ok_or_else(|| anyhow::anyhow!("upload digest missing"))?;
        let sha: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
        let size: u64 = row.try_get("size_bytes")?;
        sqlx::query("INSERT INTO ow_dedup_incoming(id,size_bytes,sha256) VALUES (?,?,?) ON DUPLICATE KEY UPDATE id=id")
            .bind(attempt.upload.to_string()).bind(size).bind(&sha).execute(&mut *tx).await?;
        let receipt = sqlx::query("SELECT size_bytes,CAST(sha256 AS CHAR CHARACTER SET utf8mb4) AS sha256,CAST(state AS CHAR) AS state FROM ow_dedup_incoming WHERE id=? FOR UPDATE")
            .bind(attempt.upload.to_string()).fetch_one(&mut *tx).await?;
        if receipt.try_get::<u64, _>("size_bytes")? != size
            || receipt.try_get::<String, _>("sha256")? != sha
            || receipt.try_get::<String, _>("state")? != "ready"
        {
            anyhow::bail!("incoming receipt conflicts with uploaded object");
        }
        if upload_state == "stored" {
            tx.commit().await?;
            return Ok(());
        }
        let changed = sqlx::query("UPDATE ow_hot_uploads SET state='stored' WHERE upload_id=? AND attempt_id=? AND state='completing' AND sha256 IS NOT NULL")
            .bind(attempt.upload.to_string()).bind(attempt.attempt.as_bytes().as_slice()).execute(&mut *tx).await?.rows_affected();
        if changed != 1 {
            anyhow::bail!("upload attempt is not ready to commit");
        }
        let changed = sqlx::query(
            "UPDATE ow_hot_admission SET state='stored' WHERE upload_id=? AND state='reserved'",
        )
        .bind(attempt.upload.to_string())
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if changed != 1 {
            anyhow::bail!("upload reservation changed before commit");
        }
        tx.commit().await?;
        Ok(())
    }

    /// An editor can discard a partial attempt only. Never let a stale
    /// cancel request claim an operation that has entered completion.
    pub(super) async fn claim_partial(&self, attempt: &Attempt) -> anyhow::Result<bool> {
        let changed = sqlx::query(
            "UPDATE ow_hot_uploads u
            JOIN ow_hot_admission a ON a.upload_id=u.upload_id
            SET u.state='deleting'
            WHERE u.upload_id=? AND u.attempt_id=? AND u.state='receiving'
                AND a.state='reserved' AND NOT EXISTS
                (SELECT 1 FROM ow_dedup_jobs j WHERE j.id=u.upload_id)",
        )
        .bind(attempt.upload.to_string())
        .bind(attempt.attempt.as_bytes().as_slice())
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(changed == 1)
    }

    /// Only call once the sender is no longer running (or after its lease has
    /// expired). Persist the intent before aborting multipart/deleting S3.
    pub async fn claim_cleanup(&self, attempt: &Attempt) -> anyhow::Result<bool> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT id FROM ow_hot_admission_lock WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        let incoming: Option<String> = sqlx::query_scalar(
            "SELECT CAST(state AS CHAR) FROM ow_dedup_incoming WHERE id=? FOR UPDATE",
        )
        .bind(attempt.upload.to_string())
        .fetch_optional(&mut *tx)
        .await?;
        if incoming.as_deref() == Some("ready") {
            let source = format!(".ow-incoming/{}", attempt.upload);
            let used: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_results r ON r.job_id=j.id LEFT JOIN ow_dedup_job_abandoned a ON a.job_id=j.id WHERE j.source=? AND NOT ((j.status='complete' AND r.job_id IS NOT NULL) OR (j.status='failed' AND a.job_id IS NOT NULL))")
                .bind(source.as_bytes()).fetch_one(&mut *tx).await?;
            if used != 0 {
                anyhow::bail!("incoming object is still needed by a job");
            }
            sqlx::query(
                "UPDATE ow_dedup_incoming SET state='deleting' WHERE id=? AND state='ready'",
            )
            .bind(attempt.upload.to_string())
            .execute(&mut *tx)
            .await?;
        } else if !matches!(incoming.as_deref(), None | Some("deleting")) {
            anyhow::bail!("incoming receipt is already retired");
        }
        let changed = sqlx::query("UPDATE ow_hot_uploads SET state='deleting' WHERE upload_id=? AND attempt_id=? AND state IN ('receiving','completing','stored')")
            .bind(attempt.upload.to_string()).bind(attempt.attempt.as_bytes().as_slice()).execute(&mut *tx).await?.rows_affected();
        if changed == 1 {
            tx.commit().await?;
            return Ok(true);
        }
        let current: Option<String> = sqlx::query_scalar("SELECT CAST(state AS CHAR) FROM ow_hot_uploads WHERE upload_id=? AND attempt_id=? FOR UPDATE")
            .bind(attempt.upload.to_string()).bind(attempt.attempt.as_bytes().as_slice()).fetch_optional(&mut *tx).await?;
        if current.as_deref() != Some("deleting") {
            anyhow::bail!("upload attempt changed before cleanup");
        }
        tx.commit().await?;
        Ok(true)
    }

    /// After all multipart uploads and the object are confirmed absent,
    /// delete the attempt record and either free capacity or allow a retry.
    pub async fn finish_cleanup(&self, attempt: &Attempt, release: bool) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT id FROM ow_hot_admission_lock WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        let state: Option<String> = sqlx::query_scalar(
            "SELECT CAST(state AS CHAR) FROM ow_hot_admission WHERE upload_id=? FOR UPDATE",
        )
        .bind(attempt.upload.to_string())
        .fetch_optional(&mut *tx)
        .await?;
        if (release && state.as_deref() == Some("released"))
            || (!release && state.as_deref() == Some("reserved"))
        {
            let remaining: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM ow_hot_uploads WHERE upload_id=?")
                    .bind(attempt.upload.to_string())
                    .fetch_one(&mut *tx)
                    .await?;
            if remaining == 0 {
                tx.commit().await?;
                return Ok(());
            }
        }
        if !matches!(state.as_deref(), Some("reserved" | "stored"))
            || (!release && state.as_deref() != Some("reserved"))
        {
            anyhow::bail!("reservation cannot be cleaned up in this state");
        }
        let deleted = sqlx::query(
            "DELETE FROM ow_hot_uploads WHERE upload_id=? AND attempt_id=? AND state='deleting'",
        )
        .bind(attempt.upload.to_string())
        .bind(attempt.attempt.as_bytes().as_slice())
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if deleted != 1 {
            anyhow::bail!("upload attempt is not marked for cleanup");
        }
        let incoming: Option<String> = sqlx::query_scalar(
            "SELECT CAST(state AS CHAR) FROM ow_dedup_incoming WHERE id=? FOR UPDATE",
        )
        .bind(attempt.upload.to_string())
        .fetch_optional(&mut *tx)
        .await?;
        match incoming.as_deref() {
            Some("deleting") if release => {
                sqlx::query(
                    "UPDATE ow_dedup_incoming SET state='deleted' WHERE id=? AND state='deleting'",
                )
                .bind(attempt.upload.to_string())
                .execute(&mut *tx)
                .await?;
            }
            None => {}
            _ => anyhow::bail!("incoming receipt was not prepared for cleanup"),
        }
        if release {
            let changed = sqlx::query("UPDATE ow_hot_admission SET state='released' WHERE upload_id=? AND state IN ('reserved','stored')")
                .bind(attempt.upload.to_string()).execute(&mut *tx).await?.rows_affected();
            if changed != 1 {
                anyhow::bail!("reservation changed during cleanup");
            }
        }
        tx.commit().await?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/hot_uploads.rs"]
mod tests;
