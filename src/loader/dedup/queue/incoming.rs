//! Durable ownership and deletion coordination for received source files.
use super::*;

#[derive(Debug, thiserror::Error)]
pub enum IncomingRegistryError {
    #[error("incoming source is unknown")]
    Missing,
    #[error("incoming source is still needed by a job")]
    InUse,
    #[error("incoming source is being deleted or has been deleted")]
    Retired,
    #[error("incoming source metadata conflicts with the registered file")]
    Conflict,
    #[error("incoming registry unavailable")]
    Database(#[from] sqlx::Error),
}

/// Recognize the reserved namespace without accepting path aliases.
pub(crate) fn incoming_id(source: &str) -> anyhow::Result<Option<uuid::Uuid>> {
    if !source.split('/').any(|part| part == ".ow-incoming") {
        return Ok(None);
    }
    let raw = source
        .strip_prefix(".ow-incoming/")
        .ok_or_else(|| anyhow::anyhow!("invalid incoming source"))?;
    let id = uuid::Uuid::parse_str(raw)?;
    if source != format!(".ow-incoming/{id}") {
        anyhow::bail!("invalid incoming source");
    }
    Ok(Some(id))
}

impl Queue {
    pub(crate) async fn can_receive(&self, id: uuid::Uuid) -> Result<bool, IncomingRegistryError> {
        let state: Option<String> =
            sqlx::query_scalar("SELECT CAST(state AS CHAR) FROM ow_dedup_incoming WHERE id=?")
                .bind(id.to_string())
                .fetch_optional(&self.pool)
                .await?;
        // A registered ID is never reused, even if its source was lost or
        // released; the caller recovers a ready receipt through GET instead.
        Ok(state.is_none())
    }

    /// Registration happens only after the file and its directory are synced.
    /// A retry after a lost response must match the immutable receipt.
    pub(crate) async fn register_incoming(
        &self,
        id: uuid::Uuid,
        size: u64,
        sha: &str,
    ) -> Result<(), IncomingRegistryError> {
        if sha.len() != 64
            || !sha
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(IncomingRegistryError::Conflict);
        }
        let id = id.to_string();
        let mut tx = self.pool.begin().await?;
        sqlx::query("INSERT INTO ow_dedup_incoming (id,size_bytes,sha256) VALUES (?,?,?) ON DUPLICATE KEY UPDATE id=id")
            .bind(&id).bind(size).bind(sha).execute(&mut *tx).await?;
        let row = sqlx::query("SELECT size_bytes,CAST(sha256 AS CHAR CHARACTER SET utf8mb4) AS sha256,CAST(state AS CHAR) AS state FROM ow_dedup_incoming WHERE id=? FOR UPDATE")
            .bind(&id).fetch_one(&mut *tx).await?;
        let state: String = row.try_get("state")?;
        if state != "ready" {
            return Err(IncomingRegistryError::Retired);
        }
        let stored_size: u64 = row.try_get("size_bytes")?;
        let stored_sha: String = row.try_get("sha256")?;
        if stored_size != size || stored_sha != sha {
            return Err(IncomingRegistryError::Conflict);
        }
        tx.commit().await?;
        Ok(())
    }

    /// Mark before unlinking, so no concurrent request can reference the file.
    /// `false` means this ID was already fully released.
    pub(crate) async fn begin_incoming_release(
        &self,
        id: uuid::Uuid,
    ) -> Result<bool, IncomingRegistryError> {
        let id = id.to_string();
        let mut tx = self.pool.begin().await?;
        let state: Option<String> = sqlx::query_scalar(
            "SELECT CAST(state AS CHAR) FROM ow_dedup_incoming WHERE id=? FOR UPDATE",
        )
        .bind(&id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(state) = state else {
            return Err(IncomingRegistryError::Missing);
        };
        if state == "deleted" {
            tx.commit().await?;
            return Ok(false);
        }
        if state == "ready" {
            let source = format!(".ow-incoming/{id}");
            let used: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_results r ON r.job_id=j.id LEFT JOIN ow_dedup_job_abandoned a ON a.job_id=j.id WHERE j.source=? AND NOT ((j.status='complete' AND r.job_id IS NOT NULL) OR (j.status='failed' AND a.job_id IS NOT NULL))")
                .bind(source.as_bytes()).fetch_one(&mut *tx).await?;
            if used != 0 {
                return Err(IncomingRegistryError::InUse);
            }
            sqlx::query(
                "UPDATE ow_dedup_incoming SET state='deleting' WHERE id=? AND state='ready'",
            )
            .bind(&id)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(true)
    }

    pub(crate) async fn finish_incoming_release(
        &self,
        id: uuid::Uuid,
    ) -> Result<(), IncomingRegistryError> {
        let changed = sqlx::query(
            "UPDATE ow_dedup_incoming SET state='deleted' WHERE id=? AND state='deleting'",
        )
        .bind(id.to_string())
        .execute(&self.pool)
        .await?
        .rows_affected();
        if changed != 1 {
            return Err(IncomingRegistryError::Retired);
        }
        Ok(())
    }

    /// Submit an operation while holding the same row lock used by deletion.
    pub(super) async fn enqueue_incoming(
        &self,
        operation: &str,
        object_key: &str,
        source: &str,
        attributes: &serde_json::Value,
        request_id: uuid::Uuid,
        incoming_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        let id = request_id.to_string();
        let mut tx = self.pool.begin().await?;
        // HTTP and crash recovery may submit the same stored receipt. Under
        // READ COMMITTED a missing job row cannot serialize those inserts.
        // Lock the receipt first, then check for an identical committed job.
        let state: Option<String> = sqlx::query_scalar(
            "SELECT CAST(state AS CHAR) FROM ow_dedup_incoming WHERE id=? FOR UPDATE",
        )
        .bind(incoming_id.to_string())
        .fetch_optional(&mut *tx)
        .await?;
        let old = sqlx::query("SELECT j.object_key,j.source,CAST(j.attributes AS CHAR) AS attributes,COALESCE(CAST(o.kind AS CHAR),'ingest') AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.id=? FOR UPDATE")
            .bind(&id).fetch_optional(&mut *tx).await?;
        if let Some(row) = old {
            let key: Vec<u8> = row.try_get("object_key")?;
            let stored_source: Vec<u8> = row.try_get("source")?;
            let attrs: String = row.try_get("attributes")?;
            let stored_operation: String = row.try_get("operation")?;
            if key != object_key.as_bytes()
                || stored_source != source.as_bytes()
                || serde_json::from_str::<serde_json::Value>(&attrs)? != *attributes
                || stored_operation != operation
            {
                anyhow::bail!("request ID already belongs to a different job");
            }
            tx.commit().await?;
            return Ok(id);
        }
        match state.as_deref() {
            Some("ready") => {}
            Some(_) => return Err(IncomingRegistryError::Retired.into()),
            None => return Err(IncomingRegistryError::Missing.into()),
        }
        sqlx::query("INSERT INTO ow_dedup_jobs (id,object_key,source,attributes) VALUES (?,?,?,?)")
            .bind(&id)
            .bind(object_key.as_bytes())
            .bind(source.as_bytes())
            .bind(attributes.to_string())
            .execute(&mut *tx)
            .await?;
        if operation != "ingest" {
            sqlx::query("INSERT INTO ow_dedup_job_operations (job_id,kind) VALUES (?,?)")
                .bind(&id)
                .bind(operation)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        self.signals.queued(operation);
        Ok(id)
    }
}
