//! Durable FIFO admission accounting. This does not accept or delete S3 data.
//! A reservation remains charged after restart until explicitly reconciled.
use sqlx::{MySqlPool, Row};

#[derive(Clone)]
pub struct HotAdmission {
    pool: MySqlPool,
    max_files: u64,
    max_bytes: u64,
    ticket_ttl_seconds: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Reservation {
    pub id: uuid::Uuid,
    pub size: u64,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct UploadSpec {
    pub object_key: String,
    pub operation: String,
    pub attributes: serde_json::Value,
}

#[cfg(test)]
pub(crate) fn test_spec() -> UploadSpec {
    UploadSpec {
        object_key: "prepared/test".into(),
        operation: "ingest".into(),
        attributes: serde_json::json!({}),
    }
}

/// The response is bound to the signed upload parameters, not merely a UUID.
#[derive(Debug, PartialEq, Eq)]
pub enum AdmissionStatus {
    Waiting { position: u64 },
    Reserved,
    Stored,
    Released,
}

impl HotAdmission {
    /// State counts and reserved sizes for monitoring; released tombstones do
    /// not occupy a place in the active queue.
    pub(super) async fn metrics_snapshot(&self) -> anyhow::Result<(u64, u64, [(u64, u64); 3])> {
        let rows = sqlx::query("SELECT CAST(state AS CHAR) AS state, CAST(COUNT(*) AS UNSIGNED) AS files, CAST(COALESCE(SUM(size_bytes),0) AS UNSIGNED) AS bytes FROM ow_hot_admission WHERE state IN ('waiting','reserved','stored') GROUP BY state")
            .fetch_all(&self.pool).await?;
        let mut states = [(0, 0); 3];
        for row in rows {
            let state: String = row.try_get("state")?;
            let index = match state.as_str() {
                "waiting" => 0,
                "reserved" => 1,
                "stored" => 2,
                _ => continue,
            };
            states[index] = (row.try_get("files")?, row.try_get("bytes")?);
        }
        Ok((self.max_files, self.max_bytes, states))
    }

    /// Call only for the already validated, dedicated dedup database.
    pub async fn open(
        pool: MySqlPool,
        max_files: u64,
        max_bytes: u64,
        ticket_ttl_seconds: u64,
        storage_identity: &str,
    ) -> anyhow::Result<Self> {
        if max_files == 0
            || max_bytes == 0
            || !(2..=604800).contains(&ticket_ttl_seconds)
            || storage_identity.is_empty()
            || storage_identity.len() > 1024
        {
            anyhow::bail!("hot admission limits must be configured and positive");
        }
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_hot_admission_lock (id TINYINT PRIMARY KEY, max_files BIGINT UNSIGNED NOT NULL, max_bytes BIGINT UNSIGNED NOT NULL, ticket_ttl_seconds BIGINT UNSIGNED NOT NULL, storage_identity VARBINARY(1024) NOT NULL) ENGINE=InnoDB")
            .execute(&pool).await?;
        // Never redirect existing reservations and cleanup to another bucket.
        // Limits may change, but only after the bucket identity is checked.
        let mut tx = pool.begin().await?;
        sqlx::query("INSERT INTO ow_hot_admission_lock(id,max_files,max_bytes,ticket_ttl_seconds,storage_identity) VALUES (1,?,?,?,?) ON DUPLICATE KEY UPDATE id=id")
            .bind(max_files).bind(max_bytes).bind(ticket_ttl_seconds).bind(storage_identity.as_bytes()).execute(&mut *tx).await?;
        let identity: Vec<u8> = sqlx::query_scalar(
            "SELECT storage_identity FROM ow_hot_admission_lock WHERE id=1 FOR UPDATE",
        )
        .fetch_one(&mut *tx)
        .await?;
        if identity != storage_identity.as_bytes() {
            anyhow::bail!("hot queue database belongs to a different S3 bucket");
        }
        sqlx::query("UPDATE ow_hot_admission_lock SET max_files=?,max_bytes=?,ticket_ttl_seconds=? WHERE id=1")
            .bind(max_files).bind(max_bytes).bind(ticket_ttl_seconds).execute(&mut *tx).await?;
        tx.commit().await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_hot_admission (\
            sequence BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,\
            upload_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,\
            size_bytes BIGINT UNSIGNED NOT NULL, binding BINARY(32) NOT NULL,\
            spec JSON NOT NULL,\
            state ENUM('waiting','reserved','stored','released') NOT NULL,\
            created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\
            updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),\
            KEY waiting_fifo (state,sequence)) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_hot_cancelled (upload_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)) ENGINE=InnoDB")
            .execute(&pool).await?;
        super::hot_uploads::HotUploads::open(pool.clone()).await?;
        Ok(Self {
            pool,
            max_files,
            max_bytes,
            ticket_ttl_seconds,
        })
    }

    /// Repeating an ID is safe only for exactly the same requested size and
    /// signed upload binding; released IDs remain tombstones.
    pub async fn register(
        &self,
        id: uuid::Uuid,
        size: u64,
        binding: [u8; 32],
        spec: &UploadSpec,
    ) -> anyhow::Result<()> {
        if size == 0
            || size > self.max_bytes
            || spec.object_key.is_empty()
            || spec.object_key.len() > 512
            || !matches!(spec.operation.as_str(), "ingest" | "put_file")
            || !spec.attributes.is_object()
            || spec.attributes.to_string().len() > 16 * 1024
            || spec
                .attributes
                .get("reservation_max_bytes")
                .is_some_and(|value| value.as_u64() != Some(size))
        {
            anyhow::bail!("upload size exceeds the configured hot queue capacity");
        }
        let mut tx = self.pool.begin().await?;
        let limits = sqlx::query(
            "SELECT max_files,max_bytes,ticket_ttl_seconds FROM ow_hot_admission_lock WHERE id=1 FOR UPDATE",
        )
        .fetch_one(&mut *tx)
        .await?;
        if limits.try_get::<u64, _>("max_files")? != self.max_files
            || limits.try_get::<u64, _>("max_bytes")? != self.max_bytes
            || limits.try_get::<u64, _>("ticket_ttl_seconds")? != self.ticket_ttl_seconds
        {
            anyhow::bail!("hot admission configuration changed; restart this process");
        }
        let cancelled: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM ow_hot_cancelled WHERE upload_id=?")
                .bind(id.to_string())
                .fetch_one(&mut *tx)
                .await?;
        if cancelled != 0 {
            anyhow::bail!("upload was permanently cancelled");
        }
        let spec_json = serde_json::to_string(spec)?;
        sqlx::query("INSERT INTO ow_hot_admission(upload_id,size_bytes,binding,spec,state) VALUES (?,?,?,?,'waiting') ON DUPLICATE KEY UPDATE upload_id=upload_id")
            .bind(id.to_string()).bind(size).bind(binding.to_vec()).bind(&spec_json).execute(&mut *tx).await?;
        let row = sqlx::query("SELECT size_bytes,binding,CAST(spec AS CHAR CHARACTER SET utf8mb4) AS spec,CAST(state AS CHAR) AS state FROM ow_hot_admission WHERE upload_id=? FOR UPDATE")
            .bind(id.to_string()).fetch_one(&mut *tx).await?;
        let stored: Vec<u8> = row.try_get("binding")?;
        let state: String = row.try_get("state")?;
        let current_size: u64 = row.try_get("size_bytes")?;
        let already_shrunk = spec
            .attributes
            .get("reservation_max_bytes")
            .and_then(|v| v.as_u64())
            == Some(size)
            && current_size <= size
            && matches!(state.as_str(), "reserved" | "stored");
        if (current_size != size && !already_shrunk)
            || stored.as_slice() != binding
            || serde_json::from_str::<UploadSpec>(&row.try_get::<String, _>("spec")?)? != *spec
            || state == "released"
        {
            anyhow::bail!("upload ID belongs to another request or was released");
        }
        tx.commit().await?;
        Ok(())
    }

    /// A signed service request may reserve a maximum before downloading an
    /// unknown-length source, then reduce its charge to the actual body size.
    /// The reserved space is never increased, nor changed under an S3 attempt.
    pub async fn shrink_service_reservation(
        &self,
        id: uuid::Uuid,
        size: u64,
        binding: [u8; 32],
        spec: &UploadSpec,
    ) -> anyhow::Result<()> {
        let maximum = spec
            .attributes
            .get("reservation_max_bytes")
            .and_then(|v| v.as_u64())
            .filter(|max| size > 0 && size <= *max)
            .ok_or_else(|| anyhow::anyhow!("invalid service reservation size"))?;
        if spec
            .attributes
            .get("queue_priority")
            .and_then(|v| v.as_str())
            != Some("service")
        {
            anyhow::bail!("only a signed service upload may use a maximum reservation");
        }
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT id FROM ow_hot_admission_lock WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        let row = sqlx::query("SELECT binding,size_bytes,CAST(spec AS CHAR CHARACTER SET utf8mb4) AS spec,CAST(state AS CHAR) AS state FROM ow_hot_admission WHERE upload_id=? FOR UPDATE")
            .bind(id.to_string()).fetch_optional(&mut *tx).await?
            .ok_or_else(|| anyhow::anyhow!("upload is not registered"))?;
        let current: u64 = row.try_get("size_bytes")?;
        let actual_binding: Vec<u8> = row.try_get("binding")?;
        let state: String = row.try_get("state")?;
        let stored_spec = serde_json::from_str::<UploadSpec>(&row.try_get::<String, _>("spec")?)?;
        if actual_binding.as_slice() != binding
            || stored_spec != *spec
            || current > maximum
            || !matches!(state.as_str(), "reserved" | "stored")
            || size > current
        {
            anyhow::bail!("service reservation is not available for these parameters");
        }
        if size != current {
            let attempts: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM ow_hot_uploads WHERE upload_id=?")
                    .bind(id.to_string())
                    .fetch_one(&mut *tx)
                    .await?;
            if state != "reserved" || attempts != 0 {
                anyhow::bail!("an active or stored upload cannot change size");
            }
            sqlx::query(
                "UPDATE ow_hot_admission SET size_bytes=? WHERE upload_id=? AND state='reserved'",
            )
            .bind(size)
            .bind(id.to_string())
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Atomically retire only an inactive upload, leaving a tombstone even
    /// when the client never registered. A live attempt or a queued job is
    /// never cancelled by Manager's stale-job cleanup.
    pub async fn retire_abandoned(&self, id: uuid::Uuid) -> anyhow::Result<bool> {
        self.retire_inactive(id, self.ticket_ttl_seconds).await
    }

    /// An explicit user cancellation can release a fresh reservation, but
    /// only after any temporary parts have been cleaned up and verified.
    pub(super) async fn retire_cancelled(&self, id: uuid::Uuid) -> anyhow::Result<bool> {
        self.retire_inactive(id, 0).await
    }

    async fn retire_inactive(&self, id: uuid::Uuid, minimum_age: u64) -> anyhow::Result<bool> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT id FROM ow_hot_admission_lock WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        let key = id.to_string();
        let busy: i64 = sqlx::query_scalar("SELECT (EXISTS(SELECT 1 FROM ow_dedup_jobs WHERE id=?) OR EXISTS(SELECT 1 FROM ow_hot_uploads WHERE upload_id=?) OR EXISTS(SELECT 1 FROM ow_dedup_incoming WHERE id=? AND state='ready'))")
            .bind(&key).bind(&key).bind(&key).fetch_one(&mut *tx).await?;
        if busy != 0 {
            tx.commit().await?;
            return Ok(false);
        }
        let row = sqlx::query("SELECT CAST(state AS CHAR) AS state,TIMESTAMPDIFF(SECOND,updated_at,CURRENT_TIMESTAMP(6)) AS age FROM ow_hot_admission WHERE upload_id=? FOR UPDATE")
            .bind(&key).fetch_optional(&mut *tx).await?;
        if let Some(row) = row {
            let state: String = row.try_get("state")?;
            let age: i64 = row.try_get("age")?;
            if state == "stored" || (state != "released" && age < minimum_age as i64) {
                tx.commit().await?;
                return Ok(false);
            }
            sqlx::query("UPDATE ow_hot_admission SET state='released' WHERE upload_id=?")
                .bind(&key)
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("INSERT INTO ow_hot_cancelled(upload_id) VALUES (?) ON DUPLICATE KEY UPDATE upload_id=upload_id")
            .bind(&key).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Uploads that finished before a crash can be queued without depending on
    /// the browser reconnecting or on an expired transfer token.
    pub async fn stored_without_job(
        &self,
        limit: u32,
    ) -> anyhow::Result<Vec<(uuid::Uuid, UploadSpec)>> {
        if limit == 0 {
            anyhow::bail!("recovery batch size must be positive");
        }
        let rows = sqlx::query("SELECT CAST(a.upload_id AS CHAR CHARACTER SET utf8mb4) AS id,CAST(a.spec AS CHAR CHARACTER SET utf8mb4) AS spec FROM ow_hot_admission a LEFT JOIN ow_dedup_jobs j ON j.id=a.upload_id LEFT JOIN ow_dedup_job_notifications n ON n.job_id=j.id WHERE a.state='stored' AND (j.id IS NULL OR n.job_id IS NULL) ORDER BY a.sequence LIMIT ?")
            .bind(limit).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| {
                Ok((
                    uuid::Uuid::parse_str(&row.try_get::<String, _>("id")?)?,
                    serde_json::from_str(&row.try_get::<String, _>("spec")?)?,
                ))
            })
            .collect()
    }

    /// An active websocket keeps its waiting or reserved ticket alive.
    pub async fn touch(&self, id: uuid::Uuid, binding: [u8; 32]) -> anyhow::Result<()> {
        // Use the same lock order as registration, admission and expiration.
        // Updating the ticket first can deadlock with the expiration scan,
        // which holds the global row while walking the waiting index.
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT id FROM ow_hot_admission_lock WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        let changed = sqlx::query("UPDATE ow_hot_admission SET updated_at=CURRENT_TIMESTAMP(6) WHERE upload_id=? AND binding=? AND state IN ('waiting','reserved')")
            .bind(id.to_string()).bind(binding.as_slice()).execute(&mut *tx).await?.rows_affected();
        tx.commit().await?;
        if changed == 0 && self.status(id, binding).await?.is_none() {
            anyhow::bail!("upload admission not found");
        }
        Ok(())
    }

    /// A reconnect can recover its current position or readiness without
    /// reserving capacity twice. A mismatched binding is never disclosed.
    pub async fn status(
        &self,
        id: uuid::Uuid,
        binding: [u8; 32],
    ) -> anyhow::Result<Option<AdmissionStatus>> {
        let row = sqlx::query("SELECT a.binding,CAST(a.state AS CHAR) AS state, (SELECT COUNT(*) FROM ow_hot_admission w WHERE w.state='waiting' AND JSON_UNQUOTE(JSON_EXTRACT(w.spec,'$.operation'))=JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.operation')) AND ((COALESCE(JSON_UNQUOTE(JSON_EXTRACT(w.spec,'$.attributes.queue_priority'))='service',0)>COALESCE(JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.queue_priority'))='service',0) AND NOT (w.sequence>a.sequence AND (JSON_UNQUOTE(JSON_EXTRACT(w.spec,'$.attributes.upload.target_path')) IS NOT NULL AND JSON_UNQUOTE(JSON_EXTRACT(w.spec,'$.attributes.upload.storage_type')) IS NOT NULL AND JSON_UNQUOTE(JSON_EXTRACT(w.spec,'$.attributes.upload.target_path'))=JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.upload.target_path')) AND JSON_UNQUOTE(JSON_EXTRACT(w.spec,'$.attributes.upload.storage_type'))=JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.upload.storage_type'))))) OR (COALESCE(JSON_UNQUOTE(JSON_EXTRACT(w.spec,'$.attributes.queue_priority'))='service',0)=COALESCE(JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.queue_priority'))='service',0) AND w.sequence<=a.sequence) OR (w.sequence<a.sequence AND (JSON_UNQUOTE(JSON_EXTRACT(w.spec,'$.attributes.upload.target_path')) IS NOT NULL AND JSON_UNQUOTE(JSON_EXTRACT(w.spec,'$.attributes.upload.storage_type')) IS NOT NULL AND JSON_UNQUOTE(JSON_EXTRACT(w.spec,'$.attributes.upload.target_path'))=JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.upload.target_path')) AND JSON_UNQUOTE(JSON_EXTRACT(w.spec,'$.attributes.upload.storage_type'))=JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.upload.storage_type')))))) AS position FROM ow_hot_admission a WHERE a.upload_id=?")
            .bind(id.to_string()).fetch_optional(&self.pool).await?;
        let Some(row) = row else { return Ok(None) };
        let stored: Vec<u8> = row.try_get("binding")?;
        if stored.as_slice() != binding {
            anyhow::bail!("upload ID belongs to another request");
        }
        let state: String = row.try_get("state")?;
        let status = match state.as_str() {
            "waiting" => {
                let position: i64 = row.try_get("position")?;
                AdmissionStatus::Waiting {
                    position: u64::try_from(position)?,
                }
            }
            "reserved" => AdmissionStatus::Reserved,
            "stored" => AdmissionStatus::Stored,
            "released" => AdmissionStatus::Released,
            _ => anyhow::bail!("unknown admission state"),
        };
        Ok(Some(status))
    }

    /// Waiting jobs have no S3 object and can be cancelled immediately.
    /// Reserved or stored jobs require the separate cleanup protocol.
    pub async fn cancel_waiting(&self, id: uuid::Uuid, binding: [u8; 32]) -> anyhow::Result<bool> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT id FROM ow_hot_admission_lock WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        let row = sqlx::query("SELECT binding,CAST(state AS CHAR) AS state FROM ow_hot_admission WHERE upload_id=? FOR UPDATE")
            .bind(id.to_string()).fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(false);
        };
        let stored: Vec<u8> = row.try_get("binding")?;
        if stored.as_slice() != binding {
            anyhow::bail!("upload ID belongs to another request");
        }
        let state: String = row.try_get("state")?;
        let changed = if state == "waiting" {
            sqlx::query("UPDATE ow_hot_admission SET state='released' WHERE upload_id=?")
                .bind(id.to_string())
                .execute(&mut *tx)
                .await?
                .rows_affected()
                == 1
        } else {
            false
        };
        tx.commit().await?;
        Ok(changed)
    }

    /// Keep FIFO within each priority and lane while sharing the same
    /// global byte and file limits. If one queue's head cannot fit, the
    /// other queue's head may use capacity that would otherwise stay idle.
    pub async fn admit_next(&self) -> anyhow::Result<Option<Reservation>> {
        let mut tx = self.pool.begin().await?;
        let limits = sqlx::query(
            "SELECT max_files,max_bytes,ticket_ttl_seconds FROM ow_hot_admission_lock WHERE id=1 FOR UPDATE",
        )
        .fetch_one(&mut *tx)
        .await?;
        if limits.try_get::<u64, _>("max_files")? != self.max_files
            || limits.try_get::<u64, _>("max_bytes")? != self.max_bytes
            || limits.try_get::<u64, _>("ticket_ttl_seconds")? != self.ticket_ttl_seconds
        {
            anyhow::bail!("hot admission configuration changed; restart this process");
        }
        // A disconnected client cannot keep an unclaimed slot indefinitely.
        // Uploads with an S3 attempt stay charged until explicit recovery.
        sqlx::query("UPDATE ow_hot_admission a LEFT JOIN ow_hot_uploads u ON u.upload_id=a.upload_id SET a.state='released' WHERE a.state IN ('waiting','reserved') AND u.upload_id IS NULL AND TIMESTAMPDIFF(SECOND,a.updated_at,CURRENT_TIMESTAMP(6))>=?")
            .bind(self.ticket_ttl_seconds).execute(&mut *tx).await?;
        let usage = sqlx::query("SELECT COUNT(*) AS files, CAST(COALESCE(SUM(size_bytes),0) AS UNSIGNED) AS bytes FROM ow_hot_admission WHERE state IN ('reserved','stored')")
            .fetch_one(&mut *tx).await?;
        let files: i64 = usage.try_get("files")?;
        let bytes: u64 = usage.try_get("bytes")?;
        if u64::try_from(files)? >= self.max_files {
            tx.commit().await?;
            return Ok(None);
        }
        let available = self.max_bytes.saturating_sub(bytes);
        let next = sqlx::query("SELECT CAST(a.upload_id AS CHAR CHARACTER SET utf8mb4) AS id,a.size_bytes FROM ow_hot_admission a WHERE a.state='waiting' AND a.size_bytes<=? AND NOT EXISTS (SELECT 1 FROM ow_hot_admission earlier WHERE earlier.state='waiting' AND JSON_UNQUOTE(JSON_EXTRACT(earlier.spec,'$.operation'))=JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.operation')) AND ((COALESCE(JSON_UNQUOTE(JSON_EXTRACT(earlier.spec,'$.attributes.queue_priority'))='service',0)>COALESCE(JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.queue_priority'))='service',0) AND NOT (earlier.sequence>a.sequence AND (JSON_UNQUOTE(JSON_EXTRACT(earlier.spec,'$.attributes.upload.target_path')) IS NOT NULL AND JSON_UNQUOTE(JSON_EXTRACT(earlier.spec,'$.attributes.upload.storage_type')) IS NOT NULL AND JSON_UNQUOTE(JSON_EXTRACT(earlier.spec,'$.attributes.upload.target_path'))=JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.upload.target_path')) AND JSON_UNQUOTE(JSON_EXTRACT(earlier.spec,'$.attributes.upload.storage_type'))=JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.upload.storage_type'))))) OR (COALESCE(JSON_UNQUOTE(JSON_EXTRACT(earlier.spec,'$.attributes.queue_priority'))='service',0)=COALESCE(JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.queue_priority'))='service',0) AND earlier.sequence<a.sequence) OR (earlier.sequence<a.sequence AND (JSON_UNQUOTE(JSON_EXTRACT(earlier.spec,'$.attributes.upload.target_path')) IS NOT NULL AND JSON_UNQUOTE(JSON_EXTRACT(earlier.spec,'$.attributes.upload.storage_type')) IS NOT NULL AND JSON_UNQUOTE(JSON_EXTRACT(earlier.spec,'$.attributes.upload.target_path'))=JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.upload.target_path')) AND JSON_UNQUOTE(JSON_EXTRACT(earlier.spec,'$.attributes.upload.storage_type'))=JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.upload.storage_type')))))) ORDER BY COALESCE(JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.queue_priority'))='service',0) DESC,a.sequence LIMIT 1 FOR UPDATE")
            .bind(available).fetch_optional(&mut *tx).await?;
        let Some(row) = next else {
            tx.commit().await?;
            return Ok(None);
        };
        let size: u64 = row.try_get("size_bytes")?;
        let id: String = row.try_get("id")?;
        sqlx::query(
            "UPDATE ow_hot_admission SET state='reserved' WHERE upload_id=? AND state='waiting'",
        )
        .bind(&id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Some(Reservation {
            id: uuid::Uuid::parse_str(&id)?,
            size,
        }))
    }

    /// Only call after the incoming S3 object has been durably verified.
    /// Production uses HotUploads::mark_stored to atomically register the
    /// incoming receipt as well; this helper exists only for admission tests.
    #[cfg(test)]
    pub async fn mark_stored(&self, id: uuid::Uuid) -> anyhow::Result<bool> {
        let changed = sqlx::query(
            "UPDATE ow_hot_admission SET state='stored' WHERE upload_id=? AND state='reserved'",
        )
        .bind(id.to_string())
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(changed == 1)
    }

    /// Call after any S3 upload/object for this reservation has been removed
    /// or its absence confirmed; until then the capacity remains reserved.
    pub async fn release_after_cleanup(&self, id: uuid::Uuid) -> anyhow::Result<bool> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT id FROM ow_hot_admission_lock WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        let active: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM ow_hot_uploads WHERE upload_id=?")
                .bind(id.to_string())
                .fetch_one(&mut *tx)
                .await?;
        if active != 0 {
            anyhow::bail!("upload has a durable S3 attempt; reconcile it before release");
        }
        let changed = sqlx::query("UPDATE ow_hot_admission SET state='released' WHERE upload_id=? AND state IN ('waiting','reserved','stored')")
            .bind(id.to_string()).execute(&mut *tx).await?.rows_affected();
        tx.commit().await?;
        Ok(changed == 1)
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/hot_admission.rs"]
mod tests;
