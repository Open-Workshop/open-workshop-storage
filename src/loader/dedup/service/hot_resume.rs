//! A checkpoint becomes visible only after S3 acknowledges a complete part.
//! An unrecorded part is overwritten at the same part number on the next POST.
use super::hot_uploads::{Attempt, HotUploads};
use super::work_progress::{Phase, Registry, Work};
use s3::serde_types::Part;
use sha2::{
    digest::common::hazmat::{SerializableState, SerializedState},
    Sha256,
};
use sqlx::{MySqlPool, Row};
use uuid::Uuid;

// All resume decisions use the same interval and the queue database clock.
// Admission tickets and Manager credentials have independent lifetimes.
pub(super) const RESUME_SECONDS: u32 = 24 * 60 * 60;

#[derive(Debug, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum UploadState {
    Interrupted,
    Receiving,
    Paused,
    Recovering,
    Queued,
    Processing,
    Finalizing,
    Failed,
    Expired,
}

impl UploadState {
    pub(super) fn from_job(status: &str) -> Self {
        match status {
            "queued" => Self::Queued,
            "running" => Self::Processing,
            "complete" => Self::Finalizing,
            "failed" => Self::Failed,
            _ => Self::Recovering,
        }
    }
}

#[derive(serde::Serialize)]
pub(super) struct Progress {
    pub state: UploadState,
    pub bytes: u64,
    pub total: Option<u64>,
    pub resume_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub work: Option<Work>,
}

#[derive(Debug, thiserror::Error)]
#[error("The upload offset no longer matches the saved parts")]
pub(super) struct OffsetConflict;

impl HotUploads {
    pub(super) async fn open_parts(pool: &MySqlPool) -> anyhow::Result<()> {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS ow_hot_parts (
            upload_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
            part_no INT UNSIGNED NOT NULL, byte_end BIGINT UNSIGNED NOT NULL,
            etag VARBINARY(1024) NOT NULL, digest BINARY(32) NOT NULL,
            sha_state VARBINARY(256) NOT NULL,
            PRIMARY KEY(upload_id,part_no),
            FOREIGN KEY(upload_id) REFERENCES ow_hot_uploads(upload_id) ON DELETE CASCADE
        ) ENGINE=InnoDB",
        )
        .execute(pool)
        .await?;
        Ok(())
    }

    pub(super) async fn checkpoint(
        &self,
        attempt: &Attempt,
        part: &Part,
        end: u64,
        digest: [u8; 32],
        sha: &Sha256,
    ) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        let key = attempt.upload.to_string();
        let changed = sqlx::query(
            "UPDATE ow_hot_uploads SET updated_at=CURRENT_TIMESTAMP(6)
            WHERE upload_id=? AND attempt_id=? AND state='receiving'",
        )
        .bind(&key)
        .bind(attempt.attempt.as_bytes().as_slice())
        .execute(&mut *tx)
        .await?
        .rows_affected();
        anyhow::ensure!(changed == 1, "upload changed before checkpoint");
        sqlx::query("INSERT INTO ow_hot_parts(upload_id,part_no,byte_end,etag,digest,sha_state) VALUES (?,?,?,?,?,?)")
            .bind(key).bind(part.part_number).bind(end).bind(part.etag.as_bytes())
            .bind(digest.as_slice()).bind(sha.serialize().to_vec()).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(super) async fn parts(&self, id: Uuid) -> anyhow::Result<Vec<serde_json::Value>> {
        let rows = sqlx::query("SELECT byte_end,LOWER(HEX(digest)) AS digest FROM ow_hot_parts WHERE upload_id=? ORDER BY part_no")
            .bind(id.to_string()).fetch_all(&self.pool).await?;
        rows.iter()
            .map(|row| {
                let end: u64 = row.try_get("byte_end")?;
                let digest: String = row.try_get("digest")?;
                Ok(serde_json::json!({"end":end,"sha256":digest}))
            })
            .collect()
    }

    pub(super) async fn retained(&self, id: Uuid) -> anyhow::Result<bool> {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_hot_uploads u WHERE u.upload_id=? AND u.state='receiving'
            AND u.updated_at>CURRENT_TIMESTAMP(6)-INTERVAL ? SECOND AND EXISTS (SELECT 1 FROM ow_hot_parts p WHERE p.upload_id=u.upload_id)")
            .bind(id.to_string()).bind(RESUME_SECONDS).fetch_one(&self.pool).await?;
        Ok(count != 0)
    }

    // Only the Loader reads the incremental digest. No client-supplied state
    // or part metadata participates in the final object receipt.
    pub(super) async fn resume(
        &self,
        attempt: &Attempt,
        binding: [u8; 32],
        size: u64,
        offset: u64,
    ) -> anyhow::Result<(Vec<Part>, Sha256)> {
        anyhow::ensure!(
            attempt.state == "receiving"
                && attempt.admission_state == "reserved"
                && attempt.size == size
                && offset < size,
            "upload is not resumable"
        );
        let matches: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_hot_admission WHERE upload_id=? AND binding=? AND state='reserved'")
            .bind(attempt.upload.to_string()).bind(binding.as_slice()).fetch_one(&self.pool).await?;
        anyhow::ensure!(matches == 1, "upload binding changed");
        let rows = sqlx::query("SELECT part_no,byte_end,etag,sha_state FROM ow_hot_parts WHERE upload_id=? ORDER BY part_no")
            .bind(attempt.upload.to_string()).fetch_all(&self.pool).await?;
        let mut parts = Vec::with_capacity(rows.len());
        let mut end = 0;
        for row in &rows {
            let part_number: u32 = row.try_get("part_no")?;
            let next: u64 = row.try_get("byte_end")?;
            anyhow::ensure!(
                part_number as usize == parts.len() + 1 && next > end,
                "invalid multipart checkpoint"
            );
            end = next;
            parts.push(Part {
                part_number,
                etag: String::from_utf8(row.try_get("etag")?)?,
            });
        }
        anyhow::ensure!(offset == end, OffsetConflict);
        // The deadline can pass between HTTP admission and acquiring the upload guard.
        if end > 0 {
            anyhow::ensure!(self.retained(attempt.upload).await?, OffsetConflict);
        }
        let mut sha = Sha256::default();
        if let Some(last) = rows.last() {
            let bytes: Vec<u8> = last.try_get("sha_state")?;
            let state: SerializedState<Sha256> = bytes.as_slice().try_into()?;
            sha = Sha256::deserialize(&state)
                .map_err(|_| anyhow::anyhow!("invalid upload digest state"))?;
        }
        Ok((parts, sha))
    }

    pub(super) async fn progress(
        &self,
        id: Uuid,
        active: bool,
        registry: &Registry,
    ) -> anyhow::Result<Progress> {
        let row = sqlx::query("SELECT a.size_bytes, CAST(a.state AS CHAR) AS admission,
            TIMESTAMPDIFF(MICROSECOND, CURRENT_TIMESTAMP(6), u.updated_at + INTERVAL ? SECOND) AS remaining_us,
            CAST(u.state AS CHAR) AS attempt, CAST(j.status AS CHAR) AS job_state,
            j.attempts, TIMESTAMPDIFF(SECOND,j.created_at,CURRENT_TIMESTAMP(6)) AS elapsed,
            (SELECT p.byte_end FROM ow_hot_parts p WHERE p.upload_id=a.upload_id ORDER BY part_no DESC LIMIT 1) AS saved
            FROM ow_hot_admission a LEFT JOIN ow_hot_uploads u ON a.upload_id=u.upload_id
            LEFT JOIN ow_dedup_jobs j ON j.id=a.upload_id WHERE a.upload_id=?")
            .bind(RESUME_SECONDS).bind(id.to_string()).fetch_optional(&self.pool).await?;
        let Some(row) = row else {
            return Ok(Progress {
                state: UploadState::Interrupted,
                bytes: 0,
                total: None,
                resume_seconds: None,
                work: None,
            });
        };
        let total: u64 = row.try_get("size_bytes")?;
        let saved: Option<u64> = row.try_get("saved")?;
        let admission: String = row.try_get("admission")?;
        let attempt: Option<String> = row.try_get("attempt")?;
        let remaining_us: Option<i64> = row.try_get("remaining_us")?;
        let remaining = remaining_us.unwrap_or_default().max(0) as u64;
        let job: Option<String> = row.try_get("job_state")?;
        let state = if let Some(job) = job {
            UploadState::from_job(&job)
        } else {
            match (admission.as_str(), attempt.as_deref()) {
                ("stored", _) | (_, Some("stored")) => UploadState::Queued,
                (_, Some("completing")) => UploadState::Processing,
                ("released", _) => UploadState::Expired,
                (_, Some("deleting")) => UploadState::Recovering,
                _ if active => UploadState::Receiving,
                _ if saved.is_some() && remaining == 0 => UploadState::Recovering,
                _ if saved.is_some() => UploadState::Paused,
                _ => UploadState::Interrupted,
            }
        };
        let attempt = row
            .try_get::<Option<u32>, _>("attempts")?
            .unwrap_or_default();
        let phase = match state {
            UploadState::Queued if attempt > 0 => Some(Phase::Retrying),
            UploadState::Queued => Some(Phase::Waiting),
            UploadState::Processing if attempt > 0 => Some(Phase::Preparing),
            UploadState::Finalizing => Some(Phase::Publishing),
            _ => None,
        };
        let work = if let Some(phase) = phase {
            let mut work = if state == UploadState::Processing {
                registry.snapshot(id, attempt)
            } else {
                None
            }
            .unwrap_or(Work {
                phase,
                attempt,
                ..Work::default()
            });
            work.elapsed_seconds = row
                .try_get::<Option<i64>, _>("elapsed")?
                .unwrap_or_default()
                .max(0) as u64;
            // Do not attribute another upload's bytes to this file in a shared batch.
            if work.phase == Phase::Retrying {
                work.verified_bytes = sqlx::query_scalar::<_,Option<u64>>(
                    "SELECT CAST(SUM(p.stored_bytes) AS UNSIGNED)
                     FROM ow_dedup_operation_jobs j
                     JOIN ow_dedup_operation_packs op ON op.intent_id=j.intent_id AND op.state='verified'
                     JOIN ow_dedup_packs p ON p.id=op.pack_id
                     WHERE j.job_id=? AND NOT EXISTS (SELECT 1 FROM ow_dedup_operation_jobs other
                       WHERE other.intent_id=j.intent_id AND other.job_id<>j.job_id)"
                ).bind(id.to_string()).fetch_one(&self.pool).await?;
            }
            Some(work)
        } else {
            None
        };
        Ok(Progress {
            work,
            bytes: if matches!(
                state,
                UploadState::Processing
                    | UploadState::Queued
                    | UploadState::Finalizing
                    | UploadState::Failed
            ) {
                total
            } else {
                saved.unwrap_or(0)
            },
            total: Some(total),
            resume_seconds: (state == UploadState::Paused).then(|| remaining.div_ceil(1_000_000)),
            state,
        })
    }
}
