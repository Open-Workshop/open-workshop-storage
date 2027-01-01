//! Durable sequential ingest queue for the new, isolated storage database.

use sqlx::{mysql::MySqlPoolOptions, pool::PoolConnection, Acquire, MySql, MySqlPool, Row};

// Only hints after commit. MySQL remains authoritative across lost wakeups,
// restarts and submissions from a different process.
#[derive(Default)]
struct QueueSignals {
    archives: tokio::sync::Notify,
    files: tokio::sync::Notify,
    callbacks: tokio::sync::Notify,
}

impl QueueSignals {
    fn queued(&self, operation: &str) {
        match operation {
            "put_file" | "replace_file" | "move_file" | "delete_file" => self.files.notify_one(),
            _ => self.archives.notify_one(),
        }
    }
}

impl Worker {
    pub(crate) async fn wait_for_work(&self) {
        match self.lane {
            WorkerLane::Resources => self.signals.files.notified().await,
            WorkerLane::Archives => self.signals.archives.notified().await,
            WorkerLane::Combined => tokio::select! {
                _ = self.signals.files.notified() => {},
                _ = self.signals.archives.notified() => {},
            },
        }
    }

    pub(crate) fn wake_callbacks(&self) {
        self.signals.callbacks.notify_one();
    }
}

#[derive(Clone)]
pub struct Queue {
    pool: MySqlPool,
    signals: std::sync::Arc<QueueSignals>,
    lock_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Job {
    pub id: String,
    pub operation: String,
    pub object_key: String,
    pub source: String,
    pub status: String,
    pub abandoned: bool,
    pub attempts: u32,
    pub error: Option<String>,
    pub attributes: serde_json::Value,
}

/// The connection owns the MySQL advisory lock for the entire worker lifetime.
/// A worker must stop if the connection fails; only then may another take over.
pub struct Worker {
    pub(crate) connection: PoolConnection<MySql>,
    pub(crate) pool: MySqlPool,
    signals: std::sync::Arc<QueueSignals>,
    lock_name: String,
    secondary_lock: Option<String>,
    lane: WorkerLane,
    /// Connection owning the supervisor lock; None means this worker owns it.
    supervisor_id: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WorkerLane {
    Combined,
    Archives,
    Resources,
}

#[derive(Debug, thiserror::Error)]
#[error("dedup processing paused because the database server is low on disk space")]
pub struct StoragePaused;

#[derive(Debug, thiserror::Error)]
#[error("abandoned jobs cannot be retried")]
pub struct JobAbandoned;

#[derive(Debug, thiserror::Error)]
#[error("failed job notification must be acknowledged before retry")]
pub struct NotificationPending;

#[derive(Debug, thiserror::Error)]
#[error("upload failure was reported to Manager; create a new upload")]
pub struct UploadFailureReported;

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
    pub uploaded_packs: u64,
    pub uploaded_pack_bytes: u64,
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

mod incoming;
mod notifications;
pub mod operation_locks;
mod schema;
mod stats;
mod submit;
mod worker;
pub(crate) use incoming::incoming_id;
pub(crate) use incoming::IncomingRegistryError;
pub use notifications::{JobNotification, NotificationAck};

/// Prepared keys are deliberately outside the Distributor's public namespaces.
pub(crate) fn valid_move_keys(operation: &str, source: &str, destination: &str) -> bool {
    let (source_prefix, destination_prefixes): (&str, &[&str]) = match operation {
        "move_archive" => ("prepared/archive/", &["archive/"]),
        "move_file" => ("prepared/file/", &["resource/", "avatar/", "jar/mods/"]),
        _ => return false,
    };
    let prepared = source
        .strip_prefix(source_prefix)
        .and_then(|id| uuid::Uuid::parse_str(id).ok())
        .is_some_and(|id| source == format!("{source_prefix}{id}"));
    prepared
        && destination_prefixes
            .iter()
            .any(|prefix| destination.starts_with(prefix))
        && destination.len() <= 512
        && !destination.contains('\\')
        && !destination.contains('\0')
        && !destination
            .split('/')
            .any(|p| p.is_empty() || p == "." || p == "..")
}

/// Store the immutable outcome in the same transaction that publishes data.
pub(crate) async fn record_result(
    tx: &mut sqlx::Transaction<'_, MySql>,
    job_id: &str,
    result: &serde_json::Value,
) -> anyhow::Result<()> {
    sqlx::query("INSERT INTO ow_dedup_job_results (job_id,result) VALUES (?,?)")
        .bind(job_id)
        .bind(result.to_string())
        .execute(&mut **tx)
        .await?;
    Ok(())
}

fn row_to_job(row: sqlx::mysql::MySqlRow) -> anyhow::Result<Job> {
    Ok(Job {
        id: row.try_get("id")?,
        operation: row.try_get("operation")?,
        object_key: String::from_utf8(row.try_get("object_key")?)?,
        source: String::from_utf8(row.try_get("source")?)?,
        status: row.try_get("status")?,
        abandoned: row.try_get::<i64, _>("abandoned")? != 0,
        attempts: row.try_get("attempts")?,
        error: row.try_get("error")?,
        attributes: serde_json::from_str(row.try_get("attributes")?)?,
    })
}
