//! One collector shares the archive supervisor lock, never the upload worker loop.
use super::*;
use crate::loader::dedup::commit::{ChunkDeletionNotice, ChunkDeletionNotifier};

use crate::loader::dedup::commit::{collect_unreferenced_pack, scan_unreferenced_packs, GcOutcome};
use tokio_util::sync::CancellationToken;

// Keep the supervisor alive until the collector finishes its current durable
// step. Pack reservations, reader pins and the per-pack lock remain in force.
pub(super) async fn run(
    mut worker: Worker,
    store: Arc<dyn ObjectStore>,
    notifier: &dyn ChunkDeletionNotifier,
    settings: &Settings,
    shutdown: &CancellationToken,
) -> anyhow::Result<()> {
    while !shutdown.is_cancelled() {
        let result =
            collect_unreferenced_pack(&mut worker, store.as_ref(), notifier, settings.batch_size)
                .await;
        let more = match result {
            Ok(GcOutcome::Progress) => true,
            Ok(GcOutcome::Idle | GcOutcome::AwaitingS3) if !shutdown.is_cancelled() => {
                match scan_unreferenced_packs(&mut worker, settings.scan_batch_size).await {
                    Ok(more) => more,
                    Err(error) => {
                        tracing::warn!(%error, "pack candidate scan deferred");
                        false
                    }
                }
            }
            Ok(GcOutcome::Deleted) => {
                tracing::info!("unreferenced pack deleted");
                false
            }
            Ok(_) => false,
            Err(error) => {
                tracing::warn!(%error, "pack reclamation deferred");
                false
            }
        };
        if more {
            tokio::task::yield_now().await;
        } else {
            tokio::select! {
                _ = tokio::time::sleep(settings.interval) => {},
                _ = shutdown.cancelled() => {},
            }
        }
    }
    worker.shutdown().await
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/gc_nats.rs"]
mod tests;

pub(super) struct Settings {
    url: String,
    subject: String,
    stream: String,
    timeout: Duration,
    pub interval: Duration,
    pub batch_size: u32,
    pub scan_batch_size: u32,
}

impl Settings {
    pub(super) fn from_env() -> anyhow::Result<Option<Self>> {
        match std::env::var("OW_DEDUP_GC_ENABLED")?.as_str() {
            "0" => return Ok(None),
            "1" => {}
            _ => anyhow::bail!("OW_DEDUP_GC_ENABLED must be 0 or 1"),
        }
        anyhow::ensure!(
            std::env::var("OW_DEDUP_GC_MANIFEST_READERS_PROTECTED").as_deref() == Ok("1"),
            "pack reclamation requires every distributor to protect active manifest reads"
        );
        // Deleting an object in a versioned bucket creates a delete marker and
        // does not reclaim old versions. Treat that as a configuration error.
        anyhow::ensure!(
            std::env::var("OW_DEDUP_GC_BUCKET_UNVERSIONED").as_deref() == Ok("1"),
            "pack reclamation requires an explicitly verified unversioned bucket"
        );
        let value = |key: &str| -> anyhow::Result<String> {
            let value = std::env::var(key)?;
            anyhow::ensure!(!value.is_empty(), "{key} cannot be empty");
            Ok(value)
        };
        let seconds = |key: &str| -> anyhow::Result<Duration> {
            let seconds: u64 = value(key)?.parse()?;
            anyhow::ensure!(seconds > 0, "{key} must be positive");
            Ok(Duration::from_secs(seconds))
        };
        let subject = value("OW_DEDUP_GC_NATS_SUBJECT")?;
        anyhow::ensure!(
            !subject.contains(['*', '>', ' ', '\t', '\r', '\n']),
            "invalid NATS subject"
        );
        let batch_size = value("OW_DEDUP_GC_NOTIFY_BATCH_SIZE")?.parse()?;
        anyhow::ensure!(
            (1..=1000).contains(&batch_size),
            "notification batch size must be 1..=1000"
        );
        let scan_batch_size = value("OW_DEDUP_GC_SCAN_BATCH_SIZE")?.parse()?;
        anyhow::ensure!(
            (1..=1000).contains(&scan_batch_size),
            "GC scan batch size must be 1..=1000"
        );
        Ok(Some(Self {
            url: value("OW_DEDUP_GC_NATS_URL")?,
            subject,
            stream: value("OW_DEDUP_GC_NATS_STREAM")?,
            timeout: seconds("OW_DEDUP_GC_NATS_TIMEOUT_SECONDS")?,
            interval: seconds("OW_DEDUP_GC_INTERVAL_SECONDS")?,
            batch_size,
            scan_batch_size,
        }))
    }
    pub(super) async fn connect(&self) -> anyhow::Result<Notifier> {
        let client = async_nats::ConnectOptions::new()
            .connection_timeout(self.timeout)
            .retry_on_initial_connect()
            .connect(&self.url)
            .await?;
        Ok(Notifier {
            context: async_nats::jetstream::new(client),
            subject: self.subject.clone(),
            stream: self.stream.clone(),
            timeout: self.timeout,
        })
    }
}

pub(super) struct Notifier {
    context: async_nats::jetstream::Context,
    subject: String,
    stream: String,
    timeout: Duration,
}

#[async_trait::async_trait]
impl ChunkDeletionNotifier for Notifier {
    async fn publish(&self, notice: ChunkDeletionNotice) -> anyhow::Result<()> {
        let mut headers = async_nats::HeaderMap::new();
        // Cursor is persisted only after the broker acknowledges the message.
        // Identical retries use the same ID; consumers must still recheck DB.
        let id = format!(
            "{}:{}:{}",
            notice.intent_id,
            notice
                .chunk_digests
                .first()
                .ok_or_else(|| anyhow::anyhow!("empty GC notice"))?,
            notice
                .chunk_digests
                .last()
                .ok_or_else(|| anyhow::anyhow!("empty GC notice"))?
        );
        headers.insert("Nats-Msg-Id", id.as_str());
        let payload = serde_json::to_vec(&notice)?;
        let ack = tokio::time::timeout(self.timeout, async {
            self.context
                .publish_with_headers(self.subject.clone(), headers, payload.into())
                .await?
                .await
        })
        .await??;
        anyhow::ensure!(
            ack.stream == self.stream,
            "NATS acknowledged GC event in unexpected stream"
        );
        Ok(())
    }
}
