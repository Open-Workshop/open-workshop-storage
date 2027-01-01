//! Publish prepared archives to the deduplicating Loader's S3 and MySQL storage.
use std::collections::{HashMap, HashSet};
use std::time::Instant;

use bytes::Bytes;
use futures_util::{future::BoxFuture, stream::FuturesUnordered, StreamExt};
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use sha2::{Digest, Sha256};
use sqlx::{Acquire, MySql, QueryBuilder, Row, Transaction};

use crate::loader::dedup::experimental::{
    decode_archive_manifest, encode_archive_manifest, ArchiveManifest, ChunkId, ManifestCodecError,
};
use crate::loader::dedup::queue::{Job, Worker};
use crate::loader::dedup::staging::{LookupMetrics, Staging};

const LOOKUP_BATCH: usize = 300;
pub(crate) const MAX_MANIFEST_BYTES: usize = 64 * 1024 * 1024;
mod batch;
mod delete;
mod gc;
mod move_archive;
mod pack;
mod reconcile;
mod reservation;
mod single;

pub use batch::commit_batch;
pub use delete::{commit_delete, delete_archive_metadata};
pub use gc::{
    collect_unreferenced_pack, scan_unreferenced_packs, ChunkDeletionNotice, ChunkDeletionNotifier,
    GcOutcome,
};
pub use move_archive::commit_archive_move;
pub use pack::cleanup_abandoned_packs;
#[cfg(test)]
use pack::upload_registered_pack;
pub(crate) use pack::PackOutcomeUnknown;
use pack::{drain_packs, queue_pack, resume_packs, PendingPacks};
pub(crate) use reconcile::reconcile_interrupted_intents;
pub(crate) use reservation::{AttemptSuperseded, ReservationBusy};
pub use single::commit_archive;

/// An optimistic lookup skipped a frame which disappeared before reservation.
/// Only raised during preflight, before any new S3 write.
#[derive(Debug, thiserror::Error)]
#[error("previously available chunk reclaimed before archive reservation")]
pub(crate) struct ReclaimedChunk;

fn check_staged_chunk(spool: &Staging, id: &ChunkId, plain: u32) -> anyhow::Result<()> {
    let staged = spool.chunks().get(id).ok_or(ReclaimedChunk)?;
    anyhow::ensure!(staged.plain_bytes == plain, "staged chunk size mismatch");
    Ok(())
}

pub(crate) fn encode_manifest_bounded(
    manifest: &ArchiveManifest,
    limit: usize,
) -> anyhow::Result<Vec<u8>> {
    match encode_archive_manifest(manifest, limit) {
        Ok(bytes) => Ok(bytes),
        Err(ManifestCodecError::TooLarge) => {
            // An optional analytical sketch must not make an otherwise valid
            // archive impossible to ingest. Its absence is visible per file.
            let mut reduced = manifest.clone();
            let removed = reduced
                .files
                .iter_mut()
                .filter_map(|file| {
                    file.source_metrics
                        .as_mut()
                        .and_then(|v| v.text_sketch.take())
                })
                .count();
            if removed == 0 {
                anyhow::bail!("archive manifest exceeds size limit");
            }
            tracing::warn!(
                sketches_omitted = removed,
                "archive manifest exceeded size limit; analytical sketches omitted"
            );
            Ok(encode_archive_manifest(&reduced, limit)?)
        }
        Err(err) => Err(err.into()),
    }
}

#[derive(Clone)]
struct NewChunk {
    id: ChunkId,
    plain: u32,
    offset: u64,
    stored: u32,
    references: u64,
}
struct NewPack {
    id: [u8; 16],
    chunks: Vec<NewChunk>,
    verification_method: &'static str,
}

/// Per-archive compressed bytes after the final deduplication lookup. Only
/// verified packs contribute. A restored checkpoint seeds the initial count.
#[derive(Clone, Debug, Default)]
pub struct WriteProgress(std::sync::Arc<std::sync::Mutex<Option<WriteBytes>>>);

#[derive(Clone, Copy, Debug)]
pub struct WriteBytes {
    pub verified: u64,
    pub total: u64,
}

impl WriteProgress {
    pub(crate) fn begin(&self, verified: u64, remaining: u64) {
        let total = verified + remaining;
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) =
            (total > 0).then_some(WriteBytes { verified, total });
    }

    pub(crate) fn confirm(&self, bytes: u64) {
        if let Some(count) = self.0.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
            count.verified += bytes;
        }
    }

    pub fn snapshot(&self) -> Option<WriteBytes> {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Counters measured while preparing the original; no source re-read required.
#[derive(Clone, Debug)]
pub struct IngestMetrics {
    pub writes: WriteProgress,
    pub hash_ms: u64,
    pub prepare_ms: u64,
    pub source_read_bytes: u64,
    pub source_read_calls: u64,
    pub source_seek_calls: u64,
    pub lookup: LookupMetrics,
    /// True only when the S3 client sends SHA-256 checksums and the
    /// configured provider is known to reject incorrect checksums.
    pub s3_checksum_verified: bool,
    /// True only when the caller constructed the archive S3 client with
    /// automatic PUT retries disabled. Otherwise an earlier attempt may have
    /// reached S3 even if the last attempt was refused before connecting.
    pub s3_put_retries_disabled: bool,
    /// Bounds confirmation reads after an ambiguous S3 PUT.
    pub s3_confirm_timeout: std::time::Duration,
    pub s3_confirm_interval: std::time::Duration,
    pub response_layout: crate::shared::dedup_response_layout::Settings,
}

impl IngestMetrics {
    /// Empty counters for a caller which explicitly supplies retry policy.
    pub fn new(
        s3_confirm_timeout: std::time::Duration,
        s3_confirm_interval: std::time::Duration,
        response_layout: crate::shared::dedup_response_layout::Settings,
    ) -> anyhow::Result<Self> {
        if s3_confirm_timeout.is_zero()
            || s3_confirm_interval.is_zero()
            || s3_confirm_interval > s3_confirm_timeout
        {
            anyhow::bail!("invalid S3 confirmation policy");
        }
        Ok(Self {
            hash_ms: 0,
            writes: WriteProgress::default(),
            prepare_ms: 0,
            source_read_bytes: 0,
            source_read_calls: 0,
            source_seek_calls: 0,
            lookup: LookupMetrics::default(),
            s3_checksum_verified: false,
            s3_put_retries_disabled: false,
            s3_confirm_timeout,
            s3_confirm_interval,
            response_layout,
        })
    }

    fn validate_s3_confirmation(&self) -> anyhow::Result<()> {
        if self.s3_confirm_timeout.is_zero()
            || self.s3_confirm_interval.is_zero()
            || self.s3_confirm_interval > self.s3_confirm_timeout
        {
            anyhow::bail!("invalid S3 confirmation policy");
        }
        Ok(())
    }
}

/// A bounded batch lets independent small archives share immutable S3 packs.
/// Each archive remains a separate logical object and has its own manifest.
pub struct BatchItem<'a> {
    pub job: &'a Job,
    pub manifest: &'a ArchiveManifest,
    pub source_sha256: [u8; 32],
    pub source_bytes: u64,
    pub spool: &'a mut Staging,
    pub metrics: &'a IngestMetrics,
}

#[derive(Default)]
struct BatchArchiveStats {
    blob: std::sync::Arc<Vec<u8>>,
    logical: u64,
    occurrences: u64,
    distinct: u64,
    new_chunks: u64,
    new_plain: u64,
    new_stored: u64,
    batch_reused_chunks: u64,
    batch_reused_plain: u64,
}

struct BatchChunk {
    plain: u32,
    references: u64,
    owner: usize,
}

#[derive(Default)]
struct UploadTimings {
    put_ms: u64,
    verify_ms: u64,
}

fn elapsed_ms(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/dedup_commit.rs"]
mod manifest_limit_tests;
