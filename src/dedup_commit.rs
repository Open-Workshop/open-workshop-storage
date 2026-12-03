//! Publish prepared archives to the deduplicating Loader's S3 and MySQL storage.
use std::collections::{HashMap, HashSet};
use std::time::Instant;

use bytes::Bytes;
use futures_util::{future::BoxFuture, stream::FuturesUnordered, StreamExt};
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use sha2::{Digest, Sha256};
use sqlx::{Acquire, MySql, QueryBuilder, Row, Transaction};

use crate::dedup_experimental::{
    decode_archive_manifest, encode_archive_manifest, ArchiveManifest, ChunkId, ManifestCodecError,
};
use crate::dedup_queue::{Job, Worker};
use crate::dedup_staging::{LookupMetrics, Staging};

const LOOKUP_BATCH: usize = 300;
const MAX_MANIFEST_BYTES: usize = 64 * 1024 * 1024;
// Bound additional upload/readback buffers on the 2 GiB storage host. Large
// custom packs retain serial behavior rather than multiplying memory usage.
const PARALLEL_PACK_MAX_BYTES: usize = 16 * 1024 * 1024;

fn encode_manifest_bounded(manifest: &ArchiveManifest, limit: usize) -> anyhow::Result<Vec<u8>> {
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

async fn decrement_manifest_refs(
    tx: &mut Transaction<'_, MySql>,
    blob: &[u8],
) -> anyhow::Result<()> {
    let manifest = decode_archive_manifest(blob, MAX_MANIFEST_BYTES)?;
    let mut ids: Vec<_> = manifest
        .files
        .iter()
        .flat_map(|file| file.content.chunks.iter().map(|chunk| chunk.id))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    ids.sort_unstable_by_key(|id| id.0);
    for batch in ids.chunks(LOOKUP_BATCH) {
        let mut query: QueryBuilder<MySql> = QueryBuilder::new(
            "UPDATE ow_dedup_chunks SET reference_count=reference_count-1 WHERE reference_count>0 AND digest IN ("
        );
        let mut separated = query.separated(",");
        for id in batch {
            separated.push_bind(id.0.to_vec());
        }
        separated.push_unseparated(")");
        if query.build().execute(&mut **tx).await?.rows_affected() != batch.len() as u64 {
            anyhow::bail!("archive references missing or unreferenced chunks");
        }
    }
    Ok(())
}

/// Remove a logical archive and decrement each referenced chunk once, even
/// when that chunk occurs repeatedly in the manifest. This is a metadata-only
/// operation: committed packs and zero-reference chunks remain available to
/// in-flight readers and may be reused by subsequent writes. Physical cleanup
/// needs a separate reader-safety protocol and is intentionally not done here.
///
/// Call only from the single writer after claiming a durable delete job.
/// `false` means that the object was already absent. A crash rolls back both
/// the manifest removal and all decrements together.
pub async fn delete_archive_metadata(
    worker: &mut Worker,
    object_key: &str,
) -> anyhow::Result<bool> {
    delete_archive_transaction(worker, object_key, None).await
}

/// Delete and complete the claimed durable job in the same transaction.
pub async fn commit_delete(worker: &mut Worker, job: &Job) -> anyhow::Result<bool> {
    if job.operation != "delete" || job.status != "running" {
        anyhow::bail!("expected a running delete job");
    }
    delete_archive_transaction(worker, &job.object_key, Some(&job.id)).await
}

async fn delete_archive_transaction(
    worker: &mut Worker,
    object_key: &str,
    job_id: Option<&str>,
) -> anyhow::Result<bool> {
    if object_key.is_empty() || object_key.len() > 512 || object_key.contains('\0') {
        anyhow::bail!("invalid object key");
    }
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    let result: anyhow::Result<bool> = async {
    let blob: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT manifest FROM ow_dedup_archives WHERE object_key=? FOR UPDATE")
            .bind(object_key.as_bytes())
            .fetch_optional(&mut *tx)
            .await?;
    let removed = if let Some(blob) = blob {
    decrement_manifest_refs(&mut tx, &blob).await?;
    let deleted = sqlx::query("DELETE FROM ow_dedup_archives WHERE object_key=?")
        .bind(object_key.as_bytes())
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if deleted != 1 {
        anyhow::bail!("archive changed during deletion");
    }
    true
    } else {
        let whole: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_files WHERE object_key=?")
            .bind(object_key.as_bytes()).fetch_one(&mut *tx).await?;
        if whole != 0 { anyhow::bail!("logical key belongs to a whole file"); }
        false
    };
    if let Some(id) = job_id {
        let changed = sqlx::query("UPDATE ow_dedup_jobs SET status='complete',finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running'")
            .bind(id).execute(&mut *tx).await?.rows_affected();
        if changed != 1 { anyhow::bail!("delete job is not running"); }
        let changed = sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='complete',a.finished_at=CURRENT_TIMESTAMP(6) WHERE j.id=? AND a.status='running'")
            .bind(id).execute(&mut *tx).await?.rows_affected();
        if changed != 1 { anyhow::bail!("delete job attempt is not running"); }
    }
    Ok(removed)
    }.await;
    match result {
        Ok(deleted) => {
            tx.commit().await?;
            Ok(deleted)
        }
        Err(error) => {
            tx.rollback().await?;
            Err(error)
        }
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

/// Counters measured while preparing the original; no source re-read required.
#[derive(Clone, Debug, Default)]
pub struct IngestMetrics {
    pub hash_ms: u64,
    pub prepare_ms: u64,
    pub source_read_bytes: u64,
    pub source_read_calls: u64,
    pub source_seek_calls: u64,
    pub lookup: LookupMetrics,
    /// True only when the S3 client sends SHA-256 checksums and the
    /// configured provider is known to reject incorrect checksums.
    pub s3_checksum_verified: bool,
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
    blob: Vec<u8>,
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

/// Remove only old, unreferenced uploads created by this Loader. The worker
/// lock serializes this with ingest; a long grace period covers timed-out PUTs.
pub async fn cleanup_abandoned_packs(
    worker: &mut Worker,
    store: &dyn ObjectStore,
    grace_seconds: u64,
    limit: u32,
) -> anyhow::Result<u64> {
    if grace_seconds < 86_400 || limit == 0 || limit > 100 {
        anyhow::bail!("invalid pending-pack cleanup limits");
    }
    worker.assert_lock().await?;
    let rows = sqlx::query("SELECT p.id,p.s3_key FROM ow_dedup_packs p WHERE p.state='pending' AND p.created_at<=DATE_SUB(CURRENT_TIMESTAMP(6),INTERVAL ? SECOND) AND NOT EXISTS (SELECT 1 FROM ow_dedup_chunks c WHERE c.pack_id=p.id) ORDER BY p.created_at LIMIT ?")
        .bind(grace_seconds).bind(limit).fetch_all(&mut *worker.connection).await?;
    let mut removed = 0;
    for row in rows {
        worker.assert_lock().await?;
        let id: Vec<u8> = row.try_get("id")?;
        let key: Vec<u8> = row.try_get("s3_key")?;
        let id = uuid::Uuid::from_slice(&id)?;
        let key = std::str::from_utf8(&key)?;
        if key != format!("packs/{id}") {
            anyhow::bail!("refusing cleanup of unexpected pack key");
        }
        match store.delete(&Path::from(key)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        // Keep the row unless it is still pending and still unreferenced.
        let result = sqlx::query("DELETE FROM ow_dedup_packs WHERE id=? AND state='pending' AND NOT EXISTS (SELECT 1 FROM ow_dedup_chunks c WHERE c.pack_id=ow_dedup_packs.id)")
            .bind(id.as_bytes().to_vec()).execute(&mut *worker.connection).await?;
        if result.rows_affected() != 1 {
            anyhow::bail!("pending pack state changed during cleanup");
        }
        removed += 1;
    }
    Ok(removed)
}

#[derive(Default)]
struct UploadTimings {
    put_ms: u64,
    verify_ms: u64,
}

fn elapsed_ms(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// Immutable pack keys are registered in MySQL before upload. A crash can
/// leave a pending pack, but cannot expose it as a committed archive.
/// Chunks, archive metadata, pack state and job completion are published in
/// one MySQL transaction after all uploads have been read back and verified.
pub async fn commit_archive(
    worker: &mut Worker,
    store: &dyn ObjectStore,
    job: &Job,
    manifest: &ArchiveManifest,
    source_sha256: [u8; 32],
    source_bytes: u64,
    spool: &mut Staging,
    pack_limit: usize,
    metrics: &IngestMetrics,
) -> anyhow::Result<()> {
    if pack_limit < 1024 * 1024 || pack_limit > 128 * 1024 * 1024 {
        anyhow::bail!("pack size limit must be between 1 and 128 MiB");
    }
    if job.status != "running" || !matches!(job.operation.as_str(), "ingest" | "replace") {
        anyhow::bail!("expected a running ingest or replacement job");
    }
    worker.assert_lock().await?;
    let other: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_files WHERE object_key=?")
        .bind(job.object_key.as_bytes())
        .fetch_one(&mut *worker.connection)
        .await?;
    if other != 0 {
        anyhow::bail!("logical key belongs to a whole file");
    }
    let blob = encode_manifest_bounded(manifest, MAX_MANIFEST_BYTES)?;
    let manifest_bytes = blob.len() as u64;
    let old: Option<(Vec<u8>, Vec<u8>)> =
        sqlx::query_as("SELECT source_sha256,manifest FROM ow_dedup_archives WHERE object_key=?")
            .bind(job.object_key.as_bytes())
            .fetch_optional(&mut *worker.connection)
            .await?;
    if job.operation == "replace" {
        if old.is_none() {
            anyhow::bail!("cannot replace an absent archive");
        }
    } else if let Some((old_sha, _)) = &old {
        if old_sha.as_slice() != source_sha256 {
            anyhow::bail!("object key already exists with a different source");
        }
        worker.finish(&job.id, None).await?;
        return Ok(());
    }
    let mut ordered = Vec::new();
    let mut seen = HashSet::new();
    let mut logical = 0u64;
    let mut occurrences = 0u64;
    for file in &manifest.files {
        logical = logical
            .checked_add(file.content.plain_size)
            .ok_or_else(|| anyhow::anyhow!("logical size overflow"))?;
        for chunk in &file.content.chunks {
            occurrences += 1;
            if seen.insert(chunk.id) {
                ordered.push(chunk.id);
            }
        }
    }
    for link in &manifest.symlinks {
        logical = logical
            .checked_add(link.target.len() as u64)
            .ok_or_else(|| anyhow::anyhow!("logical size overflow"))?;
    }
    let mut existing: HashMap<ChunkId, u32> = HashMap::new();
    for batch in ordered.chunks(LOOKUP_BATCH) {
        let mut q: QueryBuilder<MySql> =
            QueryBuilder::new("SELECT digest,plain_bytes FROM ow_dedup_chunks WHERE digest IN (");
        let mut list = q.separated(",");
        for id in batch {
            list.push_bind(id.0.to_vec());
        }
        list.push_unseparated(")");
        for row in q.build().fetch_all(&mut *worker.connection).await? {
            let digest: Vec<u8> = row.try_get("digest")?;
            let digest: [u8; 32] = digest
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid stored digest"))?;
            existing.insert(ChunkId(digest), row.try_get("plain_bytes")?);
        }
    }
    for file in &manifest.files {
        for chunk in &file.content.chunks {
            if let Some(size) = existing.get(&chunk.id) {
                if *size != chunk.plain_size {
                    anyhow::bail!("existing chunk size mismatch");
                }
            } else if spool.chunks().get(&chunk.id).map(|x| x.plain_bytes) != Some(chunk.plain_size)
            {
                anyhow::bail!("missing or mismatched staged chunk");
            }
        }
    }
    let mut new_packs = Vec::new();
    let mut timings = UploadTimings::default();
    let mut uploads = FuturesUnordered::new();
    let concurrency = if pack_limit <= PARALLEL_PACK_MAX_BYTES {
        2
    } else {
        1
    };
    let mut buffer = Vec::new();
    let mut packed = Vec::new();
    let mut new_plain = 0u64;
    let mut new_stored = 0u64;
    for id in ordered.iter().filter(|id| !existing.contains_key(id)) {
        let meta = *spool
            .chunks()
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("missing staged chunk"))?;
        if meta.stored_bytes as usize > pack_limit {
            anyhow::bail!("one frame exceeds the pack limit");
        }
        if !buffer.is_empty() && buffer.len() + meta.stored_bytes as usize > pack_limit {
            spool.check_reserve(buffer.len() as u64)?;
            queue_pack(
                worker,
                store,
                std::mem::take(&mut buffer),
                std::mem::take(&mut packed),
                &mut uploads,
                &mut new_packs,
                &mut timings,
                concurrency,
                metrics.s3_checksum_verified,
            )
            .await?;
        }
        let frame = spool.read_frame(*id)?;
        // Staging is temporary: verify bytes before publishing, including the
        // digest of the uncompressed content which identifies the chunk.
        let plain = zstd::bulk::decompress(&frame, meta.plain_bytes as usize)?;
        if plain.len() != meta.plain_bytes as usize || Sha256::digest(&plain).as_slice() != id.0 {
            anyhow::bail!("staged chunk failed verification");
        }
        packed.push(NewChunk {
            id: *id,
            plain: meta.plain_bytes,
            offset: buffer.len() as u64,
            stored: meta.stored_bytes,
            references: 1,
        });
        buffer.extend_from_slice(&frame);
        new_plain += meta.plain_bytes as u64;
        new_stored += meta.stored_bytes as u64;
    }
    if !buffer.is_empty() {
        spool.check_reserve(buffer.len() as u64)?;
        queue_pack(
            worker, store, buffer, packed, &mut uploads, &mut new_packs,
            &mut timings, concurrency, metrics.s3_checksum_verified,
        ).await?;
    }
    drain_packs(&mut uploads, &mut new_packs, &mut timings).await?;

    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    if job.operation == "replace" {
        let current: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT manifest FROM ow_dedup_archives WHERE object_key=? FOR UPDATE",
        )
        .bind(job.object_key.as_bytes())
        .fetch_optional(&mut *tx)
        .await?;
        let previous = &old.as_ref().expect("replacement precondition checked").1;
        if current.as_deref() != Some(previous.as_slice()) {
            anyhow::bail!("archive changed before replacement commit");
        }
        decrement_manifest_refs(&mut tx, previous).await?;
        let removed = sqlx::query("DELETE FROM ow_dedup_archives WHERE object_key=?")
            .bind(job.object_key.as_bytes())
            .execute(&mut *tx)
            .await?
            .rows_affected();
        if removed != 1 {
            anyhow::bail!("archive changed during replacement");
        }
    }
    let existing_ids: Vec<ChunkId> = existing.keys().copied().collect();
    for batch in existing_ids.chunks(LOOKUP_BATCH) {
        let mut query: QueryBuilder<MySql> = QueryBuilder::new(
            "UPDATE ow_dedup_chunks SET reference_count=reference_count+1 WHERE digest IN (",
        );
        let mut ids = query.separated(",");
        for id in batch {
            ids.push_bind(id.0.to_vec());
        }
        ids.push_unseparated(")");
        let result = query.build().execute(&mut *tx).await?;
        if result.rows_affected() != batch.len() as u64 {
            anyhow::bail!("existing chunk disappeared");
        }
    }
    for pack in &new_packs {
        for batch in pack.chunks.chunks(LOOKUP_BATCH) {
            let mut query: QueryBuilder<MySql> = QueryBuilder::new("INSERT INTO ow_dedup_chunks (digest,plain_bytes,pack_id,pack_offset,stored_bytes,reference_count) ");
            query.push_values(batch, |mut row, chunk| {
                row.push_bind(chunk.id.0.to_vec())
                    .push_bind(chunk.plain)
                    .push_bind(pack.id.to_vec())
                    .push_bind(chunk.offset)
                    .push_bind(chunk.stored)
                    .push_bind(chunk.references);
            });
            query.build().execute(&mut *tx).await?;
        }
        let result = sqlx::query(
            "UPDATE ow_dedup_packs SET state='committed',verification_method=? WHERE id=? AND state='pending'",
        )
        .bind(pack.verification_method)
        .bind(pack.id.to_vec())
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() != 1 {
            anyhow::bail!("pending pack disappeared");
        }
    }
    sqlx::query("INSERT INTO ow_dedup_archives (object_key,source_sha256,manifest,attributes,source_bytes,logical_bytes,file_count,chunk_occurrences,distinct_chunks,new_chunks,new_plain_bytes,new_stored_bytes) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)")
        .bind(job.object_key.as_bytes()).bind(source_sha256.to_vec()).bind(blob).bind(job.attributes.to_string())
        .bind(source_bytes).bind(logical).bind((manifest.files.len() + manifest.symlinks.len()) as u64).bind(occurrences)
        .bind(ordered.len() as u64).bind((ordered.len()-existing.len()) as u64).bind(new_plain).bind(new_stored)
        .execute(&mut *tx).await?;
    sqlx::query("INSERT INTO ow_dedup_ingest_metrics (object_key,job_id,hash_ms,prepare_ms,source_read_bytes,source_read_calls,source_seek_calls,staged_bytes,staged_chunks,manifest_bytes,s3_put_ms,s3_verify_ms) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)")
        .bind(job.object_key.as_bytes()).bind(&job.id)
        .bind(metrics.hash_ms).bind(metrics.prepare_ms).bind(metrics.source_read_bytes)
        .bind(metrics.source_read_calls).bind(metrics.source_seek_calls)
        .bind(spool.bytes()).bind(spool.chunks().len() as u64).bind(manifest_bytes)
        .bind(timings.put_ms).bind(timings.verify_ms)
        .execute(&mut *tx).await?;
    sqlx::query("INSERT INTO ow_dedup_lookup_metrics (object_key,batches,checked_chunks,existing_chunks,existing_plain_bytes,lookup_ms) VALUES (?,?,?,?,?,?)")
        .bind(job.object_key.as_bytes()).bind(metrics.lookup.batches).bind(metrics.lookup.chunks)
        .bind(metrics.lookup.existing_chunks).bind(metrics.lookup.existing_plain_bytes).bind(metrics.lookup.elapsed_ms)
        .execute(&mut *tx).await?;
    let result = sqlx::query("UPDATE ow_dedup_jobs SET status='complete',finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running'")
        .bind(&job.id).execute(&mut *tx).await?;
    if result.rows_affected() != 1 {
        anyhow::bail!("job is not running");
    }
    sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='complete',a.finished_at=CURRENT_TIMESTAMP(6) WHERE j.id=? AND a.status='running'")
        .bind(&job.id).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}

/// Publish multiple archives atomically while packing their new frames
/// together. A failure leaves every job uncommitted; uploaded pending objects
/// are later reclaimed by the normal orphan cleanup.
pub async fn commit_batch(
    worker: &mut Worker,
    store: &dyn ObjectStore,
    items: &mut [BatchItem<'_>],
    pack_limit: usize,
) -> anyhow::Result<()> {
    if items.len() < 2
        || items.len() > 64
        || !(1024 * 1024..=128 * 1024 * 1024).contains(&pack_limit)
    {
        anyhow::bail!("invalid ingest batch limits");
    }
    worker.assert_lock().await?;
    let checksum_verified = items[0].metrics.s3_checksum_verified;
    if items.iter().any(|item| item.metrics.s3_checksum_verified != checksum_verified) {
        anyhow::bail!("batch mixes S3 verification modes");
    }
    let mut keys = HashSet::new();
    for item in items.iter() {
        if item.job.status != "running"
            || item.job.operation != "ingest"
            || !keys.insert(item.job.object_key.as_bytes())
        {
            anyhow::bail!("batch contains duplicate keys or jobs other than running ingests");
        }
    }
    let mut other_keys: QueryBuilder<MySql> =
        QueryBuilder::new("SELECT object_key FROM ow_dedup_files WHERE object_key IN (");
    let mut others = other_keys.separated(",");
    for item in items.iter() {
        others.push_bind(item.job.object_key.as_bytes().to_vec());
    }
    others.push_unseparated(") LIMIT 1");
    if other_keys
        .build()
        .fetch_optional(&mut *worker.connection)
        .await?
        .is_some()
    {
        anyhow::bail!("batch includes a key belonging to a whole file");
    }
    let mut key_query: QueryBuilder<MySql> =
        QueryBuilder::new("SELECT object_key FROM ow_dedup_archives WHERE object_key IN (");
    let mut list = key_query.separated(",");
    for item in items.iter() {
        list.push_bind(item.job.object_key.as_bytes().to_vec());
    }
    list.push_unseparated(") LIMIT 1");
    if key_query
        .build()
        .fetch_optional(&mut *worker.connection)
        .await?
        .is_some()
    {
        anyhow::bail!("batch includes an existing archive; retry individually");
    }
    let mut archives = Vec::with_capacity(items.len());
    let mut ordered = Vec::new();
    let mut chunks: HashMap<ChunkId, BatchChunk> = HashMap::new();
    for (index, item) in items.iter().enumerate() {
        let mut stats = BatchArchiveStats {
            blob: encode_manifest_bounded(item.manifest, MAX_MANIFEST_BYTES)?,
            ..BatchArchiveStats::default()
        };
        let mut seen = HashSet::new();
        for file in &item.manifest.files {
            stats.logical = stats
                .logical
                .checked_add(file.content.plain_size)
                .ok_or_else(|| anyhow::anyhow!("logical size overflow"))?;
            for chunk in &file.content.chunks {
                stats.occurrences = stats
                    .occurrences
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("chunk count overflow"))?;
                if !seen.insert(chunk.id) {
                    continue;
                }
                match chunks.entry(chunk.id) {
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        ordered.push(chunk.id);
                        entry.insert(BatchChunk {
                            plain: chunk.plain_size,
                            references: 1,
                            owner: index,
                        });
                    }
                    std::collections::hash_map::Entry::Occupied(mut entry) => {
                        let info = entry.get_mut();
                        if info.plain != chunk.plain_size {
                            anyhow::bail!("duplicate chunk size mismatch");
                        }
                        info.references = info
                            .references
                            .checked_add(1)
                            .ok_or_else(|| anyhow::anyhow!("reference count overflow"))?;
                    }
                }
            }
        }
        for link in &item.manifest.symlinks {
            stats.logical = stats
                .logical
                .checked_add(link.target.len() as u64)
                .ok_or_else(|| anyhow::anyhow!("logical size overflow"))?;
        }
        stats.distinct = seen.len() as u64;
        archives.push(stats);
    }
    let mut existing = HashMap::new();
    for batch in ordered.chunks(LOOKUP_BATCH) {
        let mut query: QueryBuilder<MySql> =
            QueryBuilder::new("SELECT digest,plain_bytes FROM ow_dedup_chunks WHERE digest IN (");
        let mut list = query.separated(",");
        for id in batch {
            list.push_bind(id.0.to_vec());
        }
        list.push_unseparated(")");
        for row in query.build().fetch_all(&mut *worker.connection).await? {
            let bytes: Vec<u8> = row.try_get("digest")?;
            let id = ChunkId(
                bytes
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid stored digest"))?,
            );
            existing.insert(id, row.try_get::<u32, _>("plain_bytes")?);
        }
    }
    for (id, info) in &chunks {
        if let Some(size) = existing.get(id) {
            if *size != info.plain {
                anyhow::bail!("existing chunk size mismatch");
            }
        } else if items[info.owner]
            .spool
            .chunks()
            .get(id)
            .map(|v| v.plain_bytes)
            != Some(info.plain)
        {
            anyhow::bail!("missing or mismatched staged chunk");
        }
    }
    // Attribute within-batch reuse to each later archive, not to repeated
    // occurrences of a chunk inside the same archive.
    for (index, item) in items.iter().enumerate() {
        let mut seen = HashSet::new();
        for file in &item.manifest.files {
            for chunk in &file.content.chunks {
                if seen.insert(chunk.id)
                    && !existing.contains_key(&chunk.id)
                    && chunks[&chunk.id].owner != index
                {
                    archives[index].batch_reused_chunks += 1;
                    archives[index].batch_reused_plain += u64::from(chunk.plain_size);
                }
            }
        }
    }
    let mut packs = Vec::new();
    let mut uploads = FuturesUnordered::new();
    let concurrency = if pack_limit <= PARALLEL_PACK_MAX_BYTES {
        2
    } else {
        1
    };
    let mut buffer = Vec::new();
    let mut packed = Vec::new();
    let mut timings = UploadTimings::default();
    for id in ordered.iter().filter(|id| !existing.contains_key(id)) {
        let info = &chunks[id];
        let meta = *items[info.owner]
            .spool
            .chunks()
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("missing staged chunk"))?;
        if meta.stored_bytes as usize > pack_limit {
            anyhow::bail!("one frame exceeds the pack limit");
        }
        if !buffer.is_empty() && buffer.len() + meta.stored_bytes as usize > pack_limit {
            items[info.owner].spool.check_reserve(buffer.len() as u64)?;
            queue_pack(
                worker,
                store,
                std::mem::take(&mut buffer),
                std::mem::take(&mut packed),
                &mut uploads,
                &mut packs,
                &mut timings,
                concurrency,
                checksum_verified,
            )
            .await?;
        }
        let frame = items[info.owner].spool.read_frame(*id)?;
        let plain = zstd::bulk::decompress(&frame, meta.plain_bytes as usize)?;
        if plain.len() != meta.plain_bytes as usize || Sha256::digest(&plain).as_slice() != id.0 {
            anyhow::bail!("staged chunk failed verification");
        }
        packed.push(NewChunk {
            id: *id,
            plain: info.plain,
            offset: buffer.len() as u64,
            stored: meta.stored_bytes,
            references: info.references,
        });
        buffer.extend_from_slice(&frame);
        archives[info.owner].new_chunks += 1;
        archives[info.owner].new_plain += u64::from(info.plain);
        archives[info.owner].new_stored += u64::from(meta.stored_bytes);
    }
    if !buffer.is_empty() {
        items[0].spool.check_reserve(buffer.len() as u64)?;
        queue_pack(
            worker, store, buffer, packed, &mut uploads, &mut packs,
            &mut timings, concurrency, checksum_verified,
        ).await?;
    }
    drain_packs(&mut uploads, &mut packs, &mut timings).await?;
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    let existing_ids: Vec<_> = ordered
        .iter()
        .filter(|id| existing.contains_key(id))
        .copied()
        .collect();
    for batch in existing_ids.chunks(LOOKUP_BATCH) {
        let mut query: QueryBuilder<MySql> = QueryBuilder::new(
            "UPDATE ow_dedup_chunks SET reference_count=reference_count+CASE digest ",
        );
        for id in batch {
            query
                .push("WHEN ")
                .push_bind(id.0.to_vec())
                .push(" THEN ")
                .push_bind(chunks[id].references)
                .push(" ");
        }
        query.push("ELSE 0 END WHERE digest IN (");
        let mut list = query.separated(",");
        for id in batch {
            list.push_bind(id.0.to_vec());
        }
        list.push_unseparated(")");
        if query.build().execute(&mut *tx).await?.rows_affected() != batch.len() as u64 {
            anyhow::bail!("existing chunk disappeared");
        }
    }
    for pack in &packs {
        for batch in pack.chunks.chunks(LOOKUP_BATCH) {
            let mut query: QueryBuilder<MySql> = QueryBuilder::new("INSERT INTO ow_dedup_chunks (digest,plain_bytes,pack_id,pack_offset,stored_bytes,reference_count) ");
            query.push_values(batch, |mut row, chunk| {
                row.push_bind(chunk.id.0.to_vec())
                    .push_bind(chunk.plain)
                    .push_bind(pack.id.to_vec())
                    .push_bind(chunk.offset)
                    .push_bind(chunk.stored)
                    .push_bind(chunk.references);
            });
            query.build().execute(&mut *tx).await?;
        }
        if sqlx::query("UPDATE ow_dedup_packs SET state='committed',verification_method=? WHERE id=? AND state='pending'")
            .bind(pack.verification_method)
            .bind(pack.id.to_vec())
            .execute(&mut *tx)
            .await?
            .rows_affected()
            != 1
        {
            anyhow::bail!("pending pack disappeared");
        }
    }
    let batch_id = *uuid::Uuid::new_v4().as_bytes();
    sqlx::query("INSERT INTO ow_dedup_batches (id,archives,packs,new_chunks,new_stored_bytes,s3_put_ms,s3_verify_ms) VALUES (?,?,?,?,?,?,?)")
        .bind(batch_id.to_vec()).bind(items.len() as u32).bind(packs.len() as u32)
        .bind(archives.iter().map(|s| s.new_chunks).sum::<u64>())
        .bind(archives.iter().map(|s| s.new_stored).sum::<u64>())
        .bind(timings.put_ms).bind(timings.verify_ms).execute(&mut *tx).await?;
    for (item, stats) in items.iter().zip(&archives) {
        sqlx::query("INSERT INTO ow_dedup_archives (object_key,source_sha256,manifest,attributes,source_bytes,logical_bytes,file_count,chunk_occurrences,distinct_chunks,new_chunks,new_plain_bytes,new_stored_bytes) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)")
            .bind(item.job.object_key.as_bytes()).bind(item.source_sha256.to_vec()).bind(&stats.blob).bind(item.job.attributes.to_string())
            .bind(item.source_bytes).bind(stats.logical).bind((item.manifest.files.len()+item.manifest.symlinks.len()) as u64)
            .bind(stats.occurrences).bind(stats.distinct).bind(stats.new_chunks).bind(stats.new_plain).bind(stats.new_stored)
            .execute(&mut *tx).await?;
        sqlx::query("INSERT INTO ow_dedup_ingest_metrics (object_key,job_id,hash_ms,prepare_ms,source_read_bytes,source_read_calls,source_seek_calls,staged_bytes,staged_chunks,manifest_bytes,s3_put_ms,s3_verify_ms) VALUES (?,?,?,?,?,?,?,?,?,?,0,0)")
            .bind(item.job.object_key.as_bytes()).bind(&item.job.id).bind(item.metrics.hash_ms).bind(item.metrics.prepare_ms)
            .bind(item.metrics.source_read_bytes).bind(item.metrics.source_read_calls).bind(item.metrics.source_seek_calls)
            .bind(item.spool.bytes()).bind(item.spool.chunks().len() as u64).bind(stats.blob.len() as u64).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO ow_dedup_lookup_metrics (object_key,batches,checked_chunks,existing_chunks,existing_plain_bytes,lookup_ms) VALUES (?,?,?,?,?,?)")
            .bind(item.job.object_key.as_bytes()).bind(item.metrics.lookup.batches).bind(item.metrics.lookup.chunks)
            .bind(item.metrics.lookup.existing_chunks).bind(item.metrics.lookup.existing_plain_bytes).bind(item.metrics.lookup.elapsed_ms).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO ow_dedup_batch_items (object_key,batch_id,batch_reused_chunks,batch_reused_plain_bytes) VALUES (?,?,?,?)")
            .bind(item.job.object_key.as_bytes()).bind(batch_id.to_vec()).bind(stats.batch_reused_chunks).bind(stats.batch_reused_plain).execute(&mut *tx).await?;
        if sqlx::query("UPDATE ow_dedup_jobs SET status='complete',finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running'")
            .bind(&item.job.id).execute(&mut *tx).await?.rows_affected() != 1 {
            anyhow::bail!("batch job is not running");
        }
        sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='complete',a.finished_at=CURRENT_TIMESTAMP(6) WHERE j.id=? AND a.status='running'")
            .bind(&item.job.id).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(())
}

type PendingPacks<'a> = FuturesUnordered<BoxFuture<'a, anyhow::Result<(NewPack, UploadTimings)>>>;

fn collect_pack(result: anyhow::Result<(NewPack, UploadTimings)>, packs: &mut Vec<NewPack>, timings: &mut UploadTimings) -> anyhow::Result<()> {
    let (pack, item) = result?;
    timings.put_ms = timings.put_ms.saturating_add(item.put_ms);
    timings.verify_ms = timings.verify_ms.saturating_add(item.verify_ms);
    packs.push(pack);
    Ok(())
}

async fn drain_packs(uploads: &mut PendingPacks<'_>, packs: &mut Vec<NewPack>, timings: &mut UploadTimings) -> anyhow::Result<()> {
    while let Some(result) = uploads.next().await {
        collect_pack(result, packs, timings)?;
    }
    Ok(())
}

async fn queue_pack<'a>(
    worker: &mut Worker,
    store: &'a dyn ObjectStore,
    data: Vec<u8>,
    chunks: Vec<NewChunk>,
    uploads: &mut PendingPacks<'a>,
    packs: &mut Vec<NewPack>,
    timings: &mut UploadTimings,
    concurrency: usize,
    checksum_verified: bool,
) -> anyhow::Result<()> {
    worker.assert_lock().await?;
    let id = *uuid::Uuid::new_v4().as_bytes();
    let key = format!("packs/{}", uuid::Uuid::from_bytes(id));
    let hash = Sha256::digest(&data).to_vec();
    sqlx::query("INSERT INTO ow_dedup_packs (id,s3_key,state,stored_bytes,frame_count,sha256) VALUES (?,?,'pending',?,?,?)")
        .bind(id.to_vec()).bind(key.as_bytes()).bind(data.len() as u64).bind(chunks.len() as u64).bind(&hash)
        .execute(&mut *worker.connection).await?;
    uploads.push(Box::pin(upload_registered_pack(store, data, chunks, id, key, hash, checksum_verified)));
    if uploads.len() >= concurrency {
        collect_pack(uploads.next().await.expect("registered upload"), packs, timings)?;
    }
    Ok(())
}

async fn upload_registered_pack(
    store: &dyn ObjectStore,
    data: Vec<u8>,
    chunks: Vec<NewChunk>,
    id: [u8; 16],
    key: String,
    hash: Vec<u8>,
    checksum_verified: bool,
) -> anyhow::Result<(NewPack, UploadTimings)> {
    let mut timings = UploadTimings::default();
    let path = Path::from(key);
    let started = Instant::now();
    let put_result = store
        .put_opts(
            &path,
            Bytes::from(data).into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await;
    timings.put_ms = timings.put_ms.saturating_add(elapsed_ms(started));
    // Sample one out of 16 UUID-selected packs for independent readback.
    // Always read back after an ambiguous PUT because Bucket.ru does not
    // expose the stored SHA-256 through HEAD metadata.
    let sample = id[0] & 15 == 0;
    if put_result.is_ok() && checksum_verified && !sample {
        return Ok((NewPack { id, chunks, verification_method: "checksum" }, timings));
    }
    let method = if put_result.is_err() { "readback_recovered" }
        else if checksum_verified { "checksum_sample" }
        else { "readback" };
    let started = Instant::now();
    // A provider can persist a PUT and lose its response. A conditional retry
    // may then report "already exists" even though our exact bytes are there.
    // Read back and verify the immutable object before treating that as failure.
    let recovered = async { store.get(&path).await?.bytes().await }.await;
    timings.verify_ms = timings.verify_ms.saturating_add(elapsed_ms(started));
    let recovered = match (put_result, recovered) {
        (_, Ok(bytes)) => bytes,
        (Err(put_error), Err(_)) => return Err(put_error.into()),
        (Ok(_), Err(read_error)) => return Err(read_error.into()),
    };
    if Sha256::digest(&recovered).as_slice() != hash {
        anyhow::bail!("S3 pack verification failed");
    }
    Ok((NewPack { id, chunks, verification_method: method }, timings))
}

#[cfg(test)]
mod manifest_limit_tests {
    use super::*;
    use crate::dedup_experimental::{
        ArchiveFile, ChunkRef, FileManifest, SourceFileMetrics, TextSketch,
    };

    #[tokio::test]
    async fn checksum_mode_samples_and_recovers_ambiguous_puts() {
        use object_store::{memory::InMemory, throttle::{ThrottleConfig, ThrottledStore}};
        let store = ThrottledStore::new(InMemory::new(), ThrottleConfig {
            wait_get_per_call: std::time::Duration::from_millis(100), ..Default::default()
        });
        let data = b"payload".to_vec();
        let hash = Sha256::digest(&data).to_vec();
        let mut unsampled = [1u8; 16];
        unsampled[0] = 1;
        let (pack, timings) = upload_registered_pack(&store, data.clone(), vec![], unsampled,
            "packs/checksum".into(), hash.clone(), true).await.unwrap();
        assert_eq!(pack.verification_method, "checksum");
        assert_eq!(timings.verify_ms, 0);
        let sampled = [0u8; 16];
        let (pack, timings) = upload_registered_pack(&store, data.clone(), vec![], sampled,
            "packs/sample".into(), hash.clone(), true).await.unwrap();
        assert_eq!(pack.verification_method, "checksum_sample");
        assert!(timings.verify_ms >= 90);
        // Existing object simulates a persisted PUT whose response was lost:
        // the conditional retry fails, so we must read and compare its bytes.
        let (pack, _) = upload_registered_pack(&store, data.clone(), vec![], unsampled,
            "packs/checksum".into(), hash.clone(), true).await.unwrap();
        assert_eq!(pack.verification_method, "readback_recovered");
        assert!(upload_registered_pack(&store, data, vec![], unsampled,
            "packs/checksum".into(), vec![0; 32], true).await.is_err());
    }

    #[test]
    fn optional_sketch_cannot_reject_an_otherwise_valid_manifest() {
        let manifest = ArchiveManifest {
            version: 3,
            chunker: "fastcdc-2020".into(),
            parameters: [32768, 131072, 524288],
            compression: "zstd-independent-frames".into(),
            new_chunks_compression_level: Some(1),
            files: vec![ArchiveFile {
                content: FileManifest {
                    path: "test.xml".into(),
                    plain_size: 32,
                    chunks: vec![ChunkRef {
                        id: ChunkId([7; 32]),
                        plain_size: 32,
                    }],
                },
                unix_mode: 0o100644,
                zip_datetime: [2026, 12, 3, 0, 0, 0],
                source_metrics: Some(SourceFileMetrics {
                    sha256: [9; 32],
                    zip_compressed_bytes: 20,
                    zip_crc32: 1,
                    zip_method: 8,
                    text_sketch: Some(TextSketch {
                        version: 1,
                        windows: 1,
                        hashes: 123u64.to_le_bytes().to_vec(),
                    }),
                }),
            }],
            directories: vec![],
            directory_metadata: vec![],
            symlinks: vec![],
        };
        let mut reduced = manifest.clone();
        reduced.files[0]
            .source_metrics
            .as_mut()
            .unwrap()
            .text_sketch = None;
        let limit = rmp_serde::to_vec_named(&reduced).unwrap().len();
        assert!(rmp_serde::to_vec_named(&manifest).unwrap().len() > limit);
        let encoded = encode_manifest_bounded(&manifest, limit).unwrap();
        assert_eq!(decode_archive_manifest(&encoded, limit).unwrap(), reduced);
        assert!(encode_manifest_bounded(&manifest, limit - 1).is_err());
    }
}
