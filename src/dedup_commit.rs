//! Publish a prepared archive to isolated S3 and MySQL storage.
//! This module is not yet connected to the production loader.
use std::collections::{HashMap, HashSet};

use bytes::Bytes;
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use sha2::{Digest, Sha256};
use sqlx::{Acquire, MySql, QueryBuilder, Row};

use crate::dedup_experimental::{encode_archive_manifest, ArchiveManifest, ChunkId};
use crate::dedup_queue::{Job, Worker};
use crate::dedup_staging::Staging;

const LOOKUP_BATCH: usize = 300;
const MAX_MANIFEST_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone)]
struct NewChunk {
    id: ChunkId,
    plain: u32,
    offset: u64,
    stored: u32,
}
struct NewPack {
    id: [u8; 16],
    chunks: Vec<NewChunk>,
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
) -> anyhow::Result<()> {
    if pack_limit < 1024 * 1024 || pack_limit > 128 * 1024 * 1024 {
        anyhow::bail!("pack size limit must be between 1 and 128 MiB");
    }
    if job.status != "running" {
        anyhow::bail!("job is not running");
    }
    worker.assert_lock().await?;
    let blob = encode_archive_manifest(manifest, MAX_MANIFEST_BYTES)?;
    let old: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT source_sha256 FROM ow_dedup_archives WHERE object_key=?")
            .bind(job.object_key.as_bytes())
            .fetch_optional(&mut *worker.connection)
            .await?;
    if let Some(old) = old {
        if old != source_sha256 {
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
            new_packs.push(
                upload_pack(
                    worker,
                    store,
                    std::mem::take(&mut buffer),
                    std::mem::take(&mut packed),
                )
                .await?,
            );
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
        });
        buffer.extend_from_slice(&frame);
        new_plain += meta.plain_bytes as u64;
        new_stored += meta.stored_bytes as u64;
    }
    if !buffer.is_empty() {
        spool.check_reserve(buffer.len() as u64)?;
        new_packs.push(upload_pack(worker, store, buffer, packed).await?);
    }

    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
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
                    .push_bind(1u64);
            });
            query.build().execute(&mut *tx).await?;
        }
        let result = sqlx::query(
            "UPDATE ow_dedup_packs SET state='committed' WHERE id=? AND state='pending'",
        )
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
    let result = sqlx::query("UPDATE ow_dedup_jobs SET status='complete',finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running'")
        .bind(&job.id).execute(&mut *tx).await?;
    if result.rows_affected() != 1 {
        anyhow::bail!("job is not running");
    }
    tx.commit().await?;
    Ok(())
}

async fn upload_pack(
    worker: &mut Worker,
    store: &dyn ObjectStore,
    data: Vec<u8>,
    chunks: Vec<NewChunk>,
) -> anyhow::Result<NewPack> {
    worker.assert_lock().await?;
    let id = *uuid::Uuid::new_v4().as_bytes();
    let key = format!("packs/{}", uuid::Uuid::from_bytes(id));
    let hash = Sha256::digest(&data).to_vec();
    sqlx::query("INSERT INTO ow_dedup_packs (id,s3_key,state,stored_bytes,frame_count,sha256) VALUES (?,?,'pending',?,?,?)")
        .bind(id.to_vec()).bind(key.as_bytes()).bind(data.len() as u64).bind(chunks.len() as u64).bind(&hash)
        .execute(&mut *worker.connection).await?;
    let path = Path::from(key);
    store
        .put_opts(
            &path,
            Bytes::from(data).into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await?;
    let recovered = store.get(&path).await?.bytes().await?;
    if Sha256::digest(&recovered).as_slice() != hash {
        anyhow::bail!("S3 pack verification failed");
    }
    Ok(NewPack { id, chunks })
}
