use super::*;

struct ExistingArchive {
    source_sha256: Vec<u8>,
    manifest: Vec<u8>,
    source_bytes: u64,
    logical_bytes: u64,
    file_count: u64,
}

/// Immutable pack keys are registered in MySQL before upload. A crash can
/// leave a pending pack, but cannot expose it as a committed archive.
/// Chunks, archive metadata, pack state and job completion are published in
/// one MySQL transaction after all uploads have been read back and verified.
#[expect(
    clippy::too_many_arguments,
    reason = "Keep the existing transaction inputs explicit while preserving the ingestion API"
)]
pub async fn commit_archive(
    worker: &mut Worker,
    store: &dyn ObjectStore,
    job: &Job,
    manifest: &ArchiveManifest,
    source_sha256: [u8; 32],
    source_bytes: u64,
    spool: &mut Staging,
    pack_limit: usize,
    concurrency: usize,
    metrics: &IngestMetrics,
) -> anyhow::Result<()> {
    metrics.validate_s3_confirmation()?;
    worker.assert_lock().await?;
    let checkpoint = reservation::ArchiveCheckpoint {
        job,
        manifest,
        source_sha256,
        source_bytes,
    };
    reservation::ensure_attempts(worker, std::slice::from_ref(&checkpoint)).await?;
    let existing = reservation::resume(worker, std::slice::from_ref(&checkpoint)).await?;
    let intent = match existing {
        Some(intent) => intent,
        None => {
            reservation::acquire(
                worker,
                &[(&job.object_key, manifest, job.operation == "replace")],
                &[&job.id],
            )
            .await?
        }
    };
    let saved = if existing.is_some() {
        Ok(())
    } else {
        reservation::record_archives(worker, intent, &[checkpoint]).await
    };
    let result = match saved {
        Ok(()) => {
            commit_reserved_archive(
                worker,
                store,
                job,
                manifest,
                source_sha256,
                source_bytes,
                spool,
                pack_limit,
                concurrency,
                metrics,
                intent,
            )
            .await
        }
        Err(error) => Err(error),
    };
    if result.is_ok() {
        spool.release_checkpoint();
    } else if result.as_ref().is_err_and(|e| e.is::<AttemptSuperseded>()) {
        reservation::cancel_empty_unstarted(worker, intent).await;
    } else {
        reservation::cancel_unstarted(worker, intent).await;
    }
    result
}

#[expect(
    clippy::too_many_arguments,
    reason = "The intent covers the same explicit archive inputs throughout the operation"
)]
async fn commit_reserved_archive(
    worker: &mut Worker,
    store: &dyn ObjectStore,
    job: &Job,
    manifest: &ArchiveManifest,
    source_sha256: [u8; 32],
    source_bytes: u64,
    spool: &mut Staging,
    pack_limit: usize,
    concurrency: usize,
    metrics: &IngestMetrics,
    intent: uuid::Uuid,
) -> anyhow::Result<()> {
    if !(1024 * 1024..=128 * 1024 * 1024).contains(&pack_limit) {
        anyhow::bail!("pack size limit must be between 1 and 128 MiB");
    }
    if !(1..=16).contains(&concurrency) {
        anyhow::bail!("invalid pack upload concurrency");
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
    let blob = std::sync::Arc::new(encode_manifest_bounded(manifest, MAX_MANIFEST_BYTES)?);
    let manifest_bytes = blob.len() as u64;
    let old: Option<ExistingArchive> =
        sqlx::query("SELECT source_sha256,manifest,source_bytes,logical_bytes,file_count FROM ow_dedup_archives WHERE object_key=?")
            .bind(job.object_key.as_bytes())
            .fetch_optional(&mut *worker.connection)
            .await?
            .map(|row| -> Result<_, sqlx::Error> {
                Ok(ExistingArchive {
                    source_sha256: row.try_get("source_sha256")?,
                    manifest: row.try_get("manifest")?,
                    source_bytes: row.try_get("source_bytes")?,
                    logical_bytes: row.try_get("logical_bytes")?,
                    file_count: row.try_get("file_count")?,
                })
            })
            .transpose()?;
    if job.operation == "replace" {
        if old.is_none() {
            anyhow::bail!("cannot replace an absent archive");
        }
    } else if let Some(old) = &old {
        if old.source_sha256.as_slice() != source_sha256 {
            anyhow::bail!("object key already exists with a different source");
        }
        let (direct_bytes, torrent_bytes): (u64, u64) = sqlx::query_as(
            "SELECT total_bytes,torrent_bytes FROM ow_dedup_archive_layout WHERE object_key=? AND torrent_bytes IS NOT NULL"
        ).bind(job.object_key.as_bytes()).fetch_one(&mut *worker.connection).await?;
        worker
            .finish_with_result(
                &job.id,
                job.attempts,
                &serde_json::json!({
                    "version": 1, "kind": "archive", "operation": "ingest",
                "object_key": job.object_key, "source_bytes": old.source_bytes,
                "logical_bytes": old.logical_bytes, "direct_bytes": direct_bytes, "torrent_bytes": torrent_bytes, "file_count": old.file_count, "already_present": true
                }),
            )
            .await?;
        crate::loader::dedup::queue::operation_locks::cancel(&worker.pool, intent).await?;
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
    let mut existing: HashMap<ChunkId, crate::shared::dedup_response_layout::ChunkSize> =
        HashMap::new();
    for batch in ordered.chunks(LOOKUP_BATCH) {
        let mut q: QueryBuilder<MySql> = QueryBuilder::new(
            "SELECT digest,plain_bytes,stored_bytes FROM ow_dedup_chunks WHERE digest IN (",
        );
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
            existing.insert(
                ChunkId(digest),
                crate::shared::dedup_response_layout::ChunkSize {
                    plain: row.try_get("plain_bytes")?,
                    stored: row.try_get("stored_bytes")?,
                },
            );
        }
    }
    for file in &manifest.files {
        for chunk in &file.content.chunks {
            if let Some(size) = existing.get(&chunk.id) {
                if size.plain != chunk.plain_size {
                    anyhow::bail!("existing chunk size mismatch");
                }
            } else if spool.chunks().get(&chunk.id).map(|x| x.plain_bytes) != Some(chunk.plain_size)
            {
                anyhow::bail!("missing or mismatched staged chunk");
            }
        }
    }
    let mut new_packs =
        resume_packs(worker, store, intent, metrics, &mut [spool], pack_limit).await?;
    let mut already_packed = HashSet::new();
    let expected_sizes: HashMap<_, _> = manifest
        .files
        .iter()
        .flat_map(|file| {
            file.content
                .chunks
                .iter()
                .map(|chunk| (chunk.id, chunk.plain_size))
        })
        .collect();
    let mut new_plain = 0u64;
    let mut new_stored = 0u64;
    for pack in &new_packs {
        for chunk in &pack.chunks {
            if expected_sizes.get(&chunk.id) != Some(&chunk.plain)
                || existing.contains_key(&chunk.id)
                || chunk.references != 1
                || !already_packed.insert(chunk.id)
            {
                anyhow::bail!("checkpoint pack does not match the archive manifest");
            }
            new_plain = new_plain
                .checked_add(u64::from(chunk.plain))
                .ok_or_else(|| anyhow::anyhow!("checkpoint plain size overflow"))?;
            new_stored = new_stored
                .checked_add(u64::from(chunk.stored))
                .ok_or_else(|| anyhow::anyhow!("checkpoint stored size overflow"))?;
        }
    }
    let mut timings = UploadTimings::default();
    let mut uploads = FuturesUnordered::new();
    let mut buffer = Vec::new();
    let mut packed = Vec::new();
    for id in ordered
        .iter()
        .filter(|id| !existing.contains_key(id) && !already_packed.contains(id))
    {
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
                metrics.s3_put_retries_disabled,
                intent,
                metrics.s3_confirm_timeout,
                metrics.s3_confirm_interval,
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
            worker,
            store,
            buffer,
            packed,
            &mut uploads,
            &mut new_packs,
            &mut timings,
            concurrency,
            metrics.s3_checksum_verified,
            metrics.s3_put_retries_disabled,
            intent,
            metrics.s3_confirm_timeout,
            metrics.s3_confirm_interval,
        )
        .await?;
    }
    drain_packs(
        &worker.pool,
        intent,
        &mut uploads,
        &mut new_packs,
        &mut timings,
    )
    .await?;
    if !new_packs.is_empty() {
        crate::loader::dedup::queue::operation_locks::mark_s3_complete(&worker.pool, intent)
            .await?;
    }

    let mut response_sizes = existing.clone();
    for pack in &new_packs {
        for chunk in &pack.chunks {
            response_sizes.insert(
                chunk.id,
                crate::shared::dedup_response_layout::ChunkSize {
                    plain: chunk.plain,
                    stored: chunk.stored,
                },
            );
        }
    }
    let layout_manifest = manifest.clone();
    let layout_blob = blob.clone();
    let layout_settings = metrics.response_layout;
    let layout = tokio::task::spawn_blocking(move || {
        let layout = crate::shared::dedup_response_layout::build(
            &layout_manifest,
            &response_sizes,
            layout_settings.checkpoint_interval,
            layout_settings.max_checkpoints,
            layout_settings.max_range_bytes,
        )?;
        crate::shared::dedup_layout_store::prepare(
            &layout_blob,
            &layout,
            crate::shared::dedup_response_layout::torrent_bytes(&layout_manifest, &response_sizes)?,
            layout_settings.max_bytes,
            layout_settings.max_checkpoints,
        )
    })
    .await??;

    worker.assert_lock().await?;
    if job.operation == "replace" {
        let mut retirement = worker.pool.begin().await?;
        crate::shared::manifest_readers::mark_retiring(&mut retirement, &job.object_key, &job.id)
            .await?;
        retirement.commit().await?;
    }
    let mut tx = worker.connection.begin().await?;
    crate::loader::dedup::queue::operation_locks::lock_for_commit(&mut tx, intent).await?;
    if job.operation == "replace" {
        let current: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT manifest FROM ow_dedup_archives WHERE object_key=? FOR UPDATE",
        )
        .bind(job.object_key.as_bytes())
        .fetch_optional(&mut *tx)
        .await?;
        let previous = &old
            .as_ref()
            .expect("replacement precondition checked")
            .manifest;
        if current.as_deref() != Some(previous.as_slice()) {
            anyhow::bail!("archive changed before replacement commit");
        }
        if crate::shared::manifest_readers::readers_remain(&mut tx, &job.object_key).await? {
            return Err(ReservationBusy.into());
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
            "UPDATE ow_dedup_packs SET state='committed',verification_method=? WHERE id=? AND state='uploaded'",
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
        .bind(job.object_key.as_bytes()).bind(source_sha256.to_vec()).bind(blob.as_slice()).bind(job.attributes.to_string())
        .bind(source_bytes).bind(logical).bind((manifest.files.len() + manifest.symlinks.len()) as u64).bind(occurrences)
        .bind(ordered.len() as u64).bind((ordered.len()-existing.len()) as u64).bind(new_plain).bind(new_stored)
        .execute(&mut *tx).await?;
    crate::shared::dedup_layout_store::insert(&mut tx, &job.object_key, &layout).await?;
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
    crate::loader::dedup::queue::record_result(
        &mut tx,
        &job.id,
        &serde_json::json!({
            "version": 1, "kind": "archive", "operation": job.operation,
            "object_key": job.object_key, "source_bytes": source_bytes,
            "logical_bytes": logical, "direct_bytes": layout.direct_bytes(), "torrent_bytes": layout.torrent_bytes(), "file_count": manifest.files.len() + manifest.symlinks.len(),
            "already_present": false
        }),
    )
    .await?;
    let result = sqlx::query("UPDATE ow_dedup_jobs SET status='complete',finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running' AND attempts=?")
        .bind(&job.id).bind(job.attempts).execute(&mut *tx).await?;
    if result.rows_affected() != 1 {
        return Err(AttemptSuperseded.into());
    }
    sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='complete',a.finished_at=CURRENT_TIMESTAMP(6) WHERE j.id=? AND a.status='running'")
        .bind(&job.id).execute(&mut *tx).await?;
    sqlx::query("DELETE FROM ow_dedup_prepared_archives WHERE job_id=?")
        .bind(&job.id)
        .execute(&mut *tx)
        .await?;
    crate::loader::dedup::queue::operation_locks::finish(&mut tx, intent).await?;
    tx.commit().await?;
    Ok(())
}
