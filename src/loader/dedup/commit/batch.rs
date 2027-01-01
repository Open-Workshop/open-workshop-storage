use super::*;

/// Publish multiple archives atomically while packing their new frames
/// together. A failure leaves every job uncommitted; uploaded pending objects
/// are later reclaimed by the normal orphan cleanup.
pub async fn commit_batch(
    worker: &mut Worker,
    store: &dyn ObjectStore,
    items: &mut [BatchItem<'_>],
    pack_limit: usize,
    concurrency: usize,
) -> anyhow::Result<()> {
    for item in items.iter() {
        item.metrics.validate_s3_confirmation()?;
    }
    worker.assert_lock().await?;
    let archives: Vec<_> = items.iter().map(|item| item.manifest).collect();
    let jobs: Vec<_> = items.iter().map(|item| item.job.id.as_str()).collect();
    let checkpoints: Vec<_> = items
        .iter()
        .map(|item| reservation::ArchiveCheckpoint {
            job: item.job,
            manifest: item.manifest,
            source_sha256: item.source_sha256,
            source_bytes: item.source_bytes,
        })
        .collect();
    reservation::ensure_attempts(worker, &checkpoints).await?;
    let existing = reservation::resume(worker, &checkpoints).await?;
    let intent = match existing {
        Some(intent) => intent,
        None => reservation::acquire(worker, &archives, &jobs).await?,
    };
    let saved = if existing.is_some() {
        Ok(())
    } else {
        reservation::record_archives(worker, intent, &checkpoints).await
    };
    let result = match saved {
        Ok(()) => {
            commit_reserved_batch(worker, store, items, pack_limit, concurrency, intent).await
        }
        Err(error) => Err(error),
    };
    if result.is_ok() {
        for item in items.iter_mut() {
            item.spool.release_checkpoint();
        }
    } else if result.as_ref().is_err_and(|e| e.is::<AttemptSuperseded>()) {
        reservation::cancel_empty_unstarted(worker, intent).await;
    } else {
        reservation::cancel_unstarted(worker, intent).await;
    }
    result
}

async fn commit_reserved_batch(
    worker: &mut Worker,
    store: &dyn ObjectStore,
    items: &mut [BatchItem<'_>],
    pack_limit: usize,
    concurrency: usize,
    intent: uuid::Uuid,
) -> anyhow::Result<()> {
    if items.len() < 2
        || items.len() > 64
        || !(1024 * 1024..=128 * 1024 * 1024).contains(&pack_limit)
        || !(1..=16).contains(&concurrency)
    {
        anyhow::bail!("invalid ingest batch limits");
    }
    worker.assert_lock().await?;
    let checksum_verified = items[0].metrics.s3_checksum_verified;
    if items.iter().any(|item| {
        item.metrics.s3_checksum_verified != checksum_verified
            || item.metrics.s3_put_retries_disabled != items[0].metrics.s3_put_retries_disabled
            || item.metrics.s3_confirm_timeout != items[0].metrics.s3_confirm_timeout
            || item.metrics.s3_confirm_interval != items[0].metrics.s3_confirm_interval
    }) {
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
            blob: std::sync::Arc::new(encode_manifest_bounded(item.manifest, MAX_MANIFEST_BYTES)?),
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
                        // A later job may already have restaged a reclaimed frame.
                        if !items[info.owner].spool.chunks().contains_key(&chunk.id)
                            && item.spool.chunks().contains_key(&chunk.id)
                        {
                            info.owner = index;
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
        let mut query: QueryBuilder<MySql> = QueryBuilder::new(
            "SELECT digest,plain_bytes,stored_bytes FROM ow_dedup_chunks WHERE digest IN (",
        );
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
            existing.insert(
                id,
                crate::shared::dedup_response_layout::ChunkSize {
                    plain: row.try_get("plain_bytes")?,
                    stored: row.try_get("stored_bytes")?,
                },
            );
        }
    }
    for (id, info) in &chunks {
        if let Some(size) = existing.get(id) {
            if size.plain != info.plain {
                anyhow::bail!("existing chunk size mismatch");
            }
        } else {
            check_staged_chunk(items[info.owner].spool, id, info.plain)?;
        }
    }
    // Attribute within-batch reuse to each non-owner archive, not to repeated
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
    let resume_metrics = items[0].metrics.clone();
    let mut spools: Vec<&mut Staging> = items.iter_mut().map(|item| &mut *item.spool).collect();
    let mut packs = resume_packs(
        worker,
        store,
        intent,
        &resume_metrics,
        &mut spools,
        pack_limit,
    )
    .await?;
    let mut already_packed = HashSet::new();
    for pack in &packs {
        for chunk in &pack.chunks {
            let info = chunks
                .get(&chunk.id)
                .ok_or_else(|| anyhow::anyhow!("checkpoint pack chunk is absent from the batch"))?;
            if existing.contains_key(&chunk.id)
                || info.plain != chunk.plain
                || info.references != chunk.references
                || !already_packed.insert(chunk.id)
            {
                anyhow::bail!("checkpoint pack does not match the batch manifests");
            }
            archives[info.owner].new_chunks += 1;
            archives[info.owner].new_plain = archives[info.owner]
                .new_plain
                .checked_add(u64::from(chunk.plain))
                .ok_or_else(|| anyhow::anyhow!("checkpoint plain size overflow"))?;
            archives[info.owner].new_stored = archives[info.owner]
                .new_stored
                .checked_add(u64::from(chunk.stored))
                .ok_or_else(|| anyhow::anyhow!("checkpoint stored size overflow"))?;
        }
    }
    // Use the same owner as new_stored_bytes. Other jobs referencing the
    // same frame must never see it (or the rest of the pack) in their totals.
    let mut remaining = vec![0u64; items.len()];
    for id in ordered
        .iter()
        .filter(|id| !existing.contains_key(id) && !already_packed.contains(id))
    {
        let owner = chunks[id].owner;
        remaining[owner] += u64::from(items[owner].spool.chunks()[id].stored_bytes);
    }
    let writes: Vec<_> = items
        .iter()
        .enumerate()
        .map(|(i, item)| {
            item.metrics
                .writes
                .begin(archives[i].new_stored, remaining[i]);
            item.metrics.writes.clone()
        })
        .collect();
    let mut uploads = PendingPacks::new(|pack| {
        let mut amounts = [0u64; 64];
        for chunk in &pack.chunks {
            amounts[chunks[&chunk.id].owner] += u64::from(chunk.stored);
        }
        for (writer, bytes) in writes.iter().zip(amounts) {
            if bytes > 0 {
                writer.confirm(bytes);
            }
        }
    });
    let mut buffer = Vec::new();
    let mut packed = Vec::new();
    let mut timings = UploadTimings::default();
    for id in ordered
        .iter()
        .filter(|id| !existing.contains_key(id) && !already_packed.contains(id))
    {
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
                items[0].metrics.s3_put_retries_disabled,
                intent,
                items[0].metrics.s3_confirm_timeout,
                items[0].metrics.s3_confirm_interval,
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
            worker,
            store,
            buffer,
            packed,
            &mut uploads,
            &mut packs,
            &mut timings,
            concurrency,
            checksum_verified,
            items[0].metrics.s3_put_retries_disabled,
            intent,
            items[0].metrics.s3_confirm_timeout,
            items[0].metrics.s3_confirm_interval,
        )
        .await?;
    }
    drain_packs(&mut uploads, &mut packs, &mut timings).await?;
    drop(uploads);
    if !packs.is_empty() {
        crate::loader::dedup::queue::operation_locks::mark_s3_complete(&worker.pool, intent)
            .await?;
    }
    let mut response_sizes = existing.clone();
    for pack in &packs {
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
    let response_sizes = std::sync::Arc::new(response_sizes);
    let mut layouts = Vec::with_capacity(items.len());
    for (item, stats) in items.iter().zip(&archives) {
        let manifest = item.manifest.clone();
        let blob = stats.blob.clone();
        let sizes = response_sizes.clone();
        let settings = item.metrics.response_layout;
        layouts.push(
            tokio::task::spawn_blocking(move || {
                let layout = crate::shared::dedup_response_layout::build(
                    &manifest,
                    &sizes,
                    settings.checkpoint_interval,
                    settings.max_checkpoints,
                    settings.max_range_bytes,
                )?;
                crate::shared::dedup_layout_store::prepare(
                    &blob,
                    &layout,
                    crate::shared::dedup_response_layout::torrent_bytes(&manifest, &sizes)?,
                    settings.max_bytes,
                    settings.max_checkpoints,
                )
            })
            .await??,
        );
    }
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    crate::loader::dedup::queue::operation_locks::lock_for_commit(&mut tx, intent).await?;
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
        if sqlx::query("UPDATE ow_dedup_packs SET state='committed',verification_method=? WHERE id=? AND state='uploaded'")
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
    for ((item, stats), layout) in items.iter().zip(&archives).zip(&layouts) {
        sqlx::query("INSERT INTO ow_dedup_archives (object_key,source_sha256,manifest,attributes,source_bytes,logical_bytes,file_count,chunk_occurrences,distinct_chunks,new_chunks,new_plain_bytes,new_stored_bytes) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)")
            .bind(item.job.object_key.as_bytes()).bind(item.source_sha256.to_vec()).bind(stats.blob.as_slice()).bind(item.job.attributes.to_string())
            .bind(item.source_bytes).bind(stats.logical).bind((item.manifest.files.len()+item.manifest.symlinks.len()) as u64)
            .bind(stats.occurrences).bind(stats.distinct).bind(stats.new_chunks).bind(stats.new_plain).bind(stats.new_stored)
            .execute(&mut *tx).await?;
        crate::shared::dedup_layout_store::insert(&mut tx, &item.job.object_key, layout).await?;
        sqlx::query("INSERT INTO ow_dedup_ingest_metrics (object_key,job_id,hash_ms,prepare_ms,source_read_bytes,source_read_calls,source_seek_calls,staged_bytes,staged_chunks,manifest_bytes,s3_put_ms,s3_verify_ms) VALUES (?,?,?,?,?,?,?,?,?,?,0,0)")
            .bind(item.job.object_key.as_bytes()).bind(&item.job.id).bind(item.metrics.hash_ms).bind(item.metrics.prepare_ms)
            .bind(item.metrics.source_read_bytes).bind(item.metrics.source_read_calls).bind(item.metrics.source_seek_calls)
            .bind(item.spool.bytes()).bind(item.spool.chunks().len() as u64).bind(stats.blob.len() as u64).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO ow_dedup_lookup_metrics (object_key,batches,checked_chunks,existing_chunks,existing_plain_bytes,lookup_ms) VALUES (?,?,?,?,?,?)")
            .bind(item.job.object_key.as_bytes()).bind(item.metrics.lookup.batches).bind(item.metrics.lookup.chunks)
            .bind(item.metrics.lookup.existing_chunks).bind(item.metrics.lookup.existing_plain_bytes).bind(item.metrics.lookup.elapsed_ms).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO ow_dedup_batch_items (object_key,batch_id,batch_reused_chunks,batch_reused_plain_bytes) VALUES (?,?,?,?)")
            .bind(item.job.object_key.as_bytes()).bind(batch_id.to_vec()).bind(stats.batch_reused_chunks).bind(stats.batch_reused_plain).execute(&mut *tx).await?;
        crate::loader::dedup::queue::record_result(
            &mut tx,
            &item.job.id,
            &serde_json::json!({
                "version": 1, "kind": "archive", "operation": "ingest",
                "object_key": item.job.object_key, "source_bytes": item.source_bytes,
                "logical_bytes": stats.logical,
                "direct_bytes": layout.direct_bytes(), "torrent_bytes": layout.torrent_bytes(),
                "file_count": item.manifest.files.len() + item.manifest.symlinks.len(),
                "already_present": false
            }),
        )
        .await?;
        if sqlx::query("UPDATE ow_dedup_jobs SET status='complete',finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running' AND attempts=?")
            .bind(&item.job.id).bind(item.job.attempts).execute(&mut *tx).await?.rows_affected() != 1 {
            return Err(AttemptSuperseded.into());
        }
        sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='complete',a.finished_at=CURRENT_TIMESTAMP(6) WHERE j.id=? AND a.status='running'")
            .bind(&item.job.id).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM ow_dedup_prepared_archives WHERE job_id=?")
            .bind(&item.job.id)
            .execute(&mut *tx)
            .await?;
    }
    crate::loader::dedup::queue::operation_locks::finish(&mut tx, intent).await?;
    tx.commit().await?;
    worker.wake_callbacks();
    Ok(())
}
