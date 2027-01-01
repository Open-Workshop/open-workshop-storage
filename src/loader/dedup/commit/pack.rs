use super::*;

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
    let rows = sqlx::query("SELECT p.id,p.s3_key FROM ow_dedup_packs p WHERE p.state='pending' AND p.created_at<=DATE_SUB(CURRENT_TIMESTAMP(6),INTERVAL ? SECOND) AND NOT EXISTS (SELECT 1 FROM ow_dedup_chunks c WHERE c.pack_id=p.id) AND NOT EXISTS (SELECT 1 FROM ow_dedup_operation_packs a WHERE a.pack_id=p.id) ORDER BY p.created_at LIMIT ?")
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
        // A pending pack can be adopted by a recovering operation after the
        // initial scan. Reserve it and recheck before touching S3.
        let intent = uuid::Uuid::new_v4();
        if !crate::loader::dedup::queue::operation_locks::try_reserve(
            &worker.pool,
            intent,
            &[crate::loader::dedup::queue::operation_locks::Resource::Pack(*id.as_bytes())],
        )
        .await?
        {
            continue;
        }
        let eligible: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_packs p WHERE p.id=? AND p.state='pending' AND p.created_at<=DATE_SUB(CURRENT_TIMESTAMP(6),INTERVAL ? SECOND) AND NOT EXISTS (SELECT 1 FROM ow_dedup_chunks c WHERE c.pack_id=p.id) AND NOT EXISTS (SELECT 1 FROM ow_dedup_operation_packs a WHERE a.pack_id=p.id)")
            .bind(id.as_bytes().to_vec()).bind(grace_seconds).fetch_one(&mut *worker.connection).await?;
        if eligible != 1 {
            crate::loader::dedup::queue::operation_locks::cancel(&worker.pool, intent).await?;
            continue;
        }
        crate::loader::dedup::queue::operation_locks::mark_s3_pending(&worker.pool, intent).await?;
        match store.delete(&Path::from(key)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        crate::loader::dedup::queue::operation_locks::mark_s3_complete(&worker.pool, intent)
            .await?;
        // Keep the row unless it is still pending and still unreferenced.
        let mut tx = worker.connection.begin().await?;
        crate::loader::dedup::queue::operation_locks::lock_for_commit(&mut tx, intent).await?;
        let result = sqlx::query("DELETE FROM ow_dedup_packs WHERE id=? AND state='pending' AND NOT EXISTS (SELECT 1 FROM ow_dedup_chunks c WHERE c.pack_id=ow_dedup_packs.id) AND NOT EXISTS (SELECT 1 FROM ow_dedup_operation_packs a WHERE a.pack_id=ow_dedup_packs.id)")
            .bind(id.as_bytes().to_vec()).execute(&mut *tx).await?;
        if result.rows_affected() != 1 {
            anyhow::bail!("pending pack state changed during cleanup");
        }
        crate::loader::dedup::queue::operation_locks::finish(&mut tx, intent).await?;
        tx.commit().await?;
        removed += 1;
    }
    Ok(removed)
}

pub(super) struct PendingPacks<'a> {
    tasks: FuturesUnordered<BoxFuture<'a, anyhow::Result<(NewPack, UploadTimings)>>>,
    verified: Box<dyn Fn(&NewPack) + Send + Sync + 'a>,
}

impl<'a> PendingPacks<'a> {
    pub(super) fn new(verified: impl Fn(&NewPack) + Send + Sync + 'a) -> Self {
        Self {
            tasks: FuturesUnordered::new(),
            verified: Box::new(verified),
        }
    }
}

fn collect_pack(
    uploads: &PendingPacks<'_>,
    result: anyhow::Result<(NewPack, UploadTimings)>,
    packs: &mut Vec<NewPack>,
    timings: &mut UploadTimings,
) -> anyhow::Result<()> {
    let (pack, item) = result?;
    (uploads.verified)(&pack);
    timings.put_ms = timings.put_ms.saturating_add(item.put_ms);
    timings.verify_ms = timings.verify_ms.saturating_add(item.verify_ms);
    packs.push(pack);
    Ok(())
}

pub(super) async fn drain_packs(
    uploads: &mut PendingPacks<'_>,
    packs: &mut Vec<NewPack>,
    timings: &mut UploadTimings,
) -> anyhow::Result<()> {
    let mut first_error = None;
    while let Some(result) = uploads.tasks.next().await {
        if let Err(error) = collect_pack(uploads, result, packs, timings) {
            if first_error.is_none() || error.is::<PackOutcomeUnknown>() {
                first_error = Some(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Keep the existing transaction inputs explicit while preserving the ingestion API"
)]
pub(super) async fn queue_pack<'a>(
    worker: &mut Worker,
    store: &'a dyn ObjectStore,
    data: Vec<u8>,
    chunks: Vec<NewChunk>,
    uploads: &mut PendingPacks<'a>,
    packs: &mut Vec<NewPack>,
    timings: &mut UploadTimings,
    concurrency: usize,
    checksum_verified: bool,
    put_retries_disabled: bool,
    intent: uuid::Uuid,
    confirm_timeout: std::time::Duration,
    confirm_interval: std::time::Duration,
) -> anyhow::Result<()> {
    worker.assert_lock().await?;
    let id = *uuid::Uuid::new_v4().as_bytes();
    let key = format!("packs/{}", uuid::Uuid::from_bytes(id));
    let hash = Sha256::digest(&data).to_vec();
    let mut tx = worker.connection.begin().await?;
    sqlx::query("INSERT INTO ow_dedup_packs (id,s3_key,state,stored_bytes,frame_count,sha256) VALUES (?,?,'pending',?,?,?)")
        .bind(id.to_vec()).bind(key.as_bytes()).bind(data.len() as u64).bind(chunks.len() as u64).bind(&hash)
        .execute(&mut *tx).await?;
    let frames: Vec<_> = chunks
        .iter()
        .map(
            |chunk| crate::loader::dedup::queue::operation_locks::PackChunk {
                digest: chunk.id.0,
                plain_bytes: chunk.plain,
                offset: chunk.offset,
                stored_bytes: chunk.stored,
                references: chunk.references,
            },
        )
        .collect();
    crate::loader::dedup::queue::operation_locks::register_new_pack(
        &mut tx,
        intent,
        uuid::Uuid::from_bytes(id),
        &frames,
    )
    .await?;
    tx.commit().await?;
    uploads.tasks.push(Box::pin(send_registered_pack(
        worker.pool.clone(),
        intent,
        store,
        data,
        chunks,
        id,
        key,
        hash,
        checksum_verified,
        put_retries_disabled,
        confirm_timeout,
        confirm_interval,
    )));
    if uploads.tasks.len() >= concurrency {
        let Some(result) = uploads.tasks.next().await else {
            anyhow::bail!("missing registered upload");
        };
        let completed = collect_pack(uploads, result, packs, timings);
        if let Err(error) = completed {
            // Let already-started PUTs resolve and record their outcomes.
            // Dropping them here would turn known outcomes into ambiguous ones.
            if let Err(other) = drain_packs(uploads, packs, timings).await {
                tracing::warn!(%other, "another in-flight pack also failed");
                if other.is::<PackOutcomeUnknown>() {
                    return Err(other);
                }
            }
            return Err(error);
        }
    }
    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error("the last S3 connection attempt was refused: {0}")]
struct PackNotSent(#[source] object_store::Error);

#[derive(Debug, thiserror::Error)]
#[error("S3 outcome for pack {pack} is still unknown")]
pub(crate) struct PackOutcomeUnknown {
    pack: uuid::Uuid,
}

fn connection_refused(error: &object_store::Error) -> bool {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = source {
        if current
            .downcast_ref::<std::io::Error>()
            .is_some_and(|e| e.kind() == std::io::ErrorKind::ConnectionRefused)
        {
            return true;
        }
        source = current.source();
    }
    false
}

#[expect(
    clippy::too_many_arguments,
    reason = "The immutable pack and its durable intent must travel together"
)]
async fn send_registered_pack(
    pool: sqlx::MySqlPool,
    intent: uuid::Uuid,
    store: &dyn ObjectStore,
    data: Vec<u8>,
    chunks: Vec<NewChunk>,
    id: [u8; 16],
    key: String,
    hash: Vec<u8>,
    checksum_verified: bool,
    put_retries_disabled: bool,
    confirm_timeout: std::time::Duration,
    confirm_interval: std::time::Duration,
) -> anyhow::Result<(NewPack, UploadTimings)> {
    let pack_id = uuid::Uuid::from_bytes(id);
    crate::loader::dedup::queue::operation_locks::mark_pack_sending(&pool, intent, pack_id).await?;
    let result = upload_registered_pack(
        store,
        data,
        chunks,
        id,
        key,
        hash,
        checksum_verified,
        confirm_timeout,
        confirm_interval,
    )
    .await;
    // A sibling in FuturesUnordered may be holding the last pool connection.
    // Finish all DB work inside the future so polling never stops while we
    // wait for a connection that only another pending pack can release.
    if let Ok((pack, _)) = &result {
        crate::loader::dedup::queue::operation_locks::mark_pack_verified(
            &pool,
            intent,
            pack_id,
            pack.verification_method,
        )
        .await?;
    } else if put_retries_disabled && result.as_ref().is_err_and(|e| e.is::<PackNotSent>()) {
        crate::loader::dedup::queue::operation_locks::mark_pack_unsent(&pool, intent, pack_id)
            .await?;
    } else if result.as_ref().is_err_and(|e| e.is::<PackNotSent>()) {
        // A client with internal retries may have sent an earlier attempt.
        return Err(PackOutcomeUnknown { pack: pack_id }.into());
    }
    result
}

#[expect(
    clippy::too_many_arguments,
    reason = "The complete immutable pack and its explicit confirmation policy travel together"
)]
pub(super) async fn upload_registered_pack(
    store: &dyn ObjectStore,
    data: Vec<u8>,
    chunks: Vec<NewChunk>,
    id: [u8; 16],
    key: String,
    hash: Vec<u8>,
    checksum_verified: bool,
    confirm_timeout: std::time::Duration,
    confirm_interval: std::time::Duration,
) -> anyhow::Result<(NewPack, UploadTimings)> {
    upload_registered_pack_with_mode(
        store,
        data,
        chunks,
        id,
        key,
        hash,
        checksum_verified,
        confirm_timeout,
        confirm_interval,
        PutMode::Create,
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "The complete immutable pack and its explicit confirmation policy travel together"
)]
async fn upload_registered_pack_with_mode(
    store: &dyn ObjectStore,
    data: Vec<u8>,
    chunks: Vec<NewChunk>,
    id: [u8; 16],
    key: String,
    hash: Vec<u8>,
    checksum_verified: bool,
    confirm_timeout: std::time::Duration,
    confirm_interval: std::time::Duration,
    mode: PutMode,
) -> anyhow::Result<(NewPack, UploadTimings)> {
    if confirm_timeout.is_zero() || confirm_interval.is_zero() || confirm_interval > confirm_timeout
    {
        anyhow::bail!("invalid S3 confirmation policy");
    }
    let mut timings = UploadTimings::default();
    let path = Path::from(key);
    let expected_size = data.len() as u64;
    let started = Instant::now();
    let put_result = store
        .put_opts(
            &path,
            Bytes::from(data).into(),
            PutOptions {
                mode,
                ..Default::default()
            },
        )
        .await;
    if let Err(error) = &put_result {
        if connection_refused(error) {
            return Err(PackNotSent(
                put_result
                    .err()
                    .ok_or_else(|| anyhow::anyhow!("missing connection error"))?,
            )
            .into());
        }
    }
    timings.put_ms = timings.put_ms.saturating_add(elapsed_ms(started));
    // Sample one out of 16 UUID-selected packs for independent readback.
    // Always read back after an ambiguous PUT because Bucket.ru does not
    // expose the stored SHA-256 through HEAD metadata.
    let sample = id[0] & 15 == 0;
    if put_result.is_ok() && checksum_verified && !sample {
        return Ok((
            NewPack {
                id,
                chunks,
                verification_method: "checksum",
            },
            timings,
        ));
    }
    let method = if put_result.is_err() {
        "readback_recovered"
    } else if checksum_verified {
        "checksum_sample"
    } else {
        "readback"
    };
    let started = Instant::now();
    let recovered = if put_result.is_err() {
        // A missing object does not tell us whether the original PUT is still
        // running. Probe once and return the worker to the queue; subsequent
        // checks are scheduled without issuing another PUT.
        probe_existing_pack(store, &path, expected_size, &hash, confirm_timeout).await
    } else {
        // A successful PUT can be read back until the configured deadline.
        confirm_existing_pack(
            store,
            &path,
            expected_size,
            &hash,
            confirm_timeout,
            confirm_interval,
        )
        .await
    };
    timings.verify_ms = timings.verify_ms.saturating_add(elapsed_ms(started));
    match (put_result, recovered) {
        (_, Ok(())) => {}
        (_, Err(error)) if error.is::<PackIntegrityError>() => return Err(error),
        (Err(put_error), Err(error)) => {
            tracing::warn!(pack_id=%uuid::Uuid::from_bytes(id), %put_error, %error, "pack outcome requires later reconciliation");
            return Err(PackOutcomeUnknown {
                pack: uuid::Uuid::from_bytes(id),
            }
            .into());
        }
        (Ok(_), Err(error)) => {
            tracing::warn!(pack_id=%uuid::Uuid::from_bytes(id), %error, "pack verification requires later reconciliation");
            return Err(PackOutcomeUnknown {
                pack: uuid::Uuid::from_bytes(id),
            }
            .into());
        }
    }
    Ok((
        NewPack {
            id,
            chunks,
            verification_method: method,
        },
        timings,
    ))
}

#[derive(Debug, thiserror::Error)]
#[error("S3 pack size or hash does not match the recorded intent")]
struct PackIntegrityError;

async fn read_existing_pack(
    store: &dyn ObjectStore,
    path: &Path,
    expected_size: u64,
    hash: &[u8],
) -> anyhow::Result<()> {
    let mut stream = store.get(path).await?.into_stream();
    let mut size = 0u64;
    let mut hasher = Sha256::new();
    while let Some(bytes) = stream.next().await {
        let bytes = bytes?;
        size = size
            .checked_add(bytes.len() as u64)
            .ok_or(PackIntegrityError)?;
        if size > expected_size {
            return Err(PackIntegrityError.into());
        }
        hasher.update(&bytes);
    }
    if size != expected_size || hasher.finalize().as_slice() != hash {
        return Err(PackIntegrityError.into());
    }
    Ok(())
}

/// A resumed job performs a single read and yields the worker when the pack is
/// not yet visible. The queue controls when the next attempt is scheduled.
pub(super) async fn probe_existing_pack(
    store: &dyn ObjectStore,
    path: &Path,
    expected_size: u64,
    hash: &[u8],
    timeout: std::time::Duration,
) -> anyhow::Result<()> {
    if timeout.is_zero() || hash.len() != 32 {
        anyhow::bail!("invalid S3 pack probe parameters");
    }
    tokio::time::timeout(
        timeout,
        read_existing_pack(store, path, expected_size, hash),
    )
    .await
    .map_err(|_| anyhow::anyhow!("S3 pack confirmation timed out"))?
}

/// Verify the same immutable object without issuing another PUT. Streaming
/// bounds memory even when a provider returns unexpectedly large content.
pub(super) async fn confirm_existing_pack(
    store: &dyn ObjectStore,
    path: &Path,
    expected_size: u64,
    hash: &[u8],
    confirm_timeout: std::time::Duration,
    confirm_interval: std::time::Duration,
) -> anyhow::Result<()> {
    if confirm_timeout.is_zero()
        || confirm_interval.is_zero()
        || confirm_interval > confirm_timeout
        || hash.len() != 32
    {
        anyhow::bail!("invalid S3 pack confirmation parameters");
    }
    let deadline = tokio::time::Instant::now()
        .checked_add(confirm_timeout)
        .ok_or_else(|| anyhow::anyhow!("S3 confirmation deadline overflow"))?;
    let mut last_error = None;
    loop {
        let attempt = tokio::time::timeout_at(
            deadline,
            read_existing_pack(store, path, expected_size, hash),
        )
        .await;
        match attempt {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) if error.is::<PackIntegrityError>() => return Err(error),
            Ok(Err(error)) => last_error = Some(error),
            Err(_) => break,
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break;
        }
        tracing::warn!("pack confirmation unavailable; retrying readback without another PUT");
        let next = now
            .checked_add(confirm_interval)
            .map_or(deadline, |time| std::cmp::min(time, deadline));
        tokio::time::sleep_until(next).await;
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("S3 pack confirmation timed out")))
}

fn reconstruct_checkpoint_pack(
    chunks: &[NewChunk],
    spools: &mut [&mut Staging],
    expected_size: u64,
    hash: &[u8],
    pack_limit: usize,
) -> anyhow::Result<Vec<u8>> {
    if expected_size > pack_limit as u64 {
        anyhow::bail!("checkpoint pack exceeds configured limit");
    }
    let mut data = Vec::with_capacity(usize::try_from(expected_size)?);
    for chunk in chunks {
        let spool = spools
            .iter_mut()
            .find(|spool| spool.chunks().contains_key(&chunk.id))
            .ok_or_else(|| anyhow::anyhow!("checkpoint frame is missing from staged archives"))?;
        let frame = spool.read_frame(chunk.id)?;
        if frame.len() != chunk.stored as usize {
            anyhow::bail!("checkpoint frame size mismatch");
        }
        let plain = zstd::bulk::decompress(&frame, chunk.plain as usize)?;
        if plain.len() != chunk.plain as usize || Sha256::digest(&plain).as_slice() != chunk.id.0 {
            anyhow::bail!("checkpoint frame failed verification");
        }
        data.extend_from_slice(&frame);
    }
    if data.len() as u64 != expected_size || Sha256::digest(&data).as_slice() != hash {
        anyhow::bail!("reconstructed checkpoint pack differs from its intent");
    }
    Ok(data)
}

/// Protect the pack before a retry: an older request may still complete even
/// after the retry succeeds and the logical archive has been published.
async fn guard_late_put(
    worker: &mut Worker,
    intent: uuid::Uuid,
    pack: uuid::Uuid,
) -> anyhow::Result<()> {
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    let row = sqlx::query("SELECT CAST(i.phase AS CHAR) AS phase,CAST(a.state AS CHAR) AS action_state,CAST(p.state AS CHAR) AS pack_state FROM ow_dedup_operation_intents i JOIN ow_dedup_operation_packs a ON a.intent_id=i.id JOIN ow_dedup_packs p ON p.id=a.pack_id WHERE i.id=? AND p.id=? FOR UPDATE")
        .bind(intent.as_bytes().to_vec()).bind(pack.as_bytes().to_vec()).fetch_optional(&mut *tx).await?
        .ok_or_else(|| anyhow::anyhow!("pack retry intent is missing"))?;
    let phase: String = row.try_get("phase")?;
    let action: String = row.try_get("action_state")?;
    let state: String = row.try_get("pack_state")?;
    if phase != "s3_pending" || action != "pending" || state != "pending" {
        anyhow::bail!("pack retry intent is no longer pending");
    }
    let mut resource = [0u8; 32];
    resource[..16].copy_from_slice(pack.as_bytes());
    let reserved: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_operation_resources WHERE kind='pack' AND resource=? AND intent_id=?")
        .bind(resource.to_vec()).bind(intent.as_bytes().to_vec()).fetch_one(&mut *tx).await?;
    if reserved != 1 {
        anyhow::bail!("pack retry lost its reservation");
    }
    sqlx::query("INSERT IGNORE INTO ow_dedup_late_put_guards(pack_id) VALUES (?)")
        .bind(pack.as_bytes().to_vec())
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

/// Recover the exact pack plans already registered by this intent. A retry of
/// an absent ambiguous PUT uses only the verified original bytes and key.
pub(super) async fn resume_packs(
    worker: &mut Worker,
    store: &dyn ObjectStore,
    intent: uuid::Uuid,
    metrics: &IngestMetrics,
    spools: &mut [&mut Staging],
    pack_limit: usize,
) -> anyhow::Result<Vec<NewPack>> {
    let rows = sqlx::query("SELECT p.id,p.s3_key,p.stored_bytes,p.frame_count,p.sha256,CAST(p.state AS CHAR) AS pack_state,CAST(p.verification_method AS CHAR) AS verification_method,CAST(a.state AS CHAR) AS action_state FROM ow_dedup_operation_packs a JOIN ow_dedup_packs p ON p.id=a.pack_id WHERE a.intent_id=? ORDER BY p.created_at,p.id")
        .bind(intent.as_bytes().to_vec()).fetch_all(&mut *worker.connection).await?;
    let mut result = Vec::with_capacity(rows.len());
    let mut seen = HashSet::new();
    for row in rows {
        let id: Vec<u8> = row.try_get("id")?;
        let id = uuid::Uuid::from_slice(&id)?;
        let key: Vec<u8> = row.try_get("s3_key")?;
        let key = String::from_utf8(key)?;
        if key != format!("packs/{id}") {
            anyhow::bail!("unexpected checkpoint pack key");
        }
        let expected_size: u64 = row.try_get("stored_bytes")?;
        let frame_count: u64 = row.try_get("frame_count")?;
        let hash: Vec<u8> = row.try_get("sha256")?;
        let state: String = row.try_get("pack_state")?;
        let action: String = row.try_get("action_state")?;
        let method: Option<String> = row.try_get("verification_method")?;
        let frames = sqlx::query("SELECT digest,plain_bytes,pack_offset,stored_bytes,reference_count FROM ow_dedup_operation_pack_chunks WHERE pack_id=? ORDER BY pack_offset")
            .bind(id.as_bytes().to_vec()).fetch_all(&mut *worker.connection).await?;
        if frames.len() as u64 != frame_count {
            anyhow::bail!("checkpoint pack frame count mismatch");
        }
        let mut chunks = Vec::with_capacity(frames.len());
        let mut end = 0u64;
        for frame in frames {
            let digest: Vec<u8> = frame.try_get("digest")?;
            let digest = ChunkId(
                digest
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid checkpoint chunk digest"))?,
            );
            let plain: u32 = frame.try_get("plain_bytes")?;
            let offset: u64 = frame.try_get("pack_offset")?;
            let stored: u32 = frame.try_get("stored_bytes")?;
            let references: u64 = frame.try_get("reference_count")?;
            if !seen.insert(digest) || offset != end || plain == 0 || stored == 0 || references == 0
            {
                anyhow::bail!("invalid checkpoint pack frame");
            }
            end = end
                .checked_add(u64::from(stored))
                .ok_or_else(|| anyhow::anyhow!("checkpoint pack size overflow"))?;
            chunks.push(NewChunk {
                id: digest,
                plain,
                offset,
                stored,
                references,
            });
        }
        if end != expected_size {
            anyhow::bail!("checkpoint pack size mismatch");
        }
        let method = match (state.as_str(), action.as_str(), method.as_deref()) {
            ("pending", "ready", None) => {
                tracing::info!(pack_id=%id, "resuming a pack confirmed not yet sent");
                let data =
                    reconstruct_checkpoint_pack(&chunks, spools, expected_size, &hash, pack_limit)?;
                let (pack, _) = send_registered_pack(
                    worker.pool.clone(),
                    intent,
                    store,
                    data,
                    chunks,
                    *id.as_bytes(),
                    key,
                    hash,
                    metrics.s3_checksum_verified,
                    metrics.s3_put_retries_disabled,
                    metrics.s3_confirm_timeout,
                    metrics.s3_confirm_interval,
                )
                .await?;
                result.push(pack);
                continue;
            }
            ("pending", "pending", None) => {
                let probe = probe_existing_pack(
                    store,
                    &Path::from(key.clone()),
                    expected_size,
                    &hash,
                    metrics.s3_confirm_timeout,
                )
                .await;
                if let Err(error) = probe {
                    if error.is::<PackIntegrityError>() {
                        tracing::error!(pack_id=%id, %error, "existing pack failed integrity verification");
                        return Err(error);
                    }
                    if !matches!(
                        error.downcast_ref::<object_store::Error>(),
                        Some(object_store::Error::NotFound { .. })
                    ) {
                        tracing::debug!(pack_id=%id, %error, "pack upload outcome remains unknown; retaining its reservation");
                        return Err(PackOutcomeUnknown { pack: id }.into());
                    }
                    let data = reconstruct_checkpoint_pack(
                        &chunks,
                        spools,
                        expected_size,
                        &hash,
                        pack_limit,
                    )?;
                    guard_late_put(worker, intent, id).await?;
                    tracing::info!(pack_id=%id, "retrying the verified original pack at its original key");
                    let retried = upload_registered_pack_with_mode(
                        store,
                        data,
                        chunks,
                        *id.as_bytes(),
                        key,
                        hash,
                        metrics.s3_checksum_verified,
                        metrics.s3_confirm_timeout,
                        metrics.s3_confirm_interval,
                        PutMode::Overwrite,
                    )
                    .await;
                    let (pack, _) = match retried {
                        Ok(pack) => pack,
                        Err(error) if error.is::<PackIntegrityError>() => return Err(error),
                        Err(error) => {
                            tracing::warn!(pack_id=%id, %error, "pack retry outcome remains unknown");
                            return Err(PackOutcomeUnknown { pack: id }.into());
                        }
                    };
                    crate::loader::dedup::queue::operation_locks::mark_pack_verified(
                        &worker.pool,
                        intent,
                        id,
                        pack.verification_method,
                    )
                    .await?;
                    result.push(pack);
                    continue;
                }
                crate::loader::dedup::queue::operation_locks::mark_pack_verified(
                    &worker.pool,
                    intent,
                    id,
                    "readback_recovered",
                )
                .await?;
                "readback_recovered"
            }
            ("uploaded", "verified", Some("readback")) => "readback",
            ("uploaded", "verified", Some("checksum")) => "checksum",
            ("uploaded", "verified", Some("checksum_sample")) => "checksum_sample",
            ("uploaded", "verified", Some("readback_recovered")) => "readback_recovered",
            _ => anyhow::bail!("inconsistent checkpoint pack state"),
        };
        result.push(NewPack {
            id: *id.as_bytes(),
            chunks,
            verification_method: method,
        });
    }
    Ok(result)
}
