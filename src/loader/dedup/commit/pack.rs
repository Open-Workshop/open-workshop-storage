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

type PendingPacks<'a> = FuturesUnordered<BoxFuture<'a, anyhow::Result<(NewPack, UploadTimings)>>>;

fn collect_pack(
    result: anyhow::Result<(NewPack, UploadTimings)>,
    packs: &mut Vec<NewPack>,
    timings: &mut UploadTimings,
) -> anyhow::Result<()> {
    let (pack, item) = result?;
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
    while let Some(result) = uploads.next().await {
        collect_pack(result, packs, timings)?;
    }
    Ok(())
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
    confirm_timeout: std::time::Duration,
    confirm_interval: std::time::Duration,
) -> anyhow::Result<()> {
    worker.assert_lock().await?;
    let id = *uuid::Uuid::new_v4().as_bytes();
    let key = format!("packs/{}", uuid::Uuid::from_bytes(id));
    let hash = Sha256::digest(&data).to_vec();
    sqlx::query("INSERT INTO ow_dedup_packs (id,s3_key,state,stored_bytes,frame_count,sha256) VALUES (?,?,'pending',?,?,?)")
        .bind(id.to_vec()).bind(key.as_bytes()).bind(data.len() as u64).bind(chunks.len() as u64).bind(&hash)
        .execute(&mut *worker.connection).await?;
    uploads.push(Box::pin(upload_registered_pack(
        store,
        data,
        chunks,
        id,
        key,
        hash,
        checksum_verified,
        confirm_timeout,
        confirm_interval,
    )));
    if uploads.len() >= concurrency {
        collect_pack(
            uploads.next().await.expect("registered upload"),
            packs,
            timings,
        )?;
    }
    Ok(())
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
    if confirm_timeout.is_zero() || confirm_interval.is_zero() || confirm_interval > confirm_timeout
    {
        anyhow::bail!("invalid S3 confirmation policy");
    }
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
    // A provider can persist a PUT and lose its response. A conditional retry
    // may then report "already exists" even though our exact bytes are there.
    // Read back and verify the immutable object before treating that as failure.
    let deadline = tokio::time::Instant::now()
        .checked_add(confirm_timeout)
        .ok_or_else(|| anyhow::anyhow!("S3 confirmation deadline overflow"))?;
    let mut last_error = None;
    let recovered = loop {
        let attempt =
            tokio::time::timeout_at(deadline, async { store.get(&path).await?.bytes().await })
                .await;
        match attempt {
            Ok(Ok(bytes)) => break Ok(bytes),
            Ok(Err(error)) => last_error = Some(error),
            Err(_) => break Err(last_error),
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break Err(last_error);
        }
        tracing::warn!("pack confirmation unavailable; retrying readback without another PUT");
        let next = now
            .checked_add(confirm_interval)
            .map_or(deadline, |time| std::cmp::min(time, deadline));
        tokio::time::sleep_until(next).await;
    };
    timings.verify_ms = timings.verify_ms.saturating_add(elapsed_ms(started));
    let recovered = match (put_result, recovered) {
        (_, Ok(bytes)) => bytes,
        (Err(put_error), Err(_)) => return Err(put_error.into()),
        (Ok(_), Err(Some(read_error))) => return Err(read_error.into()),
        (Ok(_), Err(None)) => anyhow::bail!("S3 pack confirmation timed out"),
    };
    if Sha256::digest(&recovered).as_slice() != hash {
        anyhow::bail!("S3 pack verification failed");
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
