use super::*;

struct Prepared {
    spool: Staging,
    manifest: ArchiveManifest,
    source_sha: [u8; 32],
    source_bytes: u64,
    metrics: IngestMetrics,
}

struct StagedJob {
    job: Job,
    prepared: Prepared,
}

mod batch;
mod prepare;

use batch::{flush_staged, manifest_memory_estimate};
#[cfg(test)]
pub(super) use prepare::same_source;
use prepare::{prepare, prepare_whole};

pub(super) async fn worker_loop(
    mut worker: Worker,
    lookup_pool: sqlx::MySqlPool,
    settings: Settings,
    store: Arc<dyn ObjectStore>,
    bucket: Box<s3::Bucket>,
) -> anyhow::Result<()> {
    let mut next_cleanup = Instant::now() + Duration::from_secs(600);
    let mut next_recovery = Instant::now();
    let mut pending = Vec::<StagedJob>::new();
    let mut pending_bytes = 0u64;
    let mut pending_manifest_memory = 0usize;
    loop {
        // Recovery precedes claiming work so a retried job never hides its
        // previous multipart upload by becoming running again.
        if Instant::now() >= next_recovery {
            match recover_multiparts(&mut worker, &bucket, &settings.s3_prefix, 10).await {
                Ok(_) => {}
                Err(error) if error.downcast_ref::<StoragePaused>().is_some() => {}
                Err(error) if is_backend_failure(&error) => {
                    tracing::warn!(%error, "multipart recovery deferred");
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    continue;
                }
                Err(error) => return Err(error),
            }
            next_recovery = Instant::now() + Duration::from_secs(60);
        }
        if Instant::now() >= next_cleanup {
            // Cleanup is part of recovering interrupted uploads, not pack
            // optimization. Leave the DB record intact on a timed-out delete.
            match tokio::time::timeout(
                Duration::from_secs(30),
                cleanup_abandoned_packs(&mut worker, store.as_ref(), 86_400, 10),
            )
            .await
            {
                Ok(Ok(count)) if count > 0 => tracing::info!(count, "abandoned packs removed"),
                Ok(Ok(_)) => {}
                Ok(Err(err)) => tracing::warn!(error=%err, "abandoned pack cleanup deferred"),
                Err(_) => tracing::warn!("abandoned pack cleanup timed out"),
            }
            next_cleanup = Instant::now() + Duration::from_secs(600);
            if let Err(error) =
                cleanup_abandoned_files(&mut worker, store.as_ref(), 86_400, 10).await
            {
                tracing::warn!(%error, "abandoned whole-file cleanup deferred");
            }
        }
        let Some(job) = worker.next().await? else {
            if flush_staged(
                &mut worker,
                store.as_ref(),
                settings.pack_limit,
                &mut pending,
            )
            .await?
            {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            pending_bytes = 0;
            pending_manifest_memory = 0;
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        };
        tracing::info!(job_id=%job.id, object_key=%job.object_key, "dedup job started");
        if matches!(
            job.operation.as_str(),
            "put_file" | "replace_file" | "delete_file"
        ) {
            let deferred = flush_staged(
                &mut worker,
                store.as_ref(),
                settings.pack_limit,
                &mut pending,
            )
            .await?;
            pending_bytes = 0;
            pending_manifest_memory = 0;
            if deferred {
                worker
                    .defer(&job.id, "backend unavailable before whole-file operation")
                    .await?;
                tokio::time::sleep(Duration::from_secs(60)).await;
                continue;
            }
            let result = if job.operation == "delete_file" {
                delete_file(&mut worker, &job).await.map(|_| ())
            } else {
                let prep_settings = settings.clone();
                let prep_job = job.clone();
                let prep_pool = lookup_pool.clone();
                let runtime = tokio::runtime::Handle::current();
                let prepared = tokio::task::spawn_blocking(move || {
                    prepare_whole(&prep_settings, &prep_job, prep_pool, runtime)
                })
                .await?;
                match prepared {
                    Err(error) => Err(error),
                    Ok((file, size, hash, hash_ms, content_type)) => {
                        let version = uuid::Uuid::new_v4();
                        match register_version(
                            &mut worker,
                            &job,
                            version,
                            size,
                            hash,
                            Some(&content_type),
                        )
                        .await
                        {
                            Err(error) => Err(error),
                            Ok(()) => match upload_verified(
                                &mut worker,
                                &job,
                                version,
                                file,
                                size,
                                hash,
                                Some(hash_ms),
                                &content_type,
                                &bucket,
                                store.as_ref(),
                                &settings.s3_prefix,
                            )
                            .await
                            {
                                Err(error) => Err(error),
                                Ok(_) => publish_version(&mut worker, &job, version).await,
                            },
                        }
                    }
                }
            };
            match result {
                Ok(()) => tracing::info!(job_id=%job.id, "whole-file operation complete"),
                Err(error) if is_backend_failure(&error) => {
                    worker.defer(&job.id, &format!("{error:#}")).await?;
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                Err(error) => worker.finish(&job.id, Some(&format!("{error:#}"))).await?,
            }
            continue;
        }
        if matches!(
            job.operation.as_str(),
            "delete" | "move_archive" | "move_file"
        ) {
            // Preserve queue order: no earlier prepared write may commit after
            // this delete. On backend trouble retry the delete as well.
            let deferred = flush_staged(
                &mut worker,
                store.as_ref(),
                settings.pack_limit,
                &mut pending,
            )
            .await?;
            pending_bytes = 0;
            pending_manifest_memory = 0;
            if deferred {
                worker
                    .defer(&job.id, "backend unavailable before metadata operation")
                    .await?;
                tokio::time::sleep(Duration::from_secs(60)).await;
                continue;
            }
            let result = if job.operation == "delete" {
                commit_delete(&mut worker, &job).await.map(|_| ())
            } else if job.operation == "move_archive" {
                commit_archive_move(&mut worker, &job).await
            } else {
                commit_file_move(&mut worker, &job).await
            };
            match result {
                Ok(()) => {
                    tracing::info!(job_id=%job.id, operation=%job.operation, "dedup metadata operation complete")
                }
                Err(err) if is_backend_failure(&err) => {
                    worker.defer(&job.id, &format!("{err:#}")).await?;
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                Err(err) => worker.finish(&job.id, Some(&format!("{err:#}"))).await?,
            }
            continue;
        }
        let is_replace = job.operation == "replace";
        if is_replace {
            let deferred = flush_staged(
                &mut worker,
                store.as_ref(),
                settings.pack_limit,
                &mut pending,
            )
            .await?;
            pending_bytes = 0;
            pending_manifest_memory = 0;
            if deferred {
                worker
                    .defer(&job.id, "backend unavailable before replacement")
                    .await?;
                tokio::time::sleep(Duration::from_secs(60)).await;
                continue;
            }
        }
        if job.operation != "ingest" && !is_replace {
            anyhow::bail!("unknown job operation");
        }
        let prep_settings = settings.clone();
        let prep_job = job.clone();
        let prep_pool = lookup_pool.clone();
        let runtime = tokio::runtime::Handle::current();
        let prepared = tokio::task::spawn_blocking(move || {
            prepare(&prep_settings, &prep_job, prep_pool, runtime)
        })
        .await?;
        match prepared {
            Ok(prepared) => {
                let staged_bytes = prepared.spool.bytes();
                let manifest_memory = manifest_memory_estimate(&prepared.manifest);
                if !pending.is_empty()
                    && (pending.len() >= 64
                        || pending_bytes.saturating_add(staged_bytes) > settings.pack_limit as u64
                        || pending_manifest_memory.saturating_add(manifest_memory)
                            > 16 * 1024 * 1024)
                {
                    let deferred = flush_staged(
                        &mut worker,
                        store.as_ref(),
                        settings.pack_limit,
                        &mut pending,
                    )
                    .await?;
                    pending_bytes = 0;
                    pending_manifest_memory = 0;
                    if deferred {
                        worker
                            .defer(&job.id, "backend unavailable after batch deferral")
                            .await?;
                        tokio::time::sleep(Duration::from_secs(60)).await;
                        continue;
                    }
                }
                pending_bytes = pending_bytes.saturating_add(staged_bytes);
                pending_manifest_memory = pending_manifest_memory.saturating_add(manifest_memory);
                pending.push(StagedJob { job, prepared });
                if is_replace
                    || pending.len() >= 64
                    || pending_bytes >= settings.pack_limit as u64
                    || pending_manifest_memory >= 16 * 1024 * 1024
                {
                    let deferred = flush_staged(
                        &mut worker,
                        store.as_ref(),
                        settings.pack_limit,
                        &mut pending,
                    )
                    .await?;
                    pending_bytes = 0;
                    pending_manifest_memory = 0;
                    if deferred {
                        tokio::time::sleep(Duration::from_secs(60)).await;
                    }
                }
            }
            Err(err) => {
                tracing::warn!(job_id=%job.id, error=%err, "dedup job failed");
                let detail = format!("{err:#}");
                let backend_failure = is_backend_failure(&err);
                if detail.contains("disk reserve reached") || backend_failure {
                    worker.defer(&job.id, &detail).await?;
                    for item in pending.drain(..) {
                        worker
                            .defer(&item.job.id, "backend unavailable during batch preparation")
                            .await?;
                    }
                    pending_bytes = 0;
                    pending_manifest_memory = 0;
                    tokio::time::sleep(Duration::from_secs(60)).await;
                } else {
                    worker.finish(&job.id, Some(&detail)).await?;
                }
            }
        }
    }
}

pub(crate) fn is_backend_failure(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause.is::<object_store::Error>()
            || cause.is::<s3::error::S3Error>()
            || cause.is::<sqlx::Error>()
            || cause.is::<StoragePaused>()
            // std::io::Error does not necessarily expose the wrapped SQL
            // error itself through Error::source(). Buffered staging retains
            // it as the io error's payload, so inspect that explicitly.
            || cause.downcast_ref::<std::io::Error>().and_then(|e| e.get_ref())
                .is_some_and(|inner| inner.is::<sqlx::Error>())
    })
}
