use super::*;
use opentelemetry::{trace::TraceContextExt, Context, KeyValue};
use tokio_util::sync::CancellationToken;

fn job_attributes(job: &Job) -> Vec<KeyValue> {
    // Promotion is a separate durable queue job, whose ID is derived from the
    // upload ID. Correlate it with the original user-visible upload while
    // retaining the actual queue ID for diagnosis and retries.
    let upload_id = match job.operation.as_str() {
        "move_archive" => job.source.strip_prefix("prepared/archive/"),
        "move_file" => job.source.strip_prefix("prepared/file/"),
        _ => None,
    }
    .and_then(|id| uuid::Uuid::parse_str(id).ok())
    .map(|id| id.to_string());
    let mut attributes = vec![
        KeyValue::new(
            "ow.storage.job.id",
            upload_id.unwrap_or_else(|| job.id.clone()),
        ),
        KeyValue::new("ow.storage.queue_job.id", job.id.clone()),
        KeyValue::new("ow.storage.operation", job.operation.clone()),
    ];
    let mut identity = crate::shared::telemetry::logical_storage_attributes(&job.object_key);
    if identity.is_empty() {
        // A public upload first writes to a temporary key. Manager's signed
        // claims contain the intended target before the promotion job exists.
        // Bind the claim to this exact upload to avoid attributing unrelated
        // temporary or migration jobs to an arbitrary object.
        let upload = &job.attributes["upload"];
        let job_id = uuid::Uuid::parse_str(&job.id).ok();
        let claim_id = upload
            .get("job_id")
            .and_then(|v| v.as_str())
            .and_then(|v| uuid::Uuid::parse_str(v).ok());
        if job_id.is_some() && job_id == claim_id {
            let target = match job.operation.as_str() {
                "ingest" if job.object_key == format!("prepared/archive/{}", job.id) => upload
                    .get("mod_id")
                    .and_then(|v| v.as_u64())
                    .filter(|id| *id != 0)
                    .map(|id| format!("archive/mods/{id}/main.zip")),
                "put_file" if job.object_key == format!("prepared/file/{}", job.id) => {
                    let kind = upload.get("storage_type").and_then(|v| v.as_str());
                    let path = upload.get("target_path").and_then(|v| v.as_str());
                    match (kind, path) {
                        (Some(kind @ ("resource" | "avatar")), Some(path)) => {
                            Some(format!("{kind}/{path}"))
                        }
                        _ => None,
                    }
                }
                _ => None,
            };
            if let Some(target) = target {
                let parsed = crate::shared::telemetry::logical_storage_attributes(&target);
                if parsed.iter().any(|a| a.key.as_str() == "ow.owner.id") {
                    identity = parsed;
                    identity.push(KeyValue::new("ow.storage.identity.source", "upload_target"));
                }
            }
        }
    }
    attributes.extend(identity);
    attributes
}

#[cfg(test)]
#[path = "../../../../../tests/unit/loader/worker_correlation.rs"]
mod correlation_tests;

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

struct PreparedWhole {
    file: File,
    size: u64,
    hash: [u8; 32],
    hash_ms: u64,
    content_type: String,
    // Keep converted scratch data alive until S3 has finished reading it.
    _scratch: Option<Staging>,
}

mod batch;
mod checkpoint;
mod prepare;
mod small_uploads;

use batch::{flush_staged, manifest_memory_estimate};
#[cfg(test)]
pub(super) use prepare::same_source;
use prepare::{prepare, prepare_whole};

async fn pause_or_shutdown(delay: Duration, shutdown: &CancellationToken) {
    tokio::select! {
        _ = tokio::time::sleep(delay) => {},
        _ = shutdown.cancelled() => {},
    }
}

pub(super) struct Sources {
    pub incoming: Option<Arc<incoming::Incoming>>,
    pub hot: Option<Arc<hot_receive::HotReceiver>>,
    pub gc: Option<Gc>,
    // The gate blocks claims while the leader recovers or cleans up resources.
    // Its initial false value prevents claims before the first recovery.
    pub resource_gate: Option<Arc<tokio::sync::RwLock<bool>>>,
    pub resource_leader: bool,
}

pub(super) struct Gc {
    pub notifier: Arc<super::gc::Notifier>,
    pub interval: Duration,
    pub batch_size: u32,
    pub scan_batch_size: u32,
}

pub(super) async fn worker_loop(
    mut worker: Worker,
    lookup_pool: sqlx::MySqlPool,
    settings: Settings,
    store: Arc<dyn ObjectStore>,
    bucket: Box<s3::Bucket>,
    sources: Sources,
    shutdown: CancellationToken,
) -> anyhow::Result<()> {
    let Sources {
        incoming,
        hot,
        gc,
        resource_gate,
        resource_leader,
    } = sources;
    let lane = worker.lane();
    let handles_archives = lane != crate::loader::dedup::queue::WorkerLane::Resources;
    let handles_resources = lane != crate::loader::dedup::queue::WorkerLane::Archives;
    let mut next_cleanup = Instant::now() + Duration::from_secs(settings.cleanup_interval_seconds);
    let mut next_recovery = Instant::now();
    let mut next_gc = Instant::now();
    let mut pending = Vec::<StagedJob>::new();
    let mut uploads = small_uploads::Uploads::new();
    let upload_memory = Arc::new(tokio::sync::Semaphore::new(
        settings.resource_upload_memory_limit,
    ));
    let mut pending_bytes = 0u64;
    let mut pending_manifest_memory = 0usize;
    loop {
        if shutdown.is_cancelled() {
            while let Some(completed) = uploads.join_next().await {
                small_uploads::finish(&mut worker, &incoming, completed).await?;
            }
            // Finish already prepared archives before releasing the writer lock.
            // Backend failures are durably deferred by flush_staged.
            flush_staged(
                &mut worker,
                store.as_ref(),
                settings.pack_limit,
                settings.pack_upload_concurrency,
                &mut pending,
            )
            .await?;
            return worker.shutdown().await;
        }
        while let Some(completed) = uploads.try_join_next() {
            if small_uploads::finish(&mut worker, &incoming, completed).await? {
                pause_or_shutdown(
                    Duration::from_secs(settings.worker_retry_seconds),
                    &shutdown,
                )
                .await;
            }
        }
        if uploads.len() >= settings.resource_upload_concurrency {
            if let Some(completed) = uploads.join_next().await {
                if small_uploads::finish(&mut worker, &incoming, completed).await? {
                    pause_or_shutdown(
                        Duration::from_secs(settings.worker_retry_seconds),
                        &shutdown,
                    )
                    .await;
                }
            }
            continue;
        }
        // Recovery precedes claiming work so a retried job never hides its
        // previous multipart upload by becoming running again.
        if handles_resources && resource_leader && Instant::now() >= next_recovery {
            let recovery = {
                let mut gate = match &resource_gate {
                    Some(gate) => Some(gate.write().await),
                    None => None,
                };
                let result = recover_multiparts(
                    &mut worker,
                    &bucket,
                    &settings.s3_prefix,
                    settings.cleanup_batch_size,
                )
                .await;
                if let Some(gate) = &mut gate {
                    **gate = result.is_ok();
                }
                result
            };
            match recovery {
                Ok(_) => {}
                Err(error) if error.downcast_ref::<StoragePaused>().is_some() => {
                    pause_or_shutdown(Duration::from_secs(settings.worker_idle_seconds), &shutdown)
                        .await;
                    continue;
                }
                Err(error) if is_backend_failure(&error) => {
                    tracing::warn!(%error, "multipart recovery deferred");
                    pause_or_shutdown(
                        Duration::from_secs(settings.worker_retry_seconds),
                        &shutdown,
                    )
                    .await;
                    continue;
                }
                Err(error) => return Err(error),
            }
            next_recovery =
                Instant::now() + Duration::from_secs(settings.recovery_interval_seconds);
        }
        if Instant::now() >= next_cleanup {
            // Cleanup is part of recovering interrupted uploads, not pack
            // optimization. Leave the DB record intact on a timed-out delete.
            if handles_archives {
                match tokio::time::timeout(
                    Duration::from_secs(settings.cleanup_timeout_seconds),
                    crate::shared::manifest_readers::purge_expired(
                        &worker.pool,
                        settings.cleanup_batch_size,
                    ),
                )
                .await
                {
                    Ok(Ok(count)) if count > 0 => {
                        tracing::info!(count, "expired manifest readers removed")
                    }
                    Ok(Ok(_)) => {}
                    Ok(Err(err)) => tracing::warn!(error=%err, "manifest reader cleanup deferred"),
                    Err(_) => tracing::warn!("manifest reader cleanup timed out"),
                }
                match tokio::time::timeout(
                    Duration::from_secs(settings.cleanup_timeout_seconds),
                    cleanup_abandoned_packs(
                        &mut worker,
                        store.as_ref(),
                        settings.cleanup_grace_seconds,
                        settings.cleanup_batch_size,
                    ),
                )
                .await
                {
                    Ok(Ok(count)) if count > 0 => tracing::info!(count, "abandoned packs removed"),
                    Ok(Ok(_)) => {}
                    Ok(Err(err)) => tracing::warn!(error=%err, "abandoned pack cleanup deferred"),
                    Err(_) => tracing::warn!("abandoned pack cleanup timed out"),
                }
            }
            next_cleanup = Instant::now() + Duration::from_secs(settings.cleanup_interval_seconds);
            if handles_resources && resource_leader {
                let _gate = match &resource_gate {
                    Some(gate) => Some(gate.write().await),
                    None => None,
                };
                if let Err(error) = cleanup_abandoned_files(
                    &mut worker,
                    store.as_ref(),
                    settings.cleanup_grace_seconds,
                    settings.cleanup_batch_size,
                )
                .await
                {
                    tracing::warn!(%error, "abandoned whole-file cleanup deferred");
                }
            }
        }
        let next_result = {
            let gate = match &resource_gate {
                Some(gate) if handles_resources => Some(gate.read().await),
                _ => None,
            };
            if gate.as_deref() == Some(&false) {
                drop(gate);
                pause_or_shutdown(Duration::from_secs(settings.worker_idle_seconds), &shutdown)
                    .await;
                continue;
            }
            worker.next_ordered(hot.is_some()).await
        };
        let next = match next_result {
            Ok(next) => next,
            Err(error) if is_transaction_conflict(&error) => {
                // InnoDB rolled back the entire claim; no job was started.
                tracing::warn!(%error, "queue claim conflicted; retrying");
                tokio::task::yield_now().await;
                continue;
            }
            Err(error) => return Err(error),
        };
        let Some(job) = next else {
            if flush_staged(
                &mut worker,
                store.as_ref(),
                settings.pack_limit,
                settings.pack_upload_concurrency,
                &mut pending,
            )
            .await?
            {
                pause_or_shutdown(
                    Duration::from_secs(settings.worker_retry_seconds),
                    &shutdown,
                )
                .await;
            }
            pending_bytes = 0;
            pending_manifest_memory = 0;
            if let Some(gc) = &gc {
                if Instant::now() >= next_gc && !shutdown.is_cancelled() {
                    match crate::loader::dedup::commit::collect_unreferenced_pack(
                        &mut worker,
                        store.as_ref(),
                        gc.notifier.as_ref(),
                        gc.batch_size,
                    )
                    .await
                    {
                        Ok(crate::loader::dedup::commit::GcOutcome::Progress) => {
                            // Claim queued work again before processing the next batch.
                            next_gc = Instant::now();
                            continue;
                        }
                        Ok(
                            crate::loader::dedup::commit::GcOutcome::Idle
                            | crate::loader::dedup::commit::GcOutcome::AwaitingS3,
                        ) => {
                            match crate::loader::dedup::commit::scan_unreferenced_packs(
                                &mut worker,
                                gc.scan_batch_size,
                            )
                            .await
                            {
                                Ok(true) => {
                                    next_gc = Instant::now();
                                    continue;
                                }
                                Ok(false) => {}
                                Err(error) => {
                                    tracing::warn!(%error, "pack candidate scan deferred")
                                }
                            }
                        }
                        Ok(crate::loader::dedup::commit::GcOutcome::Deleted) => {
                            tracing::info!("unreferenced pack deleted");
                        }
                        Ok(outcome) => {
                            tracing::debug!(?outcome, "pack reclamation cycle");
                        }
                        Err(error) => tracing::warn!(%error, "pack reclamation deferred"),
                    }
                    next_gc = Instant::now() + gc.interval;
                }
            }
            if uploads.is_empty() {
                pause_or_shutdown(Duration::from_secs(settings.worker_idle_seconds), &shutdown)
                    .await;
            } else {
                tokio::select! {
                    completed = uploads.join_next() => {
                        if let Some(completed) = completed {
                            small_uploads::finish(&mut worker, &incoming, completed).await?;
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_secs(settings.worker_idle_seconds)) => {}
                    _ = shutdown.cancelled() => {}
                }
            }
            continue;
        };
        if shutdown.is_cancelled() {
            worker
                .defer_claimed(&job, "worker shutdown before processing")
                .await?;
            continue;
        }
        super::observability::claimed(&job.operation);
        crate::shared::telemetry::operation("Storage: process job attempt", job_attributes(&job), async {
        tracing::info!(job_id=%job.id, object_key=%job.object_key, "dedup job started");
        if matches!(job.operation.as_str(), "ingest" | "replace") {
            let group = match worker.claim_resume_group(&job).await {
                Ok(group) => group,
                Err(error) => {
                    worker.defer_claimed(&job, &format!("archive recovery group unavailable: {error:#}")).await?;
                    pause_or_shutdown(Duration::from_secs(settings.worker_retry_seconds), &shutdown).await;
                    return Ok(());
                }
            };
            if let Some(group) = group {
                let deferred = flush_staged(&mut worker, store.as_ref(), settings.pack_limit, settings.pack_upload_concurrency, &mut pending).await?;
                pending_bytes = 0;
                pending_manifest_memory = 0;
                if deferred || shutdown.is_cancelled() {
                    for member in &group { worker.defer_claimed(member, "archive recovery postponed").await?; }
                    return Ok(());
                }
                let mut recovered = Vec::with_capacity(group.len());
                for member in &group {
                    match checkpoint::load(&settings, member, &lookup_pool).await {
                        Ok(Some(prepared)) => recovered.push(StagedJob { job: member.clone(), prepared }),
                        Ok(None) => {
                            for item in &group { worker.defer_claimed(item, "archive checkpoint is missing").await?; }
                            return Ok(());
                        }
                        Err(error) => {
                            tracing::warn!(job_id=%member.id, %error, "archive checkpoint unavailable");
                            for item in &group { worker.defer_claimed(item, "archive checkpoint unavailable").await?; }
                            return Ok(());
                        }
                    }
                }
                let deferred = flush_staged(&mut worker, store.as_ref(), settings.pack_limit, settings.pack_upload_concurrency, &mut recovered).await?;
                if deferred { pause_or_shutdown(Duration::from_secs(settings.worker_retry_seconds), &shutdown).await; }
                return Ok(());
            }
        }
        let local_hot = if matches!(
            job.operation.as_str(),
            "ingest" | "replace" | "put_file" | "replace_file"
        ) {
            match (
                &incoming,
                &hot,
                crate::loader::dedup::queue::incoming_id(&job.source)?,
            ) {
                (Some(incoming), Some(hot), Some(id)) => {
                    if let Err(error) = crate::shared::telemetry::operation(
                        "Storage: restore queued upload",
                        job_attributes(&job),
                        incoming.materialize_hot(hot, id),
                    ).await {
                        worker
                            .defer_claimed(&job, &format!("hot source unavailable: {error:#}"))
                            .await?;
                        pause_or_shutdown(
                            Duration::from_secs(settings.s3_timeout_seconds),
                            &shutdown,
                        )
                        .await;
                        tracing::warn!(job_id=%job.id, %error, "hot source unavailable; job deferred");
                        Context::current().span().set_status(opentelemetry::trace::Status::error("hot source unavailable"));
                        return Ok(());
                    }
                    Some(id)
                }
                (_, Some(_), Some(_)) => anyhow::bail!("hot source requires local staging"),
                _ => None,
            }
        } else {
            None
        };
        if matches!(
            job.operation.as_str(),
            "put_file" | "replace_file" | "delete_file"
        ) {
            let deferred = flush_staged(
                &mut worker,
                store.as_ref(),
                settings.pack_limit,
                settings.pack_upload_concurrency,
                &mut pending,
            )
            .await?;
            pending_bytes = 0;
            pending_manifest_memory = 0;
            if deferred {
                if let (Some(incoming), Some(id)) = (&incoming, local_hot) {
                    if let Err(error) = incoming.discard_hot_local(id).await {
                        tracing::warn!(job_id=%job.id, %error, "local hot source cleanup deferred");
                    }
                }
                worker
                    .defer_claimed(&job, "backend unavailable before whole-file operation")
                    .await?;
                pause_or_shutdown(
                    Duration::from_secs(settings.worker_retry_seconds),
                    &shutdown,
                )
                .await;
                return Ok(());
            }
            let result = if job.operation == "delete_file" {
                crate::shared::telemetry::operation(
                    "Storage: delete resource",
                    job_attributes(&job),
                    delete_file(&mut worker, &job, store.as_ref()),
                )
                .await
                .map(|_| ())
            } else {
                let prep_settings = settings.clone();
                let prep_job = job.clone();
                let prep_pool = lookup_pool.clone();
                let runtime = tokio::runtime::Handle::current();
                let prepared = crate::shared::telemetry::operation(
                    "Storage: prepare file",
                    job_attributes(&job),
                    async move {
                        let context = Context::current();
                        let scope = tracing::Span::current();
                        let result = tokio::task::spawn_blocking(move || {
                            let _context = context.attach();
                            let _scope = scope.enter();
                            prepare_whole(&prep_settings, &prep_job, prep_pool, runtime)
                        })
                        .await;
                        if matches!(&result, Ok(Err(_))) {
                            Context::current().span().set_status(
                                opentelemetry::trace::Status::error("file preparation failed"),
                            );
                        }
                        result
                    },
                )
                .await?;
                match prepared {
                    Err(error) => Err(error),
                    Ok(prepared) => {
                        if prepared.size <= crate::loader::dedup::whole_transfer::SMALL_UPLOAD_LIMIT {
                            let permits = small_uploads::reservation_bytes(prepared.size)?;
                            let reservation = tokio::select! {
                                reservation = upload_memory.clone().acquire_many_owned(permits) => reservation?,
                                _ = shutdown.cancelled() => {
                                    worker.defer_claimed(&job, "worker shutdown before resource upload").await?;
                                    if let (Some(incoming), Some(id)) = (&incoming, local_hot) {
                                        if let Err(error) = incoming.discard_hot_local(id).await {
                                            tracing::warn!(job_id=%job.id, %error, "local hot source cleanup deferred");
                                        }
                                    }
                                    return Ok(());
                                }
                            };
                            let version = uuid::Uuid::new_v4();
                            match register_version(&mut worker, &job, version, prepared.size, prepared.hash, Some(&prepared.content_type)).await {
                                Ok(()) => {
                                    small_uploads::start(&mut uploads, store.clone(), job.clone(), version, prepared, local_hot, reservation);
                                    return Ok(());
                                }
                                Err(error) => Err(error),
                            }
                        } else {
                        let PreparedWhole {
                            file,
                            size,
                            hash,
                            hash_ms,
                            content_type,
                            _scratch,
                        } = prepared;
                        let version = uuid::Uuid::new_v4();
                        match crate::shared::telemetry::operation(
                            "Storage: register resource version",
                            job_attributes(&job),
                            register_version(
                                &mut worker,
                                &job,
                                version,
                                size,
                                hash,
                                Some(&content_type),
                            ),
                        )
                        .await
                        {
                            Err(error) => Err(error),
                            Ok(()) => match crate::shared::telemetry::operation(
                                "Storage: upload resource to S3",
                                job_attributes(&job),
                                upload_verified(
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
                                ),
                            )
                            .await
                            {
                                Err(error) => Err(error),
                                Ok(_) => {
                                    crate::shared::telemetry::operation(
                                        "Storage: publish resource version",
                                        job_attributes(&job),
                                        publish_version(&mut worker, &job, version),
                                    )
                                    .await
                                }
                            },
                        }
                        }
                    }
                }
            };
            if let Err(error) = &result {
                tracing::warn!(job_id=%job.id, %error, "whole-file operation failed");
                Context::current().span().set_status(opentelemetry::trace::Status::error("whole-file operation failed"));
            }
            if let (Some(incoming), Some(id)) = (&incoming, local_hot) {
                if let Err(error) = incoming.discard_hot_local(id).await {
                    tracing::warn!(job_id=%job.id, %error, "local hot source cleanup deferred");
                }
            }
            match result {
                Ok(()) => tracing::info!(job_id=%job.id, "whole-file operation complete"),
                Err(error) if is_backend_failure(&error) => {
                    worker.defer_claimed(&job, &format!("{error:#}")).await?;
                    pause_or_shutdown(
                        Duration::from_secs(settings.worker_retry_seconds),
                        &shutdown,
                    )
                    .await;
                }
                Err(error) => worker.finish_claimed(&job, Some(&format!("{error:#}"))).await?,
            }
            return Ok(());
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
                settings.pack_upload_concurrency,
                &mut pending,
            )
            .await?;
            pending_bytes = 0;
            pending_manifest_memory = 0;
            if deferred {
                worker
                    .defer_claimed(&job, "backend unavailable before metadata operation")
                    .await?;
                pause_or_shutdown(
                    Duration::from_secs(settings.worker_retry_seconds),
                    &shutdown,
                )
                .await;
                return Ok(());
            }
            let result = if job.operation == "delete" {
                crate::shared::telemetry::operation(
                    "Storage: delete archive",
                    job_attributes(&job),
                    commit_delete(&mut worker, &job),
                )
                .await
                .map(|_| ())
            } else if job.operation == "move_archive" {
                crate::shared::telemetry::operation(
                    "Storage: move archive",
                    job_attributes(&job),
                    commit_archive_move(&mut worker, &job),
                )
                .await
            } else {
                crate::shared::telemetry::operation(
                    "Storage: move resource",
                    job_attributes(&job),
                    commit_file_move(&mut worker, &job),
                )
                .await
            };
            if let Err(error) = &result {
                tracing::warn!(job_id=%job.id, %error, "dedup metadata operation failed");
                Context::current().span().set_status(opentelemetry::trace::Status::error("dedup metadata operation failed"));
            }
            match result {
                Ok(()) => {
                    tracing::info!(job_id=%job.id, operation=%job.operation, "dedup metadata operation complete")
                }
                Err(err) if err.is::<crate::loader::dedup::commit::ReservationBusy>() => {
                    worker.defer_claimed_for(&job, &format!("{err:#}"), settings.pack_confirm_interval_seconds).await?;
                }
                Err(err) if is_backend_failure(&err) => {
                    worker.defer_claimed(&job, &format!("{err:#}")).await?;
                    pause_or_shutdown(
                        Duration::from_secs(settings.worker_retry_seconds),
                        &shutdown,
                    )
                    .await;
                }
                Err(err) => worker.finish_claimed(&job, Some(&format!("{err:#}"))).await?,
            }
            return Ok(());
        }
        let is_replace = job.operation == "replace";
        if is_replace {
            let deferred = flush_staged(
                &mut worker,
                store.as_ref(),
                settings.pack_limit,
                settings.pack_upload_concurrency,
                &mut pending,
            )
            .await?;
            pending_bytes = 0;
            pending_manifest_memory = 0;
            if deferred {
                if let (Some(incoming), Some(id)) = (&incoming, local_hot) {
                    if let Err(error) = incoming.discard_hot_local(id).await {
                        tracing::warn!(job_id=%job.id, %error, "local hot source cleanup deferred");
                    }
                }
                worker
                    .defer_claimed(&job, "backend unavailable before replacement")
                    .await?;
                pause_or_shutdown(
                    Duration::from_secs(settings.worker_retry_seconds),
                    &shutdown,
                )
                .await;
                return Ok(());
            }
        }
        if job.operation != "ingest" && !is_replace {
            anyhow::bail!("unknown job operation");
        }
        let prep_settings = settings.clone();
        let prep_job = job.clone();
        let prep_pool = lookup_pool.clone();
        let runtime = tokio::runtime::Handle::current();
        let prepared = match checkpoint::load(&settings, &job, &lookup_pool).await {
            Ok(Some(prepared)) => {
                tracing::info!(job_id=%job.id, "restored prepared archive checkpoint");
                Ok(prepared)
            }
            Ok(None) => crate::shared::telemetry::operation(
            "Storage: prepare archive",
            job_attributes(&job),
            async move {
                let context = Context::current();
                let scope = tracing::Span::current();
                let result = tokio::task::spawn_blocking(move || {
                    let _context = context.attach();
                    let _scope = scope.enter();
                    prepare(&prep_settings, &prep_job, prep_pool, runtime)
                })
                .await;
                if matches!(&result, Ok(Err(_))) {
                    Context::current()
                        .span()
                        .set_status(opentelemetry::trace::Status::error(
                            "archive preparation failed",
                        ));
                }
                result
            },
        )
            .await?,
            Err(error) => Err(error),
        };
        if let (Some(incoming), Some(id)) = (&incoming, local_hot) {
            if let Err(error) = incoming.discard_hot_local(id).await {
                tracing::warn!(job_id=%job.id, %error, "local hot source cleanup deferred");
            }
        }
        match prepared {
            Ok(prepared) => {
                let staged_bytes = prepared.spool.bytes();
                super::observability::prepared(
                    prepared.metrics.source_read_bytes,
                    staged_bytes,
                    prepared.metrics.prepare_ms,
                );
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
                        settings.pack_upload_concurrency,
                        &mut pending,
                    )
                    .await?;
                    pending_bytes = 0;
                    pending_manifest_memory = 0;
                    if deferred {
                        worker
                            .defer_claimed(&job, "backend unavailable after batch deferral")
                            .await?;
                        pause_or_shutdown(
                            Duration::from_secs(settings.worker_retry_seconds),
                            &shutdown,
                        )
                        .await;
                        return Ok(());
                    }
                }
                pending_bytes = pending_bytes.saturating_add(staged_bytes);
                pending_manifest_memory = pending_manifest_memory.saturating_add(manifest_memory);
                Context::current().span().set_attribute(KeyValue::new("ow.storage.job.result", "prepared_for_batch"));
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
                        settings.pack_upload_concurrency,
                        &mut pending,
                    )
                    .await?;
                    pending_bytes = 0;
                    pending_manifest_memory = 0;
                    if deferred {
                        pause_or_shutdown(
                            Duration::from_secs(settings.worker_retry_seconds),
                            &shutdown,
                        )
                        .await;
                    }
                }
            }
            Err(err) => {
                tracing::warn!(job_id=%job.id, error=%err, "dedup job failed");
                Context::current().span().set_status(opentelemetry::trace::Status::error("archive preparation failed"));
                let detail = format!("{err:#}");
                let backend_failure = is_backend_failure(&err);
                if detail.contains("disk reserve reached") || backend_failure {
                    worker.defer_claimed(&job, &detail).await?;
                    for item in pending.drain(..) {
                        worker
                            .defer_claimed(&item.job, "backend unavailable during batch preparation")
                            .await?;
                    }
                    pending_bytes = 0;
                    pending_manifest_memory = 0;
                    pause_or_shutdown(
                        Duration::from_secs(settings.worker_retry_seconds),
                        &shutdown,
                    )
                    .await;
                } else {
                    worker.finish_claimed(&job, Some(&detail)).await?;
                }
            }
        }
        Ok::<(), anyhow::Error>(())
        }).await?;
    }
}

fn is_transaction_conflict(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<sqlx::Error>()
            .and_then(sqlx::Error::as_database_error)
            .and_then(|error| error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
            .is_some_and(|error| matches!(error.number(), 1213 | 1205))
    })
}

pub(crate) fn is_backend_failure(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause.is::<object_store::Error>()
            || cause.is::<crate::loader::dedup::commit::PackOutcomeUnknown>()
            || cause.is::<crate::loader::dedup::commit::ReservationBusy>()
            || cause.is::<s3::error::S3Error>()
            || cause.is::<sqlx::Error>()
            || cause.is::<StoragePaused>()
            // std::io::Error does not necessarily expose the wrapped SQL
            // error itself through Error::source(). Buffered staging retains
            // it as the io error's payload, so inspect that explicitly.
            || cause.downcast_ref::<std::io::Error>().and_then(|e| e.get_ref())
                .is_some_and(|inner| inner.is::<sqlx::Error>())
            || cause.downcast_ref::<std::io::Error>().and_then(|e| e.get_ref())
                .is_some_and(|inner| inner.is::<crate::loader::dedup::staging::StagingBudgetExhausted>())
            || cause.downcast_ref::<std::io::Error>().and_then(|e| e.get_ref())
                .is_some_and(|inner| inner.is::<crate::loader::dedup::staging::DiskReserveReached>())
    })
}
