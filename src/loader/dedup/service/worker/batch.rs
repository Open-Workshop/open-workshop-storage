use super::*;
use opentelemetry::trace::FutureExt as OtelFutureExt;

pub(super) fn manifest_memory_estimate(manifest: &ArchiveManifest) -> usize {
    let mut bytes = 0usize;
    for file in &manifest.files {
        bytes = bytes
            .saturating_add(256)
            .saturating_add(file.content.path.len())
            .saturating_add(file.content.chunks.len().saturating_mul(64));
    }
    for directory in &manifest.directories {
        bytes = bytes.saturating_add(128 + directory.len());
    }
    for link in &manifest.symlinks {
        bytes = bytes.saturating_add(256 + link.path.len() + link.target.len());
    }
    bytes
}

pub(super) async fn flush_staged(
    worker: &mut Worker,
    store: &dyn ObjectStore,
    pack_limit: usize,
    concurrency: usize,
    pending: &mut Vec<StagedJob>,
) -> anyhow::Result<bool> {
    if pending.is_empty() {
        return Ok(false);
    }
    let attributes = vec![
        KeyValue::new("ow.storage.batch.jobs", pending.len() as i64),
        KeyValue::new("ow.storage.pack.upload_concurrency", concurrency as i64),
        KeyValue::new("ow.storage.pack.limit_bytes", pack_limit as i64),
        KeyValue::new(
            "ow.storage.job.ids",
            opentelemetry::Value::Array(opentelemetry::Array::String(
                pending
                    .iter()
                    .map(|item| item.job.id.clone().into())
                    .collect(),
            )),
        ),
    ];
    crate::shared::telemetry::operation("Storage: commit archive batch", attributes, async {
        let result = if pending.len() == 1 {
                let item = &mut pending[0];
                commit_archive(
                    worker,
                    store,
                    &item.job,
                    &item.prepared.manifest,
                    item.prepared.source_sha,
                    item.prepared.source_bytes,
                    &mut item.prepared.spool,
                    pack_limit,
                    concurrency,
                    &item.prepared.metrics,
                )
                .await
            } else {
                let mut items: Vec<_> = pending
                    .iter_mut()
                    .map(|item| BatchItem {
                        job: &item.job,
                        manifest: &item.prepared.manifest,
                        source_sha256: item.prepared.source_sha,
                        source_bytes: item.prepared.source_bytes,
                        spool: &mut item.prepared.spool,
                        metrics: &item.prepared.metrics,
                    })
                    .collect();
                commit_batch(worker, store, &mut items, pack_limit, concurrency).await
            };
        if result.is_err() {
            Context::current().span().set_status(opentelemetry::trace::Status::error("batch commit failed"));
        }
        match result {
        Ok(()) => {
            tracing::info!(jobs = pending.len(), "dedup batch complete");
            pending.clear();
            Ok(false)
        }
        Err(err) if err.is::<crate::loader::dedup::commit::ReservationBusy>() && pending.len() > 1 => {
            // A group which already owns an intent must remain intact. If the
            // reservation was never acquired, isolate conflicts so one shared
            // chunk does not delay unrelated archives in the same batch.
            let mut query: sqlx::QueryBuilder<sqlx::MySql> = sqlx::QueryBuilder::new(
                "SELECT COUNT(*) FROM ow_dedup_operation_jobs WHERE job_id IN ("
            );
            let mut ids = query.separated(",");
            for item in pending.iter() { ids.push_bind(&item.job.id); }
            ids.push_unseparated(")");
            let existing: i64 = query.build_query_scalar().fetch_one(&mut *worker.connection).await?;
            if existing != 0 {
                let jobs: Vec<_> = pending.iter().map(|item| &item.job).collect();
                worker.defer_claimed_many_for(&jobs, &format!("{err:#}"), pending[0].prepared.metrics.s3_confirm_interval.as_secs()).await?;
                pending.clear();
                return Ok(false);
            }
            let mut delayed = false;
            for item in pending.drain(..) {
                let mut one = vec![item];
                delayed |= Box::pin(flush_staged(worker, store, pack_limit, concurrency, &mut one)).await?;
            }
            Ok(delayed)
        }
        Err(err) if err.is::<crate::loader::dedup::commit::PackOutcomeUnknown>()
            || err.is::<crate::loader::dedup::commit::ReservationBusy>() => {
            let detail = format!("{err:#}");
            // Both a conflicting reservation and an unresolved S3 result get
            // a single recheck at the configured interval, without holding
            // this worker in the confirmation polling loop between attempts.
            let delay = pending[0].prepared.metrics.s3_confirm_interval.as_secs();
            let jobs: Vec<_> = pending.iter().map(|item| &item.job).collect();
            worker.defer_claimed_many_for(&jobs, &detail, delay).await?;
            pending.clear();
            Ok(false)
        }
        Err(err)
            if is_backend_failure(&err) || format!("{err:#}").contains("disk reserve reached") =>
        {
            let detail = format!("{err:#}");
            for item in pending.iter() {
                worker.defer_claimed(&item.job, &detail).await?;
            }
            pending.clear();
            Ok(true)
        }
        Err(err) if pending.len() > 1 => {
            // A malformed or already existing archive must not fail the other
            // archives. Retry individually to isolate the offending job.
            tracing::warn!(error=%err, jobs=pending.len(), "dedup batch falling back to individual jobs");
            let mut deferred = false;
            for mut item in pending.drain(..) {
                if deferred {
                    worker
                        .defer_claimed(&item.job, "backend unavailable after batch fallback")
                        .await?;
                    continue;
                }
                let result = crate::shared::telemetry::operation("Storage: retry archive commit", job_attributes(&item.job), async {
                    let result = commit_archive(
                    worker,
                    store,
                    &item.job,
                    &item.prepared.manifest,
                    item.prepared.source_sha,
                    item.prepared.source_bytes,
                    &mut item.prepared.spool,
                    pack_limit,
                    concurrency,
                    &item.prepared.metrics,
                )
                    .await;
                    if let Err(error) = &result {
                        tracing::warn!(job_id=%item.job.id, %error, "individual archive commit failed");
                    }
                    result
                }).with_context(Context::new()).await;
                if let Err(error) = result {
                    let detail = format!("{error:#}");
                    if is_backend_failure(&error) || detail.contains("disk reserve reached") {
                        worker.defer_claimed(&item.job, &detail).await?;
                        deferred = true;
                    } else {
                        worker.finish_claimed(&item.job, Some(&detail)).await?;
                    }
                }
            }
            Ok(deferred)
        }
        Err(err) => {
            let detail = format!("{err:#}");
            worker.finish_claimed(&pending[0].job, Some(&detail)).await?;
            pending.clear();
            Ok(false)
        }
        }
    }).with_context(Context::new()).await
}
