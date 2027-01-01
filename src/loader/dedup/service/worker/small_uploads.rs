use super::*;
use crate::loader::dedup::whole::{mark_verified_with_metrics, FileVersionMetrics};
use crate::loader::dedup::whole_transfer::{upload_small_object, WholeTransferMetrics};
use opentelemetry::trace::FutureExt;
use tokio::task::JoinSet;

#[cfg(test)]
#[path = "../../../../../tests/unit/loader/small_uploads.rs"]
mod tests;

pub(super) struct Completed {
    job: Job,
    version: uuid::Uuid,
    logical_bytes: Option<u64>,
    hot: Option<uuid::Uuid>,
    hash_ms: u64,
    outcome: anyhow::Result<WholeTransferMetrics>,
    context: Context,
    _progress: Option<Registration>,
}

pub(super) type Uploads = JoinSet<Completed>;

pub(super) fn reservation_bytes(size: u64) -> anyhow::Result<u32> {
    let bytes = size
        .checked_mul(2)
        .ok_or_else(|| anyhow::anyhow!("resource upload reservation overflow"))?
        .max(1);
    Ok(u32::try_from(bytes)?)
}

pub(super) fn start(
    uploads: &mut Uploads,
    store: Arc<dyn ObjectStore>,
    job: Job,
    version: uuid::Uuid,
    prepared: PreparedWhole,
    hot: Option<uuid::Uuid>,
    reservation: (tokio::sync::OwnedSemaphorePermit, Option<Registration>),
) {
    let context = Context::current();
    uploads.spawn(async move {
        let PreparedWhole {
            file,
            size,
            hash,
            logical_bytes,
            hash_ms,
            content_type,
            _scratch,
        } = prepared;
        let outcome = crate::shared::telemetry::operation(
            "Storage: upload resource to S3",
            job_attributes(&job),
            upload_small_object(store.as_ref(), version, file, size, hash, &content_type),
        )
        .with_context(context.clone())
        .await;
        drop(_scratch);
        drop(reservation.0);
        Completed {
            job,
            version,
            hot,
            logical_bytes,
            hash_ms,
            outcome,
            context,
            _progress: reservation.1,
        }
    });
}

pub(super) async fn finish(
    worker: &mut Worker,
    incoming: &Option<Arc<incoming::Incoming>>,
    completed: Result<Completed, tokio::task::JoinError>,
) -> anyhow::Result<bool> {
    // A panic loses its job metadata: stop the worker and let durable queue
    // recovery reclaim all unfinished jobs after acquiring the lock again.
    let Completed {
        job,
        version,
        hot,
        logical_bytes,
        hash_ms,
        outcome,
        context,
        _progress,
    } = completed?;
    let result = async {
        let metrics = outcome?;
        mark_verified_with_metrics(
            worker,
            &job,
            version,
            &FileVersionMetrics {
                upload_ms: metrics.upload_ms,
                verify_ms: metrics.verify_ms,
                part_count: metrics.parts,
                source_bytes: metrics.source_bytes,
                source_hash_ms: Some(hash_ms),
            },
        )
        .await?;
        crate::shared::telemetry::operation(
            "Storage: publish resource version",
            job_attributes(&job),
            publish_version_with_size(worker, &job, version, logical_bytes),
        )
        .await
    }
    .with_context(context)
    .await;
    if let (Some(incoming), Some(id)) = (incoming, hot) {
        if let Err(error) = incoming.discard_hot_local(id).await {
            tracing::warn!(job_id=%job.id, %error, "local hot source cleanup deferred");
        }
    }
    match result {
        Ok(()) => {
            tracing::info!(job_id=%job.id, "whole-file operation complete");
            Ok(false)
        }
        Err(error) if is_backend_failure(&error) => {
            tracing::warn!(job_id=%job.id, %error, "resource upload deferred");
            worker.defer_claimed(&job, &format!("{error:#}")).await?;
            Ok(true)
        }
        Err(error) => {
            tracing::warn!(job_id=%job.id, %error, "resource upload failed");
            worker
                .finish_claimed(&job, Some(&format!("{error:#}")))
                .await?;
            Ok(false)
        }
    }
}
