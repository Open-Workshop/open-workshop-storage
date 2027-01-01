//! Isolated Loader mode: durable queue, local Unix socket, S3/MySQL storage.
//! No legacy upload or migration routes are exposed by this mode.
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::{Component, Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    extract::{Path as AxumPath, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use object_store::{
    aws::{AmazonS3Builder, Checksum},
    prefix::PrefixStore,
    BackoffConfig, ClientOptions, ObjectStore, RetryConfig,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::net::UnixListener;

use crate::{
    loader::dedup::archive::{prepare_archive_with_progress, ArchiveLimits},
    loader::dedup::commit::{
        cleanup_abandoned_packs, commit_archive, commit_archive_move, commit_batch, commit_delete,
        reconcile_interrupted_intents, BatchItem, IngestMetrics,
    },
    loader::dedup::experimental::{ArchiveManifest, ChunkParams},
    loader::dedup::queue::{Job, Queue, StoragePaused, Worker},
    loader::dedup::staging::{BufferedStaging, Staging, StagingBudget},
    loader::dedup::whole::{
        commit_file_move, delete_file, publish_version_with_size, register_version,
    },
    loader::dedup::whole_transfer::{cleanup_abandoned_files, recover_multiparts, upload_verified},
};

mod api;
mod callback;
mod gc;
pub mod hot_admission;
mod hot_multipart;
mod hot_parts;
mod hot_public;
pub mod hot_queue_config;
pub mod hot_receive;
mod hot_resume;
pub mod hot_uploads;
mod incoming;
mod observability;
mod public_upload;
mod settings;
mod work_progress;
mod worker;

pub use settings::Settings;
#[cfg(test)]
pub(crate) use worker::is_backend_failure;
#[cfg(test)]
use worker::same_source;

fn safe_relative(value: &str) -> bool {
    !value.is_empty()
        && !value.contains('\0')
        && Path::new(value)
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
}

fn validate_private_socket_parent(socket: &Path) -> anyhow::Result<()> {
    let parent = socket
        .parent()
        .ok_or_else(|| anyhow::anyhow!("socket parent missing"))?;
    let metadata = std::fs::symlink_metadata(parent)?;
    if !metadata.file_type().is_dir() || metadata.permissions().mode() & 0o077 != 0 {
        anyhow::bail!("private socket parent must be a private directory");
    }
    Ok(())
}

fn metrics_snapshot_interval(
    endpoint: Option<&str>,
    configured: Option<&str>,
) -> anyhow::Result<Option<Duration>> {
    if endpoint.is_none_or(str::is_empty) {
        return Ok(None);
    }
    let value: u64 = configured
        .ok_or_else(|| {
            anyhow::anyhow!(
                "OW_DEDUP_METRICS_SNAPSHOT_SECONDS must be configured when exporting metrics"
            )
        })?
        .parse()
        .map_err(|_| {
            anyhow::anyhow!("OW_DEDUP_METRICS_SNAPSHOT_SECONDS must be a positive integer")
        })?;
    if !(1..=86_400).contains(&value) {
        anyhow::bail!("OW_DEDUP_METRICS_SNAPSHOT_SECONDS must be between 1 and 86400");
    }
    Ok(Some(Duration::from_secs(value)))
}

pub async fn run(
    settings: Settings,
    shutdown: tokio_util::sync::CancellationToken,
) -> anyhow::Result<()> {
    let collector = match gc::Settings::from_env()? {
        Some(gc) => {
            // Supervisors, children, the collector and at least one free
            // connection for short-lived transactions.
            anyhow::ensure!(
                settings.db_max_connections as usize
                    >= settings.archive_workers + settings.resource_workers + 4,
                "OW_DEDUP_DB_MAX_CONNECTIONS must leave a connection for the GC worker"
            );
            let notifier = gc.connect().await?;
            Some((gc, notifier))
        }
        None => None,
    };
    let tasks = tokio_util::task::TaskTracker::new();
    let metrics_interval = metrics_snapshot_interval(
        std::env::var("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")
            .ok()
            .as_deref(),
        std::env::var("OW_DEDUP_METRICS_SNAPSHOT_SECONDS")
            .ok()
            .as_deref(),
    )?;
    // Protect the private staging directory across databases or accidental
    // second processes before removing only files that this Loader can create.
    let staging_lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        // The lock file can be shared across restarts; preserve its contents.
        .truncate(false)
        .open(settings.staging_root.join(".loader.lock"))?;
    fs2::FileExt::try_lock_exclusive(&staging_lock)?;
    // A private runtime directory allows safe recovery of a stale socket after
    // a crash. Never remove a regular file, symlink or a listening socket.
    validate_private_socket_parent(&settings.socket)?;
    if let Ok(meta) = std::fs::symlink_metadata(&settings.socket) {
        if !meta.file_type().is_socket() {
            anyhow::bail!("socket path exists or runtime directory is not private");
        }
        match tokio::net::UnixStream::connect(&settings.socket).await {
            Ok(_) => anyhow::bail!("another process is listening on socket"),
            Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => {
                std::fs::remove_file(&settings.socket)?
            }
            Err(err) => return Err(err.into()),
        }
    }
    let queue = Queue::open_with_capacity(
        &settings.database_url,
        &settings.database_name,
        settings.db_max_connections,
    )
    .await?;
    let bucket_identity = if settings.s3_prefix.is_empty() {
        settings.s3_bucket.clone()
    } else {
        format!("{}/{}", settings.s3_bucket, settings.s3_prefix)
    };
    let (mut worker, mut resource_worker) = queue
        .workers_for_storage(&settings.s3_endpoint, &bucket_identity, &settings.s3_region)
        .await?;
    let checkpoint_rows: Vec<(Vec<u8>, u64)> =
        sqlx::query_as("SELECT spool_name,spool_bytes FROM ow_dedup_prepared_archives")
            .fetch_all(&queue.read_pool())
            .await?;
    let mut checkpoints = std::collections::HashSet::with_capacity(checkpoint_rows.len());
    for (name, expected_bytes) in checkpoint_rows {
        let name = String::from_utf8(name)?;
        let path = Staging::checkpoint_path(&settings.staging_root, &name)?;
        checkpoints.insert(name);
        match std::fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_file() => {
                settings
                    .staging_budget
                    .account_checkpoint(&path, metadata.len())?;
                if metadata.len() != expected_bytes {
                    tracing::warn!("prepared archive spool size differs from its checkpoint");
                }
            }
            Ok(_) => tracing::warn!("prepared archive spool is not a regular file"),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                tracing::warn!("prepared archive spool is missing")
            }
            Err(error) => return Err(error.into()),
        }
    }
    for entry in std::fs::read_dir(&settings.staging_root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(id) = name
            .strip_prefix("ow-dedup-")
            .and_then(|n| n.strip_suffix(".spool"))
        else {
            continue;
        };
        if uuid::Uuid::parse_str(id).is_ok()
            && !checkpoints.contains(name)
            && entry.file_type()?.is_file()
        {
            std::fs::remove_file(entry.path())?;
        }
    }
    let allow_http = settings.s3_endpoint.starts_with("http://");
    let store_builder = AmazonS3Builder::new()
        .with_endpoint(&settings.s3_endpoint)
        .with_bucket_name(&settings.s3_bucket)
        .with_region(&settings.s3_region)
        .with_access_key_id(&settings.s3_access_key)
        .with_secret_access_key(&settings.s3_secret_key)
        .with_client_options(
            ClientOptions::new().with_timeout(Duration::from_secs(settings.s3_timeout_seconds)),
        )
        .with_allow_http(allow_http)
        .with_virtual_hosted_style_request(false);
    let store_builder = if settings.s3_checksum_verified {
        store_builder.with_checksum_algorithm(Checksum::SHA256)
    } else {
        store_builder
    };
    // Archive PUTs must not be automatically repeated when a previous request
    // may still complete. Confirmation retries issue only GET requests.
    let archive_client = store_builder
        .clone()
        .with_retry(RetryConfig {
            max_retries: 0,
            retry_timeout: Duration::from_secs(settings.s3_timeout_seconds),
            backoff: BackoffConfig {
                init_backoff: Duration::from_secs(settings.pack_confirm_interval_seconds),
                max_backoff: Duration::from_secs(settings.pack_confirm_interval_seconds),
                base: 2.0,
            },
        })
        .build()?;
    let resource_client = store_builder.build()?;
    let wrap_store = |store: object_store::aws::AmazonS3| -> anyhow::Result<Arc<dyn ObjectStore>> {
        let store: Arc<dyn ObjectStore> = if settings.s3_prefix.is_empty() {
            Arc::new(store)
        } else {
            Arc::new(PrefixStore::new(store, settings.s3_prefix.as_str()))
        };
        crate::shared::s3_telemetry::instrument(
            store,
            &settings.s3_endpoint,
            &settings.s3_bucket,
            "primary",
        )
    };
    let archive_store = wrap_store(archive_client)?;
    let resource_store = wrap_store(resource_client)?;
    match tokio::time::timeout(
        Duration::from_secs(settings.cleanup_timeout_seconds),
        reconcile_interrupted_intents(&mut worker, settings.cleanup_batch_size),
    )
    .await
    {
        Ok(Ok(count)) if count > 0 => {
            tracing::info!(count, "interrupted archive intents reconciled")
        }
        Ok(Ok(_)) => {}
        Ok(Err(error)) => tracing::warn!(%error, "archive intent reconciliation deferred"),
        Err(_) => tracing::warn!("archive intent reconciliation timed out"),
    }
    let mut archive_children = Vec::with_capacity(settings.archive_workers);
    for _ in 0..settings.archive_workers {
        archive_children.push(queue.archive_child(&mut worker).await?);
    }
    let gc_worker = match collector {
        Some((gc, notifier)) => Some((queue.archive_child(&mut worker).await?, gc, notifier)),
        None => None,
    };
    let mut resource_children = Vec::with_capacity(settings.resource_workers);
    for _ in 0..settings.resource_workers {
        resource_children.push(queue.resource_child(&mut resource_worker).await?);
    }
    let credentials = s3::creds::Credentials::new(
        Some(&settings.s3_access_key),
        Some(&settings.s3_secret_key),
        None,
        None,
        None,
    )?;
    let bucket = s3::Bucket::new(
        &settings.s3_bucket,
        s3::Region::Custom {
            region: settings.s3_region.clone(),
            endpoint: settings.s3_endpoint.clone(),
        },
        credentials,
    )?
    .with_path_style()
    .with_request_timeout(Duration::from_secs(settings.s3_timeout_seconds))?;
    let listener = UnixListener::bind(&settings.socket)?;
    std::fs::set_permissions(&settings.socket, std::fs::Permissions::from_mode(0o600))?;
    let lookup_pool = queue.read_pool();
    let incoming = settings
        .incoming_limit
        .map(|limit| {
            incoming::Incoming::open(
                &settings.source_root,
                limit,
                settings.max_source,
                settings.disk_reserve,
            )
        })
        .transpose()?
        .map(Arc::new);
    let (hot_public, public_listen) = if std::env::var("OW_DEDUP_PUBLIC_ARCHIVE_UPLOADS").as_deref()
        == Ok("1")
    {
        let config = hot_queue_config::HotQueueConfig::from_env(&settings.s3_bucket)?;
        let admission = hot_admission::HotAdmission::open(
            lookup_pool.clone(),
            config.max_files,
            config.max_bytes,
            config.ticket_ttl_seconds,
            &config.storage_identity()?,
        )
        .await?;
        let uploads = hot_uploads::HotUploads::open(lookup_pool.clone()).await?;
        let receiver = Arc::new(hot_receive::HotReceiver::new(uploads, &config).await?);
        let listen = config.public_listen;
        (
            Some(hot_public::HotPublic {
                queue: queue.clone(),
                admission,
                receiver,
                config: crate::shared::config::AppConfig::load()?,
                image_enabled: std::env::var("OW_DEDUP_PUBLIC_IMAGE_UPLOADS").as_deref() == Ok("1"),
                max_source_bytes: settings.max_source,
                max_image_bytes: config.max_image_bytes,
                max_queue_bytes: config.max_bytes,
                notify_interval_ms: config.notify_interval_ms,
                recovery_batch_size: config.recovery_batch_size,
                recovery_grace_seconds: config.recovery_grace_seconds,
                shutdown: shutdown.clone(),
                tasks: tasks.clone(),
            }),
            Some(listen),
        )
    } else {
        (None, None)
    };
    let hot = hot_public.as_ref().map(|public| public.receiver.clone());
    if hot.is_some() {
        let incoming = incoming
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("hot uploads require incoming storage"))?;
        let cleaned = incoming.cleanup_hot_after_restart(&lookup_pool).await?;
        if cleaned != 0 {
            tracing::info!(
                count = cleaned,
                "removed recoverable hot staging files after restart"
            );
        }
    }
    let callbacks = if std::env::var("OW_DEDUP_MANAGER_CALLBACKS").as_deref() == Ok("1") {
        Some(callback::Sender::new(
            queue.clone(),
            incoming
                .clone()
                .ok_or_else(|| anyhow::anyhow!("callbacks require incoming storage"))?,
            hot.clone(),
            crate::shared::config::AppConfig::load()?,
            settings.callback_poll_seconds,
            settings.callback_batch_size,
        )?)
    } else {
        None
    };
    let recovery = hot_public.clone();
    let metrics_queue = queue.clone();
    let metrics_admission = hot_public.as_ref().map(|public| public.admission.clone());
    let public = match (hot_public, public_listen) {
        (Some(public), Some(address)) => {
            let listener = tokio::net::TcpListener::bind(address).await?;
            let moves = public_upload::move_router(
                queue.clone(),
                incoming
                    .clone()
                    .ok_or_else(|| anyhow::anyhow!("public uploads require incoming storage"))?,
                public.config.clone(),
                public.image_enabled,
                public.notify_interval_ms,
            );
            Some((
                listener,
                hot_public::router(public)
                    .merge(moves)
                    .merge(crate::shared::openapi_docs::loader_docs_router())
                    .layer(axum::middleware::from_fn(
                        crate::shared::telemetry::trace_request,
                    )),
            ))
        }
        (None, None) => None,
        _ => anyhow::bail!("inconsistent public upload configuration"),
    };
    let router = api::router_tracked(
        queue,
        incoming.clone(),
        settings.incoming_upload_timeout_seconds,
        tasks.clone(),
    )
    .layer(axum::middleware::from_fn(
        crate::shared::telemetry::trace_request,
    ));
    let resource_gate = Arc::new(tokio::sync::RwLock::new(false));
    let resource_futures: Vec<_> = resource_children
        .into_iter()
        .enumerate()
        .map(|(index, child)| {
            let mut per_worker = settings.clone();
            per_worker.resource_upload_concurrency /= settings.resource_workers;
            per_worker.resource_upload_memory_limit /= settings.resource_workers;
            worker::worker_loop(
                child,
                lookup_pool.clone(),
                per_worker,
                resource_store.clone(),
                bucket.clone(),
                worker::Sources {
                    incoming: incoming.clone(),
                    hot: hot.clone(),
                    resource_gate: Some(resource_gate.clone()),
                    resource_leader: index == 0,
                },
                shutdown.clone(),
            )
        })
        .collect();
    let resources = resource_worker.supervise(futures_util::future::try_join_all(resource_futures));
    let archive_futures: Vec<_> = archive_children
        .into_iter()
        .map(|child| {
            let mut per_worker = settings.clone();
            per_worker.pack_upload_concurrency /= settings.archive_workers;
            per_worker.read_bytes_per_second /= settings.archive_workers as u64;
            worker::worker_loop(
                child,
                lookup_pool.clone(),
                per_worker,
                archive_store.clone(),
                bucket.clone(),
                worker::Sources {
                    incoming: incoming.clone(),
                    hot: hot.clone(),
                    resource_gate: None,
                    resource_leader: false,
                },
                shutdown.clone(),
            )
        })
        .collect();
    let collect = async {
        if let Some((child, gc, notifier)) = gc_worker {
            gc::run(child, archive_store, &notifier, &gc, &shutdown).await?;
        }
        Ok::<(), anyhow::Error>(())
    };
    let worker = worker.supervise(async {
        let (finished, ()) =
            tokio::try_join!(futures_util::future::try_join_all(archive_futures), collect)?;
        Ok(finished)
    });
    let notify_shutdown = shutdown.clone();
    let notify = async move {
        match callbacks {
            Some(sender) => sender.run(notify_shutdown).await,
            None => notify_shutdown.cancelled().await,
        }
    };
    let recover_shutdown = shutdown.clone();
    let recover = async move {
        match recovery {
            Some(public) => public.recovery_loop().await,
            None => recover_shutdown.cancelled().await,
        }
    };
    let metrics_shutdown = shutdown.clone();
    let metrics = async move {
        match metrics_interval {
            Some(interval) => {
                tokio::select! {
                    _ = observability::snapshot_loop(metrics_queue, metrics_admission, interval) => {},
                    _ = metrics_shutdown.cancelled() => {},
                }
            }
            None => metrics_shutdown.cancelled().await,
        }
    };
    let public_shutdown = shutdown.clone();
    let serve_public = async move {
        match public {
            Some((listener, router)) => {
                axum::serve(listener, router)
                    .with_graceful_shutdown(public_shutdown.clone().cancelled_owned())
                    .await?;
                if public_shutdown.is_cancelled() {
                    Ok(())
                } else {
                    anyhow::bail!("public upload listener stopped")
                }
            }
            None => {
                public_shutdown.cancelled().await;
                Ok(())
            }
        }
    };
    let private_shutdown = shutdown.clone();
    let serve_private = async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(private_shutdown.cancelled_owned())
            .await?;
        Ok::<(), anyhow::Error>(())
    };
    tokio::pin!(
        worker,
        resources,
        serve_private,
        serve_public,
        notify,
        recover,
        metrics
    );
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => {
            let (archive, resource, private, public, _, _, _) = tokio::join!(
                &mut worker, &mut resources, &mut serve_private, &mut serve_public,
                &mut notify, &mut recover, &mut metrics
            );
            tasks.close();
            tasks.wait().await;
            archive?; resource?; private?; public?;
            Ok(())
        },
        result = &mut worker => result,
        result = &mut resources => result,
        result = &mut serve_private => result,
        result = &mut serve_public => result,
        _ = &mut notify => anyhow::bail!("manager notification loop stopped"),
        _ = &mut recover => anyhow::bail!("hot queue recovery loop stopped"),
        _ = &mut metrics => anyhow::bail!("metrics snapshot loop stopped"),
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/dedup_service.rs"]
mod tests;
