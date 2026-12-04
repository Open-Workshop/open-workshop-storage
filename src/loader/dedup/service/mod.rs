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
    ClientOptions, ObjectStore,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::net::UnixListener;

use crate::{
    loader::dedup::archive::{prepare_zip, ArchiveLimits},
    loader::dedup::commit::{
        cleanup_abandoned_packs, commit_archive, commit_archive_move, commit_batch, commit_delete,
        BatchItem, IngestMetrics,
    },
    loader::dedup::experimental::{ArchiveManifest, ChunkParams},
    loader::dedup::queue::{Job, Queue, StoragePaused, Worker},
    loader::dedup::staging::{BufferedStaging, Staging},
    loader::dedup::whole::{commit_file_move, delete_file, publish_version, register_version},
    loader::dedup::whole_transfer::{cleanup_abandoned_files, recover_multiparts, upload_verified},
};

mod api;
mod callback;
mod incoming;
mod public_upload;
mod settings;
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

pub async fn run(settings: Settings) -> anyhow::Result<()> {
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
    if let Ok(meta) = std::fs::symlink_metadata(&settings.socket) {
        let parent = settings
            .socket
            .parent()
            .ok_or_else(|| anyhow::anyhow!("socket parent missing"))?;
        if !meta.file_type().is_socket()
            || std::fs::metadata(parent)?.permissions().mode() & 0o077 != 0
        {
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
    let queue = Queue::open(&settings.database_url, &settings.database_name).await?;
    let bucket_identity = if settings.s3_prefix.is_empty() {
        settings.s3_bucket.clone()
    } else {
        format!("{}/{}", settings.s3_bucket, settings.s3_prefix)
    };
    let worker = queue
        .worker_for_storage(&settings.s3_endpoint, &bucket_identity, &settings.s3_region)
        .await?;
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
        if uuid::Uuid::parse_str(id).is_ok() && entry.file_type()?.is_file() {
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
    let store = if settings.s3_checksum_verified {
        store_builder.with_checksum_algorithm(Checksum::SHA256)
    } else {
        store_builder
    }
    .build()?;
    let store: Arc<dyn ObjectStore> = if settings.s3_prefix.is_empty() {
        Arc::new(store)
    } else {
        Arc::new(PrefixStore::new(store, settings.s3_prefix.as_str()))
    };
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
    let callbacks = if std::env::var("OW_DEDUP_MANAGER_CALLBACKS").as_deref() == Ok("1") {
        Some(callback::Sender::new(
            queue.clone(),
            incoming
                .clone()
                .ok_or_else(|| anyhow::anyhow!("callbacks require incoming storage"))?,
            crate::shared::config::AppConfig::load(),
        )?)
    } else {
        None
    };
    let router = api::router(queue, incoming);
    let worker = worker::worker_loop(worker, lookup_pool, settings, store, bucket);
    let notify = async move {
        match callbacks {
            Some(sender) => sender.run().await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::select! {
        result = worker => result,
        result = axum::serve(listener, router) => { result?; Ok(()) },
        _ = notify => anyhow::bail!("manager notification loop stopped"),
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/dedup_service.rs"]
mod tests;
