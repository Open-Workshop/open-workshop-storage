use super::same_source;

#[test]
fn metrics_snapshot_requires_an_explicit_bounded_interval() {
    assert_eq!(super::metrics_snapshot_interval(None, None).unwrap(), None);
    assert!(super::metrics_snapshot_interval(Some("http://collector/v1/metrics"), None).is_err());
    assert!(
        super::metrics_snapshot_interval(Some("http://collector/v1/metrics"), Some("0")).is_err()
    );
    assert!(
        super::metrics_snapshot_interval(Some("http://collector/v1/metrics"), Some("86401"))
            .is_err()
    );
    assert_eq!(
        super::metrics_snapshot_interval(Some("http://collector/v1/metrics"), Some("30")).unwrap(),
        Some(std::time::Duration::from_secs(30))
    );
}

#[test]
fn private_socket_directory_is_checked_even_before_socket_exists() {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    let root = std::env::temp_dir().join(format!("ow-private-socket-{}", uuid::Uuid::new_v4()));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .unwrap();
    assert!(super::validate_private_socket_parent(&root.join("loader.sock")).is_ok());
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o750)).unwrap();
    assert!(super::validate_private_socket_parent(&root.join("loader.sock")).is_err());
    std::fs::remove_dir(root).unwrap();
}

#[test]
fn source_identity_detects_same_size_content_changes() {
    let path = std::env::temp_dir().join(format!("ow-identity-{}", uuid::Uuid::new_v4()));
    std::fs::write(&path, b"before").unwrap();
    let before = std::fs::metadata(&path).unwrap();
    std::fs::write(&path, b"after!").unwrap();
    // Make the timestamp change explicit; filesystem clocks may have a
    // coarser resolution than a short sleep, especially on shared mounts.
    let later = before.modified().unwrap() + std::time::Duration::from_secs(2);
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(later))
        .unwrap();
    let after = std::fs::metadata(&path).unwrap();
    assert!(!same_source(&before, &after));
    std::fs::remove_file(path).unwrap();
}

/// Uses an explicitly isolated local database and the local S3 test endpoint.
#[tokio::test]
async fn shutdown_waits_for_an_inflight_private_upload() -> anyhow::Result<()> {
    use std::{os::unix::fs::PermissionsExt, sync::Arc, time::Duration};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_util::sync::CancellationToken;
    let Ok(url) = std::env::var("OW_DEDUP_SHUTDOWN_DATABASE_URL") else {
        eprintln!("skipped: OW_DEDUP_SHUTDOWN_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_SHUTDOWN_DATABASE_NAME")?;
    let endpoint = std::env::var("AWS_ENDPOINT_URL")?;
    let bucket = std::env::var("GARAGE_DEFAULT_BUCKET")?;
    anyhow::ensure!(
        name.starts_with("ow_dedup_")
            && name.ends_with("_test")
            && endpoint == "http://127.0.0.1:3900"
            && bucket == "ow-storage-dev",
        "isolated local services required"
    );
    let root = std::env::temp_dir().join(format!("ow-loader-stop-{}", uuid::Uuid::new_v4()));
    let sources = root.join("sources");
    let staging = root.join("staging");
    std::fs::create_dir(&root)?;
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))?;
    std::fs::create_dir(&sources)?;
    std::fs::create_dir(&staging)?;
    std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(0o700))?;
    let socket = root.join("loader.sock");
    let settings = super::Settings {
        socket: socket.clone(),
        source_root: sources.clone(),
        file_source_root: sources.clone(),
        staging_root: staging,
        database_url: url.clone(),
        database_name: name,
        s3_endpoint: endpoint,
        s3_bucket: bucket,
        s3_prefix: format!("__ow_stop_test_{}", uuid::Uuid::new_v4()),
        s3_region: std::env::var("AWS_DEFAULT_REGION")?,
        s3_access_key: std::env::var("GARAGE_DEFAULT_ACCESS_KEY")?,
        s3_secret_key: std::env::var("GARAGE_DEFAULT_SECRET_KEY")?,
        staging_limit: 10 * 1024 * 1024,
        staging_budget: Arc::new(super::StagingBudget::new(10 * 1024 * 1024)?),
        checkpoint_max_chunks: 10000,
        checkpoint_max_manifest_bytes: 1048576,
        disk_reserve: 0,
        max_source: 1024 * 1024,
        max_unpacked: 1024 * 1024,
        pack_limit: 1024 * 1024,
        response_layout: crate::shared::dedup_response_layout::Settings::new(
            4, 4096, 1048576, 1048576,
        )
        .unwrap(),
        archive_workers: 1,
        resource_workers: 1,
        db_max_connections: 5,
        pack_upload_concurrency: 2,
        pack_upload_memory_limit: 1024 * 1024 * 1024,
        resource_upload_concurrency: 2,
        resource_upload_memory_limit: 33554432,
        chunk_params: super::ChunkParams {
            min: 32768,
            average: 131072,
            max: 524288,
        },
        compression_level: 1,
        max_lzma_dictionary_bytes: 64 * 1024 * 1024,
        max_archive_entries: 100_000,
        read_bytes_per_second: 100 * 1024 * 1024,
        s3_timeout_seconds: 30,
        pack_confirm_timeout_seconds: 30,
        pack_confirm_interval_seconds: 1,
        worker_retry_seconds: 60,
        worker_idle_seconds: 2,
        recovery_interval_seconds: 60,
        cleanup_interval_seconds: 600,
        cleanup_timeout_seconds: 30,
        cleanup_grace_seconds: 86400,
        cleanup_batch_size: 10,
        callback_poll_seconds: 1,
        callback_batch_size: 20,
        incoming_upload_timeout_seconds: 60,
        s3_checksum_verified: false,
        incoming_limit: Some(1024 * 1024),
        image_limits: None,
    };
    let shutdown = CancellationToken::new();
    let mut service = tokio::spawn(super::run(settings, shutdown.clone()));
    let mut client = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if service.is_finished() {
                anyhow::bail!("loader exited before accepting connections");
            }
            if let Ok(stream) = tokio::net::UnixStream::connect(&socket).await {
                break Ok::<_, anyhow::Error>(stream);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    let id = uuid::Uuid::new_v4();
    client.write_all(format!("PUT /incoming/{id} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhe").as_bytes()).await?;
    // Wait until the partially received upload exists before requesting shutdown.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !sources
            .join(".ow-incoming")
            .join(format!("part-{id}"))
            .exists()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    shutdown.cancel();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut service)
            .await
            .is_err(),
        "in-flight upload must drain"
    );
    client.write_all(b"llo").await?;
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), client.read_to_end(&mut response)).await??;
    assert!(String::from_utf8_lossy(&response).contains("201 Created"));
    tokio::time::timeout(Duration::from_secs(10), service).await???;
    assert_eq!(
        std::fs::read(sources.join(".ow-incoming").join(id.to_string()))?,
        b"hello"
    );
    let pool = sqlx::MySqlPool::connect(&url).await?;
    let state: String =
        sqlx::query_scalar("SELECT CAST(state AS CHAR) FROM ow_dedup_incoming WHERE id=?")
            .bind(id.to_string())
            .fetch_one(&pool)
            .await?;
    assert_eq!(state, "ready");
    drop(client);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
