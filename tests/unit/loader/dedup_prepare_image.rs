use super::*;
use crate::loader::dedup::queue::Queue;
use image::{codecs::webp::WebPEncoder, ColorType, ImageEncoder};

#[tokio::test]
async fn image_preparation_checks_receipt_and_stages_webp() -> anyhow::Result<()> {
    let mut image = Vec::new();
    WebPEncoder::new_lossless(&mut image).write_image(
        &[20, 40, 60, 128],
        1,
        1,
        ColorType::Rgba8.into(),
    )?;
    let Some(result) = stage_image(image).await? else {
        return Ok(());
    };
    assert_eq!(
        image::load_from_memory(&result)?
            .to_rgba8()
            .get_pixel(0, 0)
            .0,
        [20, 40, 60, 128]
    );
    Ok(())
}

#[tokio::test]
async fn image_preparation_stages_animated_gif_as_webp() -> anyhow::Result<()> {
    let mut image = Vec::new();
    {
        let mut writer = gif::Encoder::new(&mut image, 1, 1, &[255, 0, 0, 0, 255, 0])?;
        for index in [0, 1] {
            writer.write_frame(&gif::Frame {
                width: 1,
                height: 1,
                delay: 7,
                buffer: std::borrow::Cow::Owned(vec![index]),
                ..Default::default()
            })?;
        }
    }
    let Some(result) = stage_image(image).await? else {
        return Ok(());
    };
    let mut frames = webp_animation::Decoder::new(&result)?.into_iter();
    for (timestamp, pixel) in [(70, [255, 0, 0, 255]), (140, [0, 255, 0, 255])] {
        let frame = frames.next().expect("missing staged frame");
        assert_eq!(frame.timestamp(), timestamp);
        assert_eq!(frame.data(), pixel);
    }
    assert!(frames.next().is_none());
    Ok(())
}

async fn stage_image(image: Vec<u8>) -> anyhow::Result<Option<Vec<u8>>> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(None);
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let pool = queue.read_pool();
    let root = std::env::temp_dir().join(format!("ow-image-test-{}", uuid::Uuid::new_v4()));
    let source_root = root.join("source");
    let staging_root = root.join("staging");
    std::fs::create_dir_all(source_root.join(".ow-incoming"))?;
    std::fs::create_dir(&staging_root)?;
    let id = uuid::Uuid::new_v4();
    let source = source_root.join(".ow-incoming").join(id.to_string());
    std::fs::write(&source, &image)?;
    let sha: String = Sha256::digest(&image)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    queue
        .register_incoming(id, image.len() as u64, &sha)
        .await?;
    let attrs = serde_json::json!({"upload":{"image_conversion":"webp"}});
    queue
        .enqueue_file(
            "put_file",
            &format!("prepared/file/{id}"),
            &format!(".ow-incoming/{id}"),
            &attrs,
            id,
        )
        .await?;
    let job = queue
        .get(&id.to_string())
        .await?
        .ok_or_else(|| anyhow::anyhow!("job missing"))?;
    let settings = Settings {
        socket: root.join("unused.sock"),
        source_root: source_root.clone(),
        file_source_root: source_root.clone(),
        staging_root: staging_root.clone(),
        database_url: url,
        database_name: name,
        s3_endpoint: "http://127.0.0.1:3900".into(),
        s3_bucket: "test".into(),
        s3_prefix: String::new(),
        s3_region: "local".into(),
        s3_access_key: String::new(),
        s3_secret_key: String::new(),
        staging_limit: 1024 * 1024,
        staging_budget: Arc::new(StagingBudget::new(1024 * 1024)?),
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
        chunk_params: ChunkParams {
            min: 32768,
            average: 131072,
            max: 524288,
        },
        compression_level: 1,
        max_lzma_dictionary_bytes: 64 * 1024 * 1024,
        max_archive_entries: 100_000,
        read_bytes_per_second: 1024 * 1024,
        s3_timeout_seconds: 10,
        pack_confirm_timeout_seconds: 10,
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
        image_limits: Some(crate::loader::dedup::service::settings::ImageLimits {
            source_bytes: 1024 * 1024,
            output_bytes: 1024 * 1024,
            pixels: 1024,
        }),
    };
    let runtime = tokio::runtime::Handle::current();
    let settings_copy = settings.clone();
    let job_copy = job.clone();
    let pool_copy = pool.clone();
    let mut prepared = tokio::task::spawn_blocking(move || {
        prepare_whole(
            &settings_copy,
            &job_copy,
            pool_copy,
            runtime,
            &Meter::default(),
        )
    })
    .await??;
    let mut result = Vec::new();
    prepared.file.read_to_end(&mut result)?;
    assert_eq!(prepared.content_type, "image/webp");
    assert_eq!(prepared.size, result.len() as u64);
    assert_eq!(prepared.hash.as_slice(), Sha256::digest(&result).as_slice());
    assert_eq!(std::fs::read(&source)?, image);
    drop(prepared);
    assert_eq!(std::fs::read_dir(&staging_root)?.count(), 0);

    let mut altered = image.clone();
    let last = altered.len() - 1;
    altered[last] ^= 1;
    std::fs::write(&source, altered)?;
    let runtime = tokio::runtime::Handle::current();
    let pool_copy = pool.clone();
    let changed = tokio::task::spawn_blocking(move || {
        prepare_whole(&settings, &job, pool_copy, runtime, &Meter::default())
    })
    .await?;
    assert!(changed.is_err(), "changed input must not be published");
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(id.to_string())
        .execute(&pool)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
        .bind(id.to_string())
        .execute(&pool)
        .await?;
    std::fs::remove_dir_all(&root)?;
    Ok(Some(result))
}
