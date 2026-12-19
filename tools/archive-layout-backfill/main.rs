//! One-time, resumable preparation of sparse logical archive positions.
//! This executable is independent from Loader and never reads S3 objects.

use std::{collections::HashMap, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use futures_util::{stream, StreamExt};
use open_workshop_storage::{
    distributor::dedup::{catalog::Catalog, manifest_lease::ManifestLease},
    shared::{
        dedup_format::decode_archive_manifest,
        dedup_layout_store,
        dedup_response_layout::{self, ChunkSize, Settings},
        manifest_readers::{self, Acquisition},
    },
};
use sqlx::{mysql::MySqlPoolOptions, MySqlPool};

fn required(name: &str) -> Result<String> {
    let value = std::env::var(name).with_context(|| format!("{name} must be configured"))?;
    anyhow::ensure!(!value.is_empty(), "{name} must not be empty");
    Ok(value)
}

fn number<T: std::str::FromStr>(name: &str) -> Result<T> {
    required(name)?
        .parse()
        .map_err(|_| anyhow::anyhow!("{name} must be an integer"))
}

async fn pending(pool: &MySqlPool, after: &[u8], batch: u32) -> Result<Vec<Vec<u8>>> {
    Ok(sqlx::query_scalar(
        "SELECT a.object_key FROM ow_dedup_archives a FORCE INDEX (PRIMARY) \
         LEFT JOIN ow_dedup_archive_layout l FORCE INDEX (PRIMARY) ON l.object_key=a.object_key \
         WHERE a.object_key>? AND (l.object_key IS NULL OR l.format_revision<>? OR l.zstd_version<>? OR l.torrent_bytes IS NULL) \
         ORDER BY a.object_key LIMIT ?",
    ).bind(after).bind(dedup_response_layout::FORMAT_REVISION).bind(dedup_response_layout::zstd_version()).bind(batch).fetch_all(pool).await?)
}

struct Config {
    layout: Settings,
    ttl: Duration,
    heartbeat: Duration,
    idle: Duration,
    max_manifest_bytes: usize,
}

async fn build_one(
    pool: &MySqlPool,
    catalog: &Catalog,
    key: &str,
    config: &Config,
) -> Result<bool> {
    let read =
        match manifest_readers::acquire(pool, key, config.ttl, config.max_manifest_bytes).await? {
            Acquisition::Active(read) => read,
            Acquisition::Missing | Acquisition::Retiring => return Ok(false),
        };
    let reader_id = read.lease.id();
    let guard = ManifestLease::start(
        pool.clone(),
        read.lease,
        config.ttl,
        config.heartbeat,
        config.idle,
    )?;
    let result: Result<bool> = async {
    let resolved = guard.while_valid(catalog.archive_for_response(key)).await??;
    let Some(resolved) = resolved else { return Ok(false) };
    let blob = read.manifest;
    let settings = config.layout;
    let max_manifest = config.max_manifest_bytes;
    let build = tokio::task::spawn_blocking(move || {
        let manifest = decode_archive_manifest(&blob, max_manifest)?;
        anyhow::ensure!(manifest == resolved.manifest, "manifest changed during migration");
        let sizes: HashMap<_, _> = resolved.chunks.into_iter().map(|(id, chunk)| (id, ChunkSize { plain: chunk.plain_size, stored: chunk.location.stored_size })).collect();
        let layout = dedup_response_layout::build(&manifest, &sizes, settings.checkpoint_interval, settings.max_checkpoints, settings.max_range_bytes)?;
        dedup_layout_store::prepare(&blob, &layout, dedup_response_layout::torrent_bytes(&manifest, &sizes)?, settings.max_bytes, settings.max_checkpoints)
    });
    let prepared = guard.while_valid(build).await???;
    guard.progress();
    let mut tx = pool.begin().await?;
    if !manifest_readers::lock_valid_reader(&mut tx, key, reader_id).await? { tx.rollback().await?; return Ok(false); }
    sqlx::query("DELETE FROM ow_dedup_archive_layout WHERE object_key=? AND (format_revision<>? OR zstd_version<>?)")
        .bind(key.as_bytes()).bind(dedup_response_layout::FORMAT_REVISION).bind(dedup_response_layout::zstd_version()).execute(&mut *tx).await?;
    let exists: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archive_layout WHERE object_key=?")
        .bind(key.as_bytes()).fetch_one(&mut *tx).await?;
    if exists == 0 {
        dedup_layout_store::insert(&mut tx, key, &prepared).await?;
    } else {
        sqlx::query("UPDATE ow_dedup_archive_layout SET torrent_bytes=? WHERE object_key=? AND torrent_bytes IS NULL")
            .bind(prepared.torrent_bytes()).bind(key.as_bytes()).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(true)
    }.await;
    let release = guard.finish().await;
    match (result, release) {
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(error),
        (Ok(value), Ok(())) => Ok(value),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let url = required("OW_DISTRIBUTOR_DATABASE_URL")?;
    let database = required("OW_DISTRIBUTOR_DATABASE_NAME")?;
    let endpoint = required("OW_DISTRIBUTOR_S3_ENDPOINT")?;
    let bucket = required("OW_DISTRIBUTOR_S3_BUCKET")?;
    let prefix = std::env::var("OW_DISTRIBUTOR_S3_PREFIX")?;
    let identity = if prefix.is_empty() {
        bucket
    } else {
        format!("{bucket}/{prefix}")
    };
    let region = required("OW_DISTRIBUTOR_S3_REGION")?;
    let lookup = number("OW_DISTRIBUTOR_CHUNK_LOOKUP_BATCH")?;
    let config = Config {
        layout: Settings::new(
            number("OW_LAYOUT_BACKFILL_CHECKPOINT_INTERVAL")?,
            number("OW_LAYOUT_BACKFILL_MAX_CHECKPOINTS")?,
            number("OW_LAYOUT_BACKFILL_MAX_BYTES")?,
            number("OW_LAYOUT_BACKFILL_MAX_RANGE_BYTES")?,
        )?,
        ttl: Duration::from_secs(number("OW_DISTRIBUTOR_MANIFEST_LEASE_SECONDS")?),
        heartbeat: Duration::from_secs(number("OW_DISTRIBUTOR_MANIFEST_HEARTBEAT_SECONDS")?),
        idle: Duration::from_secs(number("OW_DISTRIBUTOR_MANIFEST_IDLE_SECONDS")?),
        max_manifest_bytes: number("OW_LAYOUT_BACKFILL_MAX_MANIFEST_BYTES")?,
    };
    let batch: u32 = number("OW_LAYOUT_BACKFILL_BATCH")?;
    let concurrency: usize = number("OW_LAYOUT_BACKFILL_CONCURRENCY")?;
    let delay: u64 = number("OW_LAYOUT_BACKFILL_PAUSE_MS")?;
    let max_items: u64 = number("OW_LAYOUT_BACKFILL_MAX_ITEMS")?;
    let log_every: u64 = number("OW_LAYOUT_BACKFILL_LOG_EVERY")?;
    anyhow::ensure!(
        (1..=1000).contains(&batch)
            && (1..=8).contains(&concurrency)
            && delay <= 60_000
            && log_every > 0
            && (1..=64 * 1024 * 1024).contains(&config.max_manifest_bytes),
        "invalid backfill limits"
    );
    anyhow::ensure!(
        !config.ttl.is_zero()
            && config.ttl <= Duration::from_secs(3600)
            && !config.heartbeat.is_zero()
            && config.heartbeat <= config.ttl / 3
            && config.idle >= config.ttl,
        "invalid lease configuration"
    );
    let catalog =
        Arc::new(Catalog::connect(&url, &database, &endpoint, &identity, &region, lookup).await?);
    let pool = MySqlPoolOptions::new()
        .max_connections(u32::try_from(concurrency + 1)?)
        .after_connect(|connection, _| {
            Box::pin(async move {
                // Avoid InnoDB gap-lock deadlocks when several distinct archives
                // insert their first checkpoint into the same index page.
                sqlx::query("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect(&url)
        .await?;
    let (mut indexed, mut skipped, mut failed) = (0u64, 0u64, 0u64);
    let started = std::time::Instant::now();
    let mut after = Vec::new();
    loop {
        let mut keys = pending(&pool, &after, batch).await?;
        if max_items != 0 {
            let remaining = max_items.saturating_sub(indexed + skipped + failed);
            keys.truncate(usize::try_from(remaining).unwrap_or(usize::MAX));
        }
        if keys.is_empty() {
            break;
        }
        after = keys
            .last()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("empty batch"))?;
        let work = stream::iter(keys).map(|key| {
            let pool = &pool;
            let catalog = &catalog;
            let config = &config;
            async move {
                if delay != 0 {
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                }
                let result = match String::from_utf8(key) {
                    Ok(key) => (key.clone(), build_one(pool, catalog, &key, config).await),
                    Err(error) => ("<invalid key>".to_owned(), Err(error.into())),
                };
                result
            }
        });
        let mut results = work.buffer_unordered(concurrency);
        while let Some((key, result)) = results.next().await {
            match result {
                Ok(true) => indexed += 1,
                Ok(false) => skipped += 1,
                Err(error) => {
                    failed += 1;
                    eprintln!("failed key={key}: {error:#}");
                }
            }
            let processed = indexed + skipped + failed;
            if processed.is_multiple_of(log_every) {
                eprintln!("processed={processed} indexed={indexed} skipped={skipped} failed={failed} elapsed_seconds={:.1}", started.elapsed().as_secs_f64());
            }
        }
        if max_items != 0 && indexed + skipped + failed >= max_items {
            break;
        }
    }

    eprintln!(
        "finished indexed={indexed} skipped={skipped} failed={failed} elapsed_seconds={:.1}",
        started.elapsed().as_secs_f64()
    );
    anyhow::ensure!(
        failed == 0 && skipped == 0,
        "some archives changed or failed; see log and retry"
    );
    Ok(())
}
