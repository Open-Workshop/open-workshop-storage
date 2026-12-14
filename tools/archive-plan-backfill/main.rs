//! One-off, resumable preparation of derived archive response plans.
//! This is an operator tool, not part of the Loader service.
use std::{path::Path, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use open_workshop_storage::distributor::dedup::{
    catalog::{Catalog, PinOwner},
    plan,
    plan_index::{self, StoreOutcome},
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

async fn pending(pool: &MySqlPool, after: &[u8], range: u64, batch: u32) -> Result<Vec<Vec<u8>>> {
    Ok(sqlx::query_scalar(
        "SELECT a.object_key FROM ow_dedup_archives a FORCE INDEX (PRIMARY) \
         LEFT JOIN ow_dedup_archive_response_index i FORCE INDEX (PRIMARY) ON i.object_key=a.object_key \
         WHERE a.object_key>? AND (i.object_key IS NULL OR i.range_bytes<>? \
         OR i.manifest_sha256<>UNHEX(SHA2(a.manifest,256))) \
         ORDER BY a.object_key LIMIT ?",
    )
    .bind(after)
    .bind(range)
    .bind(batch)
    .fetch_all(pool)
    .await?)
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
    let lookup: usize = number("OW_DISTRIBUTOR_CHUNK_LOOKUP_BATCH")?;
    let range: u64 = number("OW_DISTRIBUTOR_MAX_RANGE_BYTES")?;
    let budget: usize = number("OW_DISTRIBUTOR_PLAN_BYTES")?;
    let cap: u64 = number("OW_DISTRIBUTOR_INDEX_MAX_TOTAL_BYTES")?;
    let batch: u32 = number("OW_INDEX_BACKFILL_BATCH")?;
    let pause_ms: u64 = number("OW_INDEX_BACKFILL_PAUSE_MS")?;
    // Zero means all remaining archives, explicitly selected by the operator.
    let max_items: u64 = number("OW_INDEX_BACKFILL_MAX_ITEMS")?;
    anyhow::ensure!(
        range > 0 && budget > 0 && cap > 0,
        "limits must be positive"
    );
    anyhow::ensure!((1..=1000).contains(&batch), "invalid batch size");
    anyhow::ensure!(pause_ms <= 60_000, "invalid pause");
    let node = uuid::Uuid::parse_str(&required("OW_INDEX_BACKFILL_PIN_NODE_ID")?)?;
    let instance = uuid::Uuid::parse_str(&required("OW_INDEX_BACKFILL_PIN_INSTANCE_ID")?)?;
    let pin_dir = required("OW_DISTRIBUTOR_PIN_LOCK_DIR")?;
    let owner = PinOwner::acquire(Path::new(&pin_dir), node, instance)?;
    let catalog = Arc::new(
        Catalog::connect(
            &url, &database, &endpoint, &identity, &region, lookup, owner,
        )
        .await?,
    );
    let db = MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    let mut after = Vec::new();
    let (mut indexed, mut failed, mut superseded, mut bytes) = (0u64, 0u64, 0u64, 0u64);
    let start = std::time::Instant::now();
    loop {
        let keys = pending(&db, &after, range, batch).await?;
        if keys.is_empty() {
            break;
        }
        for key in keys {
            after = key.clone();
            let key = String::from_utf8(key).context("archive key is not UTF-8")?;
            let outcome = async {
                let Some(resolved) = catalog.archive_for_response(&key, false).await? else {
                    return Ok::<_, anyhow::Error>(None);
                };
                let hash = resolved.manifest_sha256;
                let encoded = tokio::task::spawn_blocking(move || {
                    let plan = plan::build(&resolved.manifest, &resolved.chunks, range, budget)?;
                    plan_index::encode(&plan, budget, range)
                })
                .await??;
                let len = encoded.len() as u64;
                let result = catalog.store_index(&key, hash, range, encoded, cap).await?;
                Ok(Some((result, len)))
            }
            .await;
            match outcome {
                Ok(Some((StoreOutcome::Stored, len))) => {
                    indexed += 1;
                    bytes += len;
                }
                Ok(Some((StoreOutcome::Superseded, _))) | Ok(None) => superseded += 1,
                Ok(Some((StoreOutcome::BudgetFull, _))) => anyhow::bail!(
                    "index budget exhausted after {indexed} archives; increase it and restart"
                ),
                Err(error) => {
                    failed += 1;
                    eprintln!("failed key={key}: {error:#}");
                }
            }
            let processed = indexed + failed + superseded;
            if processed % 100 == 0 {
                eprintln!("processed={processed} indexed={indexed} failed={failed} superseded={superseded} bytes={bytes} elapsed_seconds={:.1}", start.elapsed().as_secs_f64());
            }
            if max_items != 0 && processed >= max_items {
                break;
            }
            if pause_ms != 0 {
                tokio::time::sleep(Duration::from_millis(pause_ms)).await;
            }
        }
        if max_items != 0 && indexed + failed + superseded >= max_items {
            break;
        }
    }
    eprintln!("finished indexed={indexed} failed={failed} superseded={superseded} bytes={bytes} elapsed_seconds={:.1}", start.elapsed().as_secs_f64());
    anyhow::ensure!(failed == 0, "some archives failed; see log and retry");
    Ok(())
}
