//! Exact union of the objects selected by Manager. Only metadata is read.
//! Keys are immutable: replacement writes a new key even on the same build.
use super::{management_authorized, UploadApi};
use crate::loader::dedup::commit::MAX_MANIFEST_BYTES;
use crate::shared::dedup_format::decode_archive_manifest;
use anyhow::{ensure, Result};
use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    Json,
};
use moka::future::Cache;
use sha2::{Digest, Sha256};
use sqlx::{Acquire, MySql, MySqlConnection, MySqlPool, QueryBuilder};
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;

#[derive(Clone)]
pub(super) struct Sizes {
    results: Cache<[u8; 32], u64>,
    slots: Arc<Semaphore>,
}

impl Default for Sizes {
    fn default() -> Self {
        Self {
            results: Cache::builder()
                .max_capacity(1024)
                .time_to_live(Duration::from_secs(300))
                .build(),
            slots: Arc::new(Semaphore::new(2)),
        }
    }
}

pub(super) async fn measure(
    State(api): State<UploadApi>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<serde_json::Value>, StatusCode> {
    // Bound the selection before parsing and before accessing any file metadata.
    let digest: [u8; 32] = Sha256::digest(&body).into();
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    if !management_authorized(&api.config, &headers, "sizes", &[("sha256", &hex)]) {
        return Err(StatusCode::FORBIDDEN);
    }
    let bytes = api
        .sizes
        .results
        .try_get_with(digest, async {
            let _slot = api
                .sizes
                .slots
                .try_acquire()
                .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
            let keys: Vec<&str> =
                serde_json::from_slice(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
            if keys.is_empty() || !keys.iter().all(|k| valid_key(k)) {
                return Err(StatusCode::BAD_REQUEST);
            }
            let pool = api.queue.read_pool();
            calculate(&pool, &keys).await.map_err(|e| {
                tracing::warn!(error=%e, "could not measure build sizes");
                StatusCode::SERVICE_UNAVAILABLE
            })
        })
        .await
        .map_err(|err| *err)?;
    Ok(Json(serde_json::json!({"torrent_bytes":bytes})))
}

fn valid_key(key: &str) -> bool {
    (key.starts_with("archive/mods/") || key.starts_with("jar/mods/"))
        && key.len() <= 512
        && !key.contains(['\\', '\0'])
        && key
            .split('/')
            .all(|segment| !matches!(segment, "" | "." | ".."))
}

async fn calculate(pool: &MySqlPool, keys: &[&str]) -> Result<u64> {
    // All scratch rows are private to this connection, even if a request is cancelled.
    let mut conn = pool.acquire().await?;
    conn.close_on_drop();
    measure_on(&mut conn, keys).await
}

async fn measure_on(conn: &mut MySqlConnection, keys: &[&str]) -> Result<u64> {
    sqlx::query("CREATE TEMPORARY TABLE selected_files (object_key VARBINARY(512) PRIMARY KEY) ENGINE=InnoDB")
        .execute(&mut *conn).await?;
    for group in keys.chunks(1000) {
        let mut q = QueryBuilder::<MySql>::new("INSERT INTO selected_files(object_key) ");
        q.push_values(group, |mut row, k| {
            row.push_bind(k.as_bytes());
        });
        q.build().execute(&mut *conn).await?;
    }
    sqlx::query("CREATE TEMPORARY TABLE selected_chunks (digest BINARY(32) PRIMARY KEY, refs BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB")
        .execute(&mut *conn).await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *conn)
        .await?;
    let mut tx = conn.begin().await?;
    let jar_count = keys.iter().filter(|key| key.starts_with("jar/")).count();
    let mut total = 0;
    if jar_count > 0 {
        let (found, size): (u64, u64) = sqlx::query_as(
          "SELECT CAST(COALESCE(SUM(n),0) AS UNSIGNED), CAST(COALESCE(SUM(bytes),0) AS UNSIGNED)
           FROM (SELECT COUNT(*) n, v.size_bytes AS bytes FROM selected_files s
            JOIN ow_dedup_files f USING(object_key) JOIN ow_dedup_file_versions v ON v.id=f.version_id
            WHERE s.object_key LIKE 'jar/%' AND v.state='live' GROUP BY v.sha256,v.size_bytes) jars")
            .fetch_one(&mut *tx).await?;
        ensure!(found == jar_count as u64, "missing whole files");
        total = size;
    }
    if keys.len() > jar_count {
        total = total
            .checked_add(archive_union(&mut tx, (keys.len() - jar_count) as u64).await?)
            .ok_or_else(|| anyhow::anyhow!("size overflow"))?;
    }
    tx.commit().await?;
    Ok(total)
}

async fn archive_union(conn: &mut MySqlConnection, requested: u64) -> Result<u64> {
    let found: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM selected_files s JOIN ow_dedup_archives a USING(object_key)
         WHERE s.object_key LIKE 'archive/%'",
    )
    .fetch_one(&mut *conn)
    .await?;
    ensure!(found as u64 == requested, "missing archives");
    // For the whole catalog it is usually much cheaper to count the complement.
    // reference_count counts manifests (including prepared ones), not occurrences.
    let inverse = if requested > 64 {
        let all: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives")
            .fetch_one(&mut *conn)
            .await?;
        requested * 2 > all as u64
    } else {
        false
    };
    let from = if inverse {
        "ow_dedup_archives a LEFT JOIN selected_files s USING(object_key) WHERE s.object_key IS NULL"
    } else {
        "selected_files s JOIN ow_dedup_archives a USING(object_key) WHERE s.object_key LIKE 'archive/%'"
    };
    let select_keys = format!(
        "SELECT a.object_key FROM {from} AND a.object_key>? ORDER BY a.object_key LIMIT 256"
    );
    let mut cursor = Vec::new();
    loop {
        let batch: Vec<Vec<u8>> = sqlx::query_scalar(&select_keys)
            .bind(&cursor)
            .fetch_all(&mut *conn)
            .await?;
        if batch.is_empty() {
            break;
        }
        for key in batch {
            let (blob, distinct): (Vec<u8>, u64) = sqlx::query_as(
                "SELECT manifest,distinct_chunks FROM ow_dedup_archives
                 WHERE object_key=? AND OCTET_LENGTH(manifest)<=?",
            )
            .bind(&key)
            .bind(MAX_MANIFEST_BYTES as u64)
            .fetch_one(&mut *conn)
            .await?;
            let ids = tokio::task::spawn_blocking(move || manifest_ids(&blob, distinct)).await??;
            for batch in ids.chunks(1000) {
                let mut q = QueryBuilder::<MySql>::new("INSERT INTO selected_chunks(digest,refs) ");
                q.push_values(batch, |mut row, id| {
                    row.push_bind(id.as_slice()).push("1");
                });
                q.push(" ON DUPLICATE KEY UPDATE refs=refs+1");
                q.build().execute(&mut *conn).await?;
            }
            cursor = key;
        }
    }
    let invalid: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM selected_chunks s LEFT JOIN ow_dedup_chunks c USING(digest)
        WHERE c.digest IS NULL OR c.reference_count<s.refs OR c.stored_bytes=0",
    )
    .fetch_one(&mut *conn)
    .await?;
    ensure!(invalid == 0, "invalid chunk references");
    let sum = if inverse {
        "SELECT CAST(COALESCE(SUM(c.stored_bytes),0) AS UNSIGNED) FROM ow_dedup_chunks c
         LEFT JOIN selected_chunks s USING(digest) WHERE c.reference_count>COALESCE(s.refs,0)"
    } else {
        "SELECT CAST(COALESCE(SUM(c.stored_bytes),0) AS UNSIGNED) FROM selected_chunks s
         JOIN ow_dedup_chunks c USING(digest)"
    };
    Ok(sqlx::query_scalar(sum).fetch_one(&mut *conn).await?)
}

fn manifest_ids(blob: &[u8], distinct: u64) -> Result<Vec<[u8; 32]>> {
    let manifest = decode_archive_manifest(blob, MAX_MANIFEST_BYTES)?;
    let mut ids: Vec<_> = manifest
        .files
        .into_iter()
        .flat_map(|f| f.content.chunks.into_iter().map(|c| c.id.0))
        .collect();
    ids.sort_unstable();
    ids.dedup();
    ensure!(ids.len() as u64 == distinct, "inconsistent manifest");
    Ok(ids)
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/footprint.rs"]
mod tests;
