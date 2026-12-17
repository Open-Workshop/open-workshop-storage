//! Durable, bounded recent-demand counters for hot-cache admission.
use std::{collections::HashSet, time::Duration};

use sha2::{Digest, Sha256};
use sqlx::{MySql, MySqlPool, QueryBuilder, Row};

use crate::distributor::dedup::hot_pack::SourceRange;

pub struct Popularity {
    pool: MySqlPool,
    cache_id: uuid::Uuid,
    max_candidates: u64,
    threshold: u64,
    window_us: i64,
}

impl Popularity {
    pub async fn new(
        pool: MySqlPool,
        cache_id: uuid::Uuid,
        max_candidates: u64,
        threshold: u64,
        window: Duration,
    ) -> anyhow::Result<Self> {
        let window_us = i64::try_from(window.as_micros())?;
        if max_candidates == 0 || threshold == 0 || window_us <= 0 {
            anyhow::bail!("hot-cache popularity settings must be positive");
        }
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_hot_cache_popularity (cache_id BINARY(16) NOT NULL, source_hash BINARY(32) NOT NULL, source_offset BIGINT UNSIGNED NOT NULL, source_length BIGINT UNSIGNED NOT NULL, source_key VARBINARY(1024) NOT NULL, first_seen TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), last_seen TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), hits BIGINT UNSIGNED NOT NULL DEFAULT 1, PRIMARY KEY(cache_id,source_hash,source_offset,source_length), KEY expiry(cache_id,last_seen)) ENGINE=InnoDB")
            .execute(&pool).await?;
        Ok(Self {
            pool,
            cache_id,
            max_candidates,
            threshold,
            window_us,
        })
    }

    /// All counters live in MySQL. Batching keeps one popular archive from
    /// requiring a round trip for each of its thousands of chunks.
    pub async fn observe_many(&self, sources: &[SourceRange]) -> anyhow::Result<Vec<SourceRange>> {
        if sources.is_empty() {
            return Ok(Vec::new());
        }
        if sources.iter().any(|s| {
            s.object_key.is_empty()
                || s.object_key.len() > 1024
                || s.length == 0
                || s.offset.checked_add(s.length).is_none()
        }) {
            anyhow::bail!("invalid hot-cache demand range");
        }
        let mut tx = self.pool.begin().await?;
        let mut query = QueryBuilder::<MySql>::new("INSERT INTO ow_hot_cache_popularity(cache_id,source_hash,source_offset,source_length,source_key) ");
        query.push_values(sources, |mut row, source| {
            row.push_bind(self.cache_id.as_bytes().to_vec())
                .push_bind(Sha256::digest(source.object_key.as_bytes()).to_vec())
                .push_bind(source.offset)
                .push_bind(source.length)
                .push_bind(source.object_key.as_bytes().to_vec());
        });
        query.push(" ON DUPLICATE KEY UPDATE hits=IF(source_key=VALUES(source_key),IF(TIMESTAMPDIFF(MICROSECOND,first_seen,CURRENT_TIMESTAMP(6))>=");
        query.push_bind(self.window_us);
        query.push(",1,IF(hits>=");
        query.push_bind(self.threshold);
        query.push(",hits,hits+1)),hits),first_seen=IF(source_key=VALUES(source_key) AND TIMESTAMPDIFF(MICROSECOND,first_seen,CURRENT_TIMESTAMP(6))>=");
        query.push_bind(self.window_us);
        query.push(",CURRENT_TIMESTAMP(6),first_seen),last_seen=IF(source_key=VALUES(source_key),CURRENT_TIMESTAMP(6),last_seen)");
        query.build().execute(&mut *tx).await?;

        // Bound durable state even under a one-off scan of unique objects.
        let count: u64 = sqlx::query_scalar(
            "SELECT CAST(COUNT(*) AS UNSIGNED) FROM ow_hot_cache_popularity WHERE cache_id=?",
        )
        .bind(self.cache_id.as_bytes().as_slice())
        .fetch_one(&mut *tx)
        .await?;
        if count > self.max_candidates {
            // MySQL may otherwise scan the primary key and sort all candidates.
            // This index begins with cache_id and then orders by last_seen.
            sqlx::query("DELETE /*+ INDEX(ow_hot_cache_popularity expiry) */ FROM ow_hot_cache_popularity WHERE cache_id=? ORDER BY last_seen ASC LIMIT ?")
                .bind(self.cache_id.as_bytes().as_slice()).bind(count - self.max_candidates).execute(&mut *tx).await?;
        }
        let mut select = QueryBuilder::<MySql>::new("SELECT source_key,source_offset,source_length FROM ow_hot_cache_popularity WHERE cache_id=");
        select.push_bind(self.cache_id.as_bytes().to_vec());
        select.push(" AND hits>=");
        select.push_bind(self.threshold);
        select.push(" AND (source_hash,source_offset,source_length) IN (");
        {
            let mut values = select.separated(",");
            for source in sources {
                values
                    .push("(")
                    .push_bind_unseparated(Sha256::digest(source.object_key.as_bytes()).to_vec())
                    .push_unseparated(",")
                    .push_bind_unseparated(source.offset)
                    .push_unseparated(",")
                    .push_bind_unseparated(source.length)
                    .push_unseparated(")");
            }
        }
        select.push(")");
        let rows = select.build().fetch_all(&mut *tx).await?;
        let requested: HashSet<_> = sources.iter().collect();
        let mut ready = Vec::new();
        for row in rows {
            let key: Vec<u8> = row.try_get("source_key")?;
            let source = SourceRange {
                object_key: String::from_utf8(key)?,
                offset: row.try_get("source_offset")?,
                length: row.try_get("source_length")?,
            };
            if requested.contains(&source) {
                ready.push(source);
            }
        }
        tx.commit().await?;
        Ok(ready)
    }

    /// Find eligible chunks fully contained in a range already in memory.
    pub async fn eligible_inside(
        &self,
        range: &SourceRange,
        after: Option<(u64, u64)>,
        limit: u64,
    ) -> anyhow::Result<Vec<SourceRange>> {
        let end = range
            .offset
            .checked_add(range.length)
            .ok_or_else(|| anyhow::anyhow!("range overflow"))?;
        let rows = sqlx::query("SELECT source_key,source_offset,source_length FROM ow_hot_cache_popularity WHERE cache_id=? AND source_hash=? AND source_key=? AND source_offset>=? AND source_offset<? AND CAST(source_offset AS DECIMAL(20,0))+CAST(source_length AS DECIMAL(20,0))<=? AND hits>=? AND TIMESTAMPDIFF(MICROSECOND,first_seen,CURRENT_TIMESTAMP(6))<? AND (? IS NULL OR source_offset>? OR (source_offset=? AND source_length>?)) ORDER BY source_offset,source_length LIMIT ?")
            .bind(self.cache_id.as_bytes().as_slice()).bind(Sha256::digest(range.object_key.as_bytes()).as_slice())
            .bind(range.object_key.as_bytes()).bind(range.offset).bind(end).bind(end).bind(self.threshold).bind(self.window_us)
            .bind(after.map(|x| x.0)).bind(after.map(|x| x.0)).bind(after.map(|x| x.0)).bind(after.map(|x| x.1)).bind(limit)
            .fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| {
                let key: Vec<u8> = row.try_get("source_key")?;
                Ok(SourceRange {
                    object_key: String::from_utf8(key)?,
                    offset: row.try_get("source_offset")?,
                    length: row.try_get("source_length")?,
                })
            })
            .collect()
    }

    pub async fn forget(&self, source: &SourceRange) -> anyhow::Result<()> {
        sqlx::query("DELETE FROM ow_hot_cache_popularity WHERE cache_id=? AND source_hash=? AND source_offset=? AND source_length=? AND source_key=?")
            .bind(self.cache_id.as_bytes().as_slice()).bind(Sha256::digest(source.object_key.as_bytes()).as_slice())
            .bind(source.offset).bind(source.length).bind(source.object_key.as_bytes()).execute(&self.pool).await?;
        Ok(())
    }
}
