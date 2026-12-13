use super::*;

impl Queue {
    /// Aggregate committed records; does not scan S3 or original archives.
    pub async fn stats(&self) -> anyhow::Result<StorageStats> {
        let archives = sqlx::query("SELECT COUNT(*) AS n, CAST(COALESCE(SUM(source_bytes),0) AS UNSIGNED) AS source, CAST(COALESCE(SUM(logical_bytes),0) AS UNSIGNED) AS logical, CAST(COALESCE(SUM(chunk_occurrences),0) AS UNSIGNED) AS occurrences FROM ow_dedup_archives").fetch_one(&self.pool).await?;
        let chunks = sqlx::query("SELECT COUNT(*) AS n, CAST(COALESCE(SUM(plain_bytes),0) AS UNSIGNED) AS plain_total, CAST(COALESCE(SUM(stored_bytes),0) AS UNSIGNED) AS stored_total, CAST(COALESCE(SUM(reference_count=0),0) AS UNSIGNED) AS unreferenced, CAST(COALESCE(SUM(IF(reference_count=0,plain_bytes,0)),0) AS UNSIGNED) AS unreferenced_plain, CAST(COALESCE(SUM(IF(reference_count=0,stored_bytes,0)),0) AS UNSIGNED) AS unreferenced_stored FROM ow_dedup_chunks").fetch_one(&self.pool).await?;
        let packs = sqlx::query("SELECT CAST(COALESCE(SUM(state='committed'),0) AS UNSIGNED) AS committed, CAST(COALESCE(SUM(IF(state='committed',stored_bytes,0)),0) AS UNSIGNED) AS committed_bytes, CAST(COALESCE(SUM(state='pending'),0) AS UNSIGNED) AS pending, CAST(COALESCE(SUM(IF(state='pending',stored_bytes,0)),0) AS UNSIGNED) AS pending_bytes, CAST(COALESCE(SUM(state='uploaded'),0) AS UNSIGNED) AS uploaded, CAST(COALESCE(SUM(IF(state='uploaded',stored_bytes,0)),0) AS UNSIGNED) AS uploaded_bytes FROM ow_dedup_packs").fetch_one(&self.pool).await?;
        let files = sqlx::query("SELECT CAST(COALESCE(SUM(state='live'),0) AS UNSIGNED) AS live, CAST(COALESCE(SUM(IF(state='live',size_bytes,0)),0) AS UNSIGNED) AS live_bytes, CAST(COALESCE(SUM(state='pending'),0) AS UNSIGNED) AS pending, CAST(COALESCE(SUM(state='retired'),0) AS UNSIGNED) AS retired, CAST(COALESCE(SUM(IF(state='retired',size_bytes,0)),0) AS UNSIGNED) AS retired_bytes FROM ow_dedup_file_versions").fetch_one(&self.pool).await?;
        let multipart: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_file_uploads")
            .fetch_one(&self.pool)
            .await?;
        let jobs = sqlx::query("SELECT CAST(COALESCE(SUM(status='queued'),0) AS UNSIGNED) AS queued, CAST(COALESCE(SUM(status='running'),0) AS UNSIGNED) AS running, CAST(COALESCE(SUM(status='failed'),0) AS UNSIGNED) AS failed FROM ow_dedup_jobs").fetch_one(&self.pool).await?;
        Ok(StorageStats {
            archives: archives.try_get::<i64, _>("n")? as u64,
            source_bytes: archives.try_get("source")?,
            logical_bytes: archives.try_get("logical")?,
            chunk_occurrences: archives.try_get("occurrences")?,
            unique_chunks: chunks.try_get::<i64, _>("n")? as u64,
            unique_plain_bytes: chunks.try_get("plain_total")?,
            unique_stored_bytes: chunks.try_get("stored_total")?,
            unreferenced_chunks: chunks.try_get("unreferenced")?,
            unreferenced_plain_bytes: chunks.try_get("unreferenced_plain")?,
            unreferenced_stored_bytes: chunks.try_get("unreferenced_stored")?,
            whole_files: files.try_get("live")?,
            whole_live_bytes: files.try_get("live_bytes")?,
            whole_pending_versions: files.try_get("pending")?,
            whole_retired_versions: files.try_get("retired")?,
            whole_retired_bytes: files.try_get("retired_bytes")?,
            whole_multipart_uploads: multipart as u64,
            committed_packs: packs.try_get("committed")?,
            committed_pack_bytes: packs.try_get("committed_bytes")?,
            pending_packs: packs.try_get("pending")?,
            pending_pack_bytes: packs.try_get("pending_bytes")?,
            uploaded_packs: packs.try_get("uploaded")?,
            uploaded_pack_bytes: packs.try_get("uploaded_bytes")?,
            queued_jobs: jobs.try_get("queued")?,
            running_jobs: jobs.try_get("running")?,
            failed_jobs: jobs.try_get("failed")?,
        })
    }

    /// The migrator polls this frequently. Use the status index and do not
    /// scan the potentially millions of archive, pack or chunk records.
    pub async fn queue_depth(&self) -> anyhow::Result<QueueDepth> {
        let rows = sqlx::query("SELECT CAST(status AS CHAR) AS status, COUNT(*) AS n FROM ow_dedup_jobs WHERE status IN ('queued','running') GROUP BY status")
            .fetch_all(&self.pool).await?;
        let mut depth = QueueDepth {
            queued_jobs: 0,
            running_jobs: 0,
        };
        for row in rows {
            let status: String = row.try_get("status")?;
            let count = row.try_get::<i64, _>("n")? as u64;
            match status.as_str() {
                "queued" => depth.queued_jobs = count,
                "running" => depth.running_jobs = count,
                _ => anyhow::bail!("unexpected queue status"),
            }
        }
        Ok(depth)
    }

    pub async fn game_stats(&self) -> anyhow::Result<Vec<GameStats>> {
        let rows = sqlx::query("SELECT CAST(JSON_UNQUOTE(JSON_EXTRACT(attributes,'$.game')) AS CHAR CHARACTER SET utf8mb4) AS game, COUNT(*) AS n, CAST(COALESCE(SUM(source_bytes),0) AS UNSIGNED) AS source_bytes, CAST(COALESCE(SUM(logical_bytes),0) AS UNSIGNED) AS logical_bytes, CAST(COALESCE(SUM(new_stored_bytes),0) AS UNSIGNED) AS new_stored_bytes FROM ow_dedup_archives GROUP BY game ORDER BY game").fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| {
                Ok(GameStats {
                    game: row.try_get("game")?,
                    archives: row.try_get::<i64, _>("n")? as u64,
                    source_bytes: row.try_get("source_bytes")?,
                    logical_bytes: row.try_get("logical_bytes")?,
                    new_stored_bytes: row.try_get("new_stored_bytes")?,
                })
            })
            .collect()
    }
}
