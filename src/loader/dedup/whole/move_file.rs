use super::*;

/// Promote a verified staged object without copying or deleting its S3 bytes.
pub async fn commit_file_move(worker: &mut Worker, job: &Job) -> anyhow::Result<()> {
    if job.status != "running"
        || job.operation != "move_file"
        || !crate::loader::dedup::queue::valid_move_keys(
            &job.operation,
            &job.source,
            &job.object_key,
        )
    {
        anyhow::bail!("invalid running file move job");
    }
    let replace = match job.attributes.get("replace") {
        None if job.object_key.starts_with("jar/") => Some(false),
        _ if job.object_key.starts_with("jar/") => anyhow::bail!("JAR destinations must be new"),
        Some(serde_json::Value::Bool(value)) => Some(*value),
        Some(serde_json::Value::Null)
            if job.object_key.starts_with("avatar/") || job.object_key.starts_with("resource/") =>
        {
            None
        }
        _ => anyhow::bail!("file move requires a valid replacement mode"),
    };
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    let result: anyhow::Result<()> = async {
        let source = sqlx::query("SELECT f.version_id,v.size_bytes FROM ow_dedup_files f INNER JOIN ow_dedup_file_versions v ON v.id=f.version_id WHERE f.object_key=? AND v.state='live' AND v.verified_at IS NOT NULL FOR UPDATE")
            .bind(job.source.as_bytes()).fetch_optional(&mut *tx).await?
            .ok_or_else(|| anyhow::anyhow!("verified prepared file not found"))?;
        let version: Vec<u8> = source.try_get("version_id")?;
        let size_bytes: u64 = source.try_get("size_bytes")?;
        let version_id = uuid::Uuid::from_slice(&version)?;
        let archive: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=?")
            .bind(job.object_key.as_bytes()).fetch_one(&mut *tx).await?;
        if archive != 0 { anyhow::bail!("destination belongs to an archive"); }
        let old: Option<Vec<u8>> = sqlx::query_scalar("SELECT version_id FROM ow_dedup_files WHERE object_key=? FOR UPDATE")
            .bind(job.object_key.as_bytes()).fetch_optional(&mut *tx).await?;
        if replace.is_some_and(|expected| old.is_some() != expected) { anyhow::bail!("file destination conflicts with replacement mode"); }
        let replaced = old.is_some();
        if let Some(old) = old {
            if sqlx::query("UPDATE ow_dedup_file_versions SET state='retired',retired_at=CURRENT_TIMESTAMP(6) WHERE id=? AND state='live'")
                .bind(old).execute(&mut *tx).await?.rows_affected() != 1 {
                anyhow::bail!("old file version is not live");
            }
            if sqlx::query("DELETE FROM ow_dedup_files WHERE object_key=?")
                .bind(job.object_key.as_bytes()).execute(&mut *tx).await?.rows_affected() != 1 {
                anyhow::bail!("file destination changed");
            }
        }
        if sqlx::query("UPDATE ow_dedup_files SET object_key=? WHERE object_key=? AND version_id=?")
            .bind(job.object_key.as_bytes()).bind(job.source.as_bytes()).bind(&version)
            .execute(&mut *tx).await?.rows_affected() != 1 {
            anyhow::bail!("prepared file changed");
        }
        let mut result = serde_json::json!({
            "version": 1, "kind": "file", "operation": "move_file", "object_key": job.object_key,
            "source_object_key": job.source, "object_version": version_id.to_string(),
            "size_bytes": size_bytes
        });
        if !job.object_key.starts_with("jar/") {
            result["replaced"] = replaced.into();
        }
        crate::loader::dedup::queue::record_result(&mut tx, &job.id, &result).await?;
        finish_job(&mut tx, job).await?;
        Ok(())
    }.await;
    match result {
        Ok(()) => {
            tx.commit().await?;
            Ok(())
        }
        Err(error) => {
            tx.rollback().await?;
            Err(error)
        }
    }
}
