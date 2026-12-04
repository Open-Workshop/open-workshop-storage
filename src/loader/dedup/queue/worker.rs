use super::*;

impl Queue {
    async fn acquire_worker(&self) -> anyhow::Result<Worker> {
        let mut connection = self.pool.acquire().await?;
        // Advisory locks belong to the connection. Never return this connection
        // to the pool with a lock held, even on an error or dropped worker.
        connection.close_on_drop();
        let result: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
            .bind(&self.lock_name)
            .fetch_one(&mut *connection)
            .await?;
        if result != Some(1) {
            anyhow::bail!("another dedup worker already owns the queue");
        }
        Ok(Worker {
            connection,
            lock_name: self.lock_name.clone(),
        })
    }

    pub async fn worker(&self) -> anyhow::Result<Worker> {
        let mut worker = self.acquire_worker().await?;
        worker.recover_interrupted().await?;
        Ok(worker)
    }

    /// Validate the database's S3 identity before recovering or claiming jobs.
    pub async fn worker_for_storage(
        &self,
        endpoint: &str,
        bucket: &str,
        region: &str,
    ) -> anyhow::Result<Worker> {
        let mut worker = self.acquire_worker().await?;
        worker.bind_storage(endpoint, bucket, region).await?;
        worker.recover_interrupted().await?;
        Ok(worker)
    }
}

impl Worker {
    async fn recover_interrupted(&mut self) -> anyhow::Result<()> {
        let mut tx = self.connection.begin().await?;
        sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='interrupted',a.finished_at=CURRENT_TIMESTAMP(6),a.error='worker interrupted' WHERE j.status='running' AND a.status='running'")
            .execute(&mut *tx).await?;
        // Transient S3 failures also increment attempts. Only consecutive
        // worker interruptions indicate a repeatedly crashing job.
        sqlx::query("UPDATE ow_dedup_jobs j SET status=IF(j.attempts>=3 AND (SELECT COUNT(*) FROM ow_dedup_job_attempts a WHERE a.job_id=j.id AND a.attempt>=GREATEST(CAST(j.attempts AS SIGNED)-2,1) AND a.status='interrupted')=3,'failed','queued'), error=IF(j.attempts>=3 AND (SELECT COUNT(*) FROM ow_dedup_job_attempts a WHERE a.job_id=j.id AND a.attempt>=GREATEST(CAST(j.attempts AS SIGNED)-2,1) AND a.status='interrupted')=3,'interrupted repeatedly; manual review required',error), started_at=NULL WHERE j.status='running'")
            .execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn bind_storage(
        &mut self,
        endpoint: &str,
        bucket: &str,
        region: &str,
    ) -> anyhow::Result<()> {
        let endpoint = endpoint.trim_end_matches('/');
        if endpoint.is_empty()
            || endpoint.len() > 1024
            || bucket.is_empty()
            || bucket.len() > 255
            || region.is_empty()
            || region.len() > 255
            || endpoint.contains(['@', '?', '#'])
        {
            anyhow::bail!("invalid S3 storage identity");
        }
        let current =
            sqlx::query("SELECT endpoint,bucket,region FROM ow_dedup_storage_identity WHERE id=1")
                .fetch_optional(&mut *self.connection)
                .await?;
        if let Some(row) = current {
            let stored_endpoint: Vec<u8> = row.try_get("endpoint")?;
            let stored_bucket: Vec<u8> = row.try_get("bucket")?;
            let stored_region: Vec<u8> = row.try_get("region")?;
            if stored_endpoint != endpoint.as_bytes()
                || stored_bucket != bucket.as_bytes()
                || stored_region != region.as_bytes()
            {
                anyhow::bail!("dedup database is bound to a different S3 storage identity");
            }
            return Ok(());
        }
        let nonempty: i8 = sqlx::query_scalar("SELECT (EXISTS(SELECT 1 FROM ow_dedup_archives LIMIT 1) OR EXISTS(SELECT 1 FROM ow_dedup_chunks LIMIT 1) OR EXISTS(SELECT 1 FROM ow_dedup_packs LIMIT 1) OR EXISTS(SELECT 1 FROM ow_dedup_files LIMIT 1) OR EXISTS(SELECT 1 FROM ow_dedup_file_versions LIMIT 1) OR EXISTS(SELECT 1 FROM ow_dedup_file_uploads LIMIT 1))")
            .fetch_one(&mut *self.connection).await?;
        if nonempty != 0 {
            anyhow::bail!("dedup database contains data but has no S3 identity; verify and bind it explicitly before use");
        }
        sqlx::query(
            "INSERT INTO ow_dedup_storage_identity (id,endpoint,bucket,region) VALUES (1,?,?,?)",
        )
        .bind(endpoint.as_bytes())
        .bind(bucket.as_bytes())
        .bind(region.as_bytes())
        .execute(&mut *self.connection)
        .await?;
        Ok(())
    }

    async fn disk_paused(&mut self) -> anyhow::Result<bool> {
        let value: i8 = sqlx::query_scalar("SELECT (disk_paused OR TIMESTAMPDIFF(SECOND,updated_at,CURRENT_TIMESTAMP()) > 90) FROM ow_dedup_control WHERE id=1")
            .fetch_one(&mut *self.connection)
            .await?;
        Ok(value != 0)
    }

    pub(crate) async fn assert_lock(&mut self) -> anyhow::Result<()> {
        let owns: Option<i64> = sqlx::query_scalar("SELECT IS_USED_LOCK(?) = CONNECTION_ID()")
            .bind(&self.lock_name)
            .fetch_one(&mut *self.connection)
            .await?;
        if owns != Some(1) {
            anyhow::bail!("dedup worker lost its database lock");
        }
        if self.disk_paused().await? {
            return Err(StoragePaused.into());
        }
        Ok(())
    }
    pub async fn next(&mut self) -> anyhow::Result<Option<Job>> {
        if self.disk_paused().await? {
            return Ok(None);
        }
        let mut tx = self.connection.begin().await?;
        let row = sqlx::query("SELECT CAST(j.id AS CHAR CHARACTER SET utf8mb4) AS id, j.object_key, j.source, CAST(j.status AS CHAR) AS status, CAST(0 AS SIGNED) AS abandoned, j.attempts, CAST(j.error AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS error, CAST(j.attributes AS CHAR) AS attributes, COALESCE(CAST(o.kind AS CHAR),'ingest') AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.status='queued' ORDER BY j.created_at,j.id LIMIT 1 FOR UPDATE")
            .fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(None);
        };
        let mut job = row_to_job(row)?;
        sqlx::query("UPDATE ow_dedup_jobs SET status='running', attempts=attempts+1, started_at=CURRENT_TIMESTAMP(6), error=NULL WHERE id=?")
            .bind(&job.id).execute(&mut *tx).await?;
        sqlx::query(
            "INSERT INTO ow_dedup_job_attempts (job_id,attempt,status) VALUES (?,?,'running')",
        )
        .bind(&job.id)
        .bind(job.attempts + 1)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        job.status = "running".into();
        job.attempts += 1;
        job.error = None;
        Ok(Some(job))
    }

    pub async fn finish(&mut self, id: &str, error: Option<&str>) -> anyhow::Result<()> {
        let mut tx = self.connection.begin().await?;
        let result = sqlx::query("UPDATE ow_dedup_jobs SET status=?, error=?, finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running'")
            .bind(if error.is_some() { "failed" } else { "complete" }).bind(error).bind(id)
            .execute(&mut *tx).await?;
        if result.rows_affected() != 1 {
            anyhow::bail!("job is not running");
        }
        sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status=?,a.finished_at=CURRENT_TIMESTAMP(6),a.error=? WHERE j.id=? AND a.status='running'")
            .bind(if error.is_some() { "failed" } else { "complete" }).bind(error).bind(id).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Complete a successful no-op ingest and persist its result atomically.
    pub(crate) async fn finish_with_result(
        &mut self,
        id: &str,
        result: &serde_json::Value,
    ) -> anyhow::Result<()> {
        let mut tx = self.connection.begin().await?;
        super::record_result(&mut tx, id, result).await?;
        let changed = sqlx::query("UPDATE ow_dedup_jobs SET status='complete',error=NULL,finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running'")
            .bind(id).execute(&mut *tx).await?.rows_affected();
        if changed != 1 {
            anyhow::bail!("job is not running");
        }
        let changed = sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='complete',a.finished_at=CURRENT_TIMESTAMP(6) WHERE j.id=? AND a.status='running'")
            .bind(id).execute(&mut *tx).await?.rows_affected();
        if changed != 1 {
            anyhow::bail!("job attempt is not running");
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn defer(&mut self, id: &str, reason: &str) -> anyhow::Result<()> {
        let mut tx = self.connection.begin().await?;
        let result = sqlx::query("UPDATE ow_dedup_jobs SET status='queued', error=?, started_at=NULL WHERE id=? AND status='running'")
            .bind(reason).bind(id).execute(&mut *tx).await?;
        if result.rows_affected() != 1 {
            anyhow::bail!("job is not running");
        }
        sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='deferred',a.finished_at=CURRENT_TIMESTAMP(6),a.error=? WHERE j.id=? AND a.status='running'")
            .bind(reason).bind(id).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn shutdown(mut self) -> anyhow::Result<()> {
        let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
            .bind(&self.lock_name)
            .fetch_one(&mut *self.connection)
            .await?;
        if released != Some(1) {
            anyhow::bail!("worker lock was not held");
        }
        Ok(())
    }
}
