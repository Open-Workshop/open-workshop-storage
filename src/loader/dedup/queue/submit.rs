use super::*;

impl Queue {
    /// Protect archive deletion against a later replacement or recreation.
    pub async fn enqueue_guarded_archive_delete(
        &self,
        object_key: &str,
        request_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        if object_key.is_empty() || object_key.len() > 512 || object_key.contains('\0') {
            anyhow::bail!("invalid archive key");
        }
        let id = request_id.to_string();
        let mut tx = self.pool.begin().await?;
        let existing = sqlx::query("SELECT j.object_key,j.source,CAST(j.attributes AS CHAR) AS attributes,CAST(o.kind AS CHAR) AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.id=? FOR UPDATE")
            .bind(&id).fetch_optional(&mut *tx).await?;
        if let Some(row) = existing {
            let key: Vec<u8> = row.try_get("object_key")?;
            let source: Vec<u8> = row.try_get("source")?;
            let operation: Option<String> = row.try_get("operation")?;
            let attrs: serde_json::Value =
                serde_json::from_str(&row.try_get::<String, _>("attributes")?)?;
            if key != object_key.as_bytes()
                || !source.is_empty()
                || operation.as_deref() != Some("delete")
                || !attrs
                    .as_object()
                    .is_some_and(|o| o.len() == 1 && o.contains_key("expected_generation"))
            {
                anyhow::bail!("request ID already belongs to a different job");
            }
        } else {
            let exists: Option<Vec<u8>> = sqlx::query_scalar(
                "SELECT object_key FROM ow_dedup_archives WHERE object_key=? FOR UPDATE",
            )
            .bind(object_key.as_bytes())
            .fetch_optional(&mut *tx)
            .await?;
            let expected = if exists.is_some() {
                let generation = uuid::Uuid::new_v4();
                sqlx::query("INSERT INTO ow_dedup_archive_generation(object_key,generation) VALUES (?,?) ON DUPLICATE KEY UPDATE object_key=object_key")
                    .bind(object_key.as_bytes()).bind(generation.as_bytes().as_slice()).execute(&mut *tx).await?;
                let stored: Vec<u8> = sqlx::query_scalar(
                    "SELECT generation FROM ow_dedup_archive_generation WHERE object_key=?",
                )
                .bind(object_key.as_bytes())
                .fetch_one(&mut *tx)
                .await?;
                Some(uuid::Uuid::from_slice(&stored)?.to_string())
            } else {
                None
            };
            let attrs = serde_json::json!({"expected_generation": expected});
            sqlx::query(
                "INSERT INTO ow_dedup_jobs (id,object_key,source,attributes) VALUES (?,?,?,?)",
            )
            .bind(&id)
            .bind(object_key.as_bytes())
            .bind(&b""[..])
            .bind(attrs.to_string())
            .execute(&mut *tx)
            .await?;
            sqlx::query("INSERT INTO ow_dedup_job_operations (job_id,kind) VALUES (?,'delete')")
                .bind(&id)
                .execute(&mut *tx)
                .await?;
            crate::shared::manifest_readers::mark_retiring(&mut tx, object_key, &id).await?;
        }
        tx.commit().await?;
        Ok(id)
    }

    /// Capture the current immutable whole-file version with the request ID.
    /// Retrying that ID must never recapture a later replacement.
    pub async fn enqueue_guarded_file_delete(
        &self,
        object_key: &str,
        request_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        if object_key.is_empty() || object_key.len() > 512 || object_key.contains('\0') {
            anyhow::bail!("invalid whole-file key");
        }
        let id = request_id.to_string();
        let mut tx = self.pool.begin().await?;
        let existing = sqlx::query("SELECT j.object_key,j.source,CAST(j.attributes AS CHAR) AS attributes,CAST(o.kind AS CHAR) AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.id=? FOR UPDATE")
            .bind(&id).fetch_optional(&mut *tx).await?;
        if let Some(row) = existing {
            let key: Vec<u8> = row.try_get("object_key")?;
            let source: Vec<u8> = row.try_get("source")?;
            let operation: Option<String> = row.try_get("operation")?;
            let attrs: serde_json::Value =
                serde_json::from_str(&row.try_get::<String, _>("attributes")?)?;
            if key != object_key.as_bytes()
                || !source.is_empty()
                || operation.as_deref() != Some("delete_file")
                || !attrs
                    .as_object()
                    .is_some_and(|o| o.len() == 1 && o.contains_key("expected_version"))
            {
                anyhow::bail!("request ID already belongs to a different job");
            }
        } else {
            let version: Option<Vec<u8>> = sqlx::query_scalar(
                "SELECT version_id FROM ow_dedup_files WHERE object_key=? FOR UPDATE",
            )
            .bind(object_key.as_bytes())
            .fetch_optional(&mut *tx)
            .await?;
            let expected = version
                .map(|v| uuid::Uuid::from_slice(&v).map(|id| id.to_string()))
                .transpose()?;
            let attrs = serde_json::json!({"expected_version": expected});
            sqlx::query(
                "INSERT INTO ow_dedup_jobs (id,object_key,source,attributes) VALUES (?,?,?,?)",
            )
            .bind(&id)
            .bind(object_key.as_bytes())
            .bind(&b""[..])
            .bind(attrs.to_string())
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "INSERT INTO ow_dedup_job_operations (job_id,kind) VALUES (?,'delete_file')",
            )
            .bind(&id)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(id)
    }

    /// An absent result includes jobs created before result tracking existed.
    pub async fn result(&self, id: &str) -> anyhow::Result<Option<serde_json::Value>> {
        let value: Option<String> = sqlx::query_scalar(
            "SELECT CAST(result AS CHAR CHARACTER SET utf8mb4) FROM ow_dedup_job_results WHERE job_id=?",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        value
            .map(|v| serde_json::from_str(&v).map_err(Into::into))
            .transpose()
    }

    pub async fn enqueue(
        &self,
        object_key: &str,
        source: &str,
        attributes: &serde_json::Value,
    ) -> anyhow::Result<String> {
        self.enqueue_with_id(object_key, source, attributes, uuid::Uuid::new_v4())
            .await
    }

    pub async fn enqueue_with_id(
        &self,
        object_key: &str,
        source: &str,
        attributes: &serde_json::Value,
        request_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        if object_key.is_empty()
            || object_key.len() > 512
            || source.is_empty()
            || source.len() > 2048
            || object_key.contains('\0')
            || source.contains('\0')
        {
            anyhow::bail!("invalid object key or source");
        }
        if !attributes.is_object() || attributes.to_string().len() > 16 * 1024 {
            anyhow::bail!("attributes must be a JSON object up to 16 KiB");
        }
        if let Some(incoming_id) = super::incoming::incoming_id(source)? {
            return self
                .enqueue_incoming(
                    "ingest",
                    object_key,
                    source,
                    attributes,
                    request_id,
                    incoming_id,
                )
                .await;
        }
        let id = request_id.to_string();
        sqlx::query(
            "INSERT INTO ow_dedup_jobs (id, object_key, source, attributes) VALUES (?, ?, ?, ?) ON DUPLICATE KEY UPDATE id=id",
        )
        .bind(&id)
        .bind(object_key.as_bytes())
        .bind(source.as_bytes())
        .bind(attributes.to_string())
        .execute(&self.pool)
        .await?;
        let stored = self
            .get(&id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("enqueued job disappeared"))?;
        if stored.object_key != object_key
            || stored.source != source
            || stored.attributes != *attributes
            || stored.operation != "ingest"
        {
            anyhow::bail!("request ID already belongs to a different job");
        }
        Ok(id)
    }

    pub async fn get(&self, id: &str) -> anyhow::Result<Option<Job>> {
        let row = sqlx::query("SELECT CAST(j.id AS CHAR CHARACTER SET utf8mb4) AS id, j.object_key, j.source, CAST(j.status AS CHAR) AS status, CAST(a.job_id IS NOT NULL AS SIGNED) AS abandoned, j.attempts, CAST(j.error AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS error, CAST(j.attributes AS CHAR) AS attributes, COALESCE(CAST(o.kind AS CHAR),'ingest') AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id LEFT JOIN ow_dedup_job_abandoned a ON a.job_id=j.id WHERE j.id = ?")
            .bind(id).fetch_optional(&self.pool).await?;
        row.map(row_to_job).transpose()
    }

    /// Queue metadata-only deletion alongside ingests. A stable request ID
    /// makes retries safe; the same ID cannot identify a different operation.
    pub async fn enqueue_delete(
        &self,
        object_key: &str,
        request_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        if object_key.is_empty() || object_key.len() > 512 || object_key.contains('\0') {
            anyhow::bail!("invalid object key");
        }
        let id = request_id.to_string();
        let mut tx = self.pool.begin().await?;
        sqlx::query("INSERT INTO ow_dedup_jobs (id,object_key,source,attributes) VALUES (?,?,'',JSON_OBJECT()) ON DUPLICATE KEY UPDATE id=id")
            .bind(&id).bind(object_key.as_bytes()).execute(&mut *tx).await?;
        let row = sqlx::query("SELECT j.object_key,j.source,CAST(j.attributes AS CHAR) AS attributes,CAST(j.status AS CHAR) AS status,CAST(o.kind AS CHAR) AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.id=? FOR UPDATE")
            .bind(&id).fetch_one(&mut *tx).await?;
        let key: Vec<u8> = row.try_get("object_key")?;
        let source: Vec<u8> = row.try_get("source")?;
        let attrs: String = row.try_get("attributes")?;
        let operation: Option<String> = row.try_get("operation")?;
        if key != object_key.as_bytes()
            || !source.is_empty()
            || serde_json::from_str::<serde_json::Value>(&attrs)? != serde_json::json!({})
            || operation.as_deref().is_some_and(|kind| kind != "delete")
        {
            tx.rollback().await?;
            anyhow::bail!("request ID already belongs to a different job");
        }
        sqlx::query("INSERT INTO ow_dedup_job_operations (job_id,kind) VALUES (?,'delete') ON DUPLICATE KEY UPDATE job_id=job_id")
            .bind(&id).execute(&mut *tx).await?;
        let status: String = row.try_get("status")?;
        if matches!(status.as_str(), "queued" | "running") {
            crate::shared::manifest_readers::mark_retiring(&mut tx, object_key, &id).await?;
        }
        tx.commit().await?;
        Ok(id)
    }

    /// Atomically submit replacement as a distinct operation, so the worker
    /// cannot claim it as an ordinary create before its type is recorded.
    pub async fn enqueue_replace(
        &self,
        object_key: &str,
        source: &str,
        attributes: &serde_json::Value,
        request_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        if object_key.is_empty()
            || object_key.len() > 512
            || object_key.contains('\0')
            || source.is_empty()
            || source.len() > 2048
            || source.contains('\0')
        {
            anyhow::bail!("invalid object key or source");
        }
        if !attributes.is_object() || attributes.to_string().len() > 16 * 1024 {
            anyhow::bail!("attributes must be a JSON object up to 16 KiB");
        }
        if let Some(incoming_id) = super::incoming::incoming_id(source)? {
            return self
                .enqueue_incoming(
                    "replace",
                    object_key,
                    source,
                    attributes,
                    request_id,
                    incoming_id,
                )
                .await;
        }
        let id = request_id.to_string();
        let mut tx = self.pool.begin().await?;
        // Serialize the short admission decision with queue claims and with
        // retries of the same ID. Uploads themselves remain concurrent.
        sqlx::query("SELECT id FROM ow_dedup_claim_lock WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        let row = sqlx::query("SELECT j.object_key,j.source,CAST(j.attributes AS CHAR) AS attributes,CAST(o.kind AS CHAR) AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.id=? FOR UPDATE")
            .bind(&id).fetch_optional(&mut *tx).await?;
        if let Some(row) = row {
            let key: Vec<u8> = row.try_get("object_key")?;
            let stored_source: Vec<u8> = row.try_get("source")?;
            let attrs: String = row.try_get("attributes")?;
            let operation: Option<String> = row.try_get("operation")?;
            if key != object_key.as_bytes()
                || stored_source != source.as_bytes()
                || serde_json::from_str::<serde_json::Value>(&attrs)? != *attributes
                || operation.as_deref() != Some("replace")
            {
                tx.rollback().await?;
                anyhow::bail!("request ID already belongs to a different job");
            }
        } else {
            sqlx::query(
                "INSERT INTO ow_dedup_jobs (id,object_key,source,attributes) VALUES (?,?,?,?)",
            )
            .bind(&id)
            .bind(object_key.as_bytes())
            .bind(source.as_bytes())
            .bind(attributes.to_string())
            .execute(&mut *tx)
            .await?;
            sqlx::query("INSERT INTO ow_dedup_job_operations (job_id,kind) VALUES (?,'replace')")
                .bind(&id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(id)
    }

    /// Submit a whole-resource operation. The operation row and job are
    /// committed together so the worker can never mistake one for an ingest.
    pub async fn enqueue_file(
        &self,
        operation: &str,
        object_key: &str,
        source: &str,
        attributes: &serde_json::Value,
        request_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        if !matches!(operation, "put_file" | "replace_file" | "delete_file")
            || object_key.is_empty()
            || object_key.len() > 512
            || object_key.contains('\0')
            || source.len() > 2048
            || source.contains('\0')
            || (operation == "delete_file") != source.is_empty()
            || !attributes.is_object()
            || attributes.to_string().len() > 16 * 1024
        {
            anyhow::bail!("invalid whole-resource operation");
        }
        if let Some(incoming_id) = super::incoming::incoming_id(source)? {
            return self
                .enqueue_incoming(
                    operation,
                    object_key,
                    source,
                    attributes,
                    request_id,
                    incoming_id,
                )
                .await;
        }
        let id = request_id.to_string();
        let mut tx = self.pool.begin().await?;
        // Serialize the short admission decision with queue claims and with
        // retries of the same ID. Uploads themselves remain concurrent.
        sqlx::query("SELECT id FROM ow_dedup_claim_lock WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        let row = sqlx::query("SELECT j.object_key,j.source,CAST(j.attributes AS CHAR) AS attributes,CAST(o.kind AS CHAR) AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.id=? FOR UPDATE")
            .bind(&id).fetch_optional(&mut *tx).await?;
        if let Some(row) = row {
            let key: Vec<u8> = row.try_get("object_key")?;
            let stored_source: Vec<u8> = row.try_get("source")?;
            let attrs: String = row.try_get("attributes")?;
            let stored_kind: Option<String> = row.try_get("operation")?;
            if key != object_key.as_bytes()
                || stored_source != source.as_bytes()
                || serde_json::from_str::<serde_json::Value>(&attrs)? != *attributes
                || stored_kind.as_deref() != Some(operation)
            {
                tx.rollback().await?;
                anyhow::bail!("request ID already belongs to a different job");
            }
        } else {
            sqlx::query(
                "INSERT INTO ow_dedup_jobs (id,object_key,source,attributes) VALUES (?,?,?,?)",
            )
            .bind(&id)
            .bind(object_key.as_bytes())
            .bind(source.as_bytes())
            .bind(attributes.to_string())
            .execute(&mut *tx)
            .await?;
            sqlx::query("INSERT INTO ow_dedup_job_operations (job_id,kind) VALUES (?,?)")
                .bind(&id)
                .bind(operation)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(id)
    }

    /// Promote a prepared, non-public archive through the single-writer queue.
    /// A retry must retain the exact source, destination and replacement mode.
    pub async fn enqueue_archive_move(
        &self,
        source: &str,
        destination: &str,
        replace: bool,
        request_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        self.enqueue_move(
            "move_archive",
            source,
            destination,
            Some(replace),
            request_id,
        )
        .await
    }

    pub async fn enqueue_file_move(
        &self,
        source: &str,
        destination: &str,
        replace: bool,
        request_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        self.enqueue_move("move_file", source, destination, Some(replace), request_id)
            .await
    }

    /// An avatar or previously external resource may require either creation
    /// or replacement. The decision is made atomically by the queue worker.
    pub async fn enqueue_file_upsert(
        &self,
        source: &str,
        destination: &str,
        request_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        if !destination.starts_with("avatar/") && !destination.starts_with("resource/") {
            anyhow::bail!("resource or avatar destination required");
        }
        self.enqueue_move("move_file", source, destination, None, request_id)
            .await
    }

    async fn enqueue_move(
        &self,
        kind: &str,
        source: &str,
        destination: &str,
        replace: Option<bool>,
        request_id: uuid::Uuid,
    ) -> anyhow::Result<String> {
        if !super::valid_move_keys(kind, source, destination) {
            anyhow::bail!("invalid prepared object or destination");
        }
        let attrs = serde_json::json!({"replace": replace});
        let id = request_id.to_string();
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query("SELECT j.object_key,j.source,CAST(j.attributes AS CHAR) AS attributes,CAST(o.kind AS CHAR) AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.id=? FOR UPDATE")
            .bind(&id).fetch_optional(&mut *tx).await?;
        if let Some(row) = row {
            let key: Vec<u8> = row.try_get("object_key")?;
            let stored_source: Vec<u8> = row.try_get("source")?;
            let stored_attrs: String = row.try_get("attributes")?;
            let operation: Option<String> = row.try_get("operation")?;
            if key != destination.as_bytes()
                || stored_source != source.as_bytes()
                || serde_json::from_str::<serde_json::Value>(&stored_attrs)? != attrs
                || operation.as_deref() != Some(kind)
            {
                anyhow::bail!("request ID already belongs to a different job");
            }
        } else {
            sqlx::query(
                "INSERT INTO ow_dedup_jobs (id,object_key,source,attributes) VALUES (?,?,?,?)",
            )
            .bind(&id)
            .bind(destination.as_bytes())
            .bind(source.as_bytes())
            .bind(attrs.to_string())
            .execute(&mut *tx)
            .await?;
            sqlx::query("INSERT INTO ow_dedup_job_operations (job_id,kind) VALUES (?,?)")
                .bind(&id)
                .bind(kind)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(id)
    }

    /// An explicit operator retry preserves the stable job ID and attempt
    /// history; it cannot change or republish a completed job.
    pub async fn retry_failed(&self, id: &str) -> anyhow::Result<Option<Job>> {
        let mut tx = self.pool.begin().await?;
        let exists: Option<String> =
            sqlx::query_scalar("SELECT CAST(id AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci FROM ow_dedup_jobs WHERE id=? FOR UPDATE")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?;
        if exists.is_none() {
            tx.commit().await?;
            return Ok(None);
        }
        let abandoned: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_job_abandoned WHERE job_id=?")
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
        if abandoned != 0 {
            return Err(JobAbandoned.into());
        }
        // A callback sender may be delivering this terminal failure. Do not
        // let a manual retry overtake it and later mark the new run failed in
        // Manager. Unsubscribed jobs keep their existing retry behavior.
        let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_job_notifications n INNER JOIN ow_dedup_jobs j ON j.id=n.job_id WHERE j.id=? AND j.status='failed' AND (n.ack_attempt IS NULL OR n.ack_attempt<>j.attempts OR n.ack_status<>'failed')")
            .bind(id).fetch_one(&mut *tx).await?;
        if pending != 0 {
            return Err(NotificationPending.into());
        }
        // Once Manager durably records an upload failure it considers that
        // upload terminal. A subsequent submission needs a new Manager job;
        // silently retrying this storage job would produce a rejected success.
        let reported: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_job_notifications n INNER JOIN ow_dedup_jobs j ON j.id=n.job_id WHERE j.id=? AND j.status='failed' AND JSON_EXTRACT(j.attributes,'$.upload') IS NOT NULL AND n.ack_attempt=j.attempts AND n.ack_status='failed'")
            .bind(id).fetch_one(&mut *tx).await?;
        if reported != 0 {
            return Err(UploadFailureReported.into());
        }
        sqlx::query("UPDATE ow_dedup_jobs SET status='queued',error=NULL,started_at=NULL,finished_at=NULL WHERE id=? AND status='failed'")
            .bind(id).execute(&mut *tx).await?;
        tx.commit().await?;
        self.get(id).await
    }

    /// Explicitly retire a failed job. The row lock serializes this decision
    /// with retries; active or successfully published jobs cannot be abandoned.
    pub async fn abandon_failed(&self, id: &str) -> anyhow::Result<Option<bool>> {
        let mut tx = self.pool.begin().await?;
        let status: Option<String> = sqlx::query_scalar(
            "SELECT CAST(status AS CHAR) FROM ow_dedup_jobs WHERE id=? FOR UPDATE",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(status) = status else {
            tx.commit().await?;
            return Ok(None);
        };
        if status != "failed" {
            tx.commit().await?;
            return Ok(Some(false));
        }
        sqlx::query("INSERT INTO ow_dedup_job_abandoned(job_id) VALUES (?) ON DUPLICATE KEY UPDATE job_id=job_id")
            .bind(id).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Some(true))
    }
}
