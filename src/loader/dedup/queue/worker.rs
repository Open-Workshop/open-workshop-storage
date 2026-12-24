use super::*;

#[cfg(test)]
#[path = "../../../../tests/unit/loader/queue_conflicts.rs"]
mod conflict_tests;

fn conflict_filter(hot_queue: bool) -> String {
    let earlier = if hot_queue {
        "c.status='running'"
    } else {
        "(c.status='running' OR (c.status='queued' AND (c.created_at<j.created_at OR (c.created_at=j.created_at AND c.id<j.id))))"
    };
    let is_move = "COALESCE(o.kind IN ('move_archive','move_file'),0)";
    // Keep each key comparison in its own indexed lookup. A combined OR
    // makes MySQL scan the whole active queue for every candidate.
    format!(" AND NOT EXISTS (SELECT 1 FROM ow_dedup_jobs c FORCE INDEX (object_queue) WHERE c.id<>j.id AND c.object_key=j.object_key AND {earlier})\
        AND ({is_move}=0 OR NOT EXISTS (SELECT 1 FROM ow_dedup_jobs c FORCE INDEX (object_queue) WHERE c.id<>j.id AND c.object_key=j.source AND {earlier}))\
        AND NOT EXISTS (SELECT 1 FROM ow_dedup_jobs c FORCE INDEX (incoming_source) JOIN ow_dedup_job_operations co ON co.job_id=c.id AND co.kind IN ('move_archive','move_file') WHERE c.id<>j.id AND c.source=j.object_key AND {earlier})\
        AND ({is_move}=0 OR NOT EXISTS (SELECT 1 FROM ow_dedup_jobs c FORCE INDEX (incoming_source) JOIN ow_dedup_job_operations co ON co.job_id=c.id AND co.kind IN ('move_archive','move_file') WHERE c.id<>j.id AND c.source=j.source AND {earlier}))\
        AND NOT EXISTS (SELECT 1 FROM ow_dedup_operation_jobs own JOIN ow_dedup_operation_jobs sibling ON sibling.intent_id=own.intent_id AND sibling.job_id<>own.job_id JOIN ow_dedup_jobs active ON active.id=sibling.job_id AND active.status='running' WHERE own.job_id=j.id)")
}

impl Queue {
    async fn acquire_worker(&self, lane: WorkerLane) -> anyhow::Result<Worker> {
        let mut connection = self.pool.acquire().await?;
        // Advisory locks belong to the connection. Never return this connection
        // to the pool with a lock held, even on an error or dropped worker.
        connection.close_on_drop();
        // The archive lane retains the existing global lock, preventing an
        // older combined worker and a new pair of workers from running together.
        let lock_name = if lane == WorkerLane::Resources {
            self.lock_name.replacen("ow_dedup_worker:", "ow_dr:", 1)
        } else {
            self.lock_name.clone()
        };
        let result: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
            .bind(&lock_name)
            .fetch_one(&mut *connection)
            .await?;
        if result != Some(1) {
            anyhow::bail!("another dedup worker already owns the queue");
        }
        let secondary_lock = if lane == WorkerLane::Combined {
            let resource_name = self.lock_name.replacen("ow_dedup_worker:", "ow_dr:", 1);
            let result: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
                .bind(&resource_name)
                .fetch_one(&mut *connection)
                .await?;
            if result != Some(1) {
                anyhow::bail!("a resource worker already owns its queue");
            }
            Some(resource_name)
        } else {
            None
        };
        Ok(Worker {
            connection,
            pool: self.pool.clone(),
            lock_name,
            secondary_lock,
            lane,
            supervisor_id: None,
        })
    }

    pub async fn worker(&self) -> anyhow::Result<Worker> {
        let mut worker = self.acquire_worker(WorkerLane::Combined).await?;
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
        let mut worker = self.acquire_worker(WorkerLane::Combined).await?;
        worker.bind_storage(endpoint, bucket, region).await?;
        worker.recover_interrupted().await?;
        Ok(worker)
    }

    /// Acquire both serialization domains before recovering either one.
    pub(crate) async fn workers_for_storage(
        &self,
        endpoint: &str,
        bucket: &str,
        region: &str,
    ) -> anyhow::Result<(Worker, Worker)> {
        let mut archives = self.acquire_worker(WorkerLane::Archives).await?;
        let mut resources = self.acquire_worker(WorkerLane::Resources).await?;
        archives.bind_storage(endpoint, bucket, region).await?;
        resources.bind_storage(endpoint, bucket, region).await?;
        archives.recover_interrupted().await?;
        resources.recover_interrupted().await?;
        Ok((archives, resources))
    }

    /// An archive worker may act only while the supervisor retains its lock.
    pub(crate) async fn archive_child(&self, supervisor: &mut Worker) -> anyhow::Result<Worker> {
        if supervisor.lane != WorkerLane::Archives || supervisor.supervisor_id.is_some() {
            anyhow::bail!("archive supervisor does not own its lock");
        }
        supervisor.assert_lock_owner().await?;
        let supervisor_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut *supervisor.connection)
            .await?;
        let mut connection = self.pool.acquire().await?;
        connection.close_on_drop();
        Ok(Worker {
            connection,
            pool: self.pool.clone(),
            lock_name: supervisor.lock_name.clone(),
            secondary_lock: None,
            lane: WorkerLane::Archives,
            supervisor_id: Some(supervisor_id),
        })
    }

    /// Resource children share the supervisor's lock but have independent DB connections.
    pub(crate) async fn resource_child(&self, supervisor: &mut Worker) -> anyhow::Result<Worker> {
        if supervisor.lane != WorkerLane::Resources || supervisor.supervisor_id.is_some() {
            anyhow::bail!("resource supervisor does not own its lock");
        }
        supervisor.assert_lock_owner().await?;
        let supervisor_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut *supervisor.connection)
            .await?;
        let mut connection = self.pool.acquire().await?;
        connection.close_on_drop();
        Ok(Worker {
            connection,
            pool: self.pool.clone(),
            lock_name: supervisor.lock_name.clone(),
            secondary_lock: None,
            lane: WorkerLane::Resources,
            supervisor_id: Some(supervisor_id),
        })
    }
}

impl Worker {
    /// Reclaim every member of one interrupted archive batch together. The
    /// short claim gate prevents another worker from taking a sibling halfway
    /// through recovery; the stored ordinal preserves original batch order.
    pub async fn claim_resume_group(&mut self, first: &Job) -> anyhow::Result<Option<Vec<Job>>> {
        let intents: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT intent_id FROM ow_dedup_operation_jobs WHERE job_id=?")
                .bind(&first.id)
                .fetch_all(&mut *self.connection)
                .await?;
        if intents.is_empty() {
            return Ok(None);
        }
        if intents.len() != 1 {
            anyhow::bail!("job has multiple pending archive intents");
        }
        let mut tx = self.connection.begin().await?;
        sqlx::query("SELECT id FROM ow_dedup_claim_lock WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        if let Some(supervisor_id) = self.supervisor_id {
            let owns: Option<i64> = sqlx::query_scalar("SELECT IS_USED_LOCK(?) = ?")
                .bind(&self.lock_name)
                .bind(supervisor_id)
                .fetch_one(&mut *tx)
                .await?;
            if owns != Some(1) {
                tx.rollback().await?;
                anyhow::bail!("archive supervisor lost its database lock");
            }
        }
        let expected: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_operation_jobs WHERE intent_id=?")
                .bind(&intents[0])
                .fetch_one(&mut *tx)
                .await?;
        let rows = sqlx::query("SELECT CAST(j.id AS CHAR CHARACTER SET utf8mb4) AS id,j.object_key,j.source,CAST(j.status AS CHAR) AS status,CAST(0 AS SIGNED) AS abandoned,j.attempts,CAST(j.error AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS error,CAST(j.attributes AS CHAR) AS attributes,COALESCE(CAST(o.kind AS CHAR),'ingest') AS operation FROM ow_dedup_operation_archives a JOIN ow_dedup_jobs j ON j.id=a.job_id LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE a.intent_id=? ORDER BY a.ordinal FOR UPDATE")
            .bind(&intents[0]).fetch_all(&mut *tx).await?;
        if !(1..=64).contains(&expected) || rows.len() as i64 != expected {
            anyhow::bail!("archive intent has an incomplete or invalid job group");
        }
        let mut jobs = Vec::with_capacity(rows.len());
        let mut found_first = false;
        for row in rows {
            let mut job = row_to_job(row)?;
            if job.id == first.id {
                if job.status != "running" {
                    anyhow::bail!("selected recovery job is not running");
                }
                found_first = true;
            } else {
                if job.status != "queued" || !matches!(job.operation.as_str(), "ingest" | "replace")
                {
                    anyhow::bail!("another member of the archive intent is not available");
                }
                let conflict: i64 = sqlx::query_scalar("SELECT (EXISTS(SELECT 1 FROM ow_dedup_jobs c FORCE INDEX(object_queue) WHERE c.status='running' AND c.object_key=? AND c.id<>?) OR EXISTS(SELECT 1 FROM ow_dedup_jobs c FORCE INDEX(incoming_source) JOIN ow_dedup_job_operations o ON o.job_id=c.id AND o.kind IN ('move_archive','move_file') WHERE c.status='running' AND c.source=? AND c.id<>?))")
                    .bind(job.object_key.as_bytes()).bind(&first.id).bind(job.object_key.as_bytes()).bind(&first.id)
                    .fetch_one(&mut *tx).await?;
                if conflict != 0 {
                    anyhow::bail!("a recovered archive key is in use");
                }
                let changed = sqlx::query("UPDATE ow_dedup_jobs SET status='running',attempts=attempts+1,started_at=CURRENT_TIMESTAMP(6),error=NULL WHERE id=? AND status='queued'")
                    .bind(&job.id).execute(&mut *tx).await?.rows_affected();
                if changed != 1 {
                    anyhow::bail!("archive group changed during recovery");
                }
                sqlx::query("DELETE FROM ow_dedup_retry_schedule WHERE job_id=?")
                    .bind(&job.id)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("INSERT INTO ow_dedup_job_attempts (job_id,attempt,status) VALUES (?,?,'running')")
                    .bind(&job.id).bind(job.attempts + 1).execute(&mut *tx).await?;
                job.status = "running".to_owned();
                job.attempts += 1;
                job.error = None;
            }
            jobs.push(job);
        }
        if !found_first {
            anyhow::bail!("selected job is absent from archive intent");
        }
        tx.commit().await?;
        Ok(Some(jobs))
    }

    pub(crate) fn lane(&self) -> WorkerLane {
        self.lane
    }

    pub(crate) async fn recover_interrupted(&mut self) -> anyhow::Result<()> {
        let lane = self.lane_name();
        let mut tx = self.connection.begin().await?;
        // A successor must not recover while an older child is claiming work.
        sqlx::query("SELECT id FROM ow_dedup_claim_lock WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id SET a.status='interrupted',a.finished_at=CURRENT_TIMESTAMP(6),a.error='worker interrupted' WHERE j.status='running' AND a.status='running' AND (?='combined' OR (?='resources' AND o.kind IN ('put_file','replace_file','delete_file','move_file')) OR (?='archives' AND (o.kind IS NULL OR o.kind NOT IN ('put_file','replace_file','delete_file','move_file'))))")
            .bind(lane).bind(lane).bind(lane)
            .execute(&mut *tx).await?;
        // Transient S3 failures also increment attempts. Only consecutive
        // worker interruptions indicate a repeatedly crashing job.
        sqlx::query("UPDATE ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id SET j.status=IF(j.attempts>=3 AND (SELECT COUNT(*) FROM ow_dedup_job_attempts a WHERE a.job_id=j.id AND a.attempt>=GREATEST(CAST(j.attempts AS SIGNED)-2,1) AND a.status='interrupted')=3,'failed','queued'), j.error=IF(j.attempts>=3 AND (SELECT COUNT(*) FROM ow_dedup_job_attempts a WHERE a.job_id=j.id AND a.attempt>=GREATEST(CAST(j.attempts AS SIGNED)-2,1) AND a.status='interrupted')=3,'interrupted repeatedly; manual review required',j.error), j.started_at=NULL WHERE j.status='running' AND (?='combined' OR (?='resources' AND o.kind IN ('put_file','replace_file','delete_file','move_file')) OR (?='archives' AND (o.kind IS NULL OR o.kind NOT IN ('put_file','replace_file','delete_file','move_file'))))")
            .bind(lane).bind(lane).bind(lane)
            .execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    fn lane_name(&self) -> &'static str {
        match self.lane {
            WorkerLane::Combined => "combined",
            WorkerLane::Archives => "archives",
            WorkerLane::Resources => "resources",
        }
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

    async fn assert_lock_owner(&mut self) -> anyhow::Result<()> {
        for lock in std::iter::once(&self.lock_name).chain(self.secondary_lock.iter()) {
            let owns: Option<i64> =
                sqlx::query_scalar("SELECT IS_USED_LOCK(?) = COALESCE(?,CONNECTION_ID())")
                    .bind(lock)
                    .bind(self.supervisor_id)
                    .fetch_one(&mut *self.connection)
                    .await?;
            if owns != Some(1) {
                anyhow::bail!("dedup worker lost its database lock");
            }
        }
        Ok(())
    }

    pub(crate) async fn assert_lock(&mut self) -> anyhow::Result<()> {
        self.assert_lock_owner().await?;
        if self.disk_paused().await? {
            return Err(StoragePaused.into());
        }
        Ok(())
    }
    pub async fn next(&mut self) -> anyhow::Result<Option<Job>> {
        self.next_ordered(false).await
    }

    /// In public hot-queue mode, registration time defines the job's place,
    /// including while its file is still being sent or waiting for capacity.
    pub(crate) async fn next_ordered(&mut self, hot_queue: bool) -> anyhow::Result<Option<Job>> {
        if self.disk_paused().await? {
            return Ok(None);
        }
        let lane = self.lane_name();
        let worker_lane = self.lane;
        let mut tx = self.connection.begin().await?;
        // Serialize the short claim decision across lanes. The job itself
        // runs outside this lock, and the disk guard uses a different row.
        sqlx::query("SELECT id FROM ow_dedup_claim_lock WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        if let Some(supervisor_id) = self.supervisor_id {
            let owns: Option<i64> = sqlx::query_scalar("SELECT IS_USED_LOCK(?) = ?")
                .bind(&self.lock_name)
                .bind(supervisor_id)
                .fetch_one(&mut *tx)
                .await?;
            if owns != Some(1) {
                tx.rollback().await?;
                anyhow::bail!("archive supervisor lost its database lock");
            }
        }
        if hot_queue {
            // Hot-ticket registration must also serialize with this choice.
            sqlx::query("SELECT id FROM ow_hot_admission_lock WHERE id=1 FOR UPDATE")
                .fetch_one(&mut *tx)
                .await?;
        }
        let query = if hot_queue {
            "SELECT CAST(j.id AS CHAR CHARACTER SET utf8mb4) AS id, j.object_key, j.source, CAST(j.status AS CHAR) AS status, CAST(0 AS SIGNED) AS abandoned, j.attempts, CAST(j.error AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS error, CAST(j.attributes AS CHAR) AS attributes, COALESCE(CAST(o.kind AS CHAR),'ingest') AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id LEFT JOIN ow_hot_admission a ON a.upload_id=j.id LEFT JOIN ow_hot_admission parent ON parent.upload_id=CAST(SUBSTRING_INDEX(j.source,'/',-1) AS CHAR CHARACTER SET ascii) AND ((o.kind='move_archive' AND j.source=CONCAT('prepared/archive/',parent.upload_id)) OR (o.kind='move_file' AND j.source=CONCAT('prepared/file/',parent.upload_id))) WHERE j.status='queued' ORDER BY ((COALESCE(COALESCE(JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.queue_priority')),JSON_UNQUOTE(JSON_EXTRACT(parent.spec,'$.attributes.queue_priority')),JSON_UNQUOTE(JSON_EXTRACT(j.attributes,'$.queue_priority')))='service',0) OR COALESCE(o.kind IN ('move_archive','move_file','delete','delete_file'),0)) AND NOT EXISTS (SELECT 1 FROM ow_hot_admission prior WHERE prior.state IN ('waiting','reserved','stored') AND prior.upload_id<>COALESCE(a.upload_id,parent.upload_id,j.id) AND (prior.created_at<COALESCE(a.created_at,parent.created_at,j.created_at) OR (prior.created_at=COALESCE(a.created_at,parent.created_at,j.created_at) AND prior.upload_id<j.id)) AND (COALESCE(CONCAT(JSON_UNQUOTE(JSON_EXTRACT(prior.spec,'$.attributes.upload.storage_type')),'/',JSON_UNQUOTE(JSON_EXTRACT(prior.spec,'$.attributes.upload.target_path'))),CONCAT('archive/mods/',JSON_UNQUOTE(JSON_EXTRACT(prior.spec,'$.attributes.upload.mod_id')),'/main.zip')) IS NOT NULL AND COALESCE(CONCAT(JSON_UNQUOTE(JSON_EXTRACT(prior.spec,'$.attributes.upload.storage_type')),'/',JSON_UNQUOTE(JSON_EXTRACT(prior.spec,'$.attributes.upload.target_path'))),CONCAT('archive/mods/',JSON_UNQUOTE(JSON_EXTRACT(prior.spec,'$.attributes.upload.mod_id')),'/main.zip'))=COALESCE(CONCAT(COALESCE(JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.upload.storage_type')),JSON_UNQUOTE(JSON_EXTRACT(parent.spec,'$.attributes.upload.storage_type')),JSON_UNQUOTE(JSON_EXTRACT(j.attributes,'$.upload.storage_type'))),'/',COALESCE(JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.upload.target_path')),JSON_UNQUOTE(JSON_EXTRACT(parent.spec,'$.attributes.upload.target_path')),JSON_UNQUOTE(JSON_EXTRACT(j.attributes,'$.upload.target_path')))),CONCAT('archive/mods/',COALESCE(JSON_UNQUOTE(JSON_EXTRACT(a.spec,'$.attributes.upload.mod_id')),JSON_UNQUOTE(JSON_EXTRACT(parent.spec,'$.attributes.upload.mod_id')),JSON_UNQUOTE(JSON_EXTRACT(j.attributes,'$.upload.mod_id'))),'/main.zip'),CONVERT(j.object_key USING utf8mb4)))) AND NOT EXISTS (SELECT 1 FROM ow_dedup_jobs predecessor LEFT JOIN ow_dedup_job_operations predecessor_op ON predecessor_op.job_id=predecessor.id LEFT JOIN ow_hot_admission predecessor_own ON predecessor_own.upload_id=predecessor.id LEFT JOIN ow_hot_admission predecessor_parent ON predecessor_parent.upload_id=CAST(SUBSTRING_INDEX(predecessor.source,'/',-1) AS CHAR CHARACTER SET ascii) AND ((predecessor_op.kind='move_archive' AND predecessor.source=CONCAT('prepared/archive/',predecessor_parent.upload_id)) OR (predecessor_op.kind='move_file' AND predecessor.source=CONCAT('prepared/file/',predecessor_parent.upload_id))) WHERE predecessor.status='queued' AND predecessor.id<>j.id AND predecessor.object_key=j.object_key AND (COALESCE(predecessor_own.created_at,predecessor_parent.created_at,predecessor.created_at)<COALESCE(a.created_at,parent.created_at,j.created_at) OR (COALESCE(predecessor_own.created_at,predecessor_parent.created_at,predecessor.created_at)=COALESCE(a.created_at,parent.created_at,j.created_at) AND predecessor.id<j.id)))) DESC, COALESCE(a.created_at,parent.created_at,j.created_at),j.id LIMIT 1 FOR UPDATE"
        } else {
            "SELECT CAST(j.id AS CHAR CHARACTER SET utf8mb4) AS id, j.object_key, j.source, CAST(j.status AS CHAR) AS status, CAST(0 AS SIGNED) AS abandoned, j.attempts, CAST(j.error AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS error, CAST(j.attributes AS CHAR) AS attributes, COALESCE(CAST(o.kind AS CHAR),'ingest') AS operation FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.status='queued' ORDER BY (COALESCE(o.kind IN ('move_archive','move_file','delete','delete_file'),0) AND NOT EXISTS (SELECT 1 FROM ow_dedup_jobs predecessor WHERE predecessor.status='queued' AND predecessor.id<>j.id AND predecessor.object_key=j.object_key AND (predecessor.created_at<j.created_at OR (predecessor.created_at=j.created_at AND predecessor.id<j.id)))) DESC,j.created_at,j.id LIMIT 1 FOR UPDATE"
        };
        let lane_filter = match worker_lane {
            WorkerLane::Combined => "",
            WorkerLane::Archives => " AND (o.kind IS NULL OR o.kind NOT IN ('put_file','replace_file','delete_file','move_file'))",
            WorkerLane::Resources => " AND o.kind IN ('put_file','replace_file','delete_file','move_file')",
        };
        // A move touches both its source and destination; other operations
        // touch their object key. Never claim overlapping running operations.
        // Preserve submission order for overlapping queued migration jobs.
        let conflict_filter = conflict_filter(hot_queue);
        let query = query.replacen(
            " WHERE j.status='queued'",
            &format!(" WHERE j.status='queued'{lane_filter}{conflict_filter} AND NOT EXISTS (SELECT 1 FROM ow_dedup_retry_schedule retry WHERE retry.job_id=j.id AND retry.retry_at>CURRENT_TIMESTAMP(6))"),
            1,
        );
        let row = sqlx::query(&query).fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(None);
        };
        let mut job = row_to_job(row)?;
        if hot_queue {
            // A registered upload without a job is an earlier queue entry,
            // not permission to let later mutations overtake it.
            // A promotion is the final step of its original upload. Giving it
            // a new place behind uploads waiting for capacity can deadlock:
            // capacity is only released after that promotion completes.
            let earlier: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_hot_admission waiting LEFT JOIN ow_dedup_jobs existing ON existing.id=waiting.upload_id JOIN ow_dedup_jobs selected ON selected.id=? LEFT JOIN ow_dedup_job_operations op ON op.job_id=selected.id LEFT JOIN ow_hot_admission own ON own.upload_id=selected.id LEFT JOIN ow_hot_admission parent ON parent.upload_id=CAST(SUBSTRING_INDEX(selected.source,'/',-1) AS CHAR CHARACTER SET ascii) AND ((op.kind='move_archive' AND selected.source=CONCAT('prepared/archive/',parent.upload_id)) OR (op.kind='move_file' AND selected.source=CONCAT('prepared/file/',parent.upload_id))) WHERE waiting.state IN ('waiting','reserved','stored') AND (existing.id IS NULL OR ((COALESCE(CONCAT(JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.attributes.upload.storage_type')),'/',JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.attributes.upload.target_path'))),CONCAT('archive/mods/',JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.attributes.upload.mod_id')),'/main.zip')) IS NOT NULL AND COALESCE(CONCAT(JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.attributes.upload.storage_type')),'/',JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.attributes.upload.target_path'))),CONCAT('archive/mods/',JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.attributes.upload.mod_id')),'/main.zip'))=COALESCE(CONCAT(COALESCE(JSON_UNQUOTE(JSON_EXTRACT(own.spec,'$.attributes.upload.storage_type')),JSON_UNQUOTE(JSON_EXTRACT(parent.spec,'$.attributes.upload.storage_type')),JSON_UNQUOTE(JSON_EXTRACT(selected.attributes,'$.upload.storage_type'))),'/',COALESCE(JSON_UNQUOTE(JSON_EXTRACT(own.spec,'$.attributes.upload.target_path')),JSON_UNQUOTE(JSON_EXTRACT(parent.spec,'$.attributes.upload.target_path')),JSON_UNQUOTE(JSON_EXTRACT(selected.attributes,'$.upload.target_path')))),CONCAT('archive/mods/',COALESCE(JSON_UNQUOTE(JSON_EXTRACT(own.spec,'$.attributes.upload.mod_id')),JSON_UNQUOTE(JSON_EXTRACT(parent.spec,'$.attributes.upload.mod_id')),JSON_UNQUOTE(JSON_EXTRACT(selected.attributes,'$.upload.mod_id'))),'/main.zip'),CONVERT(selected.object_key USING utf8mb4))) AND existing.status='queued')) AND (?='combined' OR (?='archives' AND JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.operation'))='ingest') OR (?='resources' AND JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.operation'))='put_file')) AND ((COALESCE(JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.attributes.queue_priority'))='service',0)>=(COALESCE(COALESCE(JSON_UNQUOTE(JSON_EXTRACT(own.spec,'$.attributes.queue_priority')),JSON_UNQUOTE(JSON_EXTRACT(parent.spec,'$.attributes.queue_priority')),JSON_UNQUOTE(JSON_EXTRACT(selected.attributes,'$.queue_priority')))='service',0) OR COALESCE(op.kind IN ('move_archive','move_file','delete','delete_file'),0)) OR (COALESCE(CONCAT(JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.attributes.upload.storage_type')),'/',JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.attributes.upload.target_path'))),CONCAT('archive/mods/',JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.attributes.upload.mod_id')),'/main.zip')) IS NOT NULL AND COALESCE(CONCAT(JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.attributes.upload.storage_type')),'/',JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.attributes.upload.target_path'))),CONCAT('archive/mods/',JSON_UNQUOTE(JSON_EXTRACT(waiting.spec,'$.attributes.upload.mod_id')),'/main.zip'))=COALESCE(CONCAT(COALESCE(JSON_UNQUOTE(JSON_EXTRACT(own.spec,'$.attributes.upload.storage_type')),JSON_UNQUOTE(JSON_EXTRACT(parent.spec,'$.attributes.upload.storage_type')),JSON_UNQUOTE(JSON_EXTRACT(selected.attributes,'$.upload.storage_type'))),'/',COALESCE(JSON_UNQUOTE(JSON_EXTRACT(own.spec,'$.attributes.upload.target_path')),JSON_UNQUOTE(JSON_EXTRACT(parent.spec,'$.attributes.upload.target_path')),JSON_UNQUOTE(JSON_EXTRACT(selected.attributes,'$.upload.target_path')))),CONCAT('archive/mods/',COALESCE(JSON_UNQUOTE(JSON_EXTRACT(own.spec,'$.attributes.upload.mod_id')),JSON_UNQUOTE(JSON_EXTRACT(parent.spec,'$.attributes.upload.mod_id')),JSON_UNQUOTE(JSON_EXTRACT(selected.attributes,'$.upload.mod_id'))),'/main.zip'),CONVERT(selected.object_key USING utf8mb4)))) AND (waiting.created_at<COALESCE(own.created_at,parent.created_at,selected.created_at) OR (waiting.created_at=COALESCE(own.created_at,parent.created_at,selected.created_at) AND waiting.upload_id<selected.id)))")
                .bind(&job.id).bind(lane).bind(lane).bind(lane).fetch_one(&mut *tx).await?;
            if earlier != 0 {
                tx.commit().await?;
                return Ok(None);
            }
        }
        sqlx::query("UPDATE ow_dedup_jobs SET status='running', attempts=attempts+1, started_at=CURRENT_TIMESTAMP(6), error=NULL WHERE id=?")
            .bind(&job.id).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM ow_dedup_retry_schedule WHERE job_id=?")
            .bind(&job.id)
            .execute(&mut *tx)
            .await?;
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
        self.finish_inner(id, None, error).await
    }

    pub(crate) async fn finish_claimed(
        &mut self,
        job: &Job,
        error: Option<&str>,
    ) -> anyhow::Result<()> {
        self.finish_inner(&job.id, Some(job.attempts), error).await
    }

    async fn finish_inner(
        &mut self,
        id: &str,
        attempt: Option<u32>,
        error: Option<&str>,
    ) -> anyhow::Result<()> {
        let mut tx = self.connection.begin().await?;
        let result = sqlx::query("UPDATE ow_dedup_jobs SET status=?, error=?, finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running' AND (? IS NULL OR attempts=?)")
            .bind(if error.is_some() { "failed" } else { "complete" }).bind(error).bind(id).bind(attempt).bind(attempt)
            .execute(&mut *tx).await?;
        if result.rows_affected() != 1 {
            return Err(crate::loader::dedup::commit::AttemptSuperseded.into());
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
        attempt: u32,
        result: &serde_json::Value,
    ) -> anyhow::Result<()> {
        let mut tx = self.connection.begin().await?;
        super::record_result(&mut tx, id, result).await?;
        let changed = sqlx::query("UPDATE ow_dedup_jobs SET status='complete',error=NULL,finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running' AND attempts=?")
            .bind(id).bind(attempt).execute(&mut *tx).await?.rows_affected();
        if changed != 1 {
            return Err(crate::loader::dedup::commit::AttemptSuperseded.into());
        }
        let changed = sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='complete',a.finished_at=CURRENT_TIMESTAMP(6) WHERE j.id=? AND a.status='running'")
            .bind(id).execute(&mut *tx).await?.rows_affected();
        if changed != 1 {
            anyhow::bail!("job attempt is not running");
        }
        sqlx::query("DELETE FROM ow_dedup_prepared_archives WHERE job_id=?")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn defer(&mut self, id: &str, reason: &str) -> anyhow::Result<()> {
        self.defer_inner(&[(id, None)], reason, None).await
    }

    pub(crate) async fn defer_claimed(&mut self, job: &Job, reason: &str) -> anyhow::Result<()> {
        self.defer_inner(&[(&job.id, Some(job.attempts))], reason, None)
            .await
    }

    pub(crate) async fn defer_claimed_for(
        &mut self,
        job: &Job,
        reason: &str,
        delay_seconds: u64,
    ) -> anyhow::Result<()> {
        self.defer_claimed_many_for(&[job], reason, delay_seconds)
            .await
    }

    /// Retain the job and its durable reservations while allowing unrelated
    /// queue entries to run until the next reconciliation attempt.
    pub async fn defer_for(
        &mut self,
        id: &str,
        reason: &str,
        delay_seconds: u64,
    ) -> anyhow::Result<()> {
        if delay_seconds == 0 || delay_seconds > i32::MAX as u64 {
            anyhow::bail!("invalid deferred retry interval");
        }
        self.defer_many_for(&[id], reason, delay_seconds).await
    }

    pub(crate) async fn defer_many_for(
        &mut self,
        ids: &[&str],
        reason: &str,
        delay_seconds: u64,
    ) -> anyhow::Result<()> {
        if ids.is_empty() || ids.len() > 64 || delay_seconds == 0 || delay_seconds > i32::MAX as u64
        {
            anyhow::bail!("invalid deferred group or retry interval");
        }
        let jobs: Vec<_> = ids.iter().map(|id| (*id, None)).collect();
        self.defer_inner(&jobs, reason, Some(delay_seconds)).await
    }

    pub(crate) async fn defer_claimed_many_for(
        &mut self,
        jobs: &[&Job],
        reason: &str,
        delay_seconds: u64,
    ) -> anyhow::Result<()> {
        if jobs.is_empty()
            || jobs.len() > 64
            || delay_seconds == 0
            || delay_seconds > i32::MAX as u64
        {
            anyhow::bail!("invalid deferred group or retry interval");
        }
        let claims: Vec<_> = jobs
            .iter()
            .map(|job| (job.id.as_str(), Some(job.attempts)))
            .collect();
        self.defer_inner(&claims, reason, Some(delay_seconds)).await
    }

    async fn defer_inner(
        &mut self,
        ids: &[(&str, Option<u32>)],
        reason: &str,
        delay_seconds: Option<u64>,
    ) -> anyhow::Result<()> {
        let mut tx = self.connection.begin().await?;
        for (id, attempt) in ids {
            let result = sqlx::query("UPDATE ow_dedup_jobs SET status='queued', error=?, started_at=NULL WHERE id=? AND status='running' AND (? IS NULL OR attempts=?)")
            .bind(reason).bind(*id).bind(*attempt).bind(*attempt).execute(&mut *tx).await?;
            if result.rows_affected() != 1 {
                return Err(crate::loader::dedup::commit::AttemptSuperseded.into());
            }
            sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='deferred',a.finished_at=CURRENT_TIMESTAMP(6),a.error=? WHERE j.id=? AND a.status='running'")
            .bind(reason).bind(*id).execute(&mut *tx).await?;
            if let Some(seconds) = delay_seconds {
                sqlx::query("INSERT INTO ow_dedup_retry_schedule (job_id,retry_at) VALUES (?,DATE_ADD(CURRENT_TIMESTAMP(6),INTERVAL ? SECOND)) ON DUPLICATE KEY UPDATE retry_at=VALUES(retry_at)")
                .bind(*id).bind(seconds).execute(&mut *tx).await?;
            } else {
                sqlx::query("DELETE FROM ow_dedup_retry_schedule WHERE job_id=?")
                    .bind(*id)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    /// Keep the owning MySQL session alive while child workers use their own connections.
    pub(crate) async fn supervise(
        mut self,
        children: impl std::future::Future<Output = anyhow::Result<Vec<()>>>,
    ) -> anyhow::Result<()> {
        {
            tokio::select! {
                result = children => { result?; }
                result = self.keep_lock_alive() => { result?; }
            }
        }
        self.shutdown().await
    }

    async fn keep_lock_alive(&mut self) -> anyhow::Result<()> {
        use std::time::Duration;

        let wait_timeout: u64 =
            sqlx::query_scalar("SELECT CAST(@@SESSION.wait_timeout AS UNSIGNED)")
                .fetch_one(&mut *self.connection)
                .await?;
        let interval = (Duration::from_secs(wait_timeout) / 3).min(Duration::from_secs(30));
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            self.assert_lock_owner().await?;
        }
    }

    pub async fn shutdown(mut self) -> anyhow::Result<()> {
        if self.supervisor_id.is_some() {
            return Ok(());
        }
        if let Some(lock) = &self.secondary_lock {
            let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
                .bind(lock)
                .fetch_one(&mut *self.connection)
                .await?;
            if released != Some(1) {
                anyhow::bail!("resource worker lock was not held");
            }
        }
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
