//! Durable opt-in delivery of terminal job outcomes to one trusted consumer.
use super::*;

#[derive(Debug, serde::Serialize)]
pub struct JobNotification {
    pub id: String,
    pub status: String,
    pub attempt: u32,
    pub operation: String,
    pub object_key: String,
    pub error: Option<String>,
    pub result: Option<serde_json::Value>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum NotificationAck {
    Acknowledged,
    Missing,
    Changed,
}

impl Queue {
    /// Registration works before or after completion and is idempotent. The
    /// job lock makes registration and concurrent deletion well defined.
    pub async fn subscribe_notifications(&self, id: &str) -> anyhow::Result<bool> {
        let mut tx = self.pool.begin().await?;
        let exists: Option<i32> =
            sqlx::query_scalar("SELECT 1 FROM ow_dedup_jobs WHERE id=? FOR UPDATE")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?;
        if exists.is_none() {
            tx.commit().await?;
            return Ok(false);
        }
        sqlx::query("INSERT INTO ow_dedup_job_notifications(job_id) VALUES (?) ON DUPLICATE KEY UPDATE job_id=job_id")
            .bind(id).execute(&mut *tx).await?;
        tx.commit().await?;
        self.signals.callbacks.notify_one();
        Ok(true)
    }

    /// No row is consumed by a read. Completed jobs need a durable result;
    /// incomplete historical successes must never become false notifications.
    pub async fn pending_notifications(&self, limit: u32) -> anyhow::Result<Vec<JobNotification>> {
        self.pending_notifications_filtered(limit, false, "").await
    }

    /// Select subscribed archive and image uploads for the Manager sender.
    /// Other subscribers remain available through the private API.
    pub(crate) async fn pending_manager_uploads(
        &self,
        limit: u32,
        after: &str,
    ) -> anyhow::Result<Vec<JobNotification>> {
        self.pending_notifications_filtered(limit, true, after)
            .await
    }

    /// Record the deadline before looking for another delivery. Do not let a
    /// late response postpone a new attempt or resurrect an acknowledged one.
    pub(crate) async fn defer_callback(
        &self,
        event: &JobNotification,
        seconds: u32,
    ) -> anyhow::Result<()> {
        sqlx::query(
            "UPDATE ow_dedup_job_notifications n JOIN ow_dedup_jobs j ON j.id=n.job_id
            SET n.retry_at=DATE_ADD(UTC_TIMESTAMP(6), INTERVAL ? SECOND)
            WHERE n.job_id=? AND n.ack_attempt IS NULL AND j.attempts=? AND j.status=?",
        )
        .bind(seconds)
        .bind(&event.id)
        .bind(event.attempt)
        .bind(&event.status)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub(crate) async fn wait_for_callback(&self, poll: std::time::Duration) -> anyhow::Result<()> {
        // Use the same DB clock as defer_callback, including after a restart.
        let delay: Option<i64> = sqlx::query_scalar(
            "SELECT TIMESTAMPDIFF(MICROSECOND, UTC_TIMESTAMP(6), MIN(retry_at))
             FROM ow_dedup_job_notifications WHERE ack_attempt IS NULL AND retry_at IS NOT NULL",
        )
        .fetch_one(&self.pool)
        .await?;
        let delay = delay
            .map(|us| std::time::Duration::from_micros(us.max(0) as u64))
            .unwrap_or(poll);
        tokio::select! {
            _ = self.signals.callbacks.notified() => {},
            _ = tokio::time::sleep(poll.min(delay)) => {},
        }
        Ok(())
    }

    /// Manager-acknowledged failures cannot be retried under the same upload ID.
    /// Retain the failed job history, but allow its charged hot source to be retired.
    pub(crate) async fn reported_failed_hot_uploads(
        &self,
        limit: u32,
        after: &str,
    ) -> anyhow::Result<Vec<String>> {
        let rows = sqlx::query_scalar("SELECT CAST(j.id AS CHAR CHARACTER SET utf8mb4) FROM ow_hot_admission a INNER JOIN ow_dedup_jobs j ON j.id=a.upload_id INNER JOIN ow_dedup_job_notifications n ON n.job_id=j.id WHERE a.state='stored' AND j.status='failed' AND n.ack_attempt=j.attempts AND n.ack_status='failed' AND JSON_EXTRACT(j.attributes,'$.upload') IS NOT NULL AND j.id>? ORDER BY j.id LIMIT ?")
            .bind(after).bind(limit).fetch_all(&self.pool).await?;
        Ok(rows)
    }

    async fn pending_notifications_filtered(
        &self,
        limit: u32,
        only_archive_uploads: bool,
        after: &str,
    ) -> anyhow::Result<Vec<JobNotification>> {
        if !(1..=100).contains(&limit) {
            anyhow::bail!("notification limit must be 1..100");
        }
        let rows = sqlx::query(
            "SELECT CAST(j.id AS CHAR CHARACTER SET utf8mb4) AS id, CAST(j.status AS CHAR) AS status,
                    j.attempts,j.object_key,
                    CAST(j.error AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS error,
                    CAST(r.result AS CHAR CHARACTER SET utf8mb4) AS result,
                    COALESCE(CAST(o.kind AS CHAR),'ingest') AS operation
             FROM ow_dedup_job_notifications n FORCE INDEX (pending_delivery)
             STRAIGHT_JOIN ow_dedup_jobs j ON j.id=n.job_id
             LEFT JOIN ow_dedup_job_results r ON r.job_id=j.id
             LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id
             WHERE n.ack_attempt IS NULL AND n.job_id>?
               AND j.status IN ('complete','failed') AND (j.status='failed' OR r.job_id IS NOT NULL)
               AND (?=0 OR ((n.retry_at IS NULL OR n.retry_at<=UTC_TIMESTAMP(6))
                    AND (o.job_id IS NULL OR o.kind='put_file')
                    AND JSON_EXTRACT(j.attributes,'$.upload') IS NOT NULL))
             ORDER BY n.job_id LIMIT ?"
        ).bind(after).bind(only_archive_uploads).bind(limit).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| {
                let result: Option<String> = row.try_get("result")?;
                Ok(JobNotification {
                    id: row.try_get("id")?,
                    status: row.try_get("status")?,
                    attempt: row.try_get("attempts")?,
                    operation: row.try_get("operation")?,
                    object_key: String::from_utf8(row.try_get("object_key")?)?,
                    error: row.try_get("error")?,
                    result: result
                        .map(|value| serde_json::from_str(&value))
                        .transpose()?,
                })
            })
            .collect()
    }

    /// Compare the observed attempt and terminal state under a job lock. A
    /// delayed acknowledgement cannot hide the result of a later retry.
    pub async fn acknowledge_notification(
        &self,
        id: &str,
        attempt: u32,
        status: &str,
    ) -> anyhow::Result<NotificationAck> {
        if !matches!(status, "complete" | "failed") {
            anyhow::bail!("invalid notification status");
        }
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query("SELECT CAST(status AS CHAR) AS status,attempts FROM ow_dedup_jobs WHERE id=? FOR UPDATE")
            .bind(id).fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(NotificationAck::Missing);
        };
        let actual: String = row.try_get("status")?;
        let actual_attempt: u32 = row.try_get("attempts")?;
        if actual != status || actual_attempt != attempt {
            tx.commit().await?;
            return Ok(NotificationAck::Changed);
        }
        if status == "complete" {
            let result: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_job_results WHERE job_id=?")
                    .bind(id)
                    .fetch_one(&mut *tx)
                    .await?;
            if result == 0 {
                tx.commit().await?;
                return Ok(NotificationAck::Changed);
            }
        }
        let subscribed: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_job_notifications WHERE job_id=?")
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
        if subscribed == 0 {
            tx.commit().await?;
            return Ok(NotificationAck::Missing);
        }
        sqlx::query(
            "UPDATE ow_dedup_job_notifications SET ack_attempt=?,ack_status=?,retry_at=NULL WHERE job_id=?",
        )
        .bind(attempt)
        .bind(status)
        .bind(id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(NotificationAck::Acknowledged)
    }
}
