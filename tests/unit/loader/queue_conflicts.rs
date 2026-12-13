use super::*;

#[tokio::test]
async fn conflict_lookup_uses_key_indexes_in_mysql_plan() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let job = queue
        .enqueue(
            &format!("resource/test/{}", uuid::Uuid::new_v4()),
            "source",
            &serde_json::json!({}),
        )
        .await?;
    let query = format!("EXPLAIN FORMAT=JSON SELECT j.id FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.status='queued'{} ORDER BY j.created_at,j.id LIMIT 1", conflict_filter(false));
    let plan: String = sqlx::query_scalar(&query)
        .fetch_one(&queue.read_pool())
        .await?;
    let parsed: serde_json::Value = serde_json::from_str(&plan)?;
    fn keys(value: &serde_json::Value, found: &mut Vec<String>) {
        match value {
            serde_json::Value::Object(map) => {
                if let Some(key) = map.get("key").and_then(serde_json::Value::as_str) {
                    found.push(key.to_owned());
                }
                for child in map.values() {
                    keys(child, found);
                }
            }
            serde_json::Value::Array(items) => {
                for child in items {
                    keys(child, found);
                }
            }
            _ => {}
        }
    }
    let mut found = Vec::new();
    keys(&parsed, &mut found);
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(job)
        .execute(&queue.read_pool())
        .await?;
    assert!(
        found.iter().any(|key| key == "object_queue"),
        "object-key lookup must use its index: {found:?}"
    );
    assert!(
        found.iter().any(|key| key == "incoming_source"),
        "move-source lookup must use its index: {found:?}"
    );
    Ok(())
}
