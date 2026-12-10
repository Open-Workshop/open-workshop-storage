use super::*;
use crate::loader::dedup::service::hot_admission::{test_spec, AdmissionStatus, HotAdmission};

#[tokio::test]
async fn attempts_reserve_identity_and_require_explicit_cleanup() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let database = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(
        database.ends_with("_test"),
        "dedicated test database required"
    );
    let queue = crate::loader::dedup::queue::Queue::open(&url, &database).await?;
    let pool = queue.read_pool();
    let admission = HotAdmission::open(pool.clone(), 2, 100, 120, "test-bucket").await?;
    let uploads = HotUploads::open(pool.clone()).await?;
    let id = uuid::Uuid::new_v4();
    admission.register(id, 10, [1; 32], &test_spec()).await?;
    assert!(
        uploads.begin(id, [1; 32], 10).await.is_err(),
        "waiting upload cannot start"
    );
    admission
        .admit_next()
        .await?
        .ok_or_else(|| anyhow::anyhow!("reservation missing"))?;
    assert!(
        uploads.begin(id, [2; 32], 10).await.is_err(),
        "wrong binding"
    );
    assert!(uploads.begin(id, [1; 32], 9).await.is_err(), "wrong size");
    let (first, second) = tokio::join!(
        uploads.begin(id, [1; 32], 10),
        uploads.begin(id, [1; 32], 10)
    );
    let attempt = match (first, second) {
        (Ok(value), Err(_)) | (Err(_), Ok(value)) => value,
        _ => anyhow::bail!("exactly one attempt must win"),
    };
    assert_eq!(uploads.get(id).await?, Some(attempt.clone()));
    assert!(
        admission.release_after_cleanup(id).await.is_err(),
        "live attempt keeps capacity reserved"
    );
    assert!(
        uploads.completing(&attempt, [9; 32]).await.is_err(),
        "multipart not registered"
    );
    uploads.set_multipart(&attempt, "multipart-a").await?;
    uploads.set_multipart(&attempt, "multipart-a").await?;
    assert!(uploads
        .set_multipart(&attempt, "multipart-b")
        .await
        .is_err());
    uploads.completing(&attempt, [9; 32]).await?;
    uploads.completing(&attempt, [9; 32]).await?;
    assert!(uploads.completing(&attempt, [8; 32]).await.is_err());
    let recovered = uploads
        .get(id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("attempt disappeared"))?;
    assert_eq!(recovered.sha256, Some([9; 32]));
    assert_eq!(recovered.state, "completing");
    uploads.mark_stored(&recovered).await?;
    uploads.mark_stored(&recovered).await?;
    assert_eq!(
        admission.stored_without_job(10).await?,
        vec![(id, test_spec())]
    );
    assert_eq!(
        admission.status(id, [1; 32]).await?,
        Some(AdmissionStatus::Stored)
    );
    assert!(
        uploads.finish_cleanup(&attempt, true).await.is_err(),
        "cleanup must be claimed"
    );
    let job = queue
        .enqueue_with_id(
            "prepared/test",
            &format!(".ow-incoming/{id}"),
            &serde_json::json!({}),
            id,
        )
        .await?;
    assert_eq!(
        admission.stored_without_job(10).await?,
        vec![(id, test_spec())],
        "missing notification must be recovered"
    );
    queue.subscribe_notifications(&job).await?;
    assert!(admission.stored_without_job(10).await?.is_empty());
    assert!(
        uploads.claim_cleanup(&attempt).await.is_err(),
        "queued job still needs the object"
    );
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(&job)
        .execute(&pool)
        .await?;
    assert!(uploads.claim_cleanup(&attempt).await?);
    assert!(
        queue
            .enqueue(
                "prepared/other",
                &format!(".ow-incoming/{id}"),
                &serde_json::json!({})
            )
            .await
            .is_err(),
        "cannot queue after cleanup begins"
    );
    assert!(uploads.claim_cleanup(&attempt).await?, "claim is retryable");
    assert!(
        uploads.finish_cleanup(&attempt, false).await.is_err(),
        "stored data cannot be reset to reserved"
    );
    uploads.finish_cleanup(&attempt, true).await?;
    uploads.finish_cleanup(&attempt, true).await?;
    assert_eq!(
        admission.status(id, [1; 32]).await?,
        Some(AdmissionStatus::Released)
    );
    assert!(uploads.get(id).await?.is_none());
    let state: String =
        sqlx::query_scalar("SELECT CAST(state AS CHAR) FROM ow_dedup_incoming WHERE id=?")
            .bind(id.to_string())
            .fetch_one(&pool)
            .await?;
    assert_eq!(state, "deleted");
    sqlx::query("DELETE FROM ow_hot_admission WHERE upload_id=?")
        .bind(id.to_string())
        .execute(&pool)
        .await?;
    Ok(())
}
