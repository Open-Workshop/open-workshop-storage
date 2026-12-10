use super::*;
use axum::{body::Body, http::Request};
use tower::ServiceExt;

async fn fixture() -> anyhow::Result<Option<(Queue, sqlx::MySqlPool)>> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(None);
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    Ok(Some((
        Queue::open(&url, &name).await?,
        sqlx::MySqlPool::connect(&url).await?,
    )))
}

#[tokio::test]
async fn failed_job_can_be_abandoned_without_losing_shared_source() -> anyhow::Result<()> {
    let Some((queue, db)) = fixture().await? else {
        return Ok(());
    };
    let incoming_id = uuid::Uuid::new_v4();
    let source = format!(".ow-incoming/{incoming_id}");
    let failed = uuid::Uuid::new_v4();
    let other = uuid::Uuid::new_v4();
    queue
        .register_incoming(incoming_id, 1, &"0".repeat(64))
        .await?;
    for id in [failed, other] {
        queue
            .enqueue_with_id(
                &format!("abandon-test/{id}"),
                &source,
                &serde_json::json!({}),
                id,
            )
            .await?;
    }
    let app = router(queue.clone(), None, 60);
    let request = || {
        Request::post(format!("/jobs/{failed}/abandon"))
            .body(Body::empty())
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(request()).await?.status(),
        StatusCode::CONFLICT
    );
    sqlx::query("UPDATE ow_dedup_jobs SET status='failed',error='broken input' WHERE id=?")
        .bind(failed.to_string())
        .execute(&db)
        .await?;
    assert!(matches!(
        queue.begin_incoming_release(incoming_id).await,
        Err(crate::loader::dedup::queue::IncomingRegistryError::InUse)
    ));
    assert_eq!(
        app.clone().oneshot(request()).await?.status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        app.clone().oneshot(request()).await?.status(),
        StatusCode::NO_CONTENT
    );
    let job = queue.get(&failed.to_string()).await?.unwrap();
    assert_eq!(job.status, "failed");
    assert_eq!(job.error.as_deref(), Some("broken input"));
    assert!(job.abandoned);
    assert_eq!(
        app.clone()
            .oneshot(Request::post(format!("/jobs/{failed}/retry")).body(Body::empty())?)
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    assert!(matches!(
        queue.begin_incoming_release(incoming_id).await,
        Err(crate::loader::dedup::queue::IncomingRegistryError::InUse)
    ));
    sqlx::query("UPDATE ow_dedup_jobs SET status='complete' WHERE id=?")
        .bind(other.to_string())
        .execute(&db)
        .await?;
    sqlx::query("INSERT INTO ow_dedup_job_results(job_id,result) VALUES (?,JSON_OBJECT())")
        .bind(other.to_string())
        .execute(&db)
        .await?;
    assert!(queue.begin_incoming_release(incoming_id).await?);
    queue.finish_incoming_release(incoming_id).await?;
    assert!(queue.retry_failed(&failed.to_string()).await.is_err());
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id IN (?,?)")
        .bind(failed.to_string())
        .bind(other.to_string())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
        .bind(incoming_id.to_string())
        .execute(&db)
        .await?;
    Ok(())
}

#[tokio::test]
async fn retry_and_abandon_are_mutually_exclusive() -> anyhow::Result<()> {
    let Some((queue, db)) = fixture().await? else {
        return Ok(());
    };
    for _ in 0..12 {
        let incoming_id = uuid::Uuid::new_v4();
        let id = uuid::Uuid::new_v4();
        let source = format!(".ow-incoming/{incoming_id}");
        queue
            .register_incoming(incoming_id, 1, &"0".repeat(64))
            .await?;
        queue
            .enqueue_with_id(
                &format!("abandon-race/{id}"),
                &source,
                &serde_json::json!({}),
                id,
            )
            .await?;
        sqlx::query("UPDATE ow_dedup_jobs SET status='failed' WHERE id=?")
            .bind(id.to_string())
            .execute(&db)
            .await?;
        let id = id.to_string();
        let (abandon, retry) = tokio::join!(queue.abandon_failed(&id), queue.retry_failed(&id));
        let job = queue.get(&id).await?.unwrap();
        match (abandon?, retry) {
            (Some(true), Err(error)) => {
                assert!(error.is::<crate::loader::dedup::queue::JobAbandoned>());
                assert!(job.abandoned);
                assert_eq!(job.status, "failed");
                assert!(queue.begin_incoming_release(incoming_id).await?);
                queue.finish_incoming_release(incoming_id).await?;
            }
            (Some(false), Ok(Some(_))) => {
                assert!(!job.abandoned);
                assert_eq!(job.status, "queued");
                assert!(matches!(
                    queue.begin_incoming_release(incoming_id).await,
                    Err(crate::loader::dedup::queue::IncomingRegistryError::InUse)
                ));
            }
            outcome => anyhow::bail!("unsafe race outcome: {outcome:?}"),
        }
        sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
            .bind(&id)
            .execute(&db)
            .await?;
        sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
            .bind(incoming_id.to_string())
            .execute(&db)
            .await?;
    }
    Ok(())
}
