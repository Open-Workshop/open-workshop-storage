use super::*;
use axum::{
    body::{to_bytes, Body},
    http::Request,
};
use tower::ServiceExt;

#[tokio::test]
async fn notification_api_replays_until_a_matching_ack() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    let id = queue
        .enqueue(
            &format!("notification-api/{}", uuid::Uuid::new_v4()),
            "source",
            &serde_json::json!({}),
        )
        .await?;
    // Simulate a durable terminal result created before the consumer could subscribe.
    sqlx::query("UPDATE ow_dedup_jobs SET status='failed',attempts=1,error='example',finished_at=CURRENT_TIMESTAMP(6) WHERE id=?")
        .bind(&id).execute(&db).await?;
    let app = router(queue.clone(), None, 60);
    let subscribe = || {
        Request::post(format!("/jobs/{id}/notification"))
            .body(Body::empty())
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(subscribe()).await?.status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        app.clone().oneshot(subscribe()).await?.status(),
        StatusCode::NO_CONTENT
    );
    let list = || {
        Request::get("/notifications?limit=100")
            .body(Body::empty())
            .unwrap()
    };
    for _ in 0..2 {
        let response = app.clone().oneshot(list()).await?;
        assert_eq!(response.status(), StatusCode::OK);
        let items: Vec<serde_json::Value> =
            serde_json::from_slice(&to_bytes(response.into_body(), 65536).await?)?;
        assert!(items
            .iter()
            .any(|v| v["id"] == id && v["attempt"] == 1 && v["status"] == "failed"));
    }
    let ack = |attempt| {
        Request::delete(format!("/jobs/{id}/notification"))
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({"attempt":attempt,"status":"failed"}).to_string(),
            ))
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(ack(2)).await?.status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        app.clone().oneshot(ack(1)).await?.status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        app.clone().oneshot(ack(1)).await?.status(),
        StatusCode::NO_CONTENT
    );
    let response = app.clone().oneshot(list()).await?;
    let items: Vec<serde_json::Value> =
        serde_json::from_slice(&to_bytes(response.into_body(), 65536).await?)?;
    assert!(!items.iter().any(|v| v["id"] == id));
    assert_eq!(
        app.oneshot(Request::get("/notifications?limit=101").body(Body::empty())?)
            .await?
            .status(),
        StatusCode::BAD_REQUEST
    );
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(id)
        .execute(&db)
        .await?;
    Ok(())
}
