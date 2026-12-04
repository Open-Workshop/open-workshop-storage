use super::*;
use axum::{
    body::{to_bytes, Body},
    http::Request,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use tower::ServiceExt;

fn token(secret: &str, payload: serde_json::Value) -> String {
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).unwrap());
    let input = format!("{header}.{payload}");
    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(input.as_bytes());
    format!(
        "{input}.{}",
        URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
    )
}

#[tokio::test]
async fn signed_upload_is_bounded_idempotent_and_subscribed() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let database = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(
        database.ends_with("_test"),
        "dedicated test database required"
    );
    let queue = Queue::open(&url, &database).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    let root = std::env::temp_dir().join(format!("ow-public-upload-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let incoming = Arc::new(incoming::Incoming::open(&root, 100, 100, 0)?);
    let mut config = AppConfig::load();
    config.transfer_jwt_secret = Some("test-only-secret".into());
    config.transfer_max_bytes = Some(10);
    config.storage_manage_token = Some(bcrypt::hash("manage-secret", 4)?);
    let app = router(queue.clone(), incoming.clone(), config);
    let id = uuid::Uuid::new_v4();
    let job_id = id.simple().to_string();
    let exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs()
        + 300;
    let payload = serde_json::json!({"job_id":job_id,"aud":"storage","iss":"manager","exp":exp,"transfer_kind":"archive","mod_id":42,"mode":"create","pack_format":"zip"});
    let valid = token("test-only-secret", payload.clone());
    let send = |auth: &str, query: &str, content: &'static str| {
        Request::post(format!("/transfer/upload{query}"))
            .header("authorization", format!("Bearer {auth}"))
            .header("content-length", content.len())
            .body(Body::from(content))
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(send("bad", "", "abc")).await?.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        app.clone()
            .oneshot(send(&valid, "?job_id=other", "abc"))
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    let forged = token(
        "test-only-secret",
        serde_json::json!({"job_id":job_id,"aud":"storage","iss":"manager","exp":exp,"transfer_kind":"img","mod_id":42,"mode":"create"}),
    );
    assert_eq!(
        app.clone()
            .oneshot(send(&forged, "", "abc"))
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        app.clone()
            .oneshot(send(&valid, "", "too-long-file"))
            .await?
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    let response = app.clone().oneshot(send(&valid, "", "abc")).await?;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let reply: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await?)?;
    assert_eq!(reply["job_id"], job_id);
    let job = queue.get(&id.to_string()).await?.unwrap();
    assert_eq!(job.object_key, format!("prepared/archive/{id}"));
    assert_eq!(job.attributes["upload"]["mod_id"], 42);
    assert_eq!(job.attributes["upload"]["mode"], "create");
    let do_move = |token: &str, path: &str| {
        Request::post("/transfer/move")
            .header("content-type", "application/x-www-form-urlencoded")
            .body(Body::from(format!(
                "job_id={job_id}&type=archive&path={path}&token={token}"
            )))
            .unwrap()
    };
    assert_eq!(
        app.clone()
            .oneshot(do_move("wrong", "mods/42/main.zip"))
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        app.clone()
            .oneshot(do_move("manage-secret", "mods/42/main.zip"))
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    sqlx::query("UPDATE ow_dedup_jobs SET status='complete',attempts=1 WHERE id=?")
        .bind(id.to_string())
        .execute(&db)
        .await?;
    sqlx::query("INSERT INTO ow_dedup_job_results(job_id,result) VALUES (?,JSON_OBJECT())")
        .bind(id.to_string())
        .execute(&db)
        .await?;
    assert_eq!(
        app.clone()
            .oneshot(do_move("manage-secret", "mods/43/main.zip"))
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        app.clone()
            .oneshot(do_move("manage-secret", "mods/42/main.zip"))
            .await?
            .status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(
        app.clone()
            .oneshot(do_move("manage-secret", "mods/42/main.zip"))
            .await?
            .status(),
        StatusCode::ACCEPTED
    );
    let movement = move_id(id).to_string();
    let move_job = queue.get(&movement).await?.unwrap();
    assert_eq!(move_job.object_key, "archive/mods/42/main.zip");
    assert_eq!(move_job.attributes["replace"], false);
    sqlx::query("UPDATE ow_dedup_jobs SET status='complete',attempts=1 WHERE id=?")
        .bind(&movement)
        .execute(&db)
        .await?;
    sqlx::query("INSERT INTO ow_dedup_job_results(job_id,result) VALUES (?,?)").bind(&movement)
        .bind(serde_json::json!({"operation":"move_archive","object_key":"archive/mods/42/main.zip","source_bytes":3,"logical_bytes":9}).to_string()).execute(&db).await?;
    let moved = app
        .clone()
        .oneshot(do_move("manage-secret", "mods/42/main.zip"))
        .await?;
    assert_eq!(moved.status(), StatusCode::OK);
    let moved: serde_json::Value =
        serde_json::from_slice(&to_bytes(moved.into_body(), 4096).await?)?;
    assert_eq!(moved["final_bytes"], 3);
    assert_eq!(moved["unpacked_bytes"], 9);
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(&movement)
        .execute(&db)
        .await?;
    assert_eq!(
        app.clone()
            .oneshot(send(&valid, "", "different"))
            .await?
            .status(),
        StatusCode::ACCEPTED
    );
    let registered: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_job_notifications WHERE job_id=?")
            .bind(id.to_string())
            .fetch_one(&db)
            .await?;
    assert_eq!(registered, 1);
    let other_claims = token(
        "test-only-secret",
        serde_json::json!({"job_id":job_id,"aud":"storage","iss":"manager","exp":exp,"transfer_kind":"archive","mod_id":43,"mode":"create"}),
    );
    assert_eq!(
        app.clone()
            .oneshot(send(&other_claims, "", "abc"))
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    let interrupted = uuid::Uuid::new_v4();
    // Simulate process interruption after sealing the source and before its
    // receipt or queued job became durable. Repeating the request must recover.
    incoming.put(interrupted, 3, Body::from("old")).await?;
    let interrupted_token = token(
        "test-only-secret",
        serde_json::json!({"job_id":interrupted.simple().to_string(),"aud":"storage","iss":"manager","exp":exp,"transfer_kind":"archive","mod_id":42,"mode":"replace"}),
    );
    assert_eq!(
        app.clone()
            .oneshot(send(&interrupted_token, "", "new"))
            .await?
            .status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(
        std::fs::read(root.join(".ow-incoming").join(interrupted.to_string()))?,
        b"old"
    );
    assert_eq!(
        queue
            .get(&interrupted.to_string())
            .await?
            .unwrap()
            .attributes["upload"]["mode"],
        "replace"
    );
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(interrupted.to_string())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
        .bind(interrupted.to_string())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(id.to_string())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
        .bind(id.to_string())
        .execute(&db)
        .await?;
    drop(incoming);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
