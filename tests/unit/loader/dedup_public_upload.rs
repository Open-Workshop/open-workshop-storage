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

fn management_token(operation: &str, mut fields: serde_json::Value) -> String {
    fields["aud"] = "storage-management".into();
    fields["iss"] = "manager".into();
    fields["operation"] = operation.into();
    fields["exp"] = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 300)
        .into();
    token("test-only-secret", fields)
}

#[test]
fn management_requires_the_authorized_operation_and_target() {
    let mut config = AppConfig::for_test();
    config.transfer_jwt_secret = Some("test-only-secret".into());
    let fields = [
        ("type", "resource"),
        ("path", "mods/42/12.webp"),
        ("request_id", "request"),
    ];
    let payload =
        serde_json::json!({"type": fields[0].1, "path": fields[1].1, "request_id": fields[2].1});
    let mut headers = HeaderMap::new();
    assert!(!management_authorized(&config, &headers, "delete", &fields));
    headers.insert(
        header::AUTHORIZATION,
        format!("Bearer {}", management_token("delete", payload))
            .parse()
            .unwrap(),
    );
    assert!(management_authorized(&config, &headers, "delete", &fields));
    assert!(!management_authorized(&config, &headers, "move", &fields));
    assert!(!management_authorized(
        &config,
        &headers,
        "delete",
        &[("path", "mods/43/12.webp")],
    ));
}

#[tokio::test]
#[ignore = "requires an isolated Loader MySQL database"]
async fn sizes_reject_modified_selection_and_missing_files() -> anyhow::Result<()> {
    let url = std::env::var("OW_DEDUP_TEST_DATABASE_URL")?;
    let database = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(database.ends_with("_test"));
    let queue = Queue::open(&url, &database).await?;
    let root = tempfile::tempdir()?;
    let incoming = Arc::new(incoming::Incoming::open(root.path(), 100, 100, 0)?);
    let mut config = AppConfig::for_test();
    config.transfer_jwt_secret = Some("test-only-secret".into());
    let app = router(queue, incoming, config, true);
    let body = br#"["archive/mods/99/missing"]"#;
    let sha256: String = Sha256::digest(body)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let jwt = management_token("sizes", serde_json::json!({"sha256":sha256}));
    for (input, status) in [
        (body.as_slice(), StatusCode::SERVICE_UNAVAILABLE),
        (
            br#"["archive/mods/42/missing"]"#.as_slice(),
            StatusCode::FORBIDDEN,
        ),
    ] {
        let req = Request::post("/transfer/sizes")
            .header("Authorization", format!("Bearer {jwt}"))
            .body(Body::from(input))?;
        assert_eq!(app.clone().oneshot(req).await?.status(), status);
    }
    Ok(())
}

#[test]
fn image_upload_claims_bind_signed_owner_and_target() {
    let mut config = AppConfig::for_test();
    config.transfer_jwt_secret = Some("test-only-secret".into());
    let id = uuid::Uuid::new_v4();
    let exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 300;
    let mut payload = serde_json::json!({"job_id":id.simple().to_string(),"aud":"storage","iss":"manager","exp":exp,
        "transfer_kind":"img","storage_type":"resource","file_kind":"img","callback_action":"resource_add",
        "callback_context":{"resource_id":12},"target_path":"mods/42/12.webp","resource_sort_order":3});
    let check = |payload: &serde_json::Value, enabled| {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            format!("Bearer {}", token("test-only-secret", payload.clone()))
                .parse()
                .unwrap(),
        );
        claims(
            &config,
            &headers,
            &"/transfer/upload".parse().unwrap(),
            enabled,
        )
    };
    assert!(check(&payload, false).is_err());
    let valid = check(&payload, true).unwrap();
    assert_eq!(valid.object_key, format!("prepared/file/{id}"));
    assert_eq!(valid.operation, "put_file");
    assert_eq!(valid.attributes["upload"]["target_path"], "mods/42/12.webp");
    payload["queue_priority"] = "service".into();
    assert!(
        check(&payload, true).is_err(),
        "resource tokens cannot claim the provider-avatar priority"
    );
    payload.as_object_mut().unwrap().remove("queue_priority");
    payload["target_path"] = "mods/42/13.webp".into();
    assert!(check(&payload, true).is_err());
    payload["target_path"] = "mods/../12.webp".into();
    assert!(check(&payload, true).is_err());
    payload["storage_type"] = "avatar".into();
    payload["callback_action"] = "avatar_set".into();
    payload["callback_context"] = serde_json::json!({"user_id":7});
    payload["target_path"] = "7.webp".into();
    assert!(check(&payload, true).is_ok());
    payload["queue_priority"] = "service".into();
    assert_eq!(
        check(&payload, true).unwrap().attributes["queue_priority"],
        "service"
    );
    payload["reservation_max_bytes"] = 4096.into();
    assert_eq!(
        check(&payload, true).unwrap().attributes["reservation_max_bytes"],
        4096
    );
    payload["reservation_max_bytes"] = 0.into();
    assert!(check(&payload, true).is_err());
    payload.as_object_mut().unwrap().remove("queue_priority");
    payload["reservation_max_bytes"] = 4096.into();
    assert!(check(&payload, true).is_err());
    payload
        .as_object_mut()
        .unwrap()
        .remove("reservation_max_bytes");
    payload["queue_priority"] = "service".into();
    payload["queue_priority"] = "unknown".into();
    assert!(check(&payload, true).is_err());
    payload.as_object_mut().unwrap().remove("queue_priority");
    payload["target_path"] = "8.webp".into();
    assert!(check(&payload, true).is_err());
}

#[tokio::test]
async fn authenticated_file_delete_replays_the_same_queued_outcome() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let database = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(
        database.ends_with("_test"),
        "dedicated test database required"
    );
    let queue = Queue::open(&url, &database).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let root = std::env::temp_dir().join(format!("ow-delete-route-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let incoming = Arc::new(incoming::Incoming::open(&root, 100, 100, 0)?);
    let mut config = AppConfig::for_test();
    config.transfer_jwt_secret = Some("test-only-secret".into());
    let app = router(queue.clone(), incoming.clone(), config, true);
    let id = uuid::Uuid::new_v4();
    let request = |path: &str, authorized: bool| {
        let grant = if authorized {
            management_token(
                "delete",
                serde_json::json!({
                    "type": "resource", "path": path, "request_id": id.to_string(),
                }),
            )
        } else {
            "invalid".to_owned()
        };
        Request::post("/transfer/delete")
            .header("content-type", "application/x-www-form-urlencoded")
            .header("authorization", format!("Bearer {grant}"))
            .body(Body::from(format!(
                "request_id={id}&type=resource&path={path}"
            )))
            .unwrap()
    };
    assert_eq!(
        app.clone()
            .oneshot(request("mods/1/2.webp", false))
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        app.clone()
            .oneshot(request("../escape", true))
            .await?
            .status(),
        StatusCode::BAD_REQUEST
    );
    let pending = app.clone().oneshot(request("mods/1/2.webp", true)).await?;
    assert_eq!(pending.status(), StatusCode::ACCEPTED);
    assert_eq!(pending.headers()[header::RETRY_AFTER], "1");
    assert_eq!(
        app.clone()
            .oneshot(request("mods/1/other.webp", true))
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    let mut worker = queue.worker().await?;
    let job = worker.next().await?.unwrap();
    assert_eq!(job.id, id.to_string());
    assert!(
        !crate::loader::dedup::whole::delete_file(
            &mut worker,
            &job,
            &object_store::memory::InMemory::new()
        )
        .await?
    );
    let result = app.clone().oneshot(request("mods/1/2.webp", true)).await?;
    assert_eq!(result.status(), StatusCode::OK);
    let value: serde_json::Value =
        serde_json::from_slice(&to_bytes(result.into_body(), 4096).await?)?;
    assert_eq!(value["object_key"], "resource/mods/1/2.webp");
    let archive_id = uuid::Uuid::new_v4();
    let archive = || {
        let path = "mods/1/main.zip";
        let grant = management_token(
            "delete",
            serde_json::json!({
                "type": "archive", "path": path, "request_id": archive_id.to_string(),
            }),
        );
        Request::post("/transfer/delete")
            .header("content-type", "application/x-www-form-urlencoded")
            .header("authorization", format!("Bearer {grant}"))
            .body(Body::from(format!(
                "request_id={archive_id}&type=archive&path={path}"
            )))
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(archive()).await?.status(),
        StatusCode::ACCEPTED
    );
    let job = worker.next().await?.unwrap();
    assert_eq!(job.id, archive_id.to_string());
    assert!(!crate::loader::dedup::commit::commit_delete(&mut worker, &job).await?);
    let result = app.clone().oneshot(archive()).await?;
    assert_eq!(result.status(), StatusCode::OK);
    let value: serde_json::Value =
        serde_json::from_slice(&to_bytes(result.into_body(), 4096).await?)?;
    assert_eq!(value["object_key"], "archive/mods/1/main.zip");
    worker.shutdown().await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(id.to_string())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(archive_id.to_string())
        .execute(&db)
        .await?;
    drop(app);
    drop(incoming);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test]
async fn signed_image_upload_and_move_are_bound_to_the_same_target() -> anyhow::Result<()> {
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
    let root = std::env::temp_dir().join(format!("ow-image-upload-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let incoming = Arc::new(incoming::Incoming::open(&root, 100, 100, 0)?);
    let mut config = AppConfig::for_test();
    config.transfer_jwt_secret = Some("test-only-secret".into());
    let app = router(queue.clone(), incoming.clone(), config, true);
    let id = uuid::Uuid::new_v4();
    let external = id.simple().to_string();
    let exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs()
        + 300;
    let signed = token(
        "test-only-secret",
        serde_json::json!({"job_id":external,"aud":"storage","iss":"manager","exp":exp,
        "transfer_kind":"img","storage_type":"resource","file_kind":"img","callback_action":"resource_edit",
        "callback_context":{"resource_id":12},"target_path":"mods/42/12.webp"}),
    );
    let request = || {
        Request::post("/transfer/upload")
            .header("authorization", format!("Bearer {signed}"))
            .header("content-length", 3)
            .body(Body::from("img"))
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(request()).await?.status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(
        app.clone().oneshot(request()).await?.status(),
        StatusCode::ACCEPTED
    );
    let job = queue.get(&id.to_string()).await?.unwrap();
    assert_eq!(job.operation, "put_file");
    assert_eq!(job.attributes["upload"]["image_conversion"], "webp");
    let move_request = |path: &str| {
        let grant = management_token(
            "move",
            serde_json::json!({
                "type": "resource", "path": path, "job_id": external,
            }),
        );
        Request::post("/transfer/move")
            .header("content-type", "application/x-www-form-urlencoded")
            .header("authorization", format!("Bearer {grant}"))
            .body(Body::from(format!(
                "job_id={external}&type=resource&path={path}"
            )))
            .unwrap()
    };
    assert_eq!(
        app.clone()
            .oneshot(move_request("mods/42/12.webp"))
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    sqlx::query("UPDATE ow_dedup_jobs SET status='complete',attempts=1 WHERE id=?")
        .bind(id.to_string())
        .execute(&db)
        .await?;
    sqlx::query("INSERT INTO ow_dedup_job_results(job_id,result) VALUES (?,?)").bind(id.to_string())
        .bind(serde_json::json!({"kind":"file","operation":"put_file","object_key":job.object_key,"size_bytes":3}).to_string()).execute(&db).await?;
    assert_eq!(
        app.clone()
            .oneshot(move_request("mods/42/13.webp"))
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        app.clone()
            .oneshot(move_request("mods/42/12.webp"))
            .await?
            .status(),
        StatusCode::ACCEPTED
    );
    let moved_id = move_id(id).to_string();
    let moved = queue.get(&moved_id).await?.unwrap();
    assert_eq!(moved.operation, "move_file");
    assert!(moved.attributes["replace"].is_null());
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id IN (?,?)")
        .bind(id.to_string())
        .bind(moved_id)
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
    let mut config = AppConfig::for_test();
    config.transfer_jwt_secret = Some("test-only-secret".into());
    config.transfer_max_bytes = Some(10);
    let app = router(queue.clone(), incoming.clone(), config, false);
    let id = uuid::Uuid::new_v4();
    let job_id = id.simple().to_string();
    let target = format!("mods/42/builds/{job_id}");
    let exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs()
        + 300;
    let payload = serde_json::json!({"job_id":job_id,"aud":"storage","iss":"manager","exp":exp,"transfer_kind":"archive","mod_id":42,"target_path":target,"build_id":123,"pack_format":"7z"});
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
        serde_json::json!({"job_id":job_id,"aud":"storage","iss":"manager","exp":exp,"transfer_kind":"img","mod_id":42}),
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
    assert!(job.attributes["upload"].get("mode").is_none());
    assert_eq!(job.attributes["upload"]["pack_format"], "7z");
    let do_move = |authorized: bool, path: &str| {
        let grant = if authorized {
            management_token(
                "move",
                serde_json::json!({
                    "type": "archive", "path": path, "job_id": job_id,
                }),
            )
        } else {
            "invalid".to_owned()
        };
        Request::post("/transfer/move")
            .header("content-type", "application/x-www-form-urlencoded")
            .header("authorization", format!("Bearer {grant}"))
            .body(Body::from(format!(
                "job_id={job_id}&type=archive&path={path}"
            )))
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(do_move(false, &target)).await?.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        app.clone().oneshot(do_move(true, &target)).await?.status(),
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
            .oneshot(do_move(true, "mods/43/main.zip"))
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        app.clone().oneshot(do_move(true, &target)).await?.status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(
        app.clone().oneshot(do_move(true, &target)).await?.status(),
        StatusCode::ACCEPTED
    );
    let movement = move_id(id).to_string();
    let move_job = queue.get(&movement).await?.unwrap();
    assert_eq!(move_job.object_key, format!("archive/{target}"));
    assert!(move_job.attributes.get("replace").is_none());
    sqlx::query("UPDATE ow_dedup_jobs SET status='complete',attempts=1 WHERE id=?")
        .bind(&movement)
        .execute(&db)
        .await?;
    sqlx::query("INSERT INTO ow_dedup_job_results(job_id,result) VALUES (?,?)").bind(&movement)
        .bind(serde_json::json!({"operation":"move_archive","object_key":format!("archive/{target}"),"source_bytes":3,"direct_bytes":20,"torrent_bytes":5,"logical_bytes":9}).to_string()).execute(&db).await?;
    let moved = app.clone().oneshot(do_move(true, &target)).await?;
    assert_eq!(moved.status(), StatusCode::OK);
    let moved: serde_json::Value =
        serde_json::from_slice(&to_bytes(moved.into_body(), 4096).await?)?;
    assert_eq!(moved["direct_bytes"], 20);
    assert_eq!(moved["torrent_bytes"], 5);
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
        serde_json::json!({"job_id":job_id,"aud":"storage","iss":"manager","exp":exp,"transfer_kind":"archive","pack_format":"zip","mod_id":43,"target_path":format!("mods/43/builds/{job_id}"),"build_id":123}),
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
        serde_json::json!({"job_id":interrupted.simple().to_string(),"aud":"storage","iss":"manager","exp":exp,"transfer_kind":"archive","mod_id":42,"target_path":format!("mods/42/builds/{}",interrupted.simple()),"build_id":123,"pack_format":"zip"}),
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
            .attributes["upload"]["target_path"],
        format!("mods/42/builds/{}", interrupted.simple())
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

#[test]
fn jar_claims_bind_job_mod_and_build_even_without_image_processing() {
    let mut config = AppConfig::for_test();
    config.transfer_jwt_secret = Some("test-only-secret".into());
    let id = uuid::Uuid::new_v4().simple().to_string();
    let exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 300;
    let payload = serde_json::json!({"iss":"manager","aud":"storage","exp":exp,"transfer_kind":"archive","job_id":id,"mod_id":42,"build_id":1,"pack_format":"jar","target_path":format!("mods/42/builds/{id}")});
    let check = |p| {
        let mut h = HeaderMap::new();
        h.insert(
            header::AUTHORIZATION,
            format!("Bearer {}", token("test-only-secret", p))
                .parse()
                .unwrap(),
        );
        claims(&config, &h, &"/transfer/upload".parse().unwrap(), false)
    };
    let valid = check(payload.clone()).unwrap();
    assert_eq!(valid.attributes["upload"]["storage_type"], "jar");
    assert_eq!(valid.attributes["upload"]["build_id"], 1);
    for (field, val) in [
        ("mod_id", 7.into()),
        ("build_id", 0.into()),
        ("build_id", serde_json::Value::Null),
        ("target_path", "mods/42/builds/other".into()),
    ] {
        let mut bad = payload.clone();
        bad[field] = val;
        assert!(check(bad).is_err());
    }
}
