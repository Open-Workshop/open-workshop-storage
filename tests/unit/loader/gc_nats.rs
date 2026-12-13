use super::*;

#[tokio::test]
async fn jetstream_acknowledges_deletion_intention() -> anyhow::Result<()> {
    let Ok(binary) = std::env::var("OW_DEDUP_TEST_NATS_BINARY") else {
        eprintln!("skipped: local NATS test binary not configured");
        return Ok(());
    };
    let socket = std::net::TcpListener::bind("127.0.0.1:0")?;
    let port = socket.local_addr()?.port();
    drop(socket);
    let directory = std::env::temp_dir().join(format!("ow-nats-gc-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory)?;
    let mut server = tokio::process::Command::new(binary)
        .args(["-a", "127.0.0.1", "-p", &port.to_string(), "-js", "-sd"])
        .arg(&directory)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let url = format!("nats://127.0.0.1:{port}");
    let client = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(client) = async_nats::connect(&url).await {
                break client;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    let context = async_nats::jetstream::new(client);
    let stream = context
        .create_stream(async_nats::jetstream::stream::Config {
            name: "OW_STORAGE_TEST".into(),
            subjects: vec!["ow.test.gc".into()],
            ..Default::default()
        })
        .await?;
    let notifier = Notifier {
        context: context.clone(),
        subject: "ow.test.gc".into(),
        stream: "OW_STORAGE_TEST".into(),
        timeout: Duration::from_secs(2),
    };
    let notice = ChunkDeletionNotice {
        intent_id: uuid::Uuid::new_v4().to_string(),
        pack_id: uuid::Uuid::new_v4().to_string(),
        chunk_digests: vec!["ab".repeat(32)],
    };
    notifier.publish(notice.clone()).await?;
    let message = stream.get_raw_message(1).await?;
    let event: serde_json::Value = serde_json::from_slice(&message.payload)?;
    assert_eq!(event["intent_id"], notice.intent_id);
    assert_eq!(event["chunk_digests"][0], notice.chunk_digests[0]);
    notifier.publish(notice).await?;
    let status = context
        .get_stream("OW_STORAGE_TEST")
        .await?
        .info()
        .await?
        .state
        .messages;
    assert_eq!(status, 1, "retry must have the same JetStream message ID");
    server.kill().await?;
    server.wait().await?;
    let another = ChunkDeletionNotice {
        intent_id: uuid::Uuid::new_v4().to_string(),
        pack_id: uuid::Uuid::new_v4().to_string(),
        chunk_digests: vec!["cd".repeat(32)],
    };
    assert!(
        notifier.publish(another).await.is_err(),
        "broker outage cannot acknowledge deletion intent"
    );
    std::fs::remove_dir_all(directory)?;
    Ok(())
}
