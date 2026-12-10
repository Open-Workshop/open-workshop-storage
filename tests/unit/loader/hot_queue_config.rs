use super::*;

fn settings() -> HashMap<&'static str, &'static str> {
    HashMap::from([
        ("OW_HOT_PUBLIC_LISTEN", "127.0.0.1:18081"),
        ("OW_HOT_S3_ENDPOINT", "https://incoming.example"),
        ("OW_HOT_S3_BUCKET", "incoming"),
        ("OW_HOT_S3_REGION", "ru-test"),
        ("OW_HOT_S3_ACCESS_KEY", "test-key"),
        ("OW_HOT_S3_SECRET_KEY", "test-secret"),
        ("OW_HOT_QUEUE_MAX_FILES", "50"),
        ("OW_HOT_QUEUE_MAX_BYTES", "16106127360"),
        ("OW_HOT_S3_PART_BYTES", "8388608"),
        ("OW_HOT_S3_TIMEOUT_SECONDS", "60"),
        ("OW_HOT_QUEUE_UPLOAD_IDLE_SECONDS", "120"),
        ("OW_HOT_S3_MAX_CONCURRENT_UPLOADS", "4"),
        ("OW_HOT_QUEUE_TICKET_TTL_SECONDS", "120"),
        ("OW_HOT_QUEUE_NOTIFY_INTERVAL_MS", "2000"),
        ("OW_HOT_QUEUE_MAX_IMAGE_BYTES", "33554432"),
        ("OW_HOT_QUEUE_RECOVERY_BATCH_SIZE", "50"),
        ("OW_HOT_S3_RECOVERY_GRACE_SECONDS", "180"),
    ])
}

#[test]
fn requires_all_settings_and_distinct_bucket() {
    let values = settings();
    let config = from_map(&values).unwrap();
    assert_eq!(
        (config.max_files, config.max_bytes),
        (50, 15 * 1024 * 1024 * 1024)
    );
    for key in values.keys() {
        let mut missing = values.clone();
        missing.remove(key);
        assert!(from_map(&missing).is_err(), "missing {key}");
    }
}

#[test]
fn bucket_name_must_differ_even_when_endpoints_differ() {
    let mut values = settings();
    for endpoint in ["https://primary.example/", "https://different.example"] {
        values.insert("OW_HOT_S3_ENDPOINT", endpoint);
        values.insert("OW_HOT_S3_BUCKET", "main");
        assert!(from_map(&values).is_err());
        values.insert("OW_HOT_S3_BUCKET", "incoming");
        assert!(from_map(&values).is_ok());
    }
}

#[test]
fn rejects_invalid_limits_and_insecure_remote_endpoint() {
    let mut values = settings();
    values.insert("OW_HOT_PUBLIC_LISTEN", "0.0.0.0:18081");
    assert!(from_map(&values).is_err());
    values.insert("OW_HOT_PUBLIC_LISTEN", "127.0.0.1:0");
    assert!(from_map(&values).is_err());
    values.insert("OW_HOT_PUBLIC_LISTEN", "127.0.0.1:18081");
    values.insert("OW_HOT_S3_MAX_CONCURRENT_UPLOADS", "0");
    assert!(from_map(&values).is_err());
    values.insert("OW_HOT_S3_MAX_CONCURRENT_UPLOADS", "51");
    assert!(from_map(&values).is_err());
    values.insert("OW_HOT_S3_MAX_CONCURRENT_UPLOADS", "4");
    values.insert("OW_HOT_QUEUE_MAX_FILES", "0");
    assert!(from_map(&values).is_err());
    values.insert("OW_HOT_QUEUE_MAX_FILES", "fifty");
    assert!(from_map(&values).is_err());
    values.insert("OW_HOT_QUEUE_MAX_FILES", "50");
    values.insert("OW_HOT_QUEUE_MAX_BYTES", "0");
    assert!(from_map(&values).is_err());
    values.insert("OW_HOT_QUEUE_MAX_BYTES", "33554432");
    values.insert("OW_HOT_S3_ENDPOINT", "http://remote.example");
    assert!(from_map(&values).is_err());
    values.insert("OW_HOT_S3_ENDPOINT", "http://127.0.0.1:3900");
    assert!(from_map(&values).is_ok());
}
