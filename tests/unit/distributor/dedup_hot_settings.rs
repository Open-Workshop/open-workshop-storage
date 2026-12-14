use super::*;
use std::collections::HashMap;

fn values() -> HashMap<&'static str, &'static str> {
    HashMap::from([
        ("OW_DISTRIBUTOR_HOT_ENABLED", "1"),
        ("OW_DISTRIBUTOR_PREFETCH_ENABLED", "0"),
        (
            "OW_DISTRIBUTOR_HOT_CACHE_ID",
            "00000000-0000-4000-8000-000000000001",
        ),
        ("OW_DISTRIBUTOR_HOT_DATABASE_URL", "mysql://test"),
        ("OW_DISTRIBUTOR_HOT_DATABASE_NAME", "ow_hot_test"),
        ("OW_DISTRIBUTOR_HOT_DATABASE_CONNECTIONS", "4"),
        ("OW_DISTRIBUTOR_HOT_S3_ENDPOINT", "http://127.0.0.1:3900"),
        ("OW_DISTRIBUTOR_HOT_S3_BUCKET", "hot"),
        ("OW_DISTRIBUTOR_HOT_S3_PREFIX", "cache"),
        ("OW_DISTRIBUTOR_HOT_S3_REGION", "test"),
        ("OW_DISTRIBUTOR_HOT_S3_ACCESS_KEY", "test"),
        ("OW_DISTRIBUTOR_HOT_S3_SECRET_KEY", "test"),
        ("OW_DISTRIBUTOR_HOT_MAX_BYTES", "100"),
        ("OW_DISTRIBUTOR_HOT_PACK_BYTES", "10"),
        ("OW_DISTRIBUTOR_HOT_PACK_ENTRIES", "4"),
        ("OW_DISTRIBUTOR_HOT_INDEX_ENTRIES", "10"),
        ("OW_DISTRIBUTOR_HOT_HITS_PER_RANGE", "3"),
        ("OW_DISTRIBUTOR_HOT_PROMOTION_THRESHOLD", "2"),
        ("OW_DISTRIBUTOR_HOT_POPULARITY_WINDOW_SECONDS", "60"),
        ("OW_DISTRIBUTOR_HOT_MAX_CANDIDATES", "100"),
        ("OW_DISTRIBUTOR_HOT_QUEUE_CAPACITY", "10"),
        ("OW_DISTRIBUTOR_HOT_DEMAND_BATCH_SIZE", "5"),
        ("OW_DISTRIBUTOR_HOT_S3_TIMEOUT_SECONDS", "20"),
        ("OW_DISTRIBUTOR_HOT_FLUSH_INTERVAL_SECONDS", "3"),
        ("OW_DISTRIBUTOR_HOT_RECOVERY_GRACE_SECONDS", "60"),
        ("OW_DISTRIBUTOR_HOT_RECOVERY_BATCH_SIZE", "10"),
    ])
}

fn parse(v: &HashMap<&str, &str>) -> anyhow::Result<Option<HotSettings>> {
    HotSettings::from_lookup("cold", |key| v.get(key).map(|v| (*v).to_owned()))
}

#[test]
fn all_limits_and_storage_values_are_explicit() {
    let v = values();
    let parsed = parse(&v).unwrap().unwrap();
    assert_eq!((parsed.max_bytes, parsed.max_pack_bytes), (100, 10));
    for key in v.keys() {
        let mut missing = v.clone();
        missing.remove(key);
        assert!(parse(&missing).is_err(), "missing {key}");
    }
    let disabled = HashMap::from([("OW_DISTRIBUTOR_HOT_ENABLED", "0")]);
    assert!(parse(&disabled).unwrap().is_none());
}

#[test]
fn bucket_and_limits_are_validated_independently_of_endpoint() {
    let mut v = values();
    v.insert("OW_DISTRIBUTOR_HOT_S3_BUCKET", "cold");
    assert!(parse(&v).is_err());
    v.insert("OW_DISTRIBUTOR_HOT_S3_ENDPOINT", "https://another.example");
    assert!(parse(&v).is_err());
    v.insert("OW_DISTRIBUTOR_HOT_S3_BUCKET", "hot");
    assert!(parse(&v).is_ok());
    v.insert("OW_DISTRIBUTOR_HOT_PACK_BYTES", "101");
    assert!(parse(&v).is_err());
    v.insert("OW_DISTRIBUTOR_HOT_PACK_BYTES", "10");
    v.insert("OW_DISTRIBUTOR_HOT_S3_ENDPOINT", "http://remote.example");
    assert!(parse(&v).is_err());
}
