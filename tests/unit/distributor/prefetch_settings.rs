use super::*;
use std::{collections::HashMap, time::Duration};

fn values() -> HashMap<&'static str, &'static str> {
    HashMap::from([
        ("OW_DISTRIBUTOR_PREFETCH_ENABLED", "1"),
        ("OW_DISTRIBUTOR_PREFETCH_MIN_ARCHIVE_BYTES", "100"),
        ("OW_DISTRIBUTOR_PREFETCH_HORIZON_SECONDS", "10"),
        ("OW_DISTRIBUTOR_PREFETCH_INITIAL_BYTES_PER_SECOND", "5"),
        ("OW_DISTRIBUTOR_PREFETCH_MIN_BYTES_PER_SECOND", "2"),
        ("OW_DISTRIBUTOR_PREFETCH_MAX_BYTES_PER_SECOND", "20"),
        ("OW_DISTRIBUTOR_PREFETCH_MAX_AHEAD_BYTES", "100"),
        ("OW_DISTRIBUTOR_PREFETCH_MAX_BYTES", "1000"),
        ("OW_DISTRIBUTOR_PREFETCH_MAX_ENTRIES", "10"),
        ("OW_DISTRIBUTOR_PREFETCH_TTL_SECONDS", "60"),
        ("OW_DISTRIBUTOR_PREFETCH_QUEUE_CAPACITY", "8"),
        ("OW_DISTRIBUTOR_PREFETCH_CONCURRENCY", "2"),
        ("OW_DISTRIBUTOR_PREFETCH_INFLIGHT_BYTES", "100"),
        ("OW_DISTRIBUTOR_PREFETCH_MAINTENANCE_SECONDS", "5"),
        ("OW_DISTRIBUTOR_PREFETCH_RECOVERY_GRACE_SECONDS", "20"),
    ])
}

#[test]
fn forecast_tracks_the_observed_pace_with_explicit_limits() {
    let values = values();
    let policy = PrefetchSettings::from_lookup(&mut |key| values.get(key).map(|v| (*v).to_owned()))
        .unwrap()
        .unwrap();
    assert_eq!(policy.ahead_bytes(0, Duration::from_secs(2)), 50);
    assert_eq!(policy.ahead_bytes(80, Duration::from_secs(10)), 80);
    assert_eq!(policy.ahead_bytes(1000, Duration::from_secs(1)), 100);
    assert_eq!(policy.ahead_bytes(1, Duration::from_secs(10)), 20);
    for key in values.keys() {
        let mut missing = values.clone();
        missing.remove(key);
        assert!(
            PrefetchSettings::from_lookup(&mut |name| missing.get(name).map(|v| (*v).to_owned()))
                .is_err(),
            "missing {key}"
        );
    }
}
