use std::process::Command;
#[path = "../../common/mod.rs"]
mod common;

#[test]
fn both_services_reject_start_without_config() {
    for binary in [
        env!("CARGO_BIN_EXE_loader"),
        env!("CARGO_BIN_EXE_distributor"),
    ] {
        let output = Command::new(binary)
            .env_clear()
            .output()
            .expect("run service");
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("RUST_LOG"));
    }
}

#[test]
fn loader_requires_an_explicit_shutdown_grace_period() {
    let output = Command::new(env!("CARGO_BIN_EXE_loader"))
        .env_clear()
        .env("RUST_LOG", "info")
        .output()
        .expect("run loader");
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("OW_STORAGE_SHUTDOWN_GRACE_SECONDS"));
}

// The binary must reject missing configuration before attempting network I/O.
#[test]
fn distributor_requires_each_shared_setting() {
    let settings = [
        ("OW_STORAGE_SHUTDOWN_GRACE_SECONDS", "120"),
        ("MAIN_DIR", "/tmp/ow-config-test"),
        ("MANAGER_URL", "http://127.0.0.1:7776"),
        ("ACCESS_SERVICE_URL", "http://127.0.0.1:7777"),
        ("REDIS_PREFIX", "ow-test"),
        ("TRANSFER_CALLBACK_TTL_SECONDS", "600"),
        ("TRANSFER_UPLOAD_CONCURRENCY", "1"),
        ("TRANSFER_DOWNLOAD_CONCURRENCY", "1"),
        ("TRANSFER_REPACK_CONCURRENCY", "1"),
        ("ACCESS_SERVICE_TIMEOUT_SECONDS", "30"),
        ("BLURHASH_COMPUTE_CONCURRENCY", "1"),
        ("BLURHASH_REPORT_QUEUE_CAPACITY", "1024"),
        ("BLURHASH_REPORT_MAX_PENDING", "1024"),
        ("BLURHASH_REPORT_BATCH_SIZE", "128"),
        ("BLURHASH_REPORT_MAX_TOUCHES", "16"),
        ("BLURHASH_REPORT_INTERVAL_SECONDS", "10"),
        ("BLURHASH_REPORT_TIMEOUT_SECONDS", "3"),
        ("BLURHASH_METADATA_CONCURRENCY", "1"),
        ("BLURHASH_MAX_IMAGES", "64"),
        ("BLURHASH_MAX_DECODED_PIXELS", "8388608"),
        ("BLURHASH_CACHE_SIZE", "64"),
        ("BLURHASH_CACHE_MAX_BYTES", "1048576"),
        ("BLURHASH_CACHE_TTL_SECONDS", "60"),
        ("CLEANUP_INTERVAL_SECONDS", "60"),
        ("JOB_TTL_SECONDS", "60"),
    ];
    for (missing, _) in settings {
        let mut command = Command::new(env!("CARGO_BIN_EXE_distributor"));
        command.env_clear();
        command.env("RUST_LOG", "info");
        for (key, value) in settings {
            if key != missing {
                command.env(key, value);
            }
        }
        let output = command.output().expect("run distributor");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{missing} unexpectedly optional");
        assert!(error.contains(missing), "expected {missing} in: {error}");
    }
}

#[test]
fn distributor_requires_reader_limits_before_connecting() {
    let root = common::temp_dir("required-config");
    let common = [
        ("OW_STORAGE_SHUTDOWN_GRACE_SECONDS", "120"),
        ("MANAGER_URL", "http://127.0.0.1:7776"),
        ("ACCESS_SERVICE_URL", "http://127.0.0.1:7777"),
        ("REDIS_PREFIX", "ow-test"),
        ("TRANSFER_CALLBACK_TTL_SECONDS", "600"),
        ("TRANSFER_UPLOAD_CONCURRENCY", "1"),
        ("TRANSFER_DOWNLOAD_CONCURRENCY", "1"),
        ("TRANSFER_REPACK_CONCURRENCY", "1"),
        ("ACCESS_SERVICE_TIMEOUT_SECONDS", "30"),
        ("BLURHASH_COMPUTE_CONCURRENCY", "1"),
        ("BLURHASH_REPORT_QUEUE_CAPACITY", "1024"),
        ("BLURHASH_REPORT_MAX_PENDING", "1024"),
        ("BLURHASH_REPORT_BATCH_SIZE", "128"),
        ("BLURHASH_REPORT_MAX_TOUCHES", "16"),
        ("BLURHASH_REPORT_INTERVAL_SECONDS", "10"),
        ("BLURHASH_REPORT_TIMEOUT_SECONDS", "3"),
        ("BLURHASH_METADATA_CONCURRENCY", "1"),
        ("BLURHASH_MAX_IMAGES", "64"),
        ("BLURHASH_MAX_DECODED_PIXELS", "8388608"),
        ("BLURHASH_CACHE_SIZE", "64"),
        ("BLURHASH_CACHE_MAX_BYTES", "1048576"),
        ("BLURHASH_CACHE_TTL_SECONDS", "60"),
        ("CLEANUP_INTERVAL_SECONDS", "60"),
        ("JOB_TTL_SECONDS", "60"),
        ("BLURHASH_COMPONENTS_X", "6"),
        ("BLURHASH_COMPONENTS_Y", "4"),
        ("BLURHASH_MAX_DIMENSION", "64"),
        ("OW_DISTRIBUTOR_DEDUP_ENABLED", "1"),
        ("RUST_LOG", "info"),
    ];
    let limits = [
        ("OW_DISTRIBUTOR_MAX_ARCHIVE_READERS", "4"),
        ("OW_DISTRIBUTOR_CHUNK_VERIFY_PERCENT", "50"),
        ("OW_DISTRIBUTOR_CHUNK_VERIFY_CONCURRENCY", "2"),
        ("OW_DISTRIBUTOR_CHUNK_LOOKUP_BATCH", "3000"),
        ("OW_DISTRIBUTOR_MAX_RANGE_BYTES", "4194304"),
        ("OW_DISTRIBUTOR_READ_AHEAD_CHUNKS", "64"),
        ("OW_DISTRIBUTOR_READ_AHEAD_WINDOW_BYTES", "8388608"),
        ("OW_DISTRIBUTOR_READ_AHEAD_CONCURRENCY", "2"),
        ("OW_DISTRIBUTOR_READ_AHEAD_TOTAL_BYTES", "67108864"),
        ("OW_DISTRIBUTOR_SHARED_RANGE_BYTES", "33554432"),
        ("OW_DISTRIBUTOR_SHARED_RANGE_IDLE_SECONDS", "120"),
        ("OW_DISTRIBUTOR_PLAN_BYTES", "16777216"),
        ("OW_DISTRIBUTOR_LAYOUT_MAX_BYTES", "8388608"),
        ("OW_DISTRIBUTOR_LAYOUT_MAX_CHECKPOINTS", "262144"),
        ("OW_DISTRIBUTOR_WINDOW_ELEMENTS", "512"),
        ("OW_DISTRIBUTOR_MANIFEST_LEASE_SECONDS", "60"),
        ("OW_DISTRIBUTOR_MANIFEST_HEARTBEAT_SECONDS", "10"),
        ("OW_DISTRIBUTOR_MANIFEST_IDLE_SECONDS", "300"),
        ("OW_DISTRIBUTOR_BLURHASH_MAX_BYTES", "8388608"),
        ("OW_DISTRIBUTOR_SIGNED_URL_SECONDS", "60"),
        ("OW_DISTRIBUTOR_S3_TIMEOUT_SECONDS", "60"),
        ("OW_DISTRIBUTOR_S3_IDLE_TIMEOUT_SECONDS", "5"),
    ];
    for (missing, _) in limits {
        let mut command = Command::new(env!("CARGO_BIN_EXE_distributor"));
        command.env_clear().env("MAIN_DIR", root.path());
        command.envs(common);
        for (key, value) in limits {
            if key != missing {
                command.env(key, value);
            }
        }
        let output = command.output().expect("run distributor");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{missing} unexpectedly optional");
        assert!(error.contains(missing), "expected {missing} in: {error}");
    }
    for (key, invalid) in [
        ("OW_DISTRIBUTOR_MAX_ARCHIVE_READERS", "0"),
        ("OW_DISTRIBUTOR_MAX_ARCHIVE_READERS", "65"),
        ("OW_DISTRIBUTOR_CHUNK_VERIFY_PERCENT", "101"),
        ("OW_DISTRIBUTOR_CHUNK_VERIFY_CONCURRENCY", "0"),
        ("OW_DISTRIBUTOR_CHUNK_VERIFY_CONCURRENCY", "65"),
        ("OW_DISTRIBUTOR_CHUNK_LOOKUP_BATCH", "0"),
        ("OW_DISTRIBUTOR_CHUNK_LOOKUP_BATCH", "10001"),
        ("OW_DISTRIBUTOR_CHUNK_LOOKUP_BATCH", "not-a-number"),
        ("OW_DISTRIBUTOR_MAX_RANGE_BYTES", "not-a-number"),
        ("OW_DISTRIBUTOR_READ_AHEAD_CHUNKS", "0"),
        ("OW_DISTRIBUTOR_READ_AHEAD_WINDOW_BYTES", "0"),
        ("OW_DISTRIBUTOR_READ_AHEAD_CONCURRENCY", "0"),
        ("OW_DISTRIBUTOR_READ_AHEAD_TOTAL_BYTES", "1"),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_distributor"));
        command.env_clear().env("MAIN_DIR", root.path());
        command.envs(common).envs(limits).env(key, invalid);
        let output = command.output().expect("run distributor");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success());
        assert!(error.contains(key), "expected {key} in: {error}");
    }
}
