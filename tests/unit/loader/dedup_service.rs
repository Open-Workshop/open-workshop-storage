use super::same_source;

#[test]
fn metrics_snapshot_requires_an_explicit_bounded_interval() {
    assert_eq!(super::metrics_snapshot_interval(None, None).unwrap(), None);
    assert!(super::metrics_snapshot_interval(Some("http://collector/v1/metrics"), None).is_err());
    assert!(
        super::metrics_snapshot_interval(Some("http://collector/v1/metrics"), Some("0")).is_err()
    );
    assert!(
        super::metrics_snapshot_interval(Some("http://collector/v1/metrics"), Some("86401"))
            .is_err()
    );
    assert_eq!(
        super::metrics_snapshot_interval(Some("http://collector/v1/metrics"), Some("30")).unwrap(),
        Some(std::time::Duration::from_secs(30))
    );
}

#[test]
fn private_socket_directory_is_checked_even_before_socket_exists() {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    let root = std::env::temp_dir().join(format!("ow-private-socket-{}", uuid::Uuid::new_v4()));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .unwrap();
    assert!(super::validate_private_socket_parent(&root.join("loader.sock")).is_ok());
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o750)).unwrap();
    assert!(super::validate_private_socket_parent(&root.join("loader.sock")).is_err());
    std::fs::remove_dir(root).unwrap();
}

#[test]
fn source_identity_detects_same_size_content_changes() {
    let path = std::env::temp_dir().join(format!("ow-identity-{}", uuid::Uuid::new_v4()));
    std::fs::write(&path, b"before").unwrap();
    let before = std::fs::metadata(&path).unwrap();
    std::fs::write(&path, b"after!").unwrap();
    // Make the timestamp change explicit; filesystem clocks may have a
    // coarser resolution than a short sleep, especially on shared mounts.
    let later = before.modified().unwrap() + std::time::Duration::from_secs(2);
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(later))
        .unwrap();
    let after = std::fs::metadata(&path).unwrap();
    assert!(!same_source(&before, &after));
    std::fs::remove_file(path).unwrap();
}
