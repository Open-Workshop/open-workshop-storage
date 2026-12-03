use super::same_source;

#[test]
fn source_identity_detects_same_size_content_changes() {
    let path = std::env::temp_dir().join(format!("ow-identity-{}", uuid::Uuid::new_v4()));
    std::fs::write(&path, b"before").unwrap();
    let before = std::fs::metadata(&path).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    std::fs::write(&path, b"after!").unwrap();
    let after = std::fs::metadata(&path).unwrap();
    assert!(!same_source(&before, &after));
    std::fs::remove_file(path).unwrap();
}
