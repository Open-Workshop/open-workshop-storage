use super::*;

fn root() -> PathBuf {
    let path = std::env::temp_dir().join(format!("ow-incoming-test-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&path).unwrap();
    path
}

#[tokio::test]
async fn sealed_upload_survives_restart_and_duplicate_cannot_overwrite() {
    let root = root();
    let store = Incoming::open(&root, 100, 50, 0).unwrap();
    let id = uuid::Uuid::new_v4();
    assert!(!store
        .is_sealed_source(&format!(".ow-incoming/{id}"))
        .await
        .unwrap());
    assert!(!store
        .is_sealed_source(&format!(".ow-incoming/part-{id}"))
        .await
        .unwrap());
    let result = store.put(id, 5, Body::from("hello")).await.unwrap();
    assert!(store.is_sealed_source(&result.source).await.unwrap());
    let active = store.operation.clone().acquire_owned().await.unwrap();
    assert!(
        matches!(
            store.is_sealed_source(&result.source).await,
            Err(IncomingError::Busy)
        ),
        "a publisher still holding the lock cannot be raced"
    );
    drop(active);
    assert_eq!(result.source, format!(".ow-incoming/{id}"));
    assert_eq!(result.bytes, 5);
    assert_eq!(
        result.sha256,
        "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
    );
    assert!(matches!(
        store.put(id, 5, Body::from("other")).await,
        Err(IncomingError::Exists)
    ));
    assert_eq!(fs::read(root.join(&result.source)).unwrap(), b"hello");
    assert_eq!(
        fs::metadata(root.join(&result.source))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o400
    );
    assert!(
        Incoming::open(&root, 100, 50, 0).is_err(),
        "one process owns the directory"
    );
    drop(store);
    let store = Incoming::open(&root, 100, 50, 0).unwrap();
    let inspected = store.inspect(id).await.unwrap();
    assert_eq!(inspected.sha256, result.sha256);
    assert_eq!(inspected.bytes, result.bytes);
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn partial_and_cancelled_uploads_never_become_visible() {
    let root = root();
    let store = Incoming::open(&root, 100, 50, 0).unwrap();
    let id = uuid::Uuid::new_v4();
    assert!(matches!(
        store.put(id, 10, Body::from("short")).await,
        Err(IncomingError::Length)
    ));
    assert!(matches!(
        store.inspect(id).await,
        Err(IncomingError::Missing)
    ));
    assert!(matches!(
        store.put(id, 2, Body::from("too long")).await,
        Err(IncomingError::Length)
    ));
    let stream = futures_util::stream::pending::<Result<bytes::Bytes, io::Error>>();
    assert!(tokio::time::timeout(
        std::time::Duration::from_millis(20),
        store.put(id, 1, Body::from_stream(stream))
    )
    .await
    .is_err());
    assert!(!root.join(INCOMING).join(format!("part-{id}")).exists());
    assert!(matches!(
        store.inspect(id).await,
        Err(IncomingError::Missing)
    ));
    drop(store);
    let stale = root.join(INCOMING).join(format!("part-{id}"));
    fs::write(&stale, b"unfinished").unwrap();
    let store = Incoming::open(&root, 100, 50, 0).unwrap();
    assert!(!stale.exists());
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn enforces_file_total_and_disk_reserve_limits() {
    let root = root();
    let store = Incoming::open(&root, 7, 5, 0).unwrap();
    assert!(matches!(
        store
            .put(uuid::Uuid::new_v4(), 6, Body::from("123456"))
            .await,
        Err(IncomingError::Limit)
    ));
    store
        .put(uuid::Uuid::new_v4(), 4, Body::from("1234"))
        .await
        .unwrap();
    assert!(matches!(
        store.put(uuid::Uuid::new_v4(), 4, Body::from("5678")).await,
        Err(IncomingError::Capacity)
    ));
    drop(store);
    let store = Incoming::open(&root, 100, 100, u64::MAX).unwrap();
    assert!(matches!(
        store.put(uuid::Uuid::new_v4(), 1, Body::from("x")).await,
        Err(IncomingError::Capacity)
    ));
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn empty_files_cannot_exhaust_inodes_without_hitting_a_limit() {
    let root = root();
    let mut store = Incoming::open(&root, 100, 100, 0).unwrap();
    store.max_files = 2;
    for _ in 0..2 {
        store
            .put(uuid::Uuid::new_v4(), 0, Body::empty())
            .await
            .unwrap();
    }
    assert!(matches!(
        store.put(uuid::Uuid::new_v4(), 0, Body::empty()).await,
        Err(IncomingError::Capacity)
    ));
    drop(store);
    fs::remove_dir_all(root).unwrap();
}
