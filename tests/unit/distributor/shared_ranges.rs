use super::*;

#[tokio::test]
async fn completed_stream_and_cached_range_share_the_same_allocation() {
    let shared = SharedRanges::new(1024, Duration::from_secs(60)).unwrap();
    let key = Key {
        object: "pack".into(),
        start: 0,
        length: 6,
    };
    let flight = shared.flight(&key).unwrap();
    let (bytes, loaded) = shared
        .get_or_read(key.clone(), flight.clone(), |progress| async move {
            progress.append(b"abc")?;
            assert_eq!(&progress.slice(0, 3).await?[..], b"abc");
            progress.append(b"def")?;
            progress.seal()
        })
        .await
        .unwrap();
    assert!(loaded);
    let cached = shared.get_cached(&key).await.unwrap();
    let tail = flight.slice(3, 6).await.unwrap();
    assert_eq!(&tail[..], b"def");
    assert_eq!(cached.as_ptr(), bytes.as_ptr());
    assert_eq!(tail.as_ptr(), bytes.slice(3..6).as_ptr());
}
#[tokio::test]
async fn cancelled_reader_can_be_replaced_without_caching_its_partial_buffer() {
    let shared = SharedRanges::new(8, Duration::from_secs(60)).unwrap();
    let key = Key {
        object: "cold".into(),
        start: 20,
        length: 4,
    };
    let reader = shared.flight(&key).unwrap();
    let task = tokio::spawn({
        let shared = shared.clone();
        let k = key.clone();
        async move {
            shared
                .get_or_read(k, reader, |p| async move {
                    p.append(b"ab")?;
                    std::future::pending().await
                })
                .await
        }
    });
    let other = shared.flight(&key).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), other.slice(0, 2))
            .await
            .unwrap()
            .unwrap(),
        b"ab"[..]
    );
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(shared.get_cached(&key).await.is_none());
    let (value, loaded) = shared
        .get_or_read(key.clone(), other.clone(), |p| async move {
            p.append(b"abcd")?;
            p.seal()
        })
        .await
        .unwrap();
    assert!(loaded);
    assert_eq!(value, b"abcd"[..]);
    let (same, loaded) = shared
        .get_or_read(key.clone(), other, |_| async { panic!("duplicate fetch") })
        .await
        .unwrap();
    assert!(!loaded);
    assert_eq!(same.as_ptr(), value.as_ptr());
}

#[tokio::test]
async fn invalidation_rejects_late_completion_and_keeps_a_new_read() {
    let shared = SharedRanges::new(16, Duration::from_secs(60)).unwrap();
    let key = Key {
        object: "pack".into(),
        start: 0,
        length: 4,
    };
    let old = shared.flight(&key).unwrap();
    let result = shared
        .get_or_read(key.clone(), old.clone(), |_| async {
            shared.invalidate(&key).await;
            let fresh = shared.flight(&key).unwrap();
            assert!(!Arc::ptr_eq(&old, &fresh));
            shared
                .get_or_read(key.clone(), fresh, |_| async {
                    Ok(Bytes::from_static(b"good"))
                })
                .await
                .unwrap();
            Ok(Bytes::from_static(b"late"))
        })
        .await;
    assert!(result.is_err());
    assert!(old.slice(0, 1).await.is_err());
    assert_eq!(shared.get_cached(&key).await.unwrap(), b"good"[..]);
    shared.invalidate(&key).await;
    let failed = shared.flight(&key).unwrap();
    let err = shared
        .get_or_read(key.clone(), failed.clone(), |_| async {
            Ok(Bytes::from_static(b"bad"))
        })
        .await
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    assert!(shared.get_cached(&key).await.is_none());
    assert!(!Arc::ptr_eq(&failed, &shared.flight(&key).unwrap()));
}
