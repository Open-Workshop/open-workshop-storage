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
