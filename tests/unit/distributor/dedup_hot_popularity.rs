use super::*;

#[tokio::test]
async fn promotes_only_after_repeated_requests_for_the_same_range() -> anyhow::Result<()> {
    let mut popularity = Popularity::new(10, 3, Duration::from_secs(60))?;
    let first = SourceRange {
        object_key: "cold/a".into(),
        offset: 1,
        length: 4,
    };
    let other = SourceRange {
        object_key: "cold/a".into(),
        offset: 5,
        length: 4,
    };
    assert!(!popularity.observe(&first).await);
    assert!(!popularity.observe(&other).await);
    assert!(!popularity.observe(&first).await);
    assert!(popularity.observe(&first).await);
    assert!(!popularity.observe(&first).await);
    assert!(!popularity.observe(&other).await);
    assert!(popularity.observe(&other).await);
    Ok(())
}

#[test]
fn requires_explicit_nonzero_bounds() {
    assert!(Popularity::new(0, 1, Duration::from_secs(1)).is_err());
    assert!(Popularity::new(1, 0, Duration::from_secs(1)).is_err());
    assert!(Popularity::new(1, 1, Duration::ZERO).is_err());
}
