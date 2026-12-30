use super::*;

fn range(key: &str, offset: u64, length: u64) -> SourceRange {
    SourceRange {
        object_key: key.into(),
        offset,
        length,
    }
}

#[test]
fn packed_ranges_reproduce_exact_original_bytes_and_deduplicate_identical_locations() {
    let mut builder = Builder::new(12, 2).unwrap();
    let first = range("packs/cold-a", 1024, 4);
    let second = range("packs/cold-b", 9, 3);
    assert_eq!(builder.add(first.clone(), b"ABCD").unwrap().offset, 0);
    assert_eq!(builder.add(second.clone(), b"xyz").unwrap().offset, 4);
    assert_eq!(builder.add(first, b"ABCD").unwrap().offset, 0);
    let pack = builder.seal().unwrap();
    assert_eq!(pack.entries.len(), 2);
    for (entry, original) in pack
        .entries
        .iter()
        .zip([b"ABCD".as_slice(), b"xyz".as_slice()])
    {
        let start = entry.offset as usize;
        let end = start + entry.length as usize;
        assert_eq!(&pack.bytes[start..end], original);
        assert_eq!(entry.sha256.as_slice(), Sha256::digest(original).as_slice());
        assert!(entry.matches(original));
        assert!(!entry.matches(b"corrupt"));
    }
    assert_eq!(
        pack.sha256.as_slice(),
        Sha256::digest(b"ABCDxyz").as_slice()
    );
}

#[test]
fn failed_inserts_do_not_damage_pack_or_replace_cached_data() {
    let mut builder = Builder::new(5, 2).unwrap();
    let a = range("packs/a", 0, 3);
    builder.add(a.clone(), b"abc").unwrap();
    assert!(matches!(
        builder.add(a, b"xyz"),
        Err(PackError::ConflictingSource)
    ));
    assert!(matches!(
        builder.add(range("packs/b", 0, 3), b"xyz"),
        Err(PackError::Capacity)
    ));
    assert!(matches!(
        builder.add(range("packs/b", u64::MAX, 1), b"x"),
        Err(PackError::InvalidRange)
    ));
    assert!(matches!(
        builder.add(range("packs/b", 0, 2), b"x"),
        Err(PackError::InvalidRange)
    ));
    builder.add(range("packs/c", 7, 2), b"de").unwrap();
    let pack = builder.seal().unwrap();
    assert_eq!(&pack.bytes[..], b"abcde");
    assert_eq!(pack.entries.len(), 2);
    assert!(matches!(Builder::new(0, 1), Err(PackError::InvalidLimit)));
    assert!(matches!(Builder::new(1, 0), Err(PackError::InvalidLimit)));
    assert!(matches!(
        Builder::new(1, 1).unwrap().seal(),
        Err(PackError::Empty)
    ));
}

#[test]
fn entry_limit_bounds_metadata_without_blocking_repeated_ranges() {
    let mut builder = Builder::new(100, 1).unwrap();
    let a = range("packs/a", 0, 1);
    builder.add(a.clone(), b"a").unwrap();
    assert!(builder.add(a, b"a").is_ok());
    assert!(matches!(
        builder.add(range("packs/b", 0, 1), b"b"),
        Err(PackError::Capacity)
    ));
}

#[test]
fn index_requires_explicit_limits_and_bounds_number_of_locations() {
    assert!(matches!(Index::new(0, 1), Err(PackError::InvalidLimit)));
    assert!(matches!(Index::new(1, 0), Err(PackError::InvalidLimit)));
    let mut builder = Builder::new(2, 2).unwrap();
    builder.add(range("cold/a", 0, 1), b"a").unwrap();
    builder.add(range("cold/b", 0, 1), b"b").unwrap();
    let pack = builder.seal().unwrap();
    let mut index = Index::new(1, 1).unwrap();
    let hit = CacheHit {
        pack_id: uuid::Uuid::new_v4(),
        pack_key: Path::from("hot/a"),
        entry: pack.entries[0].clone(),
    };
    index.insert(hit.clone()).unwrap();
    index.insert(hit).unwrap();
    let other = CacheHit {
        pack_id: uuid::Uuid::new_v4(),
        pack_key: Path::from("hot/a"),
        entry: pack.entries[1].clone(),
    };
    assert!(matches!(index.insert(other), Err(PackError::Capacity)));
}

#[tokio::test]
async fn cache_range_is_verified_and_missing_or_corrupt_cache_is_a_miss() {
    use object_store::{memory::InMemory, ObjectStoreExt};

    let mut builder = Builder::new(30, 2).unwrap();
    builder.add(range("cold/a", 10, 4), b"good").unwrap();
    builder.add(range("cold/b", 70, 5), b"other").unwrap();
    let pack = builder.seal().unwrap();
    let store = InMemory::new();
    let key = Path::from("hot/pack");
    store.put(&key, pack.bytes.clone().into()).await.unwrap();
    assert_eq!(
        read_verified(&store, &key, &pack.entries[1]).await.unwrap(),
        &b"other"[..]
    );
    let missing = Path::from("hot/missing");
    assert!(read_verified(&store, &missing, &pack.entries[1])
        .await
        .is_none());
    store
        .put(&key, Bytes::from_static(b"goodwrong").into())
        .await
        .unwrap();
    assert!(read_verified(&store, &key, &pack.entries[1])
        .await
        .is_none());
    store
        .put(&key, Bytes::from_static(b"good").into())
        .await
        .unwrap();
    assert!(read_verified(&store, &key, &pack.entries[1])
        .await
        .is_none());
}

#[tokio::test]
async fn upload_publishes_an_immutable_pack_without_overwriting_a_live_one() {
    use object_store::memory::InMemory;

    let store = InMemory::new();
    let prefix = Path::from("hot/packs");
    let mut first = Builder::new(16, 1).unwrap();
    first.add(range("cold/a", 0, 5), b"first").unwrap();
    let first = first.seal().unwrap();
    let first_key = upload_new(&store, NewPackKey::allocate(&prefix), &first)
        .await
        .unwrap();
    let mut second = Builder::new(16, 1).unwrap();
    second.add(range("cold/b", 0, 6), b"second").unwrap();
    let second = second.seal().unwrap();
    let second_key = upload_new(&store, NewPackKey::allocate(&prefix), &second)
        .await
        .unwrap();
    assert_ne!(first_key, second_key);
    assert_eq!(
        read_verified(&store, &first_key, &first.entries[0])
            .await
            .unwrap(),
        &b"first"[..]
    );
}
#[test]
fn hot_catalogue_updates_are_atomic_and_retire_only_the_matching_pack() {
    let index = Index::new(1, 2).unwrap();
    let a = range("cold/a", 1, 2);
    let b = range("cold/a", 1, 3);
    let old = NewPackKey::allocate(&Path::from("cache"));
    let new = NewPackKey::allocate(&Path::from("cache"));
    let mut builder = Builder::new(8, 2).unwrap();
    builder.add(b.clone(), b"abc").unwrap();
    builder.add(a.clone(), b"ab").unwrap();
    let pack = builder.seal().unwrap();
    index.publish(old.id(), old.path().clone(), &pack).unwrap();
    let captured = index.range("cold/a", 1, 4).unwrap();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].length, 2);
    assert!(index.range("cold/a", 0, 1).is_none());
    let mut replacement = Builder::new(8, 2).unwrap();
    replacement.add(a.clone(), b"ab").unwrap();
    replacement.add(range("cold/b", 1, 3), b"xyz").unwrap();
    let replacement = replacement.seal().unwrap();
    assert!(matches!(
        index.publish(new.id(), new.path().clone(), &replacement),
        Err(PackError::Capacity)
    ));
    assert_eq!(index.get(&a).unwrap().pack_id, old.id());
    assert_eq!(index.len(), 2);
    index.remove_pack(old.id(), std::slice::from_ref(&b));
    index
        .publish(new.id(), new.path().clone(), &replacement)
        .unwrap();
    index.remove_pack(old.id(), &[a.clone(), b.clone()]);
    assert_eq!(index.len(), 2);
    assert!(!index.contains(&b));
    assert_eq!(index.get(&a).unwrap().pack_id, new.id());
    assert_eq!(captured[0].pack.id, old.id());
    index.reset();
    assert!(index.is_empty());
    let restored = Index::new(1, 2).unwrap();
    restored
        .publish(new.id(), new.path().clone(), &replacement)
        .unwrap();
    index.restore(restored);
    assert_eq!(index.get(&a).unwrap().pack_id, new.id());
}
