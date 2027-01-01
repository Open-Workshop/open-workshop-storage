use open_workshop_storage::distributor::blurhash_cache::build_blurhash_cache_key;

#[test]
fn redis_cache_keys_remain_compatible_across_sha_upgrade() {
    let key = build_blurhash_cache_key("/srv/mods/42/logo.webp", 123456789, 4321, 4, 3, 64);
    assert_eq!(
        key,
        "8bccffc09ced488c53912b2e57b1617449fdbb0fcfc5c367a5ad0264ababda7a"
    );
}

#[test]
fn animation_is_preserved_and_unknown_values_are_not_static() {
    use open_workshop_storage::distributor::blurhash_cache::CoverMetadata;
    for animated in [true, false] {
        let data = CoverMetadata {
            blurhash: "sample".into(),
            width: 300,
            height: 240,
            animated,
        };
        assert_eq!(CoverMetadata::from_cache(data.to_cache()), Some(data));
    }
    assert!(CoverMetadata::from_cache(serde_json::json!({
        "blurhash": "old", "width": 300, "height": 240
    }))
    .is_none());
}
