use super::*;

fn key(i: u64, n: u64) -> Key {
    Key {
        object: "test".into(),
        start: i,
        length: n,
    }
}

#[test]
fn budget_is_hard_for_every_insert_and_repeated_reads_survive_a_scan() {
    let mut c = RangeCache::new(8, Duration::from_secs(60));
    let b = Bytes::from_static(b"12");
    let hot = key(0, 2);
    c.insert(hot.clone(), b.clone());
    assert_eq!(c.get(&hot, true), Some(b.clone()));
    for i in 1..9000 {
        c.insert(key(i, 2), b.clone());
        assert!(c.bytes() <= 8);
        assert!(c.recent.len() <= MAX_RECENT);
    }
    assert_eq!(c.get(&hot, false), Some(b));
    c.insert(key(1, 8), Bytes::from_static(b"12345678"));
    assert_eq!(c.bytes(), 8);
    assert_eq!(c.get(&hot, true), None);
    c.clear();
    assert_eq!(c.bytes(), 0);
    assert!(c.recent.is_empty());
}

#[test]
fn background_reads_do_not_promote_and_invalidation_forgets_history() {
    let mut c = RangeCache::new(6, Duration::from_secs(1));
    let k = key(0, 3);
    let b = Bytes::from_static(b"123");
    c.insert(k.clone(), b.clone());
    assert_eq!(c.get(&k, false), Some(b.clone()));
    c.insert(key(1, 3), b.clone());
    c.insert(key(2, 3), b.clone());
    assert!(c.get(&k, false).is_none());
    c.insert(k.clone(), b.clone());
    assert_eq!(c.protected.bytes, 3);
    c.invalidate(&k);
    assert!(c.get(&k, true).is_none());
    c.insert(k.clone(), b);
    assert_eq!(c.protected.bytes, 0);
    c.expire(Instant::now() + Duration::from_secs(2));
    assert_eq!(c.bytes(), 0);
}

#[test]
fn metadata_is_bounded_even_for_single_byte_ranges() {
    let mut c = RangeCache::new(1 << 20, Duration::from_secs(60));
    for n in 0..MAX_ENTRIES + 10 {
        c.insert(key(n as u64, 1), Bytes::from_static(b"a"));
    }
    assert_eq!(c.bytes(), MAX_ENTRIES);
    assert_eq!(c.first.entries.len(), MAX_ENTRIES);
}

#[test]
fn cycling_over_a_larger_working_set_does_not_evict_both_queues_in_lockstep() {
    let mut c = RangeCache::new(8, Duration::from_secs(60));
    let mut hits = 0;
    for _ in 0..4 {
        for i in 0..24 {
            let k = key(i, 1);
            if c.get(&k, true).is_some() {
                hits += 1;
            } else {
                c.insert(k, Bytes::from_static(b"x"));
            }
            assert!(c.bytes() <= 8);
        }
    }
    assert!(hits >= 12);
    // A genuinely hot newcomer can still replace an old protected entry.
    let popular = key(32, 1);
    c.insert(popular.clone(), Bytes::from_static(b"y"));
    assert!(c.get(&popular, true).is_some());
    assert!(c.protected.entries.contains_key(&popular));
}
