#![cfg(feature = "dedup-storage")]

use open_workshop_storage::loader::dedup::experimental::{prepare_file, ChunkParams};
use open_workshop_storage::loader::dedup::staging::Staging;

#[test]
fn spool_is_bounded_and_removed_after_use() {
    let parent = std::env::temp_dir().join(format!("ow-dedup-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&parent).unwrap();
    let params = ChunkParams {
        min: 32768,
        average: 131072,
        max: 524288,
    };
    let contents = b"a small file";
    {
        let mut spool = Staging::create(&parent, 1024).unwrap();
        let a = prepare_file("a".into(), &contents[..], params, 1, &mut spool).unwrap();
        let b = prepare_file("b".into(), &contents[..], params, 1, &mut spool).unwrap();
        assert_eq!(a.chunks, b.chunks);
        assert_eq!(spool.chunks().len(), 1);
        let frame = spool.read_frame(a.chunks[0].id).unwrap();
        assert_eq!(zstd::stream::decode_all(&frame[..]).unwrap(), contents);
    }
    assert_eq!(std::fs::read_dir(&parent).unwrap().count(), 0);
    {
        let mut spool = Staging::create(&parent, 1).unwrap();
        assert!(prepare_file("x".into(), &contents[..], params, 1, &mut spool).is_err());
    }
    assert_eq!(std::fs::read_dir(&parent).unwrap().count(), 0);
    std::fs::remove_dir(parent).unwrap();
}
