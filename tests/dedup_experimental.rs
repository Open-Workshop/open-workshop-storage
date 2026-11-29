#![cfg(feature = "dedup-experimental")]

use std::collections::HashMap;
use std::io::{self, Cursor, Read};

use open_workshop_storage::dedup_experimental::{
    prepare_file, ChunkId, ChunkParams, ChunkSink, FileManifest, PrepareError,
};

#[derive(Default)]
struct MemoryStore {
    frames: HashMap<ChunkId, Vec<u8>>,
    writes: usize,
}

impl ChunkSink for MemoryStore {
    fn contains(&mut self, id: ChunkId) -> io::Result<bool> {
        Ok(self.frames.contains_key(&id))
    }

    fn put(&mut self, id: ChunkId, _: u32, frame: &[u8]) -> io::Result<()> {
        self.writes += 1;
        self.frames.insert(id, frame.to_vec());
        Ok(())
    }
}

fn params() -> ChunkParams {
    ChunkParams {
        min: 32 * 1024,
        average: 128 * 1024,
        max: 512 * 1024,
    }
}

fn sample(len: usize) -> Vec<u8> {
    let mut state = 0x1234_5678u32;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        })
        .collect()
}

fn restore(manifest: &FileManifest, store: &MemoryStore) -> Vec<u8> {
    let mut result = Vec::new();
    for chunk in &manifest.chunks {
        let plain = zstd::stream::decode_all(Cursor::new(&store.frames[&chunk.id])).unwrap();
        assert_eq!(plain.len(), chunk.plain_size as usize);
        result.extend_from_slice(&plain);
    }
    result
}

#[test]
fn same_bytes_at_different_paths_reuse_frames_and_round_trip() {
    let input = sample(1_800_000);
    let mut store = MemoryStore::default();
    let first = prepare_file("one/data.bin".into(), &input[..], params(), 3, &mut store).unwrap();
    let initial_writes = store.writes;
    assert!(initial_writes > 1);
    let second = prepare_file(
        "renamed/data.bin".into(),
        &input[..],
        params(),
        1,
        &mut store,
    )
    .unwrap();

    assert_eq!(first.chunks, second.chunks);
    assert_eq!(store.writes, initial_writes);
    assert_eq!(restore(&second, &store), input);
}

#[test]
fn small_empty_and_repeated_files_are_represented_correctly() {
    let mut store = MemoryStore::default();
    let tiny = b"example";
    let first = prepare_file("a.txt".into(), &tiny[..], params(), 1, &mut store).unwrap();
    let second = prepare_file("b.txt".into(), &tiny[..], params(), 1, &mut store).unwrap();
    let empty = prepare_file("empty".into(), &[][..], params(), 1, &mut store).unwrap();

    assert_eq!(first.chunks.len(), 1);
    assert_eq!(first.chunks, second.chunks);
    assert_eq!(store.writes, 1);
    assert!(empty.chunks.is_empty());
    assert_eq!(empty.plain_size, 0);
    assert_eq!(restore(&first, &store), tiny);
}

#[test]
fn invalid_paths_parameters_and_malformed_manifests_are_rejected() {
    let mut store = MemoryStore::default();
    for path in [
        "../escape",
        "/absolute",
        "C:/outside",
        "a/../b",
        "a\\b",
        "a//b",
    ] {
        assert!(matches!(
            prepare_file(path.into(), &b"data"[..], params(), 1, &mut store),
            Err(PrepareError::InvalidPath)
        ));
    }
    let invalid = ChunkParams {
        min: 33,
        average: 32,
        max: 64,
    };
    assert!(matches!(
        prepare_file("ok".into(), &b"data"[..], invalid, 1, &mut store),
        Err(PrepareError::InvalidChunkParams)
    ));
    let mut manifest = prepare_file("ok".into(), &b"data"[..], params(), 1, &mut store).unwrap();
    manifest.plain_size += 1;
    assert!(matches!(
        manifest.validate(),
        Err(PrepareError::InvalidManifest)
    ));
}

struct BrokenReader;
impl Read for BrokenReader {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        Err(io::Error::other("read failed"))
    }
}

#[test]
fn read_failure_does_not_return_a_complete_manifest() {
    let mut store = MemoryStore::default();
    assert!(prepare_file("file".into(), BrokenReader, params(), 1, &mut store).is_err());
}

#[test]
fn independent_frames_form_a_decodable_zstd_stream() {
    let input = sample(2_000_000);
    let mut store = MemoryStore::default();
    let manifest = prepare_file("file".into(), &input[..], params(), 3, &mut store).unwrap();
    let mut frames = Vec::new();
    for chunk in &manifest.chunks {
        frames.extend_from_slice(&store.frames[&chunk.id]);
    }
    assert!(manifest.chunks.len() > 1);
    assert_eq!(
        zstd::stream::decode_all(Cursor::new(frames)).unwrap(),
        input
    );
}

#[test]
fn small_insertion_reuses_unmodified_content_defined_chunks() {
    let input = sample(4_000_000);
    let mut edited = input.clone();
    edited.splice(1_500_000..1_500_000, [42u8; 97]);
    let mut store = MemoryStore::default();
    let first = prepare_file("original".into(), &input[..], params(), 1, &mut store).unwrap();
    let previous_writes = store.writes;
    let second = prepare_file("updated".into(), &edited[..], params(), 1, &mut store).unwrap();

    let old: std::collections::HashSet<_> = first.chunks.iter().map(|chunk| chunk.id).collect();
    let reused = second
        .chunks
        .iter()
        .filter(|chunk| old.contains(&chunk.id))
        .count();
    assert!(reused > 1);
    assert!(store.writes > previous_writes);
    assert_eq!(restore(&second, &store), edited);
}

#[test]
fn planned_ranges_coalesce_only_adjacent_frames_without_reordering() {
    use open_workshop_storage::dedup_experimental::{
        plan_packed_ranges, ChunkLocation, PackedRange,
    };
    let chunk = |pack: &str, offset, size| ChunkLocation {
        pack_key: pack.into(),
        offset,
        stored_size: size,
    };
    let chunks = vec![
        chunk("one", 0, 10),
        chunk("one", 10, 20),
        chunk("one", 80, 15),
        chunk("two", 95, 10),
        chunk("one", 0, 10),
    ];
    let range = |pack: &str, offset, size| PackedRange {
        pack_key: pack.into(),
        offset,
        stored_size: size,
    };
    assert_eq!(
        plan_packed_ranges(&chunks, 100).unwrap(),
        vec![
            range("one", 0, 30),
            range("one", 80, 15),
            range("two", 95, 10),
            range("one", 0, 10),
        ]
    );
    assert_eq!(plan_packed_ranges(&chunks, 25).unwrap().len(), 5);
}

#[test]
fn planned_ranges_reject_invalid_and_overflowing_locations() {
    use open_workshop_storage::dedup_experimental::{plan_packed_ranges, ChunkLocation};
    let chunk = |pack: &str, offset, size| ChunkLocation {
        pack_key: pack.into(),
        offset,
        stored_size: size,
    };
    assert!(plan_packed_ranges(&[], 0).is_err());
    assert!(plan_packed_ranges(&[chunk("", 0, 1)], 10).is_err());
    assert!(plan_packed_ranges(&[chunk("pack", 0, 0)], 10).is_err());
    assert!(plan_packed_ranges(&[chunk("pack", 0, 11)], 10).is_err());
    assert!(plan_packed_ranges(&[chunk("pack", u64::MAX, 1)], 10).is_err());
}
