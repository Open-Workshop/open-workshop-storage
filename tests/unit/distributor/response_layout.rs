use super::*;
use crate::{
    distributor::dedup::plan::{self, Segment, StoredChunk},
    shared::dedup_format::{ArchiveFile, ArchiveSymlink, ChunkLocation, FileManifest},
};

fn fixture() -> (ArchiveManifest, HashMap<ChunkId, StoredChunk>, Vec<u8>) {
    let first = b"first block";
    let second = b"another compressed chunk";
    let encoded_first = zstd::bulk::compress(first, 1).unwrap();
    let encoded_second = zstd::bulk::compress(second, 1).unwrap();
    let mut pack = encoded_first.clone();
    pack.extend_from_slice(&encoded_second);
    let a = ChunkId([1; 32]);
    let b = ChunkId([2; 32]);
    let chunks = HashMap::from([
        (
            a,
            StoredChunk {
                plain_size: first.len() as u32,
                location: ChunkLocation {
                    pack_key: "packs/test".into(),
                    offset: 0,
                    stored_size: encoded_first.len() as u32,
                },
            },
        ),
        (
            b,
            StoredChunk {
                plain_size: second.len() as u32,
                location: ChunkLocation {
                    pack_key: "packs/test".into(),
                    offset: encoded_first.len() as u64,
                    stored_size: encoded_second.len() as u32,
                },
            },
        ),
    ]);
    let files = vec![
        ArchiveFile {
            content: FileManifest {
                path: "data/a.txt".into(),
                plain_size: (first.len() + second.len() + first.len()) as u64,
                chunks: vec![
                    ChunkRef {
                        id: a,
                        plain_size: first.len() as u32,
                    },
                    ChunkRef {
                        id: b,
                        plain_size: second.len() as u32,
                    },
                    ChunkRef {
                        id: a,
                        plain_size: first.len() as u32,
                    },
                ],
            },
            unix_mode: 0o100644,
            zip_datetime: [2026, 12, 3, 0, 0, 0],
            source_metrics: None,
        },
        ArchiveFile {
            content: FileManifest {
                path: "data/empty".into(),
                plain_size: 0,
                chunks: vec![],
            },
            unix_mode: 0o100644,
            zip_datetime: [2026, 12, 3, 0, 0, 0],
            source_metrics: None,
        },
    ];
    let manifest = ArchiveManifest {
        version: 2,
        chunker: "fastcdc-2020".into(),
        parameters: [32768, 131072, 524288],
        compression: "zstd-independent-frames".into(),
        new_chunks_compression_level: Some(1),
        files,
        directories: vec!["data".into()],
        directory_metadata: vec![],
        symlinks: vec![ArchiveSymlink {
            path: "data/link".into(),
            target: b"a.txt".to_vec(),
            unix_mode: 0o120777,
            zip_datetime: [2026, 12, 3, 0, 0, 0],
        }],
    };
    (manifest, chunks, pack)
}

fn sizes(chunks: &HashMap<ChunkId, StoredChunk>) -> HashMap<ChunkId, ChunkSize> {
    chunks
        .iter()
        .map(|(id, item)| {
            (
                *id,
                ChunkSize {
                    plain: item.plain_size,
                    stored: item.location.stored_size,
                },
            )
        })
        .collect()
}

fn bytes_from_sequence(
    mut sequence: Sequence<'_>,
    chunks: &HashMap<ChunkId, StoredChunk>,
    pack: &[u8],
) -> Vec<u8> {
    let mut result = Vec::new();
    while let Some(element) = sequence.next_element().unwrap() {
        match element {
            Element::Inline(bytes) => result.extend_from_slice(&bytes),
            Element::Chunk(chunk) => {
                let location = &chunks[&chunk.id].location;
                let start = location.offset as usize;
                result.extend_from_slice(&pack[start..start + location.stored_size as usize]);
            }
        }
    }
    result
}

#[test]
fn sparse_checkpoints_reconstruct_exact_existing_stream_at_every_offset() {
    let (manifest, chunks, pack) = fixture();
    let old = plan::build(&manifest, &chunks, 1024 * 1024, 1024 * 1024).unwrap();
    let mut expected = Vec::new();
    for segment in old.segments {
        match segment {
            Segment::Inline(data) => expected.extend_from_slice(&data),
            Segment::Range { start, length, .. } | Segment::VerifiedRange { start, length, .. } => {
                expected.extend_from_slice(&pack[start as usize..(start + length) as usize]);
            }
        }
    }
    let layout = build(&manifest, &sizes(&chunks), 2, 100, 1024 * 1024).unwrap();
    let encoded = layout.encode(1024 * 1024, 100).unwrap();
    let decoded = Layout::decode(&encoded, 1024 * 1024, 100).unwrap();
    assert_eq!(decoded.total, layout.total);
    assert_eq!(decoded.unpacked, layout.unpacked);
    assert_eq!(decoded.max_chunk_bytes, layout.max_chunk_bytes);
    assert_eq!(decoded.checkpoints, layout.checkpoints);
    assert!(Layout::decode(&encoded[..encoded.len() - 1], 1024 * 1024, 100).is_err());
    assert!(Layout::decode(&encoded, 1024 * 1024, 1).is_err());
    assert_eq!(layout.total, expected.len() as u64);
    assert_eq!(
        torrent_bytes(&manifest, &sizes(&chunks)).unwrap(),
        pack.len() as u64
    );
    for offset in 0..expected.len() {
        let cp = layout.checkpoint_for(offset as u64).unwrap();
        let tail = bytes_from_sequence(Sequence::new(&manifest, cp.cursor), &chunks, &pack);
        assert_eq!(&tail[offset - cp.offset as usize..], &expected[offset..]);
    }
    assert!(layout.checkpoint_for(layout.total).is_err());
}

#[test]
fn missing_chunks_and_bounded_checkpoints_are_rejected() {
    let (manifest, mut chunks, _) = fixture();
    assert!(build(&manifest, &sizes(&chunks), 0, 1, 1024).is_err());
    assert!(build(&manifest, &sizes(&chunks), 1, 1, 1024).is_err());
    chunks.remove(&ChunkId([1; 32]));
    assert!(build(&manifest, &sizes(&chunks), 1, 100, 1024).is_err());
    assert!(Sequence::new(&manifest, Cursor::FileChunk(0, usize::MAX))
        .next_element()
        .is_err());
}
