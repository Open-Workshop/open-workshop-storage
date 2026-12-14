use super::*;
use crate::shared::dedup_format::{ArchiveFile, ChunkLocation, FileManifest};

fn fixture() -> (ArchiveManifest, HashMap<ChunkId, StoredChunk>, Vec<u8>) {
    let first = zstd::bulk::compress(b"first", 1).unwrap();
    let second = zstd::bulk::compress(b"second", 1).unwrap();
    let mut pack = first.clone();
    pack.extend_from_slice(&second);
    let a = ChunkId([1; 32]);
    let b = ChunkId([2; 32]);
    let chunks = HashMap::from([
        (
            a,
            StoredChunk {
                plain_size: 5,
                location: ChunkLocation {
                    pack_key: "packs/test".into(),
                    offset: 0,
                    stored_size: first.len() as u32,
                },
            },
        ),
        (
            b,
            StoredChunk {
                plain_size: 6,
                location: ChunkLocation {
                    pack_key: "packs/test".into(),
                    offset: first.len() as u64,
                    stored_size: second.len() as u32,
                },
            },
        ),
    ]);
    let manifest = ArchiveManifest {
        version: 2,
        chunker: "fastcdc-2020".into(),
        parameters: [32768, 131072, 524288],
        compression: "zstd-independent-frames".into(),
        new_chunks_compression_level: Some(1),
        files: vec![ArchiveFile {
            content: FileManifest {
                path: "data/a".into(),
                plain_size: 16,
                chunks: vec![
                    ChunkRef {
                        id: a,
                        plain_size: 5,
                    },
                    ChunkRef {
                        id: b,
                        plain_size: 6,
                    },
                    ChunkRef {
                        id: a,
                        plain_size: 5,
                    },
                ],
            },
            unix_mode: 0o100644,
            zip_datetime: [2026, 12, 3, 0, 0, 0],
            source_metrics: None,
        }],
        directories: vec!["data".into()],
        directory_metadata: vec![],
        symlinks: vec![],
    };
    (manifest, chunks, pack)
}

fn append(plan: ArchivePlan, pack: &[u8], output: &mut Vec<u8>) {
    for segment in plan.segments {
        match segment {
            Segment::Inline(data) => output.extend_from_slice(&data),
            Segment::VerifiedRange {
                start,
                output_start,
                output_end,
                ..
            } => {
                output.extend_from_slice(
                    &pack[(start + output_start) as usize..(start + output_end) as usize],
                );
            }
            Segment::Range { start, length, .. } => {
                output.extend_from_slice(&pack[start as usize..(start + length) as usize])
            }
        }
    }
}

#[test]
fn windows_preserve_exact_bytes_for_full_and_partial_responses() {
    let (manifest, chunks, pack) = fixture();
    let full_plan = super::super::plan::build(&manifest, &chunks, 1024, 1024 * 1024).unwrap();
    let total = full_plan.compressed_bytes;
    let mut expected = Vec::new();
    append(full_plan, &pack, &mut expected);
    for start in (0..total).step_by(7) {
        for end in [(start + 1).min(total), (start + 53).min(total), total] {
            let mut cursor = Cursor::Directory(0);
            let mut at = 0;
            let mut output = Vec::new();
            while cursor != Cursor::Done {
                let window = collect(&manifest, cursor, 2, 1024 * 1024).unwrap();
                assert!(window.elements.len() <= 2);
                let requested = window.chunk_refs();
                let selected: HashMap<_, _> = requested
                    .iter()
                    .map(|chunk| (chunk.id, chunks[&chunk.id].clone()))
                    .collect();
                let (plan, next_at, next) =
                    window.resolve(&selected, at, start, end, 1024).unwrap();
                append(plan, &pack, &mut output);
                cursor = next;
                at = next_at;
            }
            assert_eq!(output, expected[start as usize..end as usize]);
            assert_eq!(at, total);
        }
    }
}

#[test]
fn windows_reject_missing_chunk_and_too_small_metadata_budget() {
    let (manifest, _, _) = fixture();
    assert!(collect(&manifest, Cursor::Directory(0), 0, 1024).is_err());
    assert!(collect(&manifest, Cursor::Directory(0), 1, 1).is_err());
    let window = collect(&manifest, Cursor::Directory(0), 3, 1024).unwrap();
    assert!(window.resolve(&HashMap::new(), 0, 0, 1000, 1024).is_err());
}
