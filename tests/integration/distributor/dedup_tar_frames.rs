#![cfg(feature = "dedup-storage")]

use std::io::{Cursor, Read};

use open_workshop_storage::distributor::dedup::tar_frames;

const DATE: [u16; 6] = [2026, 11, 29, 17, 30, 0];

#[test]
fn independent_frames_form_a_standard_archive_with_metadata_and_links() {
    let long_path = format!("mods/{}/данные.txt", "part/".repeat(30));
    let mut long_target = vec![b'x'; 130];
    long_target.extend_from_slice(&[0xff, b'/', b'a']);
    let data = b"shared and unique bytes";
    let mut stream = Vec::new();
    stream.extend_from_slice(&tar_frames::directory("mods", 0o40750, DATE).unwrap());
    stream.extend_from_slice(
        &tar_frames::file(&long_path, data.len() as u64, 0o100640, DATE).unwrap(),
    );
    // These are independent frames, just like chunks read from a pack.
    stream.extend_from_slice(&zstd::bulk::compress(&data[..8], 1).unwrap());
    stream.extend_from_slice(&zstd::bulk::compress(&data[8..], 3).unwrap());
    stream.extend_from_slice(
        &tar_frames::file_padding(data.len() as u64)
            .unwrap()
            .unwrap(),
    );
    stream.extend_from_slice(&tar_frames::file("empty", 0, 0o100644, DATE).unwrap());
    stream.extend_from_slice(&tar_frames::symlink("link", &long_target, 0o120777, DATE).unwrap());
    stream.extend_from_slice(&tar_frames::end_of_archive().unwrap());
    let tar_bytes = zstd::stream::decode_all(Cursor::new(stream)).unwrap();
    let mut archive = tar::Archive::new(Cursor::new(tar_bytes));
    let mut entries = archive.entries().unwrap();
    let dir = entries.next().unwrap().unwrap();
    assert_eq!(dir.path_bytes().as_ref(), b"mods");
    assert!(dir.header().entry_type().is_dir());
    assert_eq!(dir.header().mode().unwrap(), 0o750);
    let mut file = entries.next().unwrap().unwrap();
    assert_eq!(file.path_bytes().as_ref(), long_path.as_bytes());
    assert_eq!(file.header().mode().unwrap(), 0o640);
    assert_eq!(file.header().mtime().unwrap(), 1_795_973_400);
    let mut actual = Vec::new();
    file.read_to_end(&mut actual).unwrap();
    assert_eq!(actual, data);
    let empty = entries.next().unwrap().unwrap();
    assert_eq!(empty.path_bytes().as_ref(), b"empty");
    assert_eq!(empty.size(), 0);
    let link = entries.next().unwrap().unwrap();
    assert!(link.header().entry_type().is_symlink());
    assert_eq!(link.link_name_bytes().unwrap().as_ref(), long_target);
    assert!(entries.next().is_none());
}

#[test]
fn padding_is_bounded_and_invalid_metadata_is_rejected() {
    assert!(tar_frames::file_padding(0).unwrap().is_none());
    assert!(tar_frames::file_padding(512).unwrap().is_none());
    let padding = tar_frames::file_padding(513).unwrap().unwrap();
    assert_eq!(
        zstd::stream::decode_all(Cursor::new(padding)).unwrap(),
        vec![0; 511]
    );
    assert!(tar_frames::file("file", 1, 0o644, [2026, 2, 30, 0, 0, 0]).is_err());
    assert!(tar_frames::symlink("link", b"bad\0target", 0o777, DATE).is_err());
}

#[test]
fn plans_archive_from_shared_frames_without_recompressing_content() {
    use open_workshop_storage::distributor::dedup::plan::{self, Segment, StoredChunk};
    use open_workshop_storage::shared::dedup_format::{
        ArchiveFile, ArchiveManifest, ChunkId, ChunkLocation, ChunkRef, FileManifest,
    };
    use std::collections::HashMap;

    let first = b"shared chunk";
    let second = b" with other data";
    let first_frame = zstd::bulk::compress(first, 1).unwrap();
    let second_frame = zstd::bulk::compress(second, 3).unwrap();
    let first_id = ChunkId([1; 32]);
    let second_id = ChunkId([2; 32]);
    let manifest = ArchiveManifest {
        version: 1,
        chunker: "fastcdc".into(),
        parameters: [32768, 131072, 524288],
        compression: "zstd-independent-frames".into(),
        new_chunks_compression_level: None,
        directories: vec![],
        directory_metadata: vec![],
        symlinks: vec![],
        files: vec![ArchiveFile {
            content: FileManifest {
                path: "data.txt".into(),
                plain_size: (first.len() + second.len()) as u64,
                chunks: vec![
                    ChunkRef {
                        id: first_id,
                        plain_size: first.len() as u32,
                    },
                    ChunkRef {
                        id: second_id,
                        plain_size: second.len() as u32,
                    },
                ],
            },
            unix_mode: 0o644,
            zip_datetime: DATE,
            source_metrics: None,
        }],
    };
    let locations = HashMap::from([
        (
            first_id,
            StoredChunk {
                plain_size: first.len() as u32,
                location: ChunkLocation {
                    pack_key: "packs/a".into(),
                    offset: 0,
                    stored_size: first_frame.len() as u32,
                },
            },
        ),
        (
            second_id,
            StoredChunk {
                plain_size: second.len() as u32,
                location: ChunkLocation {
                    pack_key: "packs/a".into(),
                    offset: first_frame.len() as u64,
                    stored_size: second_frame.len() as u32,
                },
            },
        ),
    ]);
    let plan = plan::build(&manifest, &locations, 1024, 16384).unwrap();
    assert_eq!(plan.unpacked_bytes, (first.len() + second.len()) as u64);
    assert_eq!(
        plan.segments
            .iter()
            .filter(|s| matches!(s, Segment::VerifiedRange { .. }))
            .count(),
        1
    );
    let pack = [first_frame, second_frame].concat();
    let mut result = Vec::new();
    for segment in plan.segments {
        match segment {
            Segment::Inline(bytes) => result.extend_from_slice(&bytes),
            Segment::Range { key, start, length }
            | Segment::VerifiedRange {
                key, start, length, ..
            } => {
                assert_eq!(key, "packs/a");
                result.extend_from_slice(&pack[start as usize..(start + length) as usize]);
            }
        }
    }
    assert_eq!(result.len() as u64, plan.compressed_bytes);
    let tar = zstd::stream::decode_all(Cursor::new(result)).unwrap();
    let mut archive = tar::Archive::new(Cursor::new(tar));
    let mut file = archive.entries().unwrap().next().unwrap().unwrap();
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, [first.as_slice(), second.as_slice()].concat());
    assert!(matches!(
        plan::build(&manifest, &locations, 1024, 1),
        Err(plan::PlanError::MemoryLimit)
    ));
    assert!(matches!(
        plan::build(&manifest, &HashMap::new(), 1024, 16384),
        Err(plan::PlanError::MissingChunk)
    ));
}

#[tokio::test]
async fn corrupted_chunk_interrupts_stream_even_on_partial_ranges() {
    use axum::body::Body;
    use bytes::Bytes;
    use http_body_util::BodyExt;
    use object_store::{memory::InMemory, path::Path, ObjectStore, ObjectStoreExt};
    use open_workshop_storage::distributor::dedup::{
        plan::{ArchivePlan, Segment, VerifiedFrame},
        stream,
    };
    use open_workshop_storage::shared::dedup_format::ChunkId;
    use sha2::{Digest, Sha256};
    use std::sync::Arc;

    let first = b"first chunk";
    let second = b"second chunk";
    let first_frame = zstd::bulk::compress(first, 1).unwrap();
    let second_frame = zstd::bulk::compress(second, 1).unwrap();
    let bytes = [first_frame.as_slice(), second_frame.as_slice()].concat();
    let frames = vec![
        VerifiedFrame {
            id: ChunkId(Sha256::digest(first).into()),
            plain_size: first.len() as u32,
            offset: 0,
            length: first_frame.len() as u32,
        },
        VerifiedFrame {
            id: ChunkId(Sha256::digest(second).into()),
            plain_size: second.len() as u32,
            offset: first_frame.len() as u64,
            length: second_frame.len() as u32,
        },
    ];
    let memory = Arc::new(InMemory::new());
    let key = Path::from("packs/integrity");
    memory
        .put(&key, Bytes::copy_from_slice(&bytes).into())
        .await
        .unwrap();
    let store: Arc<dyn ObjectStore> = memory.clone();
    let plan = ArchivePlan {
        segments: vec![Segment::VerifiedRange {
            key: key.to_string(),
            start: 0,
            length: bytes.len() as u64,
            frames,
            output_start: 0,
            output_end: bytes.len() as u64,
        }],
        compressed_bytes: bytes.len() as u64,
        unpacked_bytes: (first.len() + second.len()) as u64,
    };
    let policy = Arc::new(
        open_workshop_storage::distributor::dedup::integrity::IntegrityPolicy::new(100, 2).unwrap(),
    );
    let actual =
        stream::body_with_integrity(plan.clone(), store.clone(), None, None, policy.clone())
            .collect()
            .await
            .unwrap()
            .to_bytes();
    assert_eq!(actual.as_ref(), bytes);
    let start = 2;
    let end = bytes.len() as u64 - 2;
    let partial = stream::body_with_integrity(
        plan.slice(start, end).unwrap(),
        store.clone(),
        None,
        None,
        policy.clone(),
    )
    .collect()
    .await
    .unwrap()
    .to_bytes();
    assert_eq!(partial.as_ref(), &bytes[start as usize..end as usize]);

    let corrupt = zstd::bulk::compress(b"broken chunk", 1).unwrap();
    assert_eq!(corrupt.len(), second_frame.len());
    let corrupt_bytes = [first_frame.as_slice(), corrupt.as_slice()].concat();
    memory
        .put(&key, Bytes::from(corrupt_bytes).into())
        .await
        .unwrap();
    let broken: Body =
        stream::body_with_integrity(plan.clone(), store.clone(), None, None, policy.clone());
    assert!(
        broken.collect().await.is_err(),
        "incorrect decoded data must fail the stream"
    );
    let partial = plan
        .slice(first_frame.len() as u64 + 1, bytes.len() as u64 - 1)
        .unwrap();
    assert!(
        stream::body_with_integrity(partial, store.clone(), None, None, policy)
            .collect()
            .await
            .is_err(),
        "partial requests must verify the whole touched frame"
    );
    let disabled = Arc::new(
        open_workshop_storage::distributor::dedup::integrity::IntegrityPolicy::new(0, 2).unwrap(),
    );
    assert!(
        stream::body_with_integrity(plan, store, None, None, disabled)
            .collect()
            .await
            .is_ok()
    );
    assert!(
        open_workshop_storage::distributor::dedup::integrity::IntegrityPolicy::new(101, 2).is_err()
    );
}

#[tokio::test]
async fn streaming_reads_only_the_requested_pack_ranges() {
    use axum::body::Body;
    use bytes::Bytes;
    use http_body_util::BodyExt;
    use object_store::{memory::InMemory, path::Path, ObjectStore, ObjectStoreExt};
    use open_workshop_storage::distributor::dedup::{
        plan::{ArchivePlan, Segment},
        stream,
    };
    use std::sync::Arc;

    let memory = Arc::new(InMemory::new());
    memory
        .put(
            &Path::from("packs/example"),
            Bytes::from_static(b"0123456789").into(),
        )
        .await
        .unwrap();
    let store: Arc<dyn ObjectStore> = memory;
    let plan = ArchivePlan {
        segments: vec![
            Segment::Inline(Bytes::from_static(b"abc")),
            Segment::Range {
                key: "packs/example".into(),
                start: 2,
                length: 5,
            },
            Segment::Inline(Bytes::from_static(b"xyz")),
        ],
        compressed_bytes: 11,
        unpacked_bytes: 100,
    };
    let full = stream::body(plan.clone(), store.clone())
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(&full[..], b"abc23456xyz");
    let partial = stream::body(plan.slice(2, 9).unwrap(), store.clone())
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(&partial[..], b"c23456x");
    assert!(plan.slice(5, 5).is_err());
    assert!(plan.slice(0, 12).is_err());
    let broken = ArchivePlan {
        segments: vec![Segment::Range {
            key: "packs/missing".into(),
            start: 0,
            length: 5,
        }],
        compressed_bytes: 5,
        unpacked_bytes: 0,
    };
    let body: Body = stream::body(broken, store);
    assert!(
        body.collect().await.is_err(),
        "missing S3 data must fail the response stream"
    );
}
