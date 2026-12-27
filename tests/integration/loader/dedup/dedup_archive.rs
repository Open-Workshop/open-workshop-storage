#![cfg(feature = "dedup-experimental")]

use std::collections::HashMap;
use std::io::{self, Cursor, Write};

use open_workshop_storage::loader::dedup::archive::{prepare_archive, ArchiveError, ArchiveLimits};
use open_workshop_storage::loader::dedup::experimental::{ChunkId, ChunkParams, ChunkSink};
#[path = "../../../common/zip_fixture.rs"]
mod fixture;
use fixture::{entries, zip_files};
use open_workshop_storage::loader::dedup::experimental::ArchiveManifest;

#[derive(Default)]
struct Store(HashMap<ChunkId, Vec<u8>>);

impl ChunkSink for Store {
    fn contains(&mut self, id: ChunkId) -> io::Result<bool> {
        Ok(self.0.contains_key(&id))
    }
    fn put(&mut self, id: ChunkId, _: u32, frame: &[u8]) -> io::Result<()> {
        self.0.insert(id, frame.to_vec());
        Ok(())
    }
}

fn params() -> ChunkParams {
    ChunkParams {
        min: 32768,
        average: 131072,
        max: 524288,
    }
}
fn limits() -> ArchiveLimits {
    ArchiveLimits {
        max_entries: 20,
        max_file_bytes: 10_000,
        max_unpacked_bytes: 20_000,
        max_lzma_dictionary_bytes: 64 * 1024 * 1024,
    }
}

fn ingest<T: AsRef<[u8]>>(
    source: Cursor<T>,
    params: ChunkParams,
    level: i32,
    limits: ArchiveLimits,
    store: &mut Store,
) -> Result<ArchiveManifest, ArchiveError> {
    let mut file = tempfile::tempfile()?;
    file.write_all(source.into_inner().as_ref())?;
    prepare_archive(&file, None, params, level, limits, store)
}

#[test]
fn accepts_zip_with_zero_padding_after_directory() {
    let mut source = zip_files(&[("file.txt", b"padded archive")]);
    source.resize(source.len() + 7657, 0);
    let mut store = Store::default();
    let manifest = ingest(Cursor::new(source), params(), 1, limits(), &mut store).unwrap();
    assert_eq!(manifest.files[0].content.path, "file.txt");
    let chunk = manifest.files[0].content.chunks[0].id;
    assert_eq!(
        zstd::stream::decode_all(Cursor::new(&store.0[&chunk])).unwrap(),
        b"padded archive"
    );
    let mut unexpected_trailing_data = zip_files(&[("file.txt", b"padded archive")]);
    unexpected_trailing_data.extend_from_slice(b"not padding");
    assert!(matches!(
        ingest(
            Cursor::new(unexpected_trailing_data),
            params(),
            1,
            limits(),
            &mut Store::default()
        ),
        Err(ArchiveError::InvalidDirectory)
    ));
}

#[test]
fn accepts_current_directory_prefix_without_permitting_escape() {
    let source = zip_files(&[("./", b""), ("./folder/file.txt", b"contents")]);
    let mut store = Store::default();
    let manifest = ingest(Cursor::new(source), params(), 1, limits(), &mut store).unwrap();
    assert_eq!(manifest.files[0].content.path, "folder/file.txt");
    let chunk = manifest.files[0].content.chunks[0].id;
    assert_eq!(
        zstd::stream::decode_all(Cursor::new(&store.0[&chunk])).unwrap(),
        b"contents"
    );
    let unsafe_path = zip_files(&[("./../escape", b"x")]);
    assert!(ingest(
        Cursor::new(unsafe_path),
        params(),
        1,
        limits(),
        &mut Store::default()
    )
    .is_err());
    let colliding = zip_files(&[("file", b"first"), ("./file", b"second")]);
    assert!(ingest(
        Cursor::new(colliding),
        params(),
        1,
        limits(),
        &mut Store::default()
    )
    .is_err());
}

#[test]
fn accepts_repeated_identical_empty_directory_entries() {
    let mut source = zip_files(&[("a/", b""), ("b/", b""), ("a/file.txt", b"contents")]);
    for i in 0..source.len() - 1 {
        if source[i..i + 2] == *b"b/" {
            source[i] = b'a';
        }
    }
    let manifest = ingest(
        Cursor::new(source),
        params(),
        1,
        limits(),
        &mut Store::default(),
    )
    .unwrap();
    assert_eq!(manifest.directories, ["a"]);
    assert_eq!(manifest.files[0].content.path, "a/file.txt");
}

#[test]
fn rejects_repeated_directory_with_different_metadata() {
    let mut source = zip_files(&[("a/", b""), ("b/", b"")]);
    for i in 0..source.len() - 1 {
        if source[i..i + 2] == *b"b/" {
            source[i] = b'a';
        }
    }
    let second = source
        .windows(4)
        .enumerate()
        .filter(|(_, b)| *b == b"PK\x01\x02")
        .nth(1)
        .unwrap()
        .0;
    source[second + 12] ^= 1;
    assert!(matches!(
        ingest(
            Cursor::new(source),
            params(),
            1,
            limits(),
            &mut Store::default()
        ),
        Err(ArchiveError::DuplicateNames)
    ));
}

#[test]
fn accepts_zip_lzma_member() {
    let source = include_bytes!("../../../fixtures/loader/dedup/zip_lzma.zip");
    let mut store = Store::default();
    let manifest = ingest(Cursor::new(source), params(), 1, limits(), &mut store).unwrap();
    assert_eq!(manifest.files[0].content.path, "mod/content.txt");
    let chunk = manifest.files[0].content.chunks[0].id;
    assert_eq!(
        zstd::stream::decode_all(Cursor::new(&store.0[&chunk])).unwrap(),
        b"Example LZMA-compressed mod file.\n"
    );
}

#[test]
fn rejects_lzma_dictionary_above_configured_memory_limit_before_decoding() {
    let source = include_bytes!("../../../fixtures/loader/dedup/zip_lzma_large.zip");
    let bounded = ArchiveLimits {
        max_file_bytes: 100_000,
        max_unpacked_bytes: 100_000,
        max_lzma_dictionary_bytes: 8 * 1024 * 1024 - 1,
        ..limits()
    };
    let mut store = Store::default();
    assert!(matches!(
        ingest(Cursor::new(source), params(), 1, bounded, &mut store),
        Err(ArchiveError::LzmaDictionaryLimit)
    ));
    assert!(store.0.is_empty());
    let manifest = ingest(
        Cursor::new(source),
        params(),
        1,
        ArchiveLimits {
            // libarchive allocates the declared dictionary even for a 64 KiB file.
            max_lzma_dictionary_bytes: 8 * 1024 * 1024,
            ..bounded
        },
        &mut store,
    )
    .unwrap();
    let chunk = manifest.files[0].content.chunks[0].id;
    assert_eq!(
        zstd::stream::decode_all(Cursor::new(&store.0[&chunk])).unwrap(),
        vec![b'a'; 65536]
    );
}

#[test]
fn dos_directory_without_directory_attribute_is_preserved() {
    let mut source = zip_files(&[("folder/", b""), ("folder/file.txt", b"contents")]);
    let header = source
        .windows(4)
        .position(|bytes| bytes == b"PK\x01\x02")
        .unwrap();
    // Reproduce a DOS directory whose name ends in '/', but whose DOS
    // attributes do not include the directory bit (seen in real archives).
    source[header + 5] = 0;
    source[header + 38..header + 42].copy_from_slice(&0x20u32.to_le_bytes());
    let mut store = Store::default();
    let manifest = ingest(Cursor::new(&source), params(), 1, limits(), &mut store).unwrap();
    assert_eq!(manifest.directories, ["folder"]);
    assert_eq!(manifest.directory_metadata[0].unix_mode & 0o777, 0o775);
    assert_eq!(manifest.files.len(), 1);
    assert_eq!(manifest.files[0].content.path, "folder/file.txt");
    let chunk = manifest.files[0].content.chunks[0].id;
    assert_eq!(
        zstd::stream::decode_all(Cursor::new(&store.0[&chunk])).unwrap(),
        b"contents"
    );
}

#[test]
fn slash_terminated_entry_with_data_is_not_silently_discarded() {
    let source = zip_files(&[("folder/", b"must-not-disappear")]);
    let error = ingest(
        Cursor::new(source),
        params(),
        1,
        limits(),
        &mut Store::default(),
    )
    .unwrap_err();
    assert!(matches!(error, ArchiveError::UnsupportedFileType));
}

#[test]
fn zip_members_are_recoverable_and_duplicate_contents_share_chunks() {
    use sha2::{Digest, Sha256};
    let original = zip_files(&[
        ("one.txt", b"hello"),
        ("nested/two.txt", b"hello"),
        ("empty", b""),
    ]);
    let before = original.clone();
    let mut store = Store::default();
    let manifest = ingest(Cursor::new(&original), params(), 1, limits(), &mut store).unwrap();
    assert_eq!(before, original);
    assert_eq!(manifest.files.len(), 3);
    assert_eq!(store.0.len(), 1);
    assert_eq!(
        manifest.files[0].content.chunks,
        manifest.files[1].content.chunks
    );
    let first = manifest.files[0].content.chunks[0].id;
    assert_eq!(
        zstd::stream::decode_all(Cursor::new(&store.0[&first])).unwrap(),
        b"hello"
    );
    assert!(manifest.files[2].content.chunks.is_empty());
    assert_eq!(manifest.version, 4);
    for (index, expected) in [b"hello".as_slice(), b"hello", b""].iter().enumerate() {
        let metrics = manifest.files[index].source_metrics.as_ref().unwrap();
        assert_eq!(
            metrics.sha256.as_slice(),
            Sha256::digest(expected).as_slice()
        );
    }
    let encoded = open_workshop_storage::loader::dedup::experimental::encode_archive_manifest(
        &manifest, 1_000_000,
    )
    .unwrap();
    assert_eq!(
        open_workshop_storage::loader::dedup::experimental::decode_archive_manifest(
            &encoded, 1_000_000
        )
        .unwrap(),
        manifest
    );
}

#[test]
fn text_sketch_is_bounded_stable_and_tracks_similar_xml() {
    let text = (0..100)
        .map(|i| {
            format!("<object id='{i}'><label>value {i:04}</label><flag>true</flag></object>\n")
        })
        .collect::<String>();
    let mut changed = text.clone();
    changed.insert_str(text.len() / 2, "<!-- an inserted comment -->");
    let zip = zip_files(&[
        ("a.xml", text.as_bytes()),
        ("copy.XML", text.as_bytes()),
        ("changed.xml", changed.as_bytes()),
        ("already.webp", text.as_bytes()),
    ]);
    let manifest = ingest(
        Cursor::new(zip),
        params(),
        1,
        ArchiveLimits {
            max_entries: 10,
            max_file_bytes: 100_000,
            max_unpacked_bytes: 500_000,
            max_lzma_dictionary_bytes: 64 * 1024 * 1024,
        },
        &mut Store::default(),
    )
    .unwrap();
    let sketch = |i: usize| {
        manifest.files[i]
            .source_metrics
            .as_ref()
            .unwrap()
            .text_sketch
            .as_ref()
    };
    let first = sketch(0).unwrap();
    assert_eq!(first, sketch(1).unwrap());
    assert_eq!(first.version, 1);
    assert_eq!(first.windows, (text.len() - 31) as u64);
    assert_eq!(first.hashes.len(), 16 * 8);
    assert!(sketch(3).is_none());
    let hashes = |bytes: &[u8]| {
        bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|v| u64::from_le_bytes(*v))
            .collect::<std::collections::HashSet<_>>()
    };
    let a = hashes(&first.hashes);
    let b = hashes(&sketch(2).unwrap().hashes);
    assert!(
        a.intersection(&b).count() >= 12,
        "a short insertion should preserve most of the sketch"
    );
    let blob = open_workshop_storage::loader::dedup::experimental::encode_archive_manifest(
        &manifest, 1_000_000,
    )
    .unwrap();
    assert_eq!(
        open_workshop_storage::loader::dedup::experimental::decode_archive_manifest(
            &blob, 1_000_000
        )
        .unwrap(),
        manifest
    );
    let mut invalid = manifest.clone();
    invalid.files[0]
        .source_metrics
        .as_mut()
        .unwrap()
        .text_sketch
        .as_mut()
        .unwrap()
        .hashes
        .push(0);
    assert!(invalid.validate().is_err());
}

#[test]
fn text_sketch_budget_is_bounded_per_archive() {
    let names: Vec<_> = (0..8200).map(|i| format!("{i:05}.xml")).collect();
    let bytes = zip_files(
        &names
            .iter()
            .map(|s| (s.as_str(), b"01234567890123456789012345678901".as_slice()))
            .collect::<Vec<_>>(),
    );
    let manifest = ingest(
        Cursor::new(bytes),
        params(),
        1,
        ArchiveLimits {
            max_entries: 8300,
            max_file_bytes: 64,
            max_unpacked_bytes: 300_000,
            max_lzma_dictionary_bytes: 64 * 1024 * 1024,
        },
        &mut Store::default(),
    )
    .unwrap();
    assert_eq!(manifest.files.len(), 8200);
    assert_eq!(
        manifest
            .files
            .iter()
            .filter(|file| file.source_metrics.as_ref().unwrap().text_sketch.is_some())
            .count(),
        8192
    );
    assert!(manifest.files[8192]
        .source_metrics
        .as_ref()
        .unwrap()
        .text_sketch
        .is_none());
}

/// Run explicitly on target hardware to assess CPU overhead before rollout.
#[test]
#[ignore]
fn benchmark_text_sketch_overhead() {
    let text = (0..160_000)
        .map(|i| {
            format!("<object id='{i}'><label>value {i:06}</label><flag>true</flag></object>\n")
        })
        .collect::<String>();
    let limits = ArchiveLimits {
        max_entries: 4,
        max_file_bytes: 32 * 1024 * 1024,
        max_unpacked_bytes: 32 * 1024 * 1024,
        max_lzma_dictionary_bytes: 64 * 1024 * 1024,
    };
    let binary = zip_files(&[("data.bin", text.as_bytes())]);
    let xml = zip_files(&[("data.xml", text.as_bytes())]);
    let start = std::time::Instant::now();
    let base = ingest(
        Cursor::new(binary),
        params(),
        1,
        limits,
        &mut Store::default(),
    )
    .unwrap();
    let base_time = start.elapsed();
    let start = std::time::Instant::now();
    let sketched = ingest(Cursor::new(xml), params(), 1, limits, &mut Store::default()).unwrap();
    let sketch_time = start.elapsed();
    assert!(base.files[0]
        .source_metrics
        .as_ref()
        .unwrap()
        .text_sketch
        .is_none());
    assert!(sketched.files[0]
        .source_metrics
        .as_ref()
        .unwrap()
        .text_sketch
        .is_some());
    eprintln!(
        "bytes={} without_sketch_ms={} with_sketch_ms={}",
        text.len(),
        base_time.as_millis(),
        sketch_time.as_millis()
    );
}

#[test]
fn unsafe_and_duplicate_paths_are_rejected() {
    let unsafe_path = zip_files(&[("../escape", b"x")]);
    assert!(ingest(
        Cursor::new(unsafe_path),
        params(),
        1,
        limits(),
        &mut Store::default()
    )
    .is_err());
    // The writer rejects duplicate names, so construct the malformed input by
    // changing both copies of a same-length filename in the ZIP headers.
    let mut duplicate = zip_files(&[("same", b"x"), ("samE", b"y")]);
    for i in 0..duplicate.len() - 3 {
        if &duplicate[i..i + 4] == b"samE" {
            duplicate[i + 3] = b'e';
        }
    }
    assert!(ingest(
        Cursor::new(duplicate),
        params(),
        1,
        limits(),
        &mut Store::default()
    )
    .is_err());
}

#[test]
fn limits_are_checked_before_committing_a_manifest() {
    let data = zip_files(&[("file", b"12345")]);
    let mut store = Store::default();
    let too_small = ArchiveLimits {
        max_file_bytes: 4,
        ..limits()
    };
    assert!(matches!(
        ingest(Cursor::new(data), params(), 1, too_small, &mut store),
        Err(ArchiveError::Limit)
    ));
    assert!(store.0.is_empty());
}

#[test]
fn truncated_zip_is_rejected() {
    let mut data = zip_files(&[("file", b"12345")]);
    data.truncate(data.len() / 2);
    assert!(ingest(
        Cursor::new(data),
        params(),
        1,
        limits(),
        &mut Store::default()
    )
    .is_err());
}

#[test]
fn corrupt_member_is_rejected() {
    let mut data = entries(
        &[("file.txt", b"unique-content-for-crc-check", 0o100644)],
        false,
    );
    let needle = b"unique-content-for-crc-check";
    let pos = data
        .windows(needle.len())
        .position(|v| v == needle)
        .unwrap();
    data[pos] ^= 1;
    assert!(ingest(
        Cursor::new(data),
        params(),
        1,
        limits(),
        &mut Store::default()
    )
    .is_err());
}

#[test]
fn explicit_directory_metadata_is_preserved() {
    let archive = entries(
        &[("folder/", b"", 0o040750), ("folder/x", b"x", 0o100644)],
        false,
    );
    let manifest = ingest(
        Cursor::new(archive),
        params(),
        1,
        limits(),
        &mut Store::default(),
    )
    .unwrap();
    assert_eq!(manifest.directories, ["folder"]);
    assert_eq!(manifest.directory_metadata.len(), 1);
    assert_eq!(manifest.directory_metadata[0].path, "folder");
    assert_eq!(manifest.directory_metadata[0].unix_mode & 0o777, 0o750);
}

#[test]
fn symlink_target_is_preserved_without_following_it() {
    use open_workshop_storage::loader::dedup::experimental::{
        decode_archive_manifest, encode_archive_manifest,
    };
    let archive = entries(&[("folder/global.lua", b"..\\global.lua", 0o120666)], false);
    let manifest = ingest(
        Cursor::new(archive),
        params(),
        1,
        limits(),
        &mut Store::default(),
    )
    .unwrap();
    assert_eq!(manifest.version, 4);
    assert!(manifest.files.is_empty());
    assert_eq!(manifest.symlinks.len(), 1);
    assert_eq!(manifest.symlinks[0].path, "folder/global.lua");
    assert_eq!(manifest.symlinks[0].target, b"..\\global.lua");
    let stored = encode_archive_manifest(&manifest, 1024 * 1024).unwrap();
    assert_eq!(
        decode_archive_manifest(&stored, 1024 * 1024).unwrap(),
        manifest
    );
}

#[test]
fn signed_formats_stream_the_same_content_into_one_store() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/loader/dedup");
    let mut store = Store::default();
    for format in ["7z", "tar", "tar.gz", "tar.xz", "tar.zst"] {
        let source = std::fs::File::open(root.join(format!("mod.{format}"))).unwrap();
        let manifest = prepare_archive(&source, Some(format), params(), 1, limits(), &mut store)
            .unwrap_or_else(|e| panic!("{format}: {e:?}"));
        assert_eq!(manifest.files.len(), 1);
        assert_eq!(manifest.files[0].content.path, "mod.txt");
        assert_eq!(manifest.files[0].mtime, [2021, 1, 1, 12, 0, 0]);
        let chunk = manifest.files[0].content.chunks[0].id;
        assert_eq!(
            zstd::stream::decode_all(Cursor::new(&store.0[&chunk])).unwrap(),
            b"Open Workshop\n"
        );
        assert_eq!(store.0.len(), 1);
        let mut too_small = limits();
        too_small.max_unpacked_bytes = 13;
        assert!(matches!(
            prepare_archive(&source, Some(format), params(), 1, too_small, &mut store),
            Err(ArchiveError::Limit)
        ));
        assert!(matches!(
            prepare_archive(&source, Some("zip"), params(), 1, limits(), &mut store),
            Err(ArchiveError::Format)
        ));
    }
}

#[test]
fn rar_variants_are_read_without_extracting_links() {
    for (name, expected) in [
        ("rar4.rar", b"test text document\r\n".as_slice()),
        ("rar5.rar", b"hello libarchive test suite!\n"),
    ] {
        let source = std::fs::File::open(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/loader/dedup")
                .join(name),
        )
        .unwrap();
        let mut store = Store::default();
        let manifest =
            prepare_archive(&source, Some("rar"), params(), 1, limits(), &mut store).unwrap();
        let chunk = manifest.files[0].content.chunks[0].id;
        assert_eq!(
            zstd::stream::decode_all(Cursor::new(&store.0[&chunk])).unwrap(),
            expected
        );
        if name == "rar4.rar" {
            assert_eq!(manifest.symlinks[0].target, b"test.txt");
            assert_eq!(manifest.files.len(), 2);
        }
    }
}

#[test]
fn encrypted_deflate64_unknown_and_special_entries_fail_closed() {
    for (index, value) in [(8, 1), (10, 9)] {
        let mut data = zip_files(&[("test", b"content")]);
        let pos = data.windows(4).position(|s| s == b"PK\x01\x02").unwrap();
        data[pos + index] = value;
        let mut store = Store::default();
        let err = ingest(Cursor::new(data), params(), 1, limits(), &mut store).unwrap_err();
        assert!(matches!(
            (value, err),
            (1, ArchiveError::Encrypted) | (9, ArchiveError::Deflate64)
        ));
        assert!(store.0.is_empty());
    }
    for data in [
        b"not an archive".to_vec(),
        entries(&[("fifo", b"", 0o010644)], false),
    ] {
        assert!(ingest(
            Cursor::new(data),
            params(),
            1,
            limits(),
            &mut Store::default()
        )
        .is_err());
    }
}
