#![cfg(feature = "dedup-experimental")]

use std::collections::HashMap;
use std::io::{self, Cursor, Write};

use open_workshop_storage::loader::dedup::archive::{prepare_zip, ArchiveError, ArchiveLimits};
use open_workshop_storage::loader::dedup::experimental::{ChunkId, ChunkParams, ChunkSink};
use zip::write::SimpleFileOptions;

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

fn zip_files(names: &[(&str, &[u8])]) -> Vec<u8> {
    let mut w = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let options = SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
    for (name, content) in names {
        w.start_file(*name, options).unwrap();
        w.write_all(content).unwrap();
    }
    w.finish().unwrap().into_inner()
}

#[test]
fn accepts_zip_with_zero_padding_after_directory() {
    let mut source = zip_files(&[("file.txt", b"padded archive")]);
    source.resize(source.len() + 7657, 0);
    let mut store = Store::default();
    let manifest = prepare_zip(Cursor::new(source), params(), 1, limits(), &mut store).unwrap();
    assert_eq!(manifest.files[0].content.path, "file.txt");
    let chunk = manifest.files[0].content.chunks[0].id;
    assert_eq!(
        zstd::stream::decode_all(Cursor::new(&store.0[&chunk])).unwrap(),
        b"padded archive"
    );
    let mut unexpected_trailing_data = zip_files(&[("file.txt", b"padded archive")]);
    unexpected_trailing_data.extend_from_slice(b"not padding");
    assert!(matches!(
        prepare_zip(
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
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    writer
        .add_directory("./", SimpleFileOptions::default())
        .unwrap();
    writer
        .start_file("./folder/file.txt", SimpleFileOptions::default())
        .unwrap();
    writer.write_all(b"contents").unwrap();
    let source = writer.finish().unwrap().into_inner();
    let mut store = Store::default();
    let manifest = prepare_zip(Cursor::new(source), params(), 1, limits(), &mut store).unwrap();
    assert_eq!(manifest.files[0].content.path, "folder/file.txt");
    let chunk = manifest.files[0].content.chunks[0].id;
    assert_eq!(
        zstd::stream::decode_all(Cursor::new(&store.0[&chunk])).unwrap(),
        b"contents"
    );
    let unsafe_path = zip_files(&[("./../escape", b"x")]);
    assert!(prepare_zip(
        Cursor::new(unsafe_path),
        params(),
        1,
        limits(),
        &mut Store::default()
    )
    .is_err());
    let colliding = zip_files(&[("file", b"first"), ("./file", b"second")]);
    assert!(prepare_zip(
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
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    writer
        .add_directory("a/", SimpleFileOptions::default())
        .unwrap();
    writer
        .add_directory("b/", SimpleFileOptions::default())
        .unwrap();
    writer
        .start_file("a/file.txt", SimpleFileOptions::default())
        .unwrap();
    writer.write_all(b"contents").unwrap();
    let mut source = writer.finish().unwrap().into_inner();
    for i in 0..source.len() - 1 {
        if source[i..i + 2] == *b"b/" {
            source[i] = b'a';
        }
    }
    let manifest = prepare_zip(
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
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    writer
        .add_directory("a/", SimpleFileOptions::default())
        .unwrap();
    writer
        .add_directory("b/", SimpleFileOptions::default())
        .unwrap();
    let mut source = writer.finish().unwrap().into_inner();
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
        prepare_zip(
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
    let manifest = prepare_zip(Cursor::new(source), params(), 1, limits(), &mut store).unwrap();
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
        max_lzma_dictionary_bytes: 4096,
        ..limits()
    };
    let mut store = Store::default();
    assert!(matches!(
        prepare_zip(Cursor::new(source), params(), 1, bounded, &mut store),
        Err(ArchiveError::LzmaDictionaryLimit)
    ));
    assert!(store.0.is_empty());
    let manifest = prepare_zip(
        Cursor::new(source),
        params(),
        1,
        ArchiveLimits {
            max_lzma_dictionary_bytes: 65536,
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
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    writer
        .add_directory("folder/", SimpleFileOptions::default())
        .unwrap();
    writer
        .start_file("folder/file.txt", SimpleFileOptions::default())
        .unwrap();
    writer.write_all(b"contents").unwrap();
    let mut source = writer.finish().unwrap().into_inner();
    let header = source
        .windows(4)
        .position(|bytes| bytes == b"PK\x01\x02")
        .unwrap();
    // Reproduce a DOS directory whose name ends in '/', but whose DOS
    // attributes do not include the directory bit (seen in real archives).
    source[header + 5] = 0;
    source[header + 38..header + 42].copy_from_slice(&0x20u32.to_le_bytes());
    let mut store = Store::default();
    let manifest = prepare_zip(Cursor::new(&source), params(), 1, limits(), &mut store).unwrap();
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
    let error = prepare_zip(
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
    let manifest = prepare_zip(Cursor::new(&original), params(), 1, limits(), &mut store).unwrap();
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
    assert_eq!(manifest.version, 3);
    let zip = zip::ZipArchive::new(Cursor::new(&original)).unwrap();
    for (index, expected) in [b"hello".as_slice(), b"hello", b""].iter().enumerate() {
        let metrics = manifest.files[index].source_metrics.as_ref().unwrap();
        assert_eq!(
            metrics.sha256.as_slice(),
            Sha256::digest(expected).as_slice()
        );
        let entry = zip.file_names().nth(index).unwrap().unwrap().into_owned();
        let mut reader = zip::ZipArchive::new(Cursor::new(&original)).unwrap();
        let source = reader.by_name(&entry).unwrap();
        assert_eq!(metrics.zip_compressed_bytes, source.compressed_size());
        assert_eq!(metrics.zip_crc32, source.crc32());
        assert_eq!(metrics.zip_method, 8);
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
    let manifest = prepare_zip(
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
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for i in 0..8200 {
        writer
            .start_file(format!("{i:05}.xml"), SimpleFileOptions::default())
            .unwrap();
        writer
            .write_all(b"01234567890123456789012345678901")
            .unwrap();
    }
    let bytes = writer.finish().unwrap().into_inner();
    let manifest = prepare_zip(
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
    let base = prepare_zip(
        Cursor::new(binary),
        params(),
        1,
        limits,
        &mut Store::default(),
    )
    .unwrap();
    let base_time = start.elapsed();
    let start = std::time::Instant::now();
    let sketched =
        prepare_zip(Cursor::new(xml), params(), 1, limits, &mut Store::default()).unwrap();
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
    assert!(prepare_zip(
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
    assert!(prepare_zip(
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
        prepare_zip(Cursor::new(data), params(), 1, too_small, &mut store),
        Err(ArchiveError::Limit)
    ));
    assert!(store.0.is_empty());
}

#[test]
fn truncated_zip_is_rejected() {
    let mut data = zip_files(&[("file", b"12345")]);
    data.truncate(data.len() / 2);
    assert!(prepare_zip(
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
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    writer
        .start_file(
            "file",
            SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored),
        )
        .unwrap();
    writer.write_all(b"unique-content-for-crc-check").unwrap();
    let mut data = writer.finish().unwrap().into_inner();
    let needle = b"unique-content-for-crc-check";
    let pos = data
        .windows(needle.len())
        .position(|v| v == needle)
        .unwrap();
    data[pos] ^= 1;
    assert!(prepare_zip(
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
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    writer
        .add_directory(
            "folder/",
            SimpleFileOptions::default().unix_permissions(0o750),
        )
        .unwrap();
    writer
        .start_file("folder/x", SimpleFileOptions::default())
        .unwrap();
    writer.write_all(b"x").unwrap();
    let archive = writer.finish().unwrap().into_inner();
    let manifest = prepare_zip(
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
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    writer
        .add_symlink(
            "folder/global.lua",
            "..\\global.lua",
            SimpleFileOptions::default().unix_permissions(0o666),
        )
        .unwrap();
    let archive = writer.finish().unwrap().into_inner();
    let manifest = prepare_zip(
        Cursor::new(archive),
        params(),
        1,
        limits(),
        &mut Store::default(),
    )
    .unwrap();
    assert_eq!(manifest.version, 3);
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
