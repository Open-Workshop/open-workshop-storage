#![cfg(feature = "dedup-experimental")]

use std::collections::HashMap;
use std::io::{self, Cursor, Write};

use open_workshop_storage::dedup_archive::{prepare_zip, ArchiveError, ArchiveLimits};
use open_workshop_storage::dedup_experimental::{ChunkId, ChunkParams, ChunkSink};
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
        let entry = zip.file_names().nth(index).unwrap().to_owned();
        let mut reader = zip::ZipArchive::new(Cursor::new(&original)).unwrap();
        let source = reader.by_name(&entry).unwrap();
        assert_eq!(metrics.zip_compressed_bytes, source.compressed_size());
        assert_eq!(metrics.zip_crc32, source.crc32());
        assert_eq!(metrics.zip_method, 8);
    }
    let encoded =
        open_workshop_storage::dedup_experimental::encode_archive_manifest(&manifest, 1_000_000)
            .unwrap();
    assert_eq!(
        open_workshop_storage::dedup_experimental::decode_archive_manifest(&encoded, 1_000_000)
            .unwrap(),
        manifest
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
    use open_workshop_storage::dedup_experimental::{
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
