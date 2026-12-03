use super::*;
use crate::loader::dedup::experimental::{
    ArchiveFile, ChunkRef, FileManifest, SourceFileMetrics, TextSketch,
};

#[tokio::test]
async fn checksum_mode_samples_and_recovers_ambiguous_puts() {
    use object_store::{
        memory::InMemory,
        throttle::{ThrottleConfig, ThrottledStore},
    };
    let store = ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_get_per_call: std::time::Duration::from_millis(100),
            ..Default::default()
        },
    );
    let data = b"payload".to_vec();
    let hash = Sha256::digest(&data).to_vec();
    let mut unsampled = [1u8; 16];
    unsampled[0] = 1;
    let (pack, timings) = upload_registered_pack(
        &store,
        data.clone(),
        vec![],
        unsampled,
        "packs/checksum".into(),
        hash.clone(),
        true,
    )
    .await
    .unwrap();
    assert_eq!(pack.verification_method, "checksum");
    assert_eq!(timings.verify_ms, 0);
    let sampled = [0u8; 16];
    let (pack, timings) = upload_registered_pack(
        &store,
        data.clone(),
        vec![],
        sampled,
        "packs/sample".into(),
        hash.clone(),
        true,
    )
    .await
    .unwrap();
    assert_eq!(pack.verification_method, "checksum_sample");
    assert!(timings.verify_ms >= 90);
    // Existing object simulates a persisted PUT whose response was lost:
    // the conditional retry fails, so we must read and compare its bytes.
    let (pack, _) = upload_registered_pack(
        &store,
        data.clone(),
        vec![],
        unsampled,
        "packs/checksum".into(),
        hash.clone(),
        true,
    )
    .await
    .unwrap();
    assert_eq!(pack.verification_method, "readback_recovered");
    assert!(upload_registered_pack(
        &store,
        data,
        vec![],
        unsampled,
        "packs/checksum".into(),
        vec![0; 32],
        true
    )
    .await
    .is_err());
}

#[test]
fn optional_sketch_cannot_reject_an_otherwise_valid_manifest() {
    let manifest = ArchiveManifest {
        version: 3,
        chunker: "fastcdc-2020".into(),
        parameters: [32768, 131072, 524288],
        compression: "zstd-independent-frames".into(),
        new_chunks_compression_level: Some(1),
        files: vec![ArchiveFile {
            content: FileManifest {
                path: "test.xml".into(),
                plain_size: 32,
                chunks: vec![ChunkRef {
                    id: ChunkId([7; 32]),
                    plain_size: 32,
                }],
            },
            unix_mode: 0o100644,
            zip_datetime: [2026, 12, 3, 0, 0, 0],
            source_metrics: Some(SourceFileMetrics {
                sha256: [9; 32],
                zip_compressed_bytes: 20,
                zip_crc32: 1,
                zip_method: 8,
                text_sketch: Some(TextSketch {
                    version: 1,
                    windows: 1,
                    hashes: 123u64.to_le_bytes().to_vec(),
                }),
            }),
        }],
        directories: vec![],
        directory_metadata: vec![],
        symlinks: vec![],
    };
    let mut reduced = manifest.clone();
    reduced.files[0]
        .source_metrics
        .as_mut()
        .unwrap()
        .text_sketch = None;
    let limit = rmp_serde::to_vec_named(&reduced).unwrap().len();
    assert!(rmp_serde::to_vec_named(&manifest).unwrap().len() > limit);
    let encoded = encode_manifest_bounded(&manifest, limit).unwrap();
    assert_eq!(decode_archive_manifest(&encoded, limit).unwrap(), reduced);
    assert!(encode_manifest_bounded(&manifest, limit - 1).is_err());
}
