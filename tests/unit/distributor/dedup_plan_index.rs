use super::*;
use crate::distributor::dedup::plan::{Segment, VerifiedFrame};
use crate::shared::dedup_format::ChunkId;
use bytes::Bytes;
use sha2::{Digest, Sha256};

fn sample() -> ArchivePlan {
    ArchivePlan {
        segments: vec![
            Segment::Inline(Bytes::from_static(b"header")),
            Segment::VerifiedRange {
                key: "packs/11111111-1111-4111-8111-111111111111".into(),
                start: 17,
                length: 5,
                frames: vec![VerifiedFrame {
                    id: ChunkId([9; 32]),
                    plain_size: 10,
                    offset: 0,
                    length: 5,
                }],
                output_start: 0,
                output_end: 5,
            },
        ],
        compressed_bytes: 11,
        unpacked_bytes: 10,
    }
}

#[test]
fn indexed_plan_roundtrips_and_preserves_range_mapping() -> anyhow::Result<()> {
    let plan = sample();
    let encoded = encode(&plan, 4096, 1024)?;
    let decoded = decode(&encoded, 4096, 1024)?;
    assert_eq!(decoded.compressed_bytes, 11);
    assert_eq!(decoded.unpacked_bytes, 10);
    assert_eq!(validate(&decoded, 4096, 1024)?.len(), 1);
    let range = decoded.slice(7, 9)?;
    match &range.segments[0] {
        Segment::VerifiedRange {
            start,
            length,
            output_start,
            output_end,
            ..
        } => {
            assert_eq!((*start, *length, *output_start, *output_end), (17, 5, 1, 3));
        }
        _ => panic!("expected a verified chunk range"),
    }
    Ok(())
}

#[test]
fn indexed_plan_rejects_bad_offsets_truncation_and_memory_overrun() -> anyhow::Result<()> {
    let mut plan = sample();
    let good = encode(&plan, 4096, 1024)?;
    assert!(decode(&good[..good.len() / 2], 4096, 1024).is_err());
    assert!(decode(&good, 1, 1024).is_err());
    if let Segment::VerifiedRange { frames, .. } = &mut plan.segments[1] {
        frames[0].offset = 1;
    }
    assert!(encode(&plan, 4096, 1024).is_err());
    Ok(())
}

#[test]
fn large_index_stays_bounded_and_roundtrips() -> anyhow::Result<()> {
    let mut segments = Vec::new();
    for group in 0..100u128 {
        let mut frames = Vec::new();
        for item in 0..100u64 {
            let id: [u8; 32] = Sha256::digest((group as u64 * 100 + item).to_le_bytes()).into();
            frames.push(VerifiedFrame {
                id: ChunkId(id),
                plain_size: 131_072,
                offset: item * 65_536,
                length: 65_536,
            });
        }
        let length = 100 * 65_536;
        segments.push(Segment::VerifiedRange {
            key: format!("packs/{}", uuid::Uuid::from_u128(group + 1)),
            start: 0,
            length,
            frames,
            output_start: 0,
            output_end: length,
        });
    }
    let plan = ArchivePlan {
        segments,
        compressed_bytes: 10_000 * 65_536,
        unpacked_bytes: 10_000 * 131_072,
    };
    let encoded = encode(&plan, 2 * 1024 * 1024, 8 * 1024 * 1024)?;
    println!(
        "synthetic response index: {} bytes for 10000 chunk references",
        encoded.len()
    );
    assert!(encoded.len() < 64 * 10_000);
    let decoded = decode(&encoded, 2 * 1024 * 1024, 8 * 1024 * 1024)?;
    assert_eq!(decoded.compressed_bytes, plan.compressed_bytes);
    assert_eq!(
        validate(&decoded, 2 * 1024 * 1024, 8 * 1024 * 1024)?.len(),
        100
    );
    Ok(())
}
