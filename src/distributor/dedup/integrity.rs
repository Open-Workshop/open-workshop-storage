//! Sample and verify independent frames without blocking the async runtime.
use std::{io, sync::Arc};

use bytes::Bytes;
use futures_util::{stream, StreamExt, TryStreamExt};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;

use super::plan::VerifiedFrame;

#[derive(Debug)]
pub struct IntegrityPolicy {
    percent: u8,
    concurrency: usize,
    permits: Arc<Semaphore>,
}

impl IntegrityPolicy {
    pub fn new(percent: u8, concurrency: usize) -> anyhow::Result<Self> {
        if percent > 100 || !(1..=64).contains(&concurrency) {
            anyhow::bail!("invalid chunk integrity verification settings");
        }
        Ok(Self {
            percent,
            concurrency,
            permits: Arc::new(Semaphore::new(concurrency)),
        })
    }
}

fn verify_frame(bytes: &Bytes, frame: &VerifiedFrame) -> io::Result<()> {
    let start = usize::try_from(frame.offset).map_err(io::Error::other)?;
    let end = start
        .checked_add(frame.length as usize)
        .ok_or_else(|| io::Error::other("chunk range overflow"))?;
    if end > bytes.len() {
        return Err(io::Error::other("invalid chunk boundaries"));
    }
    let digest: String = frame.id.0.iter().map(|b| format!("{b:02x}")).collect();
    let plain = zstd::bulk::decompress(&bytes[start..end], frame.plain_size as usize)
        .map_err(|error| io::Error::other(format!("unable to decode chunk {digest}: {error}")))?;
    if plain.len() != frame.plain_size as usize || Sha256::digest(&plain).as_slice() != frame.id.0 {
        return Err(io::Error::other(format!(
            "chunk {digest} failed SHA-256 verification"
        )));
    }
    Ok(())
}

pub(super) async fn verify(
    bytes: Bytes,
    frames: Vec<VerifiedFrame>,
    policy: Arc<IntegrityPolicy>,
) -> io::Result<Bytes> {
    verify_with_reservation(bytes, frames, policy, None).await
}

/// A blocking verification may outlive its cancelled HTTP request. Keep the
/// buffer reservation until every such task has released the shared bytes.
pub(super) async fn verify_with_reservation(
    bytes: Bytes,
    frames: Vec<VerifiedFrame>,
    policy: Arc<IntegrityPolicy>,
    reservation: Option<Arc<dyn Send + Sync>>,
) -> io::Result<Bytes> {
    let mut cursor = 0u64;
    for frame in &frames {
        if frame.offset != cursor {
            return Err(io::Error::other("invalid chunk boundaries"));
        }
        cursor = cursor
            .checked_add(u64::from(frame.length))
            .ok_or_else(|| io::Error::other("chunk range overflow"))?;
    }
    if frames.is_empty() || cursor != bytes.len() as u64 {
        return Err(io::Error::other("incomplete chunk boundaries"));
    }
    let count = frames.len();
    let selected: Vec<_> = frames
        .into_iter()
        .filter(|_| rand::random_range(0u8..100) < policy.percent)
        .collect();
    super::observability::chunk_integrity_samples(selected.len(), count - selected.len());
    stream::iter(selected)
        .map(|frame| {
            let bytes = bytes.clone();
            let permits = policy.permits.clone();
            let reservation = reservation.clone();
            async move {
                let permit = permits.acquire_owned().await.map_err(io::Error::other)?;
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let _reservation = reservation;
                    verify_frame(&bytes, &frame)
                })
                .await
                .map_err(io::Error::other)??;
                Ok::<_, io::Error>(())
            }
        })
        .buffer_unordered(policy.concurrency)
        .try_collect::<Vec<_>>()
        .await?;
    Ok(bytes)
}
