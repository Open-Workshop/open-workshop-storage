//! Bounded HTTP read-ahead for sequential staging writes.
use std::{future::Future, time::Duration};

use axum::body::Body;
use bytes::{Buf, Bytes};
use http_body_util::BodyExt;
use sha2::{Digest, Sha256};

pub(super) struct PartReader {
    body: Body,
    pending: Bytes,
    expected: u64,
    idle: Duration,
    part_bytes: usize,
    pub(super) position: u64,
    pub(super) sha: Sha256,
}

impl PartReader {
    pub(super) fn new(
        body: Body,
        expected: u64,
        position: u64,
        sha: Sha256,
        idle: Duration,
        part_bytes: usize,
    ) -> Self {
        Self {
            body,
            pending: Bytes::new(),
            expected,
            idle,
            part_bytes,
            position,
            sha,
        }
    }

    pub(super) async fn next(&mut self) -> anyhow::Result<Option<Vec<u8>>> {
        let length = (self.expected - self.position).min(self.part_bytes as u64) as usize;
        let mut bytes = Vec::new();
        loop {
            if self.pending.is_empty() {
                let frame = tokio::time::timeout(self.idle, self.body.frame())
                    .await
                    .map_err(|_| anyhow::anyhow!("upload stream stalled"))?;
                let Some(frame) = frame else {
                    anyhow::ensure!(
                        self.position == self.expected,
                        "upload length does not match declaration"
                    );
                    return Ok(None);
                };
                let frame = frame.map_err(|_| anyhow::anyhow!("upload stream interrupted"))?;
                let Ok(data) = frame.into_data() else {
                    continue;
                };
                anyhow::ensure!(
                    data.len() as u64 <= self.expected - self.position,
                    "upload exceeds declared size"
                );
                if data.is_empty() {
                    continue;
                }
                self.pending = data;
            }
            if bytes.is_empty() {
                bytes.reserve_exact(length);
            }
            let count = (length - bytes.len()).min(self.pending.len());
            self.sha.update(&self.pending[..count]);
            bytes.extend_from_slice(&self.pending[..count]);
            self.pending.advance(count);
            self.position += count as u64;
            if bytes.len() == length {
                return Ok(Some(bytes));
            }
        }
    }

    pub(super) async fn while_saving<T>(
        &mut self,
        save: impl Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<(T, Option<Vec<u8>>)> {
        if self.part_bytes > 8 * 1024 * 1024 {
            return Ok((save.await?, self.next().await?));
        }
        // A write failure stops the read immediately. A disconnect must still
        // let the in-flight write and its resume checkpoint finish.
        let (part, next) =
            tokio::try_join!(save, async { Ok::<_, anyhow::Error>(self.next().await) })?;
        Ok((part, next?))
    }
}
