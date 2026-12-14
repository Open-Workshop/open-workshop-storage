//! Keep a manifest reader alive while an HTTP response is being produced.

use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{anyhow, ensure, Result};
use sqlx::MySqlPool;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::shared::manifest_readers::{self, ReadLease};

pub struct ManifestLease {
    state: watch::Receiver<Option<Instant>>,
    cancel: CancellationToken,
    last_progress: Arc<Mutex<Instant>>,
    task: Option<tokio::task::JoinHandle<Result<()>>>,
}

impl ManifestLease {
    /// Both durations are explicit configuration. Heartbeats must have enough
    /// room for a retry/timeout before the existing lease expires.
    pub fn start(
        pool: MySqlPool,
        mut lease: ReadLease,
        ttl: Duration,
        heartbeat: Duration,
        idle_timeout: Duration,
    ) -> Result<Self> {
        ensure!(
            !heartbeat.is_zero() && heartbeat.checked_mul(3).is_some_and(|v| v <= ttl),
            "invalid reader lease heartbeat"
        );
        ensure!(
            Instant::now() < lease.safe_until,
            "manifest lease already expired"
        );
        ensure!(
            idle_timeout >= ttl,
            "manifest idle timeout must cover a lease duration"
        );
        let (sender, state) = watch::channel(Some(lease.safe_until));
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let last_progress = Arc::new(Mutex::new(Instant::now()));
        let task_progress = last_progress.clone();
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = stop.cancelled() => break,
                    _ = tokio::time::sleep(heartbeat) => {}
                }
                let last = *task_progress
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if last.elapsed() >= idle_timeout {
                    tracing::warn!("manifest reader stopped making progress");
                    break;
                }
                let result = tokio::time::timeout_at(
                    tokio::time::Instant::from_std(lease.safe_until),
                    manifest_readers::renew(&pool, &mut lease, ttl),
                )
                .await;
                match result {
                    Ok(Ok(true)) => {
                        sender.send_replace(Some(lease.safe_until));
                    }
                    Ok(Ok(false)) => {
                        tracing::warn!("manifest reader lease expired");
                        break;
                    }
                    Ok(Err(error)) => {
                        tracing::warn!(%error, "manifest reader lease renewal failed");
                        break;
                    }
                    Err(_) => {
                        tracing::warn!("manifest reader lease renewal timed out");
                        break;
                    }
                }
            }
            sender.send_replace(None);
            let result = manifest_readers::release(&pool, lease).await;
            if let Err(error) = &result {
                tracing::warn!(%error, "manifest reader release failed; lease will expire");
            }
            result
        });
        Ok(Self {
            state,
            cancel,
            last_progress,
            task: Some(task),
        })
    }

    pub fn progress(&self) {
        *self
            .last_progress
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Instant::now();
    }

    /// One-shot operators must await release before their runtime exits.
    pub async fn finish(mut self) -> Result<()> {
        self.cancel.cancel();
        let task = self
            .task
            .take()
            .ok_or_else(|| anyhow!("manifest lease monitor missing"))?;
        task.await??;
        Ok(())
    }

    /// Poll an operation only while its lease is valid. In particular, after
    /// a suspended process wakes past the deadline it cannot resume streaming.
    pub async fn while_valid<F: Future>(&self, future: F) -> Result<F::Output> {
        let mut state = self.state.clone();
        tokio::pin!(future);
        loop {
            let deadline = (*state.borrow_and_update())
                .ok_or_else(|| anyhow!("manifest reader lease lost"))?;
            if Instant::now() >= deadline {
                anyhow::bail!("manifest reader lease expired");
            }
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {
                    anyhow::bail!("manifest reader lease expired");
                }
                changed = state.changed() => {
                    if changed.is_err() { anyhow::bail!("manifest lease monitor stopped"); }
                }
                result = &mut future => {
                    let current = *state.borrow();
                    if current.is_none_or(|value| Instant::now() >= value) {
                        anyhow::bail!("manifest reader lease lost");
                    }
                    return Ok(result);
                }
            }
        }
    }
}

impl Drop for ManifestLease {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}
