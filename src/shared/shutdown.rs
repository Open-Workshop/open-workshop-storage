//! Bounded shutdown coordination for HTTP services.
use std::{future::Future, time::Duration};

use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// Stop the listener first, then wait for work detached from HTTP clients.
pub async fn drain_tracked<F>(service: F, tracker: TaskTracker) -> anyhow::Result<()>
where
    F: Future<Output = anyhow::Result<()>>,
{
    let result = service.await;
    tracker.close();
    tracker.wait().await;
    result
}

pub fn grace_period(value: Option<&str>) -> anyhow::Result<Duration> {
    let seconds: u64 = value
        .ok_or_else(|| anyhow::anyhow!("OW_STORAGE_SHUTDOWN_GRACE_SECONDS is required"))?
        .parse()
        .map_err(|_| anyhow::anyhow!("OW_STORAGE_SHUTDOWN_GRACE_SECONDS must be an integer"))?;
    if seconds == 0 {
        anyhow::bail!("OW_STORAGE_SHUTDOWN_GRACE_SECONDS must be greater than zero");
    }
    Ok(Duration::from_secs(seconds))
}

/// Stop accepting work when signalled, then allow the service to drain.
pub async fn drive<F, S>(
    service: F,
    signal: S,
    token: CancellationToken,
    grace: Duration,
) -> anyhow::Result<()>
where
    F: Future<Output = anyhow::Result<()>>,
    S: Future<Output = anyhow::Result<()>>,
{
    tokio::pin!(service);
    tokio::select! {
        result = &mut service => result,
        result = signal => {
            result?;
            token.cancel();
            tokio::time::timeout(grace, &mut service)
                .await
                .map_err(|_| anyhow::anyhow!("service did not finish within the shutdown grace period"))?
        }
    }
}

/// Register SIGTERM for service managers as well as Ctrl-C for interactive use.
pub async fn termination_signal() -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result?,
            _ = term.recv() => {},
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

/// Flush all providers even when the application itself has failed.
pub async fn finish_telemetry(
    telemetry: Option<crate::shared::telemetry::Providers>,
    result: anyhow::Result<()>,
) -> anyhow::Result<()> {
    let flush = match telemetry {
        Some(providers) => tokio::task::spawn_blocking(move || providers.shutdown())
            .await
            .map_err(|error| anyhow::anyhow!("telemetry shutdown task failed: {error}"))
            .and_then(|result| result),
        None => Ok(()),
    };
    if let Err(error) = flush {
        if result.is_err() {
            eprintln!("telemetry shutdown also failed: {error:#}");
        } else {
            return Err(error);
        }
    }
    result
}
