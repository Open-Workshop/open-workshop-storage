//! Explicit, independent capacity and lifetime for near-future archive data.
#[derive(Clone, Debug)]
pub struct PrefetchSettings {
    pub min_archive_bytes: u64,
    pub horizon_seconds: u64,
    pub initial_rate: u64,
    pub min_rate: u64,
    pub max_rate: u64,
    pub max_ahead_bytes: u64,
    pub max_bytes: u64,
    pub max_entries: u64,
    pub ttl_seconds: u64,
    pub queue_capacity: usize,
    pub concurrency: usize,
    pub inflight_bytes: usize,
    pub maintenance_seconds: u64,
    pub recovery_grace_seconds: u64,
}

impl PrefetchSettings {
    pub(super) fn from_lookup(
        lookup: &mut impl FnMut(&str) -> Option<String>,
    ) -> anyhow::Result<Option<Self>> {
        fn number(
            lookup: &mut impl FnMut(&str) -> Option<String>,
            key: &str,
        ) -> anyhow::Result<u64> {
            let value: u64 = lookup(key)
                .ok_or_else(|| anyhow::anyhow!("{key} must be configured"))?
                .parse()?;
            if value == 0 {
                anyhow::bail!("{key} must be positive");
            }
            Ok(value)
        }
        match lookup("OW_DISTRIBUTOR_PREFETCH_ENABLED").as_deref() {
            Some("0") => return Ok(None),
            Some("1") => {}
            _ => anyhow::bail!("OW_DISTRIBUTOR_PREFETCH_ENABLED must be 0 or 1"),
        }
        let settings = Self {
            min_archive_bytes: number(lookup, "OW_DISTRIBUTOR_PREFETCH_MIN_ARCHIVE_BYTES")?,
            horizon_seconds: number(lookup, "OW_DISTRIBUTOR_PREFETCH_HORIZON_SECONDS")?,
            initial_rate: number(lookup, "OW_DISTRIBUTOR_PREFETCH_INITIAL_BYTES_PER_SECOND")?,
            min_rate: number(lookup, "OW_DISTRIBUTOR_PREFETCH_MIN_BYTES_PER_SECOND")?,
            max_rate: number(lookup, "OW_DISTRIBUTOR_PREFETCH_MAX_BYTES_PER_SECOND")?,
            max_ahead_bytes: number(lookup, "OW_DISTRIBUTOR_PREFETCH_MAX_AHEAD_BYTES")?,
            max_bytes: number(lookup, "OW_DISTRIBUTOR_PREFETCH_MAX_BYTES")?,
            max_entries: number(lookup, "OW_DISTRIBUTOR_PREFETCH_MAX_ENTRIES")?,
            ttl_seconds: number(lookup, "OW_DISTRIBUTOR_PREFETCH_TTL_SECONDS")?,
            queue_capacity: usize::try_from(number(
                lookup,
                "OW_DISTRIBUTOR_PREFETCH_QUEUE_CAPACITY",
            )?)?,
            concurrency: usize::try_from(number(lookup, "OW_DISTRIBUTOR_PREFETCH_CONCURRENCY")?)?,
            inflight_bytes: usize::try_from(number(
                lookup,
                "OW_DISTRIBUTOR_PREFETCH_INFLIGHT_BYTES",
            )?)?,
            maintenance_seconds: number(lookup, "OW_DISTRIBUTOR_PREFETCH_MAINTENANCE_SECONDS")?,
            recovery_grace_seconds: number(
                lookup,
                "OW_DISTRIBUTOR_PREFETCH_RECOVERY_GRACE_SECONDS",
            )?,
        };
        if settings.min_rate > settings.initial_rate
            || settings.initial_rate > settings.max_rate
            || settings.max_ahead_bytes > settings.max_bytes
            || settings.concurrency > settings.queue_capacity
            || settings.concurrency > 16
            || settings.inflight_bytes > 1024 * 1024 * 1024
            || settings.queue_capacity > 100_000
            || settings.max_entries > 1_000_000
            || settings.ttl_seconds > 31_536_000
            || settings.recovery_grace_seconds > 31_536_000
        {
            anyhow::bail!("invalid prefetch limits");
        }
        Ok(Some(settings))
    }

    /// Pace is observed at the Distributor output, which may be ahead of the
    /// end user's actual speed when Nginx or the network buffers data.
    pub(super) fn ahead_bytes(&self, emitted: u64, elapsed: std::time::Duration) -> u64 {
        let rate = if elapsed.is_zero() || emitted == 0 {
            self.initial_rate
        } else {
            let rate = (emitted as f64 / elapsed.as_secs_f64())
                .clamp(self.min_rate as f64, self.max_rate as f64);
            rate as u64
        };
        rate.saturating_mul(self.horizon_seconds)
            .min(self.max_ahead_bytes)
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/distributor/prefetch_settings.rs"]
mod tests;
