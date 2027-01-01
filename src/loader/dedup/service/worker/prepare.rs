use super::*;

fn verify_incoming_receipt(
    job: &Job,
    size: u64,
    hash: [u8; 32],
    pool: &sqlx::MySqlPool,
    runtime: &tokio::runtime::Handle,
) -> anyhow::Result<()> {
    use sqlx::Row;
    let Some(id) = crate::loader::dedup::queue::incoming_id(&job.source)? else {
        return Ok(());
    };
    let row = runtime.block_on(sqlx::query("SELECT size_bytes,CAST(sha256 AS CHAR CHARACTER SET utf8mb4) AS sha256,CAST(state AS CHAR) AS state FROM ow_dedup_incoming WHERE id=?")
        .bind(id.to_string()).fetch_optional(pool))?
        .ok_or_else(|| anyhow::anyhow!("incoming receipt missing"))?;
    let expected_size: u64 = row.try_get("size_bytes")?;
    let expected_hash: String = row.try_get("sha256")?;
    let state: String = row.try_get("state")?;
    let actual_hash: String = hash.iter().map(|b| format!("{b:02x}")).collect();
    if state != "ready" || size != expected_size || actual_hash != expected_hash {
        anyhow::bail!("incoming source differs from its registered receipt");
    }
    Ok(())
}

fn file_hash(file: &mut impl ReadSeek, meter: &Meter) -> anyhow::Result<[u8; 32]> {
    file.seek(SeekFrom::Start(0))?;
    let mut hasher = Sha256::new();
    let mut checked = 0u64;
    meter.report(Phase::Checking, Some(0), None);
    let mut buf = [0u8; 256 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        checked += n as u64;
        meter.report(Phase::Checking, Some(checked), None);
    }
    Ok(hasher.finalize().into())
}

fn bounded_file_hash(file: &mut impl ReadSeek, max_bytes: u64) -> anyhow::Result<[u8; 32]> {
    file.seek(SeekFrom::Start(0))?;
    let mut limited = file.take(max_bytes.saturating_add(1));
    let mut hasher = Sha256::new();
    let mut count = 0u64;
    let mut buf = [0u8; 256 * 1024];
    loop {
        let n = limited.read(&mut buf)?;
        if n == 0 {
            break;
        }
        count += n as u64;
        if count > max_bytes {
            anyhow::bail!("image source exceeds size limit");
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().into())
}
pub(in crate::loader::dedup::service) fn same_source(
    a: &std::fs::Metadata,
    b: &std::fs::Metadata,
) -> bool {
    a.dev() == b.dev()
        && a.ino() == b.ino()
        && a.len() == b.len()
        && a.mtime() == b.mtime()
        && a.mtime_nsec() == b.mtime_nsec()
        && a.ctime() == b.ctime()
        && a.ctime_nsec() == b.ctime_nsec()
}
trait ReadSeek: Read + Seek {}
impl<T: Read + Seek> ReadSeek for T {}

/// Additional fixed per-job source read ceiling; the host-level shared cgroup
/// imposes the scheduled budget on both Loader and S3 device I/O.
struct RateLimitedReader<R> {
    inner: R,
    limit: u64,
    window_start: Instant,
    bytes: u64,
    total_bytes: u64,
    read_calls: u64,
    seek_calls: u64,
}
impl<R: Read> Read for RateLimitedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.limit == 0 {
            return Err(std::io::Error::other("read limit must be nonzero"));
        }
        let n = self.inner.read(buf)?;
        self.read_calls = self.read_calls.saturating_add(1);
        self.account(n as u64);
        Ok(n)
    }
}
impl<R> RateLimitedReader<R> {
    fn account(&mut self, bytes: u64) {
        self.bytes = self.bytes.saturating_add(bytes);
        self.total_bytes = self.total_bytes.saturating_add(bytes);
        let target = Duration::from_secs_f64(self.bytes as f64 / self.limit as f64);
        if let Some(wait) = target.checked_sub(self.window_start.elapsed()) {
            std::thread::sleep(wait);
        }
        if self.window_start.elapsed() >= Duration::from_secs(2) {
            self.window_start = Instant::now();
            self.bytes = 0;
        }
    }
}
impl<R: Seek> Seek for RateLimitedReader<R> {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        self.seek_calls = self.seek_calls.saturating_add(1);
        self.inner.seek(pos)
    }
}
pub(super) fn prepare(
    settings: &Settings,
    job: &Job,
    pool: sqlx::MySqlPool,
    runtime: tokio::runtime::Handle,
    meter: &Meter,
) -> anyhow::Result<Prepared> {
    if !safe_relative(&job.source) {
        anyhow::bail!("invalid source path");
    }
    let path = std::fs::canonicalize(settings.source_root.join(&job.source))?;
    if !path.starts_with(&settings.source_root) {
        anyhow::bail!("source outside configured root");
    }
    let file = File::open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > settings.max_source {
        anyhow::bail!("invalid source file or size limit");
    }
    let mut input = RateLimitedReader {
        inner: file,
        limit: settings.read_bytes_per_second,
        window_start: Instant::now(),
        bytes: 0,
        total_bytes: 0,
        read_calls: 0,
        seek_calls: 0,
    };
    let started = Instant::now();
    let before = file_hash(&mut input, meter)?;
    let hash_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    if !same_source(&metadata, &input.inner.metadata()?) {
        anyhow::bail!("source changed during hashing");
    }
    verify_incoming_receipt(job, metadata.len(), before, &pool, &runtime)?;
    if job.attempts > 1 {
        let expected: Option<(Vec<u8>, u64)> = runtime.block_on(
            sqlx::query_as(
                "SELECT source_sha256,source_bytes FROM ow_dedup_restage_sources WHERE job_id=?",
            )
            .bind(&job.id)
            .fetch_optional(&pool),
        )?;
        if let Some((hash, bytes)) = expected {
            anyhow::ensure!(
                hash == before && bytes == metadata.len(),
                "archive source changed after checkpoint invalidation"
            );
        }
    }
    input.seek(SeekFrom::Start(0))?;
    let staging = Staging::create_with_budget(
        &settings.staging_root,
        settings.staging_limit,
        settings.disk_reserve,
        settings.staging_budget.clone(),
    )?;
    let checkpoint_pool = pool.clone();
    let checkpoint_runtime = runtime.clone();
    let mut spool = BufferedStaging::new(staging, pool, runtime);
    let limits = ArchiveLimits {
        max_entries: settings.max_archive_entries,
        max_file_bytes: settings.max_unpacked,
        max_unpacked_bytes: settings.max_unpacked,
        max_lzma_dictionary_bytes: settings.max_lzma_dictionary_bytes,
    };
    let started = Instant::now();
    meter.report(Phase::Unpacking, Some(0), Some(0));
    let manifest = prepare_archive_with_progress(
        &input.inner,
        job.attributes
            .pointer("/upload/pack_format")
            .and_then(serde_json::Value::as_str),
        settings.chunk_params,
        settings.compression_level,
        limits,
        &mut spool,
        |bytes, files| meter.report(Phase::Unpacking, Some(bytes), Some(files)),
    )?;
    meter.report(Phase::Preparing, None, Some(manifest.files.len() as u64));
    // The native decoder opens a separate descriptor. Budget one full pass.
    input.account(metadata.len());
    let prepare_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let (spool, lookup) = spool.into_parts();
    if !same_source(&metadata, &input.inner.metadata()?) {
        anyhow::bail!("source changed during processing");
    }
    let mut prepared = Prepared {
        spool,
        manifest,
        source_sha: before,
        source_bytes: metadata.len(),
        metrics: IngestMetrics {
            writes: Default::default(),
            hash_ms,
            prepare_ms,
            source_read_bytes: input.total_bytes,
            source_read_calls: input.read_calls,
            source_seek_calls: input.seek_calls,
            lookup,
            s3_checksum_verified: settings.s3_checksum_verified,
            s3_put_retries_disabled: true,
            s3_confirm_timeout: Duration::from_secs(settings.pack_confirm_timeout_seconds),
            s3_confirm_interval: Duration::from_secs(settings.pack_confirm_interval_seconds),
            response_layout: settings.response_layout,
        },
    };
    super::checkpoint::save(
        settings,
        job,
        &mut prepared,
        &checkpoint_pool,
        &checkpoint_runtime,
    )?;
    Ok(prepared)
}

pub(super) fn prepare_whole(
    settings: &Settings,
    job: &Job,
    pool: sqlx::MySqlPool,
    runtime: tokio::runtime::Handle,
    meter: &Meter,
) -> anyhow::Result<PreparedWhole> {
    let convert_image = job
        .attributes
        .pointer("/upload/image_conversion")
        .and_then(|v| v.as_str())
        == Some("webp");
    let image_limits = if convert_image {
        Some(
            settings
                .image_limits
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("image limits are not configured"))?,
        )
    } else {
        None
    };
    if job.attributes.pointer("/upload/image_conversion").is_some() && !convert_image {
        anyhow::bail!("unsupported image conversion");
    }
    if convert_image
        && (job.operation != "put_file"
            || job.object_key != format!("prepared/file/{}", job.id)
            || crate::loader::dedup::queue::incoming_id(&job.source)?.is_none())
    {
        anyhow::bail!("image conversion requires a private incoming upload");
    }
    if !safe_relative(&job.source) {
        anyhow::bail!("invalid whole-file source path");
    }
    let path = std::fs::canonicalize(settings.file_source_root.join(&job.source))?;
    if !path.starts_with(&settings.file_source_root) {
        anyhow::bail!("whole-file source outside configured root");
    }
    let file = File::open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > settings.max_source {
        anyhow::bail!("invalid whole-file source or size limit");
    }
    if image_limits.is_some_and(|limits| metadata.len() > limits.source_bytes) {
        anyhow::bail!("image source exceeds size limit");
    }
    if let Some(expected) = job.attributes.get("source_size_bytes") {
        if expected.as_u64() != Some(metadata.len()) {
            anyhow::bail!("whole-file source size changed since planning");
        }
    }
    if let Some(expected) = job.attributes.get("source_mtime_ns") {
        let actual =
            i128::from(metadata.mtime()) * 1_000_000_000 + i128::from(metadata.mtime_nsec());
        if expected.as_u64().map(i128::from) != Some(actual) {
            anyhow::bail!("whole-file source timestamp changed since planning");
        }
    }
    let mut reader = RateLimitedReader {
        inner: file,
        limit: settings.read_bytes_per_second,
        window_start: Instant::now(),
        bytes: 0,
        total_bytes: 0,
        read_calls: 0,
        seek_calls: 0,
    };
    let started = Instant::now();
    let hash = if let Some(limits) = image_limits {
        bounded_file_hash(&mut reader, limits.source_bytes)?
    } else {
        file_hash(&mut reader, meter)?
    };
    if !same_source(&metadata, &reader.inner.metadata()?) {
        anyhow::bail!("whole-file source changed during hashing");
    }
    verify_incoming_receipt(job, metadata.len(), hash, &pool, &runtime)?;
    let elapsed = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    if let Some(limits) = image_limits {
        reader.seek(SeekFrom::Start(0))?;
        let mut bytes = Vec::with_capacity(usize::try_from(metadata.len())?);
        reader
            .by_ref()
            .take(limits.source_bytes.saturating_add(1))
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 != metadata.len()
            || !same_source(&metadata, &reader.inner.metadata()?)
        {
            anyhow::bail!("image source changed during processing");
        }
        let image = images::convert(&bytes, limits)?;
        drop(bytes);
        let size = u64::try_from(image.len())?;
        let image_hash: [u8; 32] = Sha256::digest(&image).into();
        let mut scratch = Staging::create_with_budget(
            &settings.staging_root,
            settings.staging_limit,
            settings.disk_reserve,
            settings.staging_budget.clone(),
        )?;
        let file = scratch.write_whole_file(&image)?;
        return Ok(PreparedWhole {
            logical_bytes: None,
            file,
            size,
            hash: image_hash,
            hash_ms: elapsed,
            content_type: "image/webp".to_owned(),
            _scratch: Some(scratch),
        });
    }
    let content_type = match job.attributes.get("content_type") {
        None => "application/octet-stream",
        Some(value) => value
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("content_type must be a string"))?,
    }
    .to_owned();
    let logical_bytes = if job.attributes["upload"]["pack_format"] == "jar" {
        meter.report(Phase::CheckingJar, Some(0), Some(0));
        let size = crate::loader::dedup::archive::jar_size(
            &reader.inner,
            ArchiveLimits {
                max_entries: settings.max_archive_entries,
                max_file_bytes: settings.max_unpacked,
                max_unpacked_bytes: settings.max_unpacked,
                max_lzma_dictionary_bytes: settings.max_lzma_dictionary_bytes,
            },
            |bytes, files| meter.report(Phase::CheckingJar, Some(bytes), Some(files)),
        )?;
        std::io::Seek::rewind(&mut reader.inner)?;
        Some(size)
    } else {
        None
    };
    Ok(PreparedWhole {
        logical_bytes,
        file: reader.inner,
        size: metadata.len(),
        hash,
        hash_ms: elapsed,
        content_type,
        _scratch: None,
    })
}

#[cfg(test)]
#[path = "../../../../../tests/unit/loader/dedup_prepare_image.rs"]
mod image_tests;
