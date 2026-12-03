# Catalog migration

This adapter is separate from Loader. It records a resumable snapshot of the
catalog, submits deterministic jobs over Loader's local Unix socket, and never
modifies or removes the source ZIP files. The legacy Distributor continues to
read the original storage. The new Loader has no public network listener.

`migrate_catalog.py watch --run-id NAME --auto-plan` resumes planning and then
maintains a bounded queue. By default all games are included; use
`--exclude-game ID` only when intentionally creating a new run. The run's
catalog and exclusions cannot be changed after planning. Progress, missing
files, errors, and differences between catalog and actual size are recorded in
`ow_migration_runs_v2` and `ow_migration_items_v2` in the migration database.
Run the same command with `report` instead of `watch` to display the summary.
Use `diagnostics` to group missing, failed, empty and size-mismatched sources
by game using recorded metadata, without reopening the original archives.
Retry of failed or missing items is explicit via `retry --retry-status ...`.

The Loader database and S3 bucket/prefix are bound together. Existing unbound
databases with data cannot be silently attached to a different object store.
Archive manifests and metadata live in MySQL; immutable packs live in S3.
The `ow_dedup_archives`, `ow_dedup_packs`, `ow_dedup_batches`,
`ow_dedup_ingest_metrics`, `ow_dedup_lookup_metrics`, and
`ow_dedup_job_attempts` tables allow progress and storage analysis without
reading the migrated payload again. Pending unreferenced packs are cleaned only
after a grace period. A free-space watchdog must update `ow_dedup_control`;
its stale heartbeat pauses processing.

Newly ingested textual entries (`xml`, `json`, `yaml`, `yml`, `ini`, `cfg`,
`lua`, `cs`, `txt`, `md`) may include `source_metrics.text_sketch`: version 1
stores the number of 32-byte windows and up to 16 distinct minimum 64-bit
rolling-window hashes, packed as sorted little-endian bytes. It is an
approximate similarity hint, not proof of identical files or a replacement for
SHA-256. A Jaccard estimate can be formed from the smallest 16 hashes in the
union; duplicates and very small sets need separate handling. No text is
stored in the sketch. Collection is capped at 8,192 eligible files per archive
in archive order; optional sketches are omitted if they alone would exceed the
manifest size limit. Old manifests have no sketch and remain readable. Thus
absence means "not measured", not "dissimilar"; earlier migrated archives
would require an explicit future backfill to obtain this metric.

The private Loader API accepts `POST /jobs/delete` with `object_key` and an
optional UUID `request_id`. Deletions use the same persistent single-writer
queue as ingests, flush earlier batches first, and commit the manifest removal,
one reference decrement per distinct chunk, and job completion atomically.
Retrying the same request ID is safe. Referenced chunks and committed packs
are not physically removed: zero-reference chunks remain available for reuse
and protect readers until a future reader-safe compactor is implemented.
`/stats` includes their count and size; they are not yet reclaimed space.

`POST /jobs/replace` accepts the same payload as an ingest and requires the
logical archive to exist. The worker first commits older queued work, uploads
and verifies any new packs, then atomically switches the manifest and adjusts
both old and new references. If preparation or upload fails, the old manifest
remains in place. Old packs are retained for in-flight readers. Replacing an
archive and completing its job use the same MySQL transaction.
Do not roll back to a Loader that does not understand replacement jobs while
any such jobs remain queued or running; it cannot safely execute them.

The `deploy/` templates describe the isolated Bucket.ru service and the MySQL
disk watchdog used for this deployment. Credentials are supplied through
root-only systemd environment files and are never stored in this repository.
