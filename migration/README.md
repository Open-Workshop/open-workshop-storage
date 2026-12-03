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

The private Loader API accepts `POST /jobs/delete` with `object_key` and an
optional UUID `request_id`. Deletions use the same persistent single-writer
queue as ingests, flush earlier batches first, and commit the manifest removal,
one reference decrement per distinct chunk, and job completion atomically.
Retrying the same request ID is safe. Referenced chunks and committed packs
are not physically removed: zero-reference chunks remain available for reuse
and protect readers until a future reader-safe compactor is implemented.
`/stats` includes their count and size; they are not yet reclaimed space.

The `deploy/` templates describe the isolated Bucket.ru service and the MySQL
disk watchdog used for this deployment. Credentials are supplied through
root-only systemd environment files and are never stored in this repository.
