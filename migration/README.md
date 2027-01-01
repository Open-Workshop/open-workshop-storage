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
manifest size limit. Migrating to v4 preserves all available sketches. Thus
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

### Immutable archive destinations

Stop new uploads, drain jobs and callbacks, then stop Manager and Loader.
Back up the queue database and the Manager catalog. Keep both services
offline through verification. Existing active transfers must be paused.
Use a configured MySQL CLI, or pass `--mysql /path/to/wrapper`. Run from
the repository root. Store the snapshot outside the repository.

```sh
python3 migration/migrate_upload_bindings.py check "$QUEUE_DB" "$BACKUP"
python3 migration/migrate_upload_bindings.py apply "$QUEUE_DB" "$BACKUP"
mysql "$QUEUE_DB" < migration/immutable_archives.sql
```

The first step validates each active reservation against its original
binding. The second saves the original specifications and updates only
the affected bindings. Compare the part numbers, end offsets and digests
in `ow_hot_parts` before and after the migration. The SQL checks the
queue, removes obsolete archive operation metadata and verifies the result.
It stops on historical in-place archive mutations. Preserve those records
for separate review before proceeding. Historical results remain immutable.

Before reopening traffic, verify that Loader starts, Manager can still read
paused jobs and the confirmed bytes match the checkpoints. For rollback
before new writes, stop both services, run `immutable_archives_down.sql`
against the same database, then run `migrate_upload_bindings.py rollback`
with the same database and snapshot. Restore the original binaries.
If admission state changed, reconcile the backups before switching back.

Whole resources such as images use the same persistent single-writer queue,
but are stored as individual immutable S3 objects instead of chunked archive
packs. The logical key and attributes are in `ow_dedup_files`, while the
physical object key, size, SHA-256, content type and publication state are in
`ow_dedup_file_versions`. A future reader can obtain the current S3 object
from this mapping; the logical key is not a filesystem path. The private
Unix-socket API accepts `POST /jobs/files/put` and `/jobs/files/replace` with
`object_key`, a relative `source`, `attributes`, and optional UUID
`request_id`; `POST /jobs/files/delete` accepts `object_key` and `request_id`.
Whole-file sources are resolved below the explicitly configured
`OW_DEDUP_FILE_SOURCE_ROOT`. Set it equal to `OW_DEDUP_SOURCE_ROOT` when
the same directory is intended. Both source roots must be separate from
the private staging directory. This permits resource migration without
changing the root used by archive jobs that are already in the queue.
Put requires the key not to exist; replace requires it to exist. An accepted
job is not yet a published object: inspect its job status for completion.

Writes hash the source, upload it using bounded memory, read the object back
and compare its size and SHA-256 before atomically publishing the new mapping.
Large files use multipart uploads; persisted upload IDs are aborted on worker
recovery before retrying. Completed but unpublished versions are not exposed.
Replacing or deleting a key retains the previous physical object for future
reader-safe reclamation; retired bytes are therefore not reclaimed immediately.
`ow_dedup_file_metrics` records source bytes, source hash time, upload time,
verification time and multipart part count per version. `/stats` reports live,
pending and retired versions, retired bytes and outstanding multipart uploads.
The source must remain unchanged until the job finishes. These operations are
for the private Loader interface; the catalog migration migrates archive ZIPs.

`migrate_files.py watch --run-id NAME` is the separate client for existing
`avatar/` and `resource/` trees under `OW_DEDUP_FILE_SOURCE_ROOT`. It records
the directory queue and discovered files in MySQL, submits whole-file jobs
with stable request IDs, and leaves original files untouched. An interrupted
directory scan can be replayed; a lost Loader response is retried using the
same payload. The Loader checks the recorded source size and modification
time before hashing, so a change while waiting in the queue is a failed job
rather than an object silently published with stale migration metadata. A
changed or missing file, unreadable directory, symlink, invalid UTF-8 path or
path exceeding the key limit is recorded for review. Reports use
`migrate_files.py report --run-id NAME`. After stopping the watcher, retry
terminal file failures with `retry --run-id NAME --retry-status failed`
(repeat the flag for `changed`, `missing` or `stat_error`); existing regular
files get fresh snapshots and request IDs. `--retry-directories` reopens
failed directory scans. Files still missing or inaccessible remain recorded
as failures. The adapter uses the shared queue limit and caps its own active
jobs at 50 by default. `watch` also requires `--requests-parallel N`: it
submits and checks up to N independent Loader requests concurrently, while
persisting stable request IDs before submission. A partial failure leaves
unconfirmed requests in the submitting state for retry. Set the archive watcher's queue limit lower (for example,
450 versus 500) to leave room for both classes. A previously uncertain POST
is retried even when the shared queue is full. Run it only with the Loader's matching file-source root
and a stable source tree.

The `deploy/` templates describe the isolated Bucket.ru service and the MySQL
disk watchdog used for this deployment. Credentials are supplied through
root-only systemd environment files and are never stored in this repository.

## One-time manifest v4 cutover

Loader and Distributor both require v4. Do this once for a database with
v1–v3 manifests. The migration changes only the three manifest columns and
the corresponding archive layout hashes. It preserves keys, chunks, tar
header timestamps, checkpoints, representation IDs and per-file SHA-256.

1. Build `cargo build --locked --bin dedup_manifest_local --features dedup-experimental`
   from the target revision. Use Python 3 with PyMySQL, msgpack and
   zstandard, a local MySQL socket and an explicit `ow_dedup_...` database.
   Test in isolation with `python3 migration/test_manifest_v4.py`. Set
   `OW_MANIFEST_TEST_SOCKET` and `OW_MANIFEST_VALIDATOR` to include the
   database test (empty local database `ow_test_manifest_v4`, root via socket).
2. Save and verify a consistent dump of `ow_dedup_archives`,
   `ow_dedup_archive_layout`, `ow_dedup_prepared_archives` and
   `ow_dedup_operation_archives`. Retain both previous binaries and check
   available space for both copies of the manifests and the database logs.
3. While still serving, run `python3 migration/manifest_v4.py stage --database
   "$DB" --validator "$VALIDATOR"`. Each new manifest passes the actual Rust
   decoder before insertion into the three `ow_v4_backup_*` tables. This step
   is resumable before switching. Repeat on new writes. The `check` action
   checks both copies and the live data without converting anything.
4. Drain uploads and readers, stop both services and prevent automatic
   restarts. Run `python3 migration/manifest_v4.py apply --database "$DB"
   --services-stopped`. It rechecks queues, hashes and coverage before the
   first write. Each batch checks the exact source bytes before replacing
   them and updates layout hashes in the same transaction. The final check
   compares every live manifest and hash with the target. Use `verify` to
   repeat this check before reopening writes.
5. On failure before conversion, correct the cause and repeat staging.
   For a partial or complete switch, keep both services stopped and run
   `python3 migration/manifest_v4.py rollback --database "$DB"
   --services-stopped` before restarting the old binaries. Never stage
   over a partially switched database. Rollback expects no new writes.
6. Start the new pair, check both health endpoints and compare download
   checksums and range responses to pre-migration samples. Retain the
   recovery tables and dump through the backup retention period. After
   reopening uploads, reconcile subsequent writes before any restore.

## Loader queue and Manager callbacks

Use this procedure for an existing MySQL 8 Loader database. A new database
receives the current schema at initialization. Upgrade Manager and Loader
together. The old sender accepts HTTP 202 as final, while the new Manager
uses it to defer acknowledgement until a move has completed.

1. Pause uploads and stop both services. Keep the previous binaries, save
   a consistent backup and record pending job IDs and attempts. Include
   rows whose acknowledgement refers to an earlier attempt or status.
2. Run `mysql "$DB" < migration/loader_queue.sql` without `--force`. The
   script verifies both indexes and clears obsolete acknowledgements.
   DDL commits implicitly. After correcting an interruption, rerun the script.
3. Compare the outstanding job IDs and attempts with the rows for which
   `ack_attempt IS NULL`. Check the pool size. With GC enabled, reserve at
   least `archive_workers + resource_workers + 4` connections. Start the new
   pair, verify health and confirm a test upload ends with HTTP 200 on the
   callback before reopening uploads.
4. To roll back, stop both services and run
   `mysql "$DB" < migration/loader_queue_down.sql`. This restores the old
   indexes and removes retry deadlines. Pending jobs remain unacknowledged
   for the previous sender to retry. Check the pending set before starting
   the previous pair. Restore a backup only after reconciling later writes.
