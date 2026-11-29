# Isolated deduplicating Loader

This mode is under development. It is not ready to replace the legacy Loader;
do not enable it on production until the deployment and recovery tests pass.
It has its own database and bucket. The legacy Loader and Distributor remain
independent. The migration adapter is a separate client, not part of Loader.

Build with `cargo build --release --locked --features dedup-storage --bin loader`
and run `loader --dedup`. This option requires the feature and Unix; it cannot
fall back to the old HTTP listener when configuration is missing. The new mode
exposes only a mode-0600 Unix socket (no TCP listener): `POST /jobs` accepts
`object_key`, `source` relative to `OW_DEDUP_SOURCE_ROOT`, and a JSON object
`attributes`; `GET /jobs/{id}` reports status and `GET /stats` returns totals.
An optional UUID `request_id` makes job submission idempotent. `/stats/games`
groups by the `game` attribute; newly stored bytes are attributed to the game
that introduced the blocks first, so this is not independent per-game savings.

Required environment variables: `OW_DEDUP_SOCKET`, `OW_DEDUP_SOURCE_ROOT`,
`OW_DEDUP_STAGING_ROOT`, `OW_DEDUP_DATABASE_URL`, `OW_DEDUP_DATABASE_NAME`,
`OW_DEDUP_S3_ENDPOINT`, `OW_DEDUP_S3_BUCKET`, `OW_DEDUP_S3_REGION`,
`OW_DEDUP_S3_ACCESS_KEY`, `OW_DEDUP_S3_SECRET_KEY`. The database name must start
with `ow_dedup_`, and the database must be new or contain this schema. Use
dedicated credentials with access only to that database and dedicated bucket.
The socket parent must be private (0700), especially for stale socket recovery.

Limits: `OW_DEDUP_DISK_RESERVE_BYTES` defaults to 50 GiB,
`OW_DEDUP_STAGING_LIMIT_BYTES` to 16 GiB, `OW_DEDUP_MAX_SOURCE_BYTES` to
20 GiB, `OW_DEDUP_MAX_UNPACKED_BYTES` to 50 GiB, `OW_DEDUP_PACK_BYTES` to
16 MiB, `OW_DEDUP_READ_BYTES_PER_SECOND` to 16 MiB/s, and
`OW_DEDUP_S3_TIMEOUT_SECONDS` to 600 seconds. Host cgroup bandwidth
limits may apply on top of the source read ceiling. These safeguards do not replace a filesystem quota, external monitoring,
or a test under real traffic. A separate S3 service must have its own I/O and
memory limits. Reserve checks operate on the staging filesystem, so local S3
data and staging should be on that same filesystem for the reserve to apply.
The separate database-host disk guard must update `ow_dedup_control.updated_at`
at least every 90 seconds; a stale heartbeat or `disk_paused=1` pauses work.
On storage, an exclusive staging lock lets the Loader remove its own stale
`ow-dedup-<uuid>.spool` files after a crash.

The original file is only opened for reading; its hash is calculated once and
its inode, size and nanosecond modification/change times are checked throughout
ingestion. Chunks are individually compressed; metadata is in MySQL,
frame packs are in S3. Uploads are registered as pending, read back and hashed;
chunk references, manifest, pack state and job completion are committed in one
database transaction. A crash may leave pending S3 objects or spool files.
Automatic orphan-pack cleanup, safe replacement/deletion, production monitoring,
backup and restoration still need implementation and testing.

ZIP symbolic links are stored as raw link-target bytes and metadata, without
following them. Such archives use manifest version 2; a future reader must
explicitly support version 2 and preserve the link rather than treating it as
an ordinary file. The experimental version-1 exporter refuses version 2.

The dedup service must not run under the legacy Loader unit. Use a dedicated
systemd unit, private runtime directory, a read-only bind for source archives,
and separate writable staging. Keep the legacy Loader's hold in place. Do not
start a bulk run until recovery, S3 failure, restoration, and server load tests
have succeeded.
