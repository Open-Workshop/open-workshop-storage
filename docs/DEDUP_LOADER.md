# Isolated deduplicating Loader

This mode stores deduplicated archives and whole resources in S3 with their
catalog in MySQL. Migration adapters are separate clients, not part of Loader.
The public upload integration is under development and must not be deployed
until end-to-end verification and reverse-proxy configuration are complete.

Build with `cargo build --release --locked --features dedup-storage --bin loader`
and run `loader` (the `--dedup` argument is also accepted). The service requires
the feature and Unix; it cannot fall back to the old HTTP listener. The mode
exposes a mode-0600 Unix socket for the private API: `POST /jobs` accepts
`object_key`, `source` relative to `OW_DEDUP_SOURCE_ROOT`, and a JSON object
`attributes`; `GET /jobs/{id}` reports status and `GET /stats` returns totals.
An optional UUID `request_id` makes job submission idempotent. `/stats/games`
groups by the `game` attribute; newly stored bytes are attributed to the game
that introduced the blocks first, so this is not independent per-game savings.

Newly completed storage operations also expose an immutable JSON outcome at
`GET /jobs/{id}/result`. The result and publication commit together, so a client
can reconcile a lost response after a restart, replacement or deletion. Archive
results distinguish original `source_bytes` from unpacked `logical_bytes`;
neither is the size of the generated download. Older jobs may have no result,
and a missing result must not be interpreted as a successful publication.
Manager upload callbacks build on this outcome.

For a trusted integration client, `POST /jobs/{id}/notification` idempotently
subscribes an existing job, even if it already finished. `GET /notifications`
returns at most 50 pending terminal outcomes by default (limit 1–100). Reads do
not consume outcomes. After durably processing one, the client acknowledges it
with `DELETE /jobs/{id}/notification` and JSON `{ "attempt": N, "status":
"complete" | "failed" }`. A stale acknowledgement after a retry returns 409;
duplicate acknowledgements succeed. Successful outcomes are delivered only if
the transactional result exists. Failed outcomes contain the job error and a
later retry can generate a new notification; a subscribed failure must be
acknowledged before retry. For a Manager upload, a failure acknowledged by
Manager is terminal and a new upload job is required. While the job remains in the
same terminal state it is returned until acknowledged, so the consumer must be
idempotent and only acknowledge after its own durable commit.
This opt-in feed is for one trusted consumer on the private socket. When
Manager callbacks are enabled, Loader registers and delivers outcomes.

For a future two-step Manager upload, a prepared archive can be ingested under
`prepared/archive/{uuid}` and then promoted with `POST /jobs/archive/move` on
the private socket. The JSON body contains `source`, `object_key`, `replace`
and an optional stable `request_id`. The destination must be an `archive/`
key; create refuses an existing destination, and replace requires one. The
queue serializes promotion with other operations. One MySQL transaction moves
the manifest and analysis metadata, updates references for a replaced archive,
and records the result. It never rewrites or removes S3 packs; previously
resolved readers can continue. A failed operation leaves both mappings intact.
The result reports original archive and uncompressed sizes, not the generated
`.tar.zst` download size. Manager requests promotion through an authenticated
transfer endpoint and acknowledges the result after committing its own state.

Whole resources use the same two-step flow under `prepared/file/{uuid}` and
`POST /jobs/files/move`, with `resource/` or `avatar/` as destination. Promotion
switches the verified immutable S3 version in MySQL without uploading it again.
On replacement the old S3 version is retired, not deleted, so already-issued
download links remain usable until they expire. Create and replace have the
same explicit destination preconditions as archive promotion.

## Incoming files (experimental)

`OW_DEDUP_PUBLIC_ARCHIVE_UPLOADS=1` enables the in-development transfer routes
on the separately configured loopback listener `OW_HOT_PUBLIC_LISTEN`; the
private Unix socket keeps only the internal API. `POST /transfer/prepare` registers the signed job
and its size; `GET /transfer/ws/{id}` reports its queue position and readiness;
`POST /transfer/upload` streams a reserved file to the incoming S3 bucket.
The prepare response includes `retry_interval_ms`, derived from the required
queue notification interval; clients use it when reconnecting the WebSocket or
retrying a temporarily unavailable credential renewal. Reconnection uses the
same signed job and does not itself reserve a second place.
The Manager-signed token binds the upload to its operation and target. A queued
promotion retains the original upload's position, allowing it to complete and
free incoming capacity while later uploads wait. `POST /transfer/move` is a
Manager-authenticated endpoint. `POST /transfer/abandon` is also restricted to
Manager: it retires only an inactive job with no queued work, receiving attempt
or live receipt. Its durable tombstone prevents a delayed request from starting
the same upload after Manager removes it. Active or uncertain jobs stay intact.
`POST /transfer/delete` accepts a Manager-authenticated type, path and stable
request ID. It queues deletion in the corresponding archive or resource lane,
returns `202` with `Retry-After` until finished and replays the durable result.
The job binds the current file version or archive generation; a replacement
or creation after admission causes a conflict instead of deleting newer data.
Archive generations are assigned lazily in a separate MySQL table and cascade
away when the archive mapping is replaced or deleted. Packs remain untouched.
For a whole resource the worker first records its immutable version and S3
key as an intent, then deletes that key from S3, and only after S3 confirms
commits the mapping removal and completed job. A lost response or failed
database commit is retried against the same key. Previously retired versions
from earlier replacements are not covered by this operation. If S3 bucket
versioning is enabled, deleting a key may leave older S3 object versions.
All other socket routes remain private. The
reverse proxy must support WebSocket upgrades and expose only intended routes.
The non-deploying template in `config/nginx-dedup-loader.conf.example` shows
the required loopback routing, streaming and separate Manager routes. Set
all placeholders and test the complete nginx configuration before any rollout.
Remove the old broad `/loader/` proxy rather than pointing it at the new socket:
it would expose the unauthenticated private job and incoming-file API. Configure
Manager's `STORAGE_URL` without an old `/loader` suffix. WebSocket pings use the queue's
configured notification interval so an idle queue stays visible to the proxy.

All incoming-queue settings are mandatory; see `config/hot-queue.env.example`.
Archive writes and whole-resource writes use separate worker lanes, so one
lane can progress while the other is waiting or processing. Multiple archive
workers are permitted when their chunk and pack reservations do not overlap. Admission
maintains FIFO inside each lane and a shared file-count and byte limit across
both; the head of one lane may use remaining capacity when the other head does
not fit. Local materialization reserves its expected size against the shared
incoming limit while both lanes download in parallel. The disk reserve is still
checked independently and is not a guaranteed bandwidth reservation.
The incoming bucket must have a different name from the primary bucket, though
both can use the same S3 endpoint. `OW_HOT_QUEUE_UPLOAD_IDLE_SECONDS` bounds an
interval without upload data, rather than the total duration of a slow active
upload. Interrupted attempts are reconciled before their reserved space is
reused. The queue database is bound to its incoming bucket identity to prevent
cleanup against the wrong bucket.

`OW_DEDUP_PUBLIC_IMAGE_UPLOADS=1` additionally enables signed `img` uploads;
it requires `OW_DEDUP_MANAGER_CALLBACKS=1` as well as the archive upload
prerequisites. Signed claims bind the job to its resource/avatar and target
path. Loader enforces the configured image input limit, verifies its incoming
receipt, converts it to lossless WebP subject to the required
`OW_DEDUP_IMAGE_MAX_PIXELS` and `OW_DEDUP_IMAGE_MAX_OUTPUT_BYTES` limits,
and stores the result as an immutable S3 whole-file version. A
separate queued move publishes the prepared version at the signed key.
Resource creation refuses an existing destination; editing a resource or
assigning an avatar can create or replace it atomically. Replaced S3 versions
remain available to existing readers. The input bound is
`OW_HOT_QUEUE_MAX_IMAGE_BYTES`; all three limits must be set explicitly.

Manager can also submit a provider avatar itself, without forwarding file bytes
through the browser. The Loader image switch, callback and private
`/transfer/move` route are required. Manager sends its credential in the
Authorization header and waits for Loader's callback before marking the avatar
as available. An accepted `202` means queued, not published. Browser progress
and full end-to-end behaviour are still being tested; do not deploy yet.
The provider-avatar ticket carries a signed service-priority claim. Manager's
queued publication and deletion operations also receive priority in the worker.
Admitted uploads keep their reservations, while a later operation cannot pass
an earlier operation for the same object.

`OW_DEDUP_MANAGER_CALLBACKS=1` separately enables a retrying sender for
subscribed archive upload outcomes. It signs each notification for Manager,
keeps it pending on timeout or non-2xx response, and only releases the source
and acknowledges after Manager accepts the result. Failed source files remain
available for review until explicitly abandoned and released. The callback
address must use HTTPS or loopback HTTP. A future complete integration must
handle progress and images before enabling this in use.

When enabled, `POST /transfer/move` also accepts the existing Manager form and
checks a Manager-signed bearer grant bound to the operation, job and destination.
For archives it also verifies the destination and replacement mode against the
signed upload's saved claims and queues one stable move ID. It returns 202 while that move is queued/running, 200 with the recorded
result after commit, and 409 on conflict. Manager must retry 202 and ambiguous
transport failures without marking the upload failed. Archive responses contain
`direct_bytes` (exact tar.zst HTTP body length), `torrent_bytes` (sum of stored
sizes of distinct manifest chunks), and `unpacked_bytes` (original logical bytes).
Whole-file responses retain `final_bytes`. This route must only be
reachable by the trusted Manager, separately from the public upload route.

`OW_DEDUP_INCOMING_LIMIT_BYTES` opts into a bounded private receiving area
inside `OW_DEDUP_SOURCE_ROOT`. Archive and whole-file source roots must be the
same when enabled. `PUT /incoming/{uuid}` on the private Unix socket requires a
`Content-Length`; it streams the body to disk, checks its length and reserve,
and returns the relative `source`, size and SHA-256 only after the file and
directory are synchronized. The maximum source size still applies. `GET` on
the same URL recomputes the receipt, for example after a lost response. An ID
cannot overwrite an existing file. Only one receive/inspection runs at once;
unfinished uploads are discarded on restart under an exclusive directory lock.

The returned path can be submitted to the existing job API. Loader compares
the file against its registered size and SHA-256 before processing. After all
jobs using it have completed with durable results, `DELETE /incoming/{id}`
releases the file; queued, running, failed, or result-less jobs prevent release.
An operator may explicitly abandon a failed job with `POST /jobs/{id}/abandon`;
this is idempotent and never applies to queued, running or completed jobs.
The job keeps its failed status and error and reports `abandoned: true`; it
cannot be retried after abandonment. A shared source is releasable only when
every job has either a durable success result or has been explicitly abandoned.
Abandonment does not delete the source or any published object by itself.
The database serializes new submissions against deletion. A tombstone prevents
reuse of a released ID, and a repeated delete safely resumes after interruption;
an identical job submission remains reconcilable after its source is gone.

This is not yet a complete upload workflow: no authenticated public upload
route, automatic release, or Manager callback is connected. The capacity limit
and 4,096-file ceiling prevent unbounded growth. `OW_DEDUP_INCOMING_LIMIT_BYTES`
must remain unset in production until the remaining integration is ready.
If the process stopped after sealing a file but before recording its receipt,
`GET /incoming/{id}` rechecks the file and restores that receipt before the
client submits or releases it.

Required environment variables: `OW_DEDUP_SOCKET`, `OW_DEDUP_SOURCE_ROOT`,
`OW_DEDUP_FILE_SOURCE_ROOT`,
`OW_DEDUP_STAGING_ROOT`, `OW_DEDUP_DATABASE_URL`, `OW_DEDUP_DATABASE_NAME`,
`OW_DEDUP_S3_ENDPOINT`, `OW_DEDUP_S3_BUCKET`, `OW_DEDUP_S3_REGION`,
`OW_DEDUP_S3_ACCESS_KEY`, `OW_DEDUP_S3_SECRET_KEY`. The database name must start
with `ow_dedup_`, and the database must be new or contain this schema. Use
dedicated credentials with access only to that database and dedicated bucket.
The socket parent must be private (0700), especially for stale socket recovery.
`OW_DEDUP_S3_PREFIX` is required as well; explicitly set it to an empty string
to use the bucket root. Set `OW_DEDUP_PUBLIC_ARCHIVE_UPLOADS`,
`OW_DEDUP_PUBLIC_IMAGE_UPLOADS`, and `OW_DEDUP_MANAGER_CALLBACKS` to `0` or `1`.

Configure all limits explicitly: `OW_DEDUP_DISK_RESERVE_BYTES`,
`OW_DEDUP_STAGING_LIMIT_BYTES` (per file), `OW_DEDUP_STAGING_TOTAL_BYTES`
(shared by archive and resource preparation), `OW_DEDUP_MAX_SOURCE_BYTES`,
`OW_DEDUP_MAX_UNPACKED_BYTES`, `OW_DEDUP_PACK_BYTES`,
`OW_DEDUP_LAYOUT_CHECKPOINT_INTERVAL`, `OW_DEDUP_LAYOUT_MAX_CHECKPOINTS`,
`OW_DEDUP_LAYOUT_MAX_BYTES` and `OW_DEDUP_LAYOUT_MAX_RANGE_BYTES`,
`OW_DEDUP_ARCHIVE_WORKERS`, `OW_DEDUP_RESOURCE_WORKERS`, `OW_DEDUP_DB_MAX_CONNECTIONS`,
`OW_DEDUP_PACK_UPLOAD_CONCURRENCY` (1–16), `OW_DEDUP_PACK_UPLOAD_MEMORY_BYTES`,
`OW_DEDUP_RESOURCE_UPLOAD_CONCURRENCY` (1–64), `OW_DEDUP_RESOURCE_UPLOAD_MEMORY_BYTES`,
`OW_DEDUP_CHUNK_MIN_BYTES`, `OW_DEDUP_CHUNK_AVERAGE_BYTES`,
`OW_DEDUP_CHUNK_MAX_BYTES`, `OW_DEDUP_COMPRESSION_LEVEL` (1–3),
`OW_DEDUP_MAX_ARCHIVE_ENTRIES`, `OW_DEDUP_MAX_ZIP_LZMA_DICTIONARY_BYTES`,
`OW_DEDUP_READ_BYTES_PER_SECOND`, `OW_DEDUP_S3_TIMEOUT_SECONDS`,
`OW_DEDUP_PACK_CONFIRM_TIMEOUT_SECONDS`, `OW_DEDUP_PACK_CONFIRM_INTERVAL_SECONDS`,
`OW_DEDUP_CHECKPOINT_MAX_CHUNKS` and `OW_DEDUP_CHECKPOINT_MAX_MANIFEST_BYTES`.
The service refuses to start if a limit is missing. Host cgroup bandwidth
limits may apply on top of the source read ceiling. These safeguards do not replace a filesystem quota, external monitoring,
or a test under real traffic. A separate S3 service must have its own I/O and
memory limits. Reserve checks operate on the staging filesystem, so local S3
data and staging should be on that same filesystem for the reserve to apply.
Archive worker count may not exceed pack-upload concurrency. Each worker gets
`floor(concurrency / archive_workers)` upload slots and the source read rate is
divided between workers. The database pool must have at least the number of
archive workers plus four connections for the supervisor, resource lane and
shared database operations. The pack-upload memory budget must cover
`archive_workers * (2 * floor(concurrency / archive_workers) + 1)` packs:
one assembling pack per worker and an upload and readback buffer per slot.
This limits these buffers, not the process's total memory consumption.
LZMA dictionary memory is separately limited per decoding archive; with multiple
archive workers the maximum aggregate allocation can be the configured limit
times the worker count. ZIP files with a larger declared dictionary are
rejected before the decoder is constructed.
Archive and whole-file lanes claim independent jobs concurrently, but overlapping
logical keys (including move sources and destinations) must wait for one another.
Within the resource lane, up to the configured count of files of at most 8 MiB
can transfer concurrently. Each upload reserves twice its actual file size
from the shared resource-upload budget until its transfer finishes; the budget
must be at least 16 MiB and excludes image conversion and other process memory.
The worker publishes each object only after verification. Larger files use
the existing bounded multipart path and wait for its completion.
The separate database-host disk guard must update `ow_dedup_control.updated_at`
at least every 90 seconds; a stale heartbeat or `disk_paused=1` pauses work.
On storage, an exclusive staging lock lets the Loader remove its own stale
`ow-dedup-<uuid>.spool` files after a crash.

The original file is only opened for reading; it is hashed and then read again
for archive preparation, and
its inode, size and nanosecond modification/change times are checked throughout
ingestion. Chunks are individually compressed; metadata is in MySQL,
frame packs are in S3. Uploads are registered as pending before transmission.
Set `OW_DEDUP_S3_VERIFY_MODE=readback` to read back and hash every pack.
`OW_DEDUP_S3_VERIFY_MODE=checksum`
enables the provider's SHA-256 validation for successful PUTs, with independent
full readback for approximately one randomly selected pack in 16; a failed or
ambiguous PUT is always read back and compared before recovery. Enable this
mode only after confirming the provider rejects wrong SHA-256 checksums. The
`verification_method` column records the method for each newly committed pack;
NULL on older rows means that per-pack method was not recorded. Two packs can
upload concurrently for pack limits up to 16 MiB; larger packs remain serial
to bound memory. S3 PUT and readback timings are sums of request durations and
can exceed elapsed wall time when uploads overlap. Chunk references, manifest,
pack state and job completion are committed in one database transaction.
Preparation is checkpointed in MySQL and in a bounded, fsynced staging file,
so retries and process restarts can reuse already verified packs without
reading the original archive again. The staging file is retained until the job
commits; it is included in the shared staging budget after a restart.

A pack recorded as ready has not been sent and can be reconstructed from the
checkpoint. A pending pack has a potentially ambiguous PUT; Loader checks its
size and SHA-256 in S3, retaining the intent if the outcome is still unknown.
After an uncertain PUT, each attempt makes one bounded read and then postpones
the job for `OW_DEDUP_PACK_CONFIRM_INTERVAL_SECONDS` if S3 cannot be reached.
When S3 reports the pack missing, Loader rebuilds the exact original bytes from
the checkpoint, verifies the frame and pack hashes, and retries the same key.
This explicitly allows overlapping PUTs only for identical bytes belonging to
the same durable intent. Other operations remain fenced by the chunk and pack
reservations. A visible object with an unexpected size or hash is an error and
is not overwritten. Verified packs remain uploaded but unpublished until all
packs and the archive metadata commit together.

Before retrying, Loader records a durable late-PUT guard. An older request may
finish even after the archive is published and later deleted; physical GC must
not delete this pack while that request might recreate it. The guard has no
automatic expiry because a local timeout does not prove that S3 stopped the
request. Thus, if the pack later has no references, it remains in S3 until the
old request is independently known to have ended and the guard is reconciled.
`ow.storage.loader.late_put_guard.orphan_packs` and
`ow.storage.loader.late_put_guard.orphan_bytes` expose the retained amount.
Any future repacking or relocation must respect the same guard before changing
or deleting the original S3 key.
Old unreferenced pending packs are cleaned after a grace period; archive
replacement and deletion update references transactionally. See `migration/README.md` for the
separate whole-file format and migration clients. S3 durability is not a
substitute for a tested independent backup of object data and the MySQL index;
before removing originals, establish and test recovery of both together.

Published packs are reclaimed by archive workers only when all their chunks
have zero references. The worker reserves the pack against writers, checks
active Distributor pins, stores a durable intention and publishes chunk IDs in
bounded batches to an existing NATS JetStream stream. A persisted broker ACK is
required, not consumer ACKs; consumers recheck the database and events may be
delivered more than once. Normal queued work takes priority between batches.
Only after all notices are published does Loader delete the S3 object; only
after S3 confirms deletion are the chunk and pack records removed. If a DELETE
has an uncertain outcome, the reservation is retained and Loader checks the
object; it does not issue overlapping deletions. If the object remains and the
outcome cannot be established, manual reconciliation may be required.

GC must be explicitly configured. Enable it only once all Distributor
instances use read pins and the bucket has been independently verified to be
unversioned: a delete marker on a versioned bucket does not reclaim old data.
The operator must create a JetStream stream covering the configured subject,
and grant the Loader permission to publish to it. See `config/dedup-loader.env.example`.

When a chunk loses its final reference, its pack is enqueued in
`ow_dedup_pack_gc_queue` in the same transaction. This is only a candidate:
chunks may be reused later and the eventual cleanup must recheck references and
reader pins while holding the appropriate pack lock. A resumable one-time scan
finds orphaned packs that predate this queue, in batches configured by
`OW_DEDUP_GC_SCAN_BATCH_SIZE`; it yields between batches to normal work.

The Linux Loader reads ZIP, 7z, RAR, TAR and gzip/XZ/Zstd compressed TAR
through libarchive using the verified source descriptor via /proc/self/fd.
Use UTC for timezone-less input. Only single, unencrypted archives and codecs
supported by the bundled library are accepted. ZIP Deflate64 is unsupported.
The dictionary setting applies specifically to ZIP LZMA. Native decoding is
accounted as one full input pass for the average per-job read budget.
The device cgroup still enforces the shared I/O ceiling.
Regular files, directories and UTF-8 symlinks are stored without following
links. Hard links and device nodes are rejected. Manifests use v4 exclusively.
Run migration/manifest_v4.py before switching the Loader and Distributor.

The dedup service must not run under the legacy Loader unit. Use a dedicated
systemd unit, private runtime directory, read-only access to the source files,
and separate writable staging. Keep the legacy Loader's hold in place during
the migration. Recovery and S3 error tests do not establish that the current
setup provides an independent backup or a production-ready Distributor.
