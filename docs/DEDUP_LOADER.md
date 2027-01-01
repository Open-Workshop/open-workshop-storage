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

### Size of a selection

Manager authorizes the caller and signs the ordered list of current object keys
for the internal [sizes operation](API.md). The Loader MySQL account needs
`CREATE TEMPORARY TABLES`. Both InnoDB work tables are connection-local and
the connection closes after use. No permanent schema changes or S3 reads are
needed. The result measures unique payload bytes, excluding pack padding,
manifests, replicas and indexes.

Within one repeatable-read snapshot, sum whole JARs once per digest and size.
For archives use the union of compressed chunk IDs. When more than 64 archives
make up a majority, scan excluded manifests instead. Count each digest once per
excluded manifest and include the chunk if its total reference count exceeds
that number. This retains chunks shared with a selected archive. A new upload
or replacement has a new object key. Identical selections share a calculation
and successful results are cached for five minutes. Two calculations may run
concurrently per Loader.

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

An archive is prepared under `prepared/archive/{uuid}`. Private clients publish
it with `POST /jobs/archive/move` on the Unix socket. Send `source`,
`object_key` and an optional stable `request_id`. The destination must be
a new `archive/` key. Loader serializes writes to overlapping keys, locks
the source chunks and packs, and moves the manifest and analysis metadata
in one transaction. A collision leaves both mappings intact. Manager
publishes each upload to its own key and switches the build reference only
after checking the prior reference and the successful move result.
A JAR retains its original bytes at a new `jar/mods/` key.

Whole resources use the same two-step flow under `prepared/file/{uuid}` and
`POST /jobs/files/move`, with `resource/` or `avatar/` as destination. Promotion
switches the verified immutable S3 version in MySQL without uploading it again.
On replacement the old S3 version is retired, not deleted, so already-issued
download links remain usable until they expire. Only image resources and avatars can update an occupied destination.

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
For build archives and JARs, a WebSocket queue event with status `ready`
includes `parts`, ordered by part number. Each item contains an exclusive
byte offset `end` and the lowercase hex `sha256` of just that part. Verify
the corresponding slices of the selected file before sending a suffix.
Send `POST /transfer/upload?offset=N` with the signed query parameters and
a body of exactly `original_size - N` bytes. Start at offset 0. Only
the latest saved offset for this job and binding is accepted. A stale
offset returns HTTP 409. Refresh the queue status before retrying. A client
without an offset uses the single-request protocol. Avatars and images
do not participate in archive resumption.

Loader may read one part ahead while waiting for the current staging PUT
and checkpoint (up to 8 MiB extra per active receiver, disabled for larger
part sizes). Writes remain sequential. Only acknowledged parts count toward
the resume offset, even if the next read fails or the client disconnects.

Each non-final full part is recorded in `ow_hot_parts` after the incoming
bucket acknowledges it. The multipart ID, ETags and incremental digest
state stay within Loader. The primary bucket receives no partial writes.
The queue can issue a receipt and enqueue work only after the declared
length, multipart completion and final object size have been verified.
An active transfer holds its reservation. An interrupted transfer retains
confirmed parts for 24 hours after the last checkpoint. The usual recovery
loop aborts stale multipart uploads, then removes the attempt and its
checkpoint rows. `POST /transfer/progress` requires a job-specific Manager
grant with operation `progress`. It returns confirmed bytes, total size,
state, and the remaining retention time in seconds for paused uploads.
The optional work object reports the phase, attempt, and elapsed seconds
since the accepted job entered the queue, including retries. Restoring and
checking count source bytes. Unpacking and JAR inspection count decoded bytes
and completed regular files, which have no compressed-size denominator.
For deduplicated archives, storing reports verified_bytes / write_bytes
after the final chunk lookup. The total counts new compressed frames once,
including recovered packs. Shared packs charge each frame to the same job
as new_stored_bytes. Fully reused archives have no write phase. The meter
advances only after pack verification, before the final metadata commit.
Queued retries may report verified bytes without a total for a single job.
Live counters exist only for the active attempt. Polling does not walk
manifests, persist counters, or expose another upload's metrics.
Reading progress does not extend retention. Loader alone applies the
resume window (RESUME_SECONDS) using the queue database clock, including
the final check before accepting a suffix. Neither the admission ticket
lifetime nor the Manager credential lifetime defines this deadline.

`POST /transfer/cancel` requires a separate `cancel` grant for the same
`job_id`. The receiver excludes concurrent writes before aborting the
incoming multipart upload and retiring its ticket permanently. A repeated
cancellation is safe. Active transfers and accepted jobs return HTTP 409.
An uncertain result returns HTTP 503. Keep the Manager row for retry.

Progress distinguishes `queued`, `processing` and `finalizing` after
receipt. Confirmed bytes measure transfer only. Only Manager can confirm
that the file was attached to the build. An older reservation that has no
job blocks work only on its own key. Admission limits on temporary space
and the chunk and pack locks acquired during commit are independent.

On first startup Loader creates the empty checkpoint table in the queue DB.
Verify the foreign key to `ow_hot_uploads` and run the isolated
`hot_receive` test against an empty queue and temporary bucket. To roll
back, stop new admissions, drain completed work and let paused transfers
finish or expire before restoring the previous binaries. Confirm
`SELECT COUNT(*) FROM ow_hot_parts` is zero before dropping that table.
Never drop the table while a multipart transfer is outstanding.

The Manager-signed token binds the upload to a job and its target. A queued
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
away when the archive mapping is deleted. Packs remain untouched.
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

### Animated images

Loader detects GIF and WebP by content and publishes one lossless WebP at
the existing signed destination. The built-in libwebp encoder uses the
equivalent of `gif2webp -min_size -m 4 -q 75`. Quality controls compression
effort in this mode. The server needs no external converter. A lossless
WebP can be larger than its GIF source.

The worker composites each GIF frame using its offset, palette, transparency
and disposal method. Browser-compatible playback maps 0 and 10 ms GIF delays
to 100 ms. GIF repeats count extra plays, capped at 65,535 total plays in
WebP. Zero in the loop extension means infinite playback. Consecutive identical
frames may merge. A still GIF becomes a still WebP. Embedded application
metadata is not retained.

GIF and animated WebP must fit both the configured image limits and a canvas
of at most 2,097,152 pixels, 512 frames and 200,000,000 full-canvas pixels
across all frames. These bounds apply before pixel decoding. A rejected
animation is never published as a partial sequence. The output byte limit
is checked after libwebp assembles the file, before staging. Allow memory
for encoded data as well as canvas buffers per resource worker.

Run `cargo test --locked --all-features --lib worker::images -- --include-ignored`
for all 4,096 generated animations, including a second pass through WebP.
The regular suite uses 32 cases. The queue tests matching `image_preparation_`
also need an isolated MySQL database as described in the
[integration instructions](../tests/integration/loader/dedup/README.md).

### Manager callbacks and publication

`OW_DEDUP_MANAGER_CALLBACKS=1` separately enables a retrying sender for
subscribed archive and image upload outcomes over HTTPS or loopback HTTP.
Completion wakes the sender after commit. The sender reads outstanding rows
through `pending_delivery`, with periodic polling as a recovery path.

* HTTP 200 confirms a durable result, including a recorded failure. Loader
  can acknowledge this attempt and release the successful upload source.
* HTTP 202 with a positive `Retry-After` in seconds means a move is pending.
  Loader retains the source and records the next delivery time in MySQL
  using UTC. The deadline survives restarts. Unrelated jobs can continue.
* Transport errors, malformed replies and other HTTP statuses leave the
  event pending. A valid retry delay overrides the fallback poll interval.

Metrics distinguish `pending`, `success` and `error` for callback deliveries.
Follow the [coordinated upgrade procedure](../migration/README.md#loader-queue-and-manager-callbacks)
before changing either service.

When enabled, `POST /transfer/move` also accepts the existing Manager form and
checks a Manager-signed bearer grant bound to the operation, job and destination.
For archives it verifies the destination against the saved signed claims and queues one stable move ID. It returns 202 while that move is queued/running, 200 with the recorded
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
divided between workers. Set `OW_DEDUP_DB_MAX_CONNECTIONS` to at least
`archive_workers + resource_workers + 3` for both supervisors and shared
operations. Add one connection when pack GC is enabled. The pack-upload memory budget must cover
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
reading the original archive again. The shared staging budget includes
retained files after a restart.

An early deduplication lookup is only a hint. Before writing any new packs,
Loader checks every omitted frame under the chunk and pack reservations.
If GC has reclaimed a frame, Loader can use a copy staged by a batch peer.
Otherwise it isolates the affected jobs, releases only unstarted reservations
and retries preparation from the original. It records the original SHA-256
and length and removes the invalid checkpoint in one transaction. A changed
source fails the job. A pending S3 operation always retains its checkpoint.
Keep private ingest sources available until terminal job status.

The queue initializer creates the empty `ow_dedup_restage_sources` table on
upgrade. Existing jobs and manifests require no rewrite. Before rolling back,
stop submissions, let affected jobs finish and check that
`SELECT COUNT(*) FROM ow_dedup_restage_sources` returns zero. Investigate any
remaining entries before starting an older binary, which cannot enforce their
source checks. With Loader stopped the empty table can be dropped.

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
Old unreferenced pending packs are cleaned after a grace period. Archive
publication and deletion update references transactionally. See `migration/README.md` for the
separate whole-file format and migration clients. S3 durability is not a
substitute for a tested independent backup of object data and the MySQL index;
before removing originals, establish and test recovery of both together.

A dedicated GC worker reclaims published packs independently of archive
processing. It reads the highest chunk reference count per pack through
`by_pack_refs` and only considers packs with no live chunks. The worker
reserves the pack against writers, rechecks references, checks
active Distributor pins, stores a durable intention and publishes chunk IDs in
bounded batches to an existing NATS JetStream stream. A persisted broker ACK is
required, not consumer ACKs; consumers recheck the database and events may be
delivered more than once. Each batch yields before the next GC step.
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
