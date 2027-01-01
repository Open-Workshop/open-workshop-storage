# Storage observability

Loader and Distributor export optional OTLP/HTTP protobuf signals when the
corresponding endpoint is explicitly configured:

- `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`: request and operation traces.
- `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`: counters, histograms and gauges.
- `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT`: application logs, including trace/span IDs
  when the log was emitted inside an instrumented operation.

When any of these endpoints is enabled, `OTEL_RESOURCE_ATTRIBUTES` must specify
nonempty `host.name` and `deployment.environment` values, for example
`host.name=storage,deployment.environment=production`. Use the actual host and
environment for each deployment; startup fails if either is missing. Each
process generates its own `service.instance.id` UUID for all three signals, so
per-instance counters and caches remain distinct even when instances share a
host. A configured `service.instance.id` is intentionally replaced to prevent
several processes inheriting the same ID from a shared environment file.
Also configure `OW_STORAGE_OTEL_EXPORT_TIMEOUT_MS` as a positive integer; it
sets the timeout for each enabled OTLP exporter in milliseconds.

Both services require `OW_STORAGE_SHUTDOWN_GRACE_SECONDS`. On SIGTERM or
Ctrl-C Distributor stops accepting connections, drains active HTTP responses,
and waits for tracked archive preparation even if its client disconnected.
Loader stops accepting connections and claiming jobs, lets current work finish,
flushes prepared archive batches, closes progress WebSockets, and waits for
tracked receive and release operations even if their clients disconnected.
After the service drains, its OTLP providers shut down on a blocking thread.
Allow the service manager enough time for the configured grace period **and**
the exporter shutdown. On expiry, work may be interrupted; Loader's durable
queue recovers interrupted jobs on restart. A forced stop, an unavailable
collector or an expired grace period can still lose telemetry or interrupt a
transfer. Pending work may remain queued for the next start.

When metrics are enabled on Loader, `OW_DEDUP_METRICS_SNAPSHOT_SECONDS` must
also be configured: it controls how often the separate background task reads
queue gauges from MySQL. It does not change processing or queue priorities.
Distributor requires `OW_DISTRIBUTOR_METRICS_SNAPSHOT_SECONDS` when metrics are
enabled: it controls background Moka maintenance so cache estimates remain
current during idle periods without delaying a user request. Both values are
explicitly configured in seconds and must be between 1 and 86400.

## S3 dependencies

Sampled request and job traces include S3 GET, HEAD, PUT and batch-delete client spans for
the primary, hot cache and staging object-store clients. Multipart creation,
part upload, completion, listing and abort use separate client spans for the
Loader's rust-s3 client. They carry the destination host and port, bucket,
and `ow.storage.s3.tier` (`primary`, `hot` or `staging`); they never carry
object keys, upload IDs, signed URLs, credentials or error bodies. A GET span
ends when its response stream completes, fails or is dropped. Its duration
therefore includes time spent waiting for the consumer as well as network
transfer. An interrupted or failed operation has an error outcome. Background
work with no sampled parent is not turned into a standalone S3 transaction.
Metrics remain independent of trace sampling.

Delete spans cover the entire logical stream, which can include multiple S3
requests; they must not be used as an HTTP-request count. Other object-store
operations (including list, copy and bulk ranges)
are delegated unchanged and do not yet emit individual S3 spans. Direct
browser downloads using presigned URLs do not pass through the application,
so this instrumentation cannot report their transfer duration. On an isolated
Elastic APM Server, run the ignored `s3_elastic_mapping` test with
`OW_TEST_OTLP_TRACES_ENDPOINT` pointing to its `/v1/traces` endpoint; the test
prints a trace ID for verifying the stored APM documents and destination fields.

## Collector configurations for review

`config/otel-collector-storage.fragment.yaml` is a merge fragment for the
storage-host `otelcol-contrib` configuration: it adds a loopback OTLP/HTTP
receiver, sends traces through the existing APM exporter, sends metrics through
Elasticsearch's OTLP endpoint, and sends ECS-formatted logs through the
Elasticsearch bulk exporter. It references the existing `memory_limiter`,
`batch`, and `otlphttp/nginx` components. Do not use the fragment as a complete
replacement for the host configuration.

At the time of the read-only inspection, storage's existing collector listened
for nginx OTLP/gRPC on `127.0.0.1:14319`; port `14320` was free. Its existing
`14318` tunnel accepted the traces path but did not expose metrics or logs. Its
existing Elastic API key was limited to the host-metrics data stream and could
not write the new application data streams. The fragment therefore requires
explicitly configured `OW_STORAGE_OTEL_LISTEN`, `OW_ELASTIC_OTLP_BASE_URL`,
`OW_ELASTIC_URL`, `OW_ELASTIC_METRICS_API_KEY`, `OW_ELASTIC_LOGS_API_KEY`, and
`OW_STORAGE_OTEL_HISTOGRAM_STALENESS` (for example `15m`, longer than the
application metrics export interval).
The host-specific base URLs must be confirmed again before installation.

Some Elastic versions reject cumulative histograms. The fragment converts only
histograms to delta temporality; monotonic counters remain cumulative. The
conversion keeps per-series state, so each application instance must consistently
send metrics to the same collector. On collector restart the first observed
sample can be dropped, depending on the metric start time; do not treat a gap as
zero activity. Set the staleness interval long enough to cover missed exports.
For multiple collectors, use a stable instance-to-collector routing strategy.

Use separate, narrowly scoped Elastic API keys. The metrics key needs
`auto_configure` and `create_doc` for `metrics-ow_storage.otel-*`; the logs key
needs those privileges for `logs-ow_storage-*`. The `logs-*` data stream
template and Kibana's log-source configuration must include the resulting log
stream. The exact mappings and log/trace links must be verified against the
deployed Elastic version; a valid collector config alone does not prove that
Kibana's APM log tab can find the events. ECS exporter mapping is used here for
the top-level `trace.id`, `span.id` and `service.name` fields expected by the
existing APM views.

`config/otel-collector-base.example.yaml` is a standalone candidate for Website,
Access and Manager logs on base, with its own explicitly configured receiver, memory
limit and batch settings. The base host's current collector setup and free port
were not available for inspection; check those before deciding whether to merge
the pipeline into an existing collector. Its logs key needs the same index
privileges for `logs-ow_base-*`. Keep both receivers on loopback or use an
authenticated encrypted connection. These files are preparation only and do not
install or restart anything.

For an offline pipeline check, run the matching collector version against the
local HTTP stub (no running Elasticsearch or credentials required):

```sh
python3 -m pip install -r tests/integration/observability/requirements.txt
OTELCOL_TEST_BINARY=/path/to/otelcol-contrib \
  python3 tests/integration/observability/collector_pipeline.py -v
```

This verifies the actual collector routing for all three storage signals and
the ECS `trace.id`, `span.id`, `service.name` and target index in exported logs
for both configurations. It also checks the configured metrics dataset, API
key header, and the histogram and counter temporalities after conversion. The
stub does not model Elasticsearch index templates, privileges,
retention or Kibana's log-source settings; those still need a real deployment
check.

A separate local test against Elasticsearch, Kibana and APM Server 9.5.7
accepted synthetic OTLP traces, logs and metrics through the storage collector
fragment. The matching test log was visible in the trace's Logs tab. This
confirms the signal mapping on that test stack; it does not establish that the
production version, API-key privileges or log-source settings match it, nor
does it replace an end-to-end test of the deployed applications.

Use signal-specific URLs provided by a trusted collector. The collector must
have matching traces, metrics and logs receivers and pipelines to Elastic;
enabling a URL in an application does not configure the collector. Keep
authentication in the collector or the appropriate OTLP environment variables,
not in committed configuration. OTel logs support depends on the deployed
Elastic intake and version. If journal logs already reach Elastic, avoid
ingesting the same application logs twice. Console logging remains enabled.

Website, Access and Manager use the same `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` for
application log export. Their existing trace endpoint configuration remains
separate. Their logging bridge excludes exporter/HTTP-library diagnostics to
prevent recursive logging; those diagnostics remain in ordinary process logs.

## Correlation

Authenticated upload requests, Loader operations and Manager callbacks use the
canonical UUID attribute `ow.storage.job.id`. A batch commit has an array
`ow.storage.job.ids`; its operation is separate because a batch can contain
multiple independent uploads. The Manager callback is an actual HTTP client
span and transmits W3C trace context. Browser transfers, queued work and
callbacks do not pretend to be one synchronous request: search the job ID to
find their separate operations. No JWT, query string, or request body is added
by the Storage tracing middleware.

Promotion of a prepared upload has its own durable queue ID. Worker spans for
that step retain the original upload UUID in `ow.storage.job.id`, and expose
the distinct internal queue UUID in `ow.storage.queue_job.id`. For non-promotion
worker operations the two IDs are identical. These IDs are span attributes,
not metric labels.

Each claimed Loader job has a `Storage: process job attempt` trace. Restoring
a queued upload, preparation and publication appear inside it, and job start,
failure and completion logs carry the same trace context. An archive attempt
can finish after preparation while its durable commit happens later in a
separate `Storage: commit archive batch` trace. The batch has
`ow.storage.job.ids`; neither it nor its individual fallback retries are made
children of an unrelated job. An attempt can include time spent waiting for a
batch or a retry delay, so its duration is not CPU time. A retry creates a new
attempt trace with the same job ID.

Download server spans include `ow.storage.type`, `ow.owner.type`, `ow.owner.id`
and `ow.resource.id` when a documented logical path identifies them, including
HEAD, redirects and errors. They identify the requested target and do not by
themselves establish that it exists or access was authorized. The transfer
child retains the same identifiers.
Loader job spans use the same fields for a known destination. For a temporary
upload, they use its matching Manager upload target when available and add
`ow.storage.identity.source=upload_target`: this is the intended destination,
not evidence that the object has been published. A temporary job without a
matching target does not invent an owner. In Elastic these custom fields appear
under normalized `labels.ow_*` names, depending on the intake mapping.

## Metrics

Counters count attempts since process startup. Graph rates or interval deltas,
handling process restarts; do not sum cumulative samples as independent events.
Metrics have no job IDs or object keys as labels and do not depend on tracing
sampling.
Duration histograms are recorded in milliseconds, so the standard histogram
buckets retain useful resolution for sub-second requests.
Loader queue and admission gauges describe shared database state, as do the
Distributor hot-cache reservation gauges. If several instances observe the
same database, do not add their copies together: select one fresh observer or
use a maximum per state among fresh reports. In contrast, the Moka cache gauges
are per process.

| Metric | Meaning |
| --- | --- |
| `ow.storage.s3.reads`, `ow.storage.s3.read.bytes`, `ow.storage.s3.read.duration` | Range-read attempts, successful bytes and duration, split by `operation` (`archive`, `resource`, `blurhash`), `source` (`hot`, `primary`) and `outcome`. Successful byte shares measure bytes read by Distributor, not the percentage of user requests. |
| `ow.storage.hot_cache.bytes`, `ow.storage.hot_cache.packs` | Reserved pack bytes and counts by `live`, `pending`, `deleting`; these are ledger reservations, not an independent S3 inventory. |
| `ow.storage.hot_cache.capacity` | Configured hot-cache capacity. The cache worker reports the gauge at its configured flush interval. |
| `ow.storage.hot_cache.queue`, `ow.storage.hot_cache.index.entries` | Pending writer events and live in-memory placements sampled at the flush interval. The writer updates one catalogue in place. |
| `ow.storage.hot_cache.index.duration` | Histogram in ms by `kind` (`load`, `publish`, `retire`) and `outcome`. Load includes MyS`L. Publish measures applying a committed batch. Retire includes querying the affected keys. |
| `ow.storage.shared_ranges.bytes` | Completed cache payload bytes and limit (`kind=cached/capacity`). Excludes metadata and buffers retained by active readers. |
| `ow.storage.hot_cache.promotion_reads` | Whether an Available event still finds the completed range when processed (`kind=hit/miss`). A miss skips promotion. |
| `ow.storage.read_ahead.resident` | Completed bytes held by active read-ahead groups. A shared buffer can serve several groups. Do not sum this with shared cache bytes to estimate RSS. |
| `ow.storage.distributor.unavailable` | HTTP 503 responses from deduplicated archives, resources and BlurHash by bounded `reason`. Excludes stream errors after HTTP headers and errors generated by a proxy. |
| `ow.storage.hot_cache.events.dropped` | Popularity, hit or invalidation events not accepted by the bounded bookkeeping queue. |
| `ow.storage.resource.deliveries` | Responses served from hot storage or redirected to S3. A redirect is not proof of a completed client download. |
| `ow.blurhash.images` | Unique content outcomes per completed batch: local, Redis, computed or failed. Repeated content in a batch is counted once. |
| `ow.blurhash.requests`, `ow.blurhash.request.duration` | Completed batches, split into computed, failed without a successful computation, all cached, or empty. `computed` means at least one hash was computed and the response waited for the batch. |
| `ow.blurhash.local_cache.entries`, `ow.blurhash.local_cache.capacity` | Estimated per-process Moka entry count and configured entry limit. Collected independently of requests and trace sampling. |
| `ow.blurhash.local_cache.bytes`, `ow.blurhash.local_cache.max_bytes` | Estimated per-process Moka weight and configured byte budget, not the process's actual RSS. Collected even while idle. |
| `ow.storage.loader.claims` | Claimed job attempts by operation, including retries. |
| `ow.storage.loader.queue.jobs` | Current durable worker queue depth by `queued` or `running` state. |
| `ow.storage.loader.hot_queue.files`, `ow.storage.loader.hot_queue.bytes` | Incoming upload tickets and their requested sizes, by `waiting`, `reserved` or `stored` state. Waiting bytes are not reserved in S3. |
| `ow.storage.loader.hot_queue.max_files`, `ow.storage.loader.hot_queue.max_bytes` | Configured limits applying to the combined `reserved` and `stored` states. |
| `ow.storage.loader.prepared`, `ow.storage.loader.source.bytes`, `ow.storage.loader.staged.bytes`, `ow.storage.loader.prepare.duration` | Completed archive preparation attempts. Staged bytes are not committed physical S3 bytes and retries can be counted again. |
| `ow.storage.loader.callbacks` | Delivery attempts by outcome. `success` confirms a recorded result, `pending` awaits promotion and `error` indicates a failed delivery attempt. |

The existing BlurHash dashboard uses trace attributes. The cache-and-generate
span retains its name, but unique-image semantics changed: the new implementation
deduplicates by content digest rather than by file path. Check saved filters
and use the new counters for unsampled interval statistics. Cache size
and capacity are per process; do not treat the sum of per-process limits as a
single shared Redis cache limit. Moka reports entry count and weight as estimates
and may update them asynchronously. The
per-archive S3 timing columns in `ow_dedup_ingest_metrics` are zero for batch
commits; shared timings are recorded in `ow_dedup_batches`.

## Kibana dashboard

`config/kibana-storage-dashboard.ndjson` is an optional Saved Objects import
for the Loader queues, hot S3 cache, range reads and Manager callbacks. It is
generated by `python scripts/build_storage_dashboard.py`. Its hourly gauges use
the maximum of the most recent sample per observer and state to avoid adding
multiple copies of the same shared database state. Recently stopped observers
can still affect the current hour; multiple independent databases require
separate filters. Queue utilization counts only `reserved` and `stored`, not
`waiting`; hot-cache utilization includes `live`, `pending` and `deleting`
reservations. Counter increases are approximate, and an empty error chart does
not distinguish no errors from missing telemetry. The overview intentionally
does not interpret S3 redirects as completed downloads.

For a disposable local Elasticsearch/Kibana pair, install
`tests/integration/observability/requirements.txt` and run
`python tests/integration/observability/storage_dashboard.py --elasticsearch http://127.0.0.1:19232 --kibana http://127.0.0.1:15613`.
It **writes synthetic metrics and imports a dashboard**; do not point it at a
working cluster. It checks the ES|QL queries, duplicate observer handling,
missing metrics and the Saved Objects import. Kibana rendering should also be
checked after changes to the saved-object format.

`config/kibana-blurhash-dashboard.ndjson` is an optional Saved Objects import
for the unsampled Distributor metrics. Import it from **Stack Management →
Saved Objects** after configuring the storage metrics pipeline; it is not
installed by the application or collector. It was exported and re-imported with
Kibana and Elasticsearch 9.5.7 using `otelcol-contrib` 0.140.1. The target
deployment's Kibana version, ES|QL time-series support and permissions must be
checked independently before import; older versions may not support it.

The dashboard uses hourly buckets, including the incomplete current hour. Its
100% chart compares successful unique-image outcomes; failures are excluded.
The requests chart distinguishes batches that waited for at least one
computation from fully cached, failed and empty batches. `INCREASE` can
extrapolate at bucket boundaries and after gaps, so interval counts are
approximate; do not treat them as billing or exact totals. Histogram percentiles
are estimates. Local cache gauges are summed across processes and describe Moka
estimates and configured limits, not Redis memory or total process RSS. The
hourly sum includes every instance that reported in that hour, including one
that later stopped; a restart within the hour can therefore temporarily make
the sum larger than the current live cache. Search and filtering follow the
dashboard's selected time range.

Resource requests redirected directly to S3 leave Distributor before the
download happens. Neither duration nor bytes received by the browser are
available from that Distributor trace. For proxied streams,
`ow.transfer.bytes_sent` measures bytes yielded to the HTTP server on the
Storage-to-Nginx leg, not bytes acknowledged by the client.
