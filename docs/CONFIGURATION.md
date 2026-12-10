# Configuration

The application reads configuration directly from environment variables. There is no Python config file
anymore.

## Core Settings

The shared settings must be specified explicitly. Start with
`config/common.env.example`, then add the applicable service-specific examples.
Values in example files are deployment choices, not compiled-in defaults.

| Env var | Required | Description |
| --- | --- | --- |
| `RUST_LOG` | yes | Logging filter for the service. |
| `MAIN_DIR`, `MANAGER_URL`, `ACCESS_SERVICE_URL` | yes | State directory and service addresses. |
| `REDIS_PREFIX` | yes | Redis key prefix. |
| `TRANSFER_CALLBACK_TTL_SECONDS`, `TRANSFER_CALLBACK_TIMEOUT_SECONDS` | yes when callbacks are enabled | Token lifetime and callback timeout in seconds. The timeout must be 1–60 seconds. |
| `TRANSFER_UPLOAD_CONCURRENCY`, `TRANSFER_DOWNLOAD_CONCURRENCY`, `TRANSFER_REPACK_CONCURRENCY` | yes | Positive transfer concurrency settings. |
| `ACCESS_SERVICE_TIMEOUT_SECONDS` | yes | Positive access-service timeout. |
| `BLURHASH_COMPUTE_CONCURRENCY` | yes | Maximum concurrent BlurHash computations. |
| `BLURHASH_METADATA_CONCURRENCY`, `BLURHASH_MAX_IMAGES`, `BLURHASH_MAX_DECODED_PIXELS` | yes | Metadata concurrency, batch size and decoded image limit. |
| `BLURHASH_CACHE_SIZE`, `BLURHASH_CACHE_MAX_BYTES` | yes | Local cache limits; zero disables the cache. |
| `BLURHASH_CACHE_TTL_SECONDS` | yes | Positive Redis cache expiry in seconds. |
| `CLEANUP_INTERVAL_SECONDS`, `JOB_TTL_SECONDS` | yes | Positive cleanup settings. |
| `BLURHASH_COMPONENTS_X`, `BLURHASH_COMPONENTS_Y` | yes, Distributor | Horizontal and vertical component counts, 1–9. |
| `BLURHASH_MAX_DIMENSION` | yes, Distributor | Maximum decoded image dimension, 1–16384. |
| `TRANSFER_JWT_SECRET` | yes for public uploads or callbacks | Shared secret for transfer JWTs. |
| `REDIS_URL`, `BLURHASH_REDIS_URL` | optional | Redis endpoints; when absent, the local BlurHash cache can still operate. |
| `MANAGER_TRANSFER_CALLBACK_URL` | optional | If omitted, the callback path is derived from the configured `MANAGER_URL`. |

Local BlurHash hits are reported to Redis in bounded background batches.
The reporting queue, batching, hit cap, interval and timeout are explicitly
set by the `BLURHASH_REPORT_*` variables in `config/common.env.example`. Redis updates LFU frequency, restores a missing value, and renews
its TTL when less than half remains. Reporting is best-effort: full queues,
per-key bursts beyond the configured hit cap, and Redis failures drop notifications
instead of delaying requests. With no Redis configured the local cache works
independently. Request spans contain aggregated reporting counters.

### Service Ownership

- Distributor service: `MAIN_DIR`, `ACCESS_SERVICE_URL`, `ACCESS_SERVICE_TIMEOUT_SECONDS`, `BLURHASH_CACHE_SIZE`, `BLURHASH_CACHE_TTL_SECONDS`, `REDIS_URL`, `REDIS_PREFIX` when using shared BlurHash cache. Keep `BLURHASH_CACHE_SIZE` conservative unless you have a small number of hot images or plenty of per-worker memory headroom.
- Loader service: `MAIN_DIR`, `MANAGER_URL`, `TRANSFER_JWT_SECRET`, `REDIS_*`, `TRANSFER_*`, cleanup settings, and internal tokens

## Cleanup Settings

| Env var | Default | Description |
| --- | --- | --- |
| `CLEANUP_INTERVAL_SECONDS` | `60` | How often cleanup loop scans inactive jobs |
| `JOB_TTL_SECONDS` | `10800` | How long an inactive job can remain before cleanup removes it |

## Token Settings

| Env var | Used by | Description |
| --- | --- | --- |
| `DELETE_FILE` | Manager -> storage | Secret used by `/delete` |
| `UPLOAD_FILE` | Manager -> storage | Secret used by `/upload` |
| `STORAGE_MANAGE_TOKEN` | Manager -> storage | Secret used by `/transfer/repack` and `/transfer/move` |

Incoming form tokens are validated with bcrypt in the storage service.

## Token Generation

Use:

```bash
cargo run --bin token_gen
```

This helper prints generated token pairs. Review the output carefully and place the hashes into the
corresponding environment variables.

## Logging

The Rust binaries use `tracing_subscriber` with the default environment filter.

| Env var | Description |
| --- | --- |
| `RUST_LOG` | Controls log verbosity, for example `info`, `debug`, or `open_workshop_storage=debug,hyper=warn` |
| `RUST_BACKTRACE` | Enables backtraces on panics when set to `1` |

## Filesystem Expectations

The service writes under `MAIN_DIR`:

- `archive/`
- `resource/`
- `avatar/`
- `temp/`

Ensure the process user can create directories, write files, and remove old job directories.

Redis is optional for tests and local development, but it is the recommended backend for production and any
multi-worker loader deployment.

## Required External Dependency

`7z` must be available in `PATH`.

Ubuntu / Debian:

```bash
sudo apt install -y p7zip-full
```

## Minimal Example

```bash
export MAIN_DIR=storage
export MANAGER_URL=http://127.0.0.1:7776
export ACCESS_SERVICE_URL=http://127.0.0.1:7777
export MANAGER_TRANSFER_CALLBACK_URL=
export TRANSFER_JWT_SECRET=replace-me
export REDIS_URL=redis://127.0.0.1:6379/0
export REDIS_PREFIX=open-workshop-storage
export TRANSFER_CALLBACK_TTL_SECONDS=600
export TRANSFER_MAX_BYTES=0
export TRANSFER_MAX_UNPACKED_BYTES=0
export TRANSFER_UPLOAD_CONCURRENCY=8
export TRANSFER_DOWNLOAD_CONCURRENCY=16
export TRANSFER_REPACK_CONCURRENCY=8
export TRANSFER_UPLOAD_TIMEOUT_SECONDS=3600
export TRANSFER_DOWNLOAD_TIMEOUT_SECONDS=3600
export TRANSFER_CALLBACK_TIMEOUT_SECONDS=30
export SEVEN_ZIP_TIMEOUT_SECONDS=3600
export SEVEN_ZIP_IDLE_TIMEOUT_SECONDS=60
export ACCESS_SERVICE_TIMEOUT_SECONDS=30
export BLURHASH_CACHE_SIZE=4096
export BLURHASH_CACHE_TTL_SECONDS=604800
export CLEANUP_INTERVAL_SECONDS=60
export JOB_TTL_SECONDS=10800
export DELETE_FILE=replace-with-bcrypt-hash
export UPLOAD_FILE=replace-with-bcrypt-hash
export STORAGE_MANAGE_TOKEN=replace-with-bcrypt-hash
```
