# Open Workshop Storage

Rust rewrite of the Open Workshop storage services, with the original split preserved:

- `distributor` serves stored files and BlurHash metadata
- `loader` handles uploads, transfer jobs, repacks, moves, and websocket progress

Both binaries share the same environment-variable configuration and the same storage layout on disk.

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md) for the architecture and checks and [AGENTS.md](AGENTS.md) for project rules. The in-progress deduplicated archive reader is described in [docs/DEDUP_DISTRIBUTOR.md](docs/DEDUP_DISTRIBUTOR.md).

## Requirements

- Rust toolchain with `cargo`
- CMake, Clang and development packages for the bundled libarchive
- Environment variables documented in `docs/CONFIGURATION.md`

Ubuntu / Debian:

```bash
sudo apt update
sudo apt install -y cargo rustc cmake pkg-config libclang-dev zlib1g-dev libbz2-dev liblzma-dev libzstd-dev liblz4-dev libssl-dev libxml2-dev libacl1-dev
```

## Setup

Set at least:

- `MAIN_DIR`
- `MANAGER_URL`
- `ACCESS_SERVICE_URL`
- `TRANSFER_JWT_SECRET`
- token hashes for `DELETE_FILE` and `UPLOAD_FILE`

Generate token pairs with:

```bash
cargo run --bin token_gen
```

## Build

```bash
cargo check
cargo test
cargo build --release --features dedup-storage
```

## Run

Distributor:

```bash
OPEN_WORKSHOP_HOST=127.0.0.1 OPEN_WORKSHOP_PORT=8000 OW_DISTRIBUTOR_DEDUP_ENABLED=1 cargo run --features dedup-storage --bin distributor
```

Loader:

```bash
cargo run --features dedup-storage --bin loader
```

Both services require additional explicit configuration; see
[Distributor](docs/DEDUP_DISTRIBUTOR.md) and [Loader](docs/DEDUP_LOADER.md).
The new storage integration is not yet ready for deployment.

For systemd deployment, see [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md).

## Convenience Commands

```bash
make check
make test
make fmt
make lint
make run-distributor
make run-loader
```

## API

Main routes:

- Distributor: `GET /`, `GET /redoc/`, `GET /healthz`, `GET /openapi.json`, `POST /blurhashes`, `GET|HEAD /download/:storage_type/*path`
- Loader: `GET /`, `GET /redoc/`, `GET /healthz`, `GET /openapi.json`, `POST /upload`, `DELETE /delete`, `GET|POST /transfer/start`, `POST /transfer/upload`, `WS /transfer/ws/:job_id`, `POST /transfer/repack`, `POST /transfer/move`

## Notes

- Loader streams ZIP, 7z, RAR, TAR, TAR.GZ, TAR.XZ and TAR.ZST through libarchive.
- Image uploads are normalized to WebP
- Transfer downloads still validate access through the access service
- Configuration is provided through environment variables; see `docs/CONFIGURATION.md`
