# Local dedup storage experiment

This is a development-only harness. It does **not** modify the production loader,
migrate the server or claim to implement the durable production queue.

It reads verified ZIP samples, prepares per-file FastCDC chunks with the
feature-gated Rust helper, puts new Zstd frames into immutable S3 packs, records
locations/manifests/reference links in local MySQL and verifies recovered
contents using S3 range reads. No server-side Desync work is performed.

Requires local WSL dev services and a Python virtual environment containing
boto3, PyMySQL, msgpack and zstandard.
Source the credentials saved outside the repository.

```sh
set -a
. "$HOME/.config/ow-storage-dev/credentials.env"
set +a
CARGO_TARGET_DIR="$HOME/ow-storage-build.1sKT2RO5/target" \
  cargo build --features dedup-experimental --bin dedup_prepare_local
"$HOME/.local/share/ow-storage-dev/venv/bin/python" experiments/dedup_local.py \
  --sample "/mnt/c/Users/miskl/Downloads/OW-dedup-sample-no-ARK" \
  --worker "$HOME/ow-storage-build.1sKT2RO5/target/debug/dedup_prepare_local" \
  --count 3
```

The harness refuses non-local endpoints and non-development database/bucket
names, serializes writers using a database advisory lock, and imposes input and
disk space limits. Individual archive errors are reported and do not silently
count as success. A DB failure after upload may leave an orphan S3 pack. It
can export a local .tar.zst for verification, but does not implement production
distribution, garbage collection, a durable queue, or unsafe automatic cleanup. No production format or chunking settings are final.

New chunks default to Zstd level 1; pass `--compression-level 2` or `3` to
compare. Reused chunks retain their original compression. `ow_storage_opt_dev`
contains a compact read-only copy of metadata; no writes to that database are
performed by the harness. The production-mode Loader has a separate schema
and must not reuse either experimental database.

Export an imported archive without decompressing or recompressing its blocks:

```sh
"$HOME/.local/share/ow-storage-dev/venv/bin/python" experiments/dedup_local.py \
  --sample "/mnt/c/Users/miskl/Downloads/OW-dedup-sample-no-ARK" \
  --worker "$HOME/ow-storage-build.1sKT2RO5/target/debug/dedup_prepare_local" \
  --export-key game/5/mod/75744 --output /tmp/ow-75744.tar.zst
```

The export merges consecutive frames within each file into S3 range reads,
bounded to 4 MiB; it does not yet perform popularity-driven repacking.

To process the complete downloaded sample, set `--count 1892`. Previously
imported archives with matching source checksums are skipped on restart. Results
are JSON lines; the run ends with a failure status if any archive failed.

To report local corpus progress and compare with the stored Desync baseline once
the identical sample is complete:

```sh
"$HOME/.local/share/ow-storage-dev/venv/bin/python" experiments/report_local.py \
  --sample "/mnt/c/Users/miskl/Downloads/OW-dedup-sample-no-ARK"
```

During an active upload, database and S3 totals are sampled separately; an
in-flight pack can temporarily appear only in S3.
