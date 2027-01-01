# API Reference

This document is a route-level reference for the Rust `distributor` and `loader` binaries.
The implementation also exposes Swagger UI in the root of each service, ReDoc at `/redoc/`, and OpenAPI JSON alongside it.
When both services share one domain, only the health and docs routes are typically namespaced; the
functional routes below stay at their natural root paths.

## Service Split

- Distributor service: `/`, `/redoc/`, `/healthz`, `/openapi.json`, `/download/{type}/{path:path}`, `/blurhashes`
- Loader service: `/`, `/redoc/`, `/healthz`, `/openapi.json`, `/upload`, `/delete`, and all `/transfer/*` endpoints

## Authentication Summary

### Internal token-based endpoints

These endpoints expect a plain token from the caller and validate it against configured secrets:

- `/upload` uses `upload_file`
- `/delete` uses `delete_file`

`/transfer/move`, `/transfer/delete`, `/transfer/progress`, `/transfer/cancel`,
`/transfer/abandon` and `/transfer/sizes` require a
Manager-signed bearer grant with audience `storage-management`. Each grant
binds the operation and its job, file or exact selection of files.

### Access-service endpoints

Protected archive downloads call the access service, which reads the request cookies and resolves mod rights:

- `/download/{type}/{path:path}` for `archive/mods/...`
- `/download/{type}/{path:path}` for `resource/mods/...` and `resource/modpacks/...`

### Transfer JWT endpoints

These endpoints expect a JWT signed with `TRANSFER_JWT_SECRET` and audience `storage`:

- `/transfer/prepare`
- `/transfer/upload`
- `/transfer/ws/{job_id}`

Manager callbacks are signed by the storage service with audience `manager`.

## File Endpoints

### `GET` / `HEAD` `/download/{type}/{path:path}`

Download a stored file.

### Path parameters

- `type`: one of `archive`, `resource`, `avatar`
- `path`: relative path inside the selected storage root

### Special behavior

- For archive GET and HEAD requests, Manager authorizes the current published build and supplies its name on each request. URL parameters cannot override it.
- Content-Disposition uses the build name with the delivered extension (.jar or .tar.zst). Renaming leaves the object key and bytes unchanged.
- Unavailable or inaccessible mod builds return 404.
- `HEAD` requests for mod archives may include `X-Unpacked-Bytes`

### Common responses

- `200` file streamed successfully
- `400` invalid storage type
- `403` access denied by Manager
- `403` access denied by the access service, with its reason text returned to the client
- `404` file not found
- `423` path traversal blocked
- `503` Access service unavailable

### `POST` `/upload`

Internal multipart upload endpoint used by Manager.

### Form fields

- `file`: uploaded file
- `type`: `resource` or `avatar`
- `path`: relative destination path
- `file_kind`: `img` or `bin`
- `token`: plain upload token

### Rules

- `avatar` requires image file kind
- image uploads are converted to WebP
- avatar storage path must end with `.webp`

### Common responses

- `201` uploaded successfully, response body contains saved relative path
- `400` invalid type or file kind
- `401` token missing
- `403` invalid token
- `423` path traversal blocked

### `DELETE` `/delete`

Internal delete endpoint used by Manager.

### Form fields

- `type`: `archive`, `resource`, or `avatar`
- `path`: relative path to remove
- `token`: plain delete token

### Behavior

- deletes the file
- removes now-empty parent directories inside the storage root

### Common responses

- `200` file deleted
- `400` invalid type
- `401` token missing
- `403` invalid token or blocked path
- `404` file not found

### `POST` `/blurhashes`

Generates BlurHash strings for a batch of stored image URLs or storage-relative download paths.

### Request body

- `paths`: list of storage download URLs or relative paths like `download/resource/mods/...` or `download/resource/modpacks/...`

### Response body

- `items`: list of results in the same order as the request
- each item contains `path`, `blurhash`, `width`, and `height`

### Behavior

- each item is processed independently
- invalid paths and non-image files return `null` fields for that item instead of failing the whole batch
- response preserves request order
- repeated identical file targets inside one batch are computed once and reused
- computed blurhash values are kept in an in-memory LRU cache, default size `4096`; larger values increase per-worker RSS
- when `REDIS_URL` is configured, computed blurhash values are also shared through Redis with a TTL-based cache entry, so other workers can reuse them without recomputing

### Common responses

- `200` BlurHash batch generated successfully
- `400` invalid request body

## Transfer Endpoints

### Browser uploads

Signed image uploads accept JPEG, PNG, GIF and WebP. The published file is
`image/webp`. GIF and animated WebP keep their animation subject to the
[Loader image limits](DEDUP_LOADER.md#animated-images). Send the original
image bytes in one request. The offset protocol below applies to archives.

Manager issues a signed grant for a single job. For a build it contains
`job_id`, `mod_id`, `build_id`, `target_path`, `pack_format` and
`transfer_kind=archive`. Each destination is unique to its upload.

1. `POST /transfer/prepare` with the signed query and JSON `{"size": N}` reserves
   incoming capacity. Use the returned `retry_interval_ms` for reconnects.
2. `GET /transfer/ws/{job_id}` with the grant reports queue events. When
   `ready`, verify each returned part against its `end` offset and `sha256`.
3. `POST /transfer/upload` with the same grant, `offset` and the remaining
   file bytes. A stale offset returns 409. Refresh the checkpoint list.
   A 202 response acknowledges receipt. Poll Manager until it commits
   the result. See [the queue protocol](DEDUP_LOADER.md) for limits.

### Manager commands

These routes require a Manager bearer grant scoped to the operation and target.
Keep them off the public browser proxy.

- `POST /transfer/sizes` takes a nonempty JSON array of distinct immutable
  object keys under `archive/mods/` and `jar/mods/` (32 MiB body limit).
  The `sizes` grant binds `sha256` to the lowercase hex digest of the exact
  request bytes. A successful response contains `{"torrent_bytes":123}`.
  A mismatched grant returns 403. Unavailable or incomplete metadata and
  exhausted calculation slots return 503. See [Loader](DEDUP_LOADER.md).
- `POST /transfer/progress` takes form field `job_id` and returns `state`,
  `bytes`, `total` and, while paused, `resume_seconds`. Reads never extend
  the deadline. After transfer, `queued`, `processing` and `finalizing`
  describe work in Storage. Processing has no byte-based percentage.
- `POST /transfer/cancel` takes `job_id`. Only incomplete, inactive uploads
  can be discarded. Returns 204 after retirement, 409 for a busy or
  accepted file, 503 if cancellation cannot be confirmed.
- `POST /transfer/abandon` retires an inactive, expired job.
- `POST /transfer/move` takes `job_id`, `type` and `path`. Retry with
  the same fields on 202. A 200 response confirms the final path, hash
  and sizes. Archive and JAR keys must be unoccupied. Manager owns the
  build reference and the decision to change it.
- `POST /transfer/delete` enqueues a guarded delete at the signed path.

## Manager Callback

After transfer completion, the service sends a callback to Manager with a JWT in the `Authorization` header.
If `MANAGER_TRANSFER_CALLBACK_URL` is not configured, the fallback target is
`<MANAGER_URL>/internal/storage/transfer-completions`.

Possible payload fields include:

- `job_id`
- `status`
- `reason`
- `bytes`
- `total`
- `unpacked_bytes`
- `pack_format`
- `build_id`
- `mod_id`
- `storage_type`
- `file_kind`
- `callback_action`
- `callback_context`
- `target_path`

The exact fields depend on the transfer flow and whether the job succeeded or failed.
