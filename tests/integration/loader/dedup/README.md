# Local Manager–Storage integration test

`test_manager_loader_e2e.py` exercises a real Manager upload endpoint and
callback, Loader, Distributor, two independent MySQL databases and three S3
buckets. It checks archive and image publication, streamed archive contents,
HTTP byte ranges, direct Manager-to-Loader calls, and subsequent hot-cache hits
for both archive chunks and resources. Access decisions and NATS notifications
are replaced by test fakes; the Website UI is not part of this test.

The test is opt-in. Before running it:

1. Build the `loader` and `distributor` binaries with `dedup-storage`.
2. Provide two **empty, dedicated local** MySQL databases whose names end in
   `_test`. The Storage database name must start with `ow_dedup_`. Set
   `OW_DEDUP_TEST_DATABASE_URL`, `OW_DEDUP_TEST_DATABASE_NAME`, and
   `OW_MANAGER_UPLOAD_TEST_DATABASE_URL` (the latter uses `mysql+aiomysql://`).
3. Create three separate empty Garage buckets named `ow-manager-e2e-*` for
   primary, incoming and hot-cache objects. Set `OW_E2E_MAIN_BUCKET`,
   `OW_E2E_INCOMING_BUCKET`, `OW_E2E_CACHE_BUCKET`, `AWS_ACCESS_KEY_ID`,
   `AWS_SECRET_ACCESS_KEY`, and `AWS_ENDPOINT_URL=http://127.0.0.1:3900`.
4. Set `OW_E2E_LOADER_BIN`, `OW_E2E_DISTRIBUTOR_BIN`, and `OW_MANAGER_SRC`
   to local paths. The Python environment needs the Manager dependencies,
   `boto3`, and `zstandard`.

Run from the Storage repository root:

```sh
OW_MANAGER_LOADER_E2E=1 python -m unittest discover \
  -s tests/integration/loader/dedup -p test_manager_loader_e2e.py
```

The test does not delete the databases or bucket contents. The caller must
remove these dedicated fixtures after the processes stop; never point this
test or its cleanup at existing environments.
