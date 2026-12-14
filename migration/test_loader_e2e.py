"""Opt-in end-to-end migration test against isolated MySQL and S3."""

import hashlib
import io
import json
import os
import subprocess
import tempfile
import tarfile
import threading
import time
import unittest
import uuid
import zipfile
from pathlib import Path
from urllib.parse import quote

import boto3
import msgpack
import pymysql
import zstandard

import migrate_catalog as migration
import migrate_files as file_migration


@unittest.skipUnless(os.getenv("OW_STORAGE_E2E_TEST") == "1", "requires local test services")
class LoaderEndToEnd(unittest.TestCase):
    def test_migration_publishes_recoverable_archive_and_reuses_chunks(self):
        dbname = os.environ["OW_E2E_LOADER_DATABASE"]
        migration_db = os.environ["OW_MIGRATION_DB_NAME"]
        catalog = os.environ["OW_MIGRATION_TEST_CATALOG"]
        self.assertTrue(all(x.endswith("_test") for x in (dbname, migration_db, catalog)))
        remote = os.getenv("OW_E2E_REMOTE_S3") == "1"
        self.assertEqual(os.environ["AWS_ENDPOINT_URL"], "https://s3.buckets.ru" if remote else "http://127.0.0.1:3900")
        user, password = os.environ["MYSQL_USER"], os.environ["MYSQL_PASSWORD"]
        params = dict(host="127.0.0.1", port=int(os.environ.get("OW_E2E_DB_PORT", "3306")), user=user, password=password, autocommit=False)
        storage = pymysql.connect(database=dbname, **params)
        mig = pymysql.connect(database=migration_db, **params)
        catalog_db = pymysql.connect(database=catalog, **params)
        token = uuid.uuid4().hex
        prefix = "__ow_probe__/loader-" + token if remote else ""
        first_id = 1_000_000_000_000 + int(token[:10], 16)
        ids = (first_id, first_id + 1)
        run = "e2e-" + token
        file_run = "files-e2e-" + token
        file_schema_created = False
        migration_schema_created = False
        process = None
        watchdog_stop = threading.Event()
        watchdog = None
        try:
            with tempfile.TemporaryDirectory(prefix="ow-loader-e2e-") as temp:
                root = Path(temp)
                source, staging, runtime = (root / "source", root / "staging", root / "run")
                file_source = root / "whole-source"
                for directory in (source, file_source, staging, runtime):
                    directory.mkdir(mode=0o700)
                shared = os.urandom(200_000)
                xml_content = f"<mods token='{token}'>" + "".join(f"<entry id='{i}'>example</entry>" for i in range(50)) + "</mods>"
                long_name = "assets/" + "long-name-" * 14 + "данные.txt"
                long_content = "long path and unicode " + token
                for index, mod_id in enumerate(ids):
                    directory = source / str(mod_id)
                    directory.mkdir()
                    with zipfile.ZipFile(directory / "main.zip", "w", zipfile.ZIP_DEFLATED) as z:
                        z.writestr("data/shared.bin", shared)
                        z.writestr("data/unique.txt", f"{token}-{index}")
                        z.writestr("data/context.xml", xml_content)
                        z.writestr(long_name, long_content)
                        link = zipfile.ZipInfo("link-to-shared")
                        link.create_system = 3
                        link.external_attr = 0o120777 << 16
                        z.writestr(link, "data/shared.bin")
                with catalog_db.cursor() as cur:
                    cur.execute("SELECT COUNT(*) FROM mods")
                    self.assertEqual(cur.fetchone()[0], 0, "E2E catalog must be isolated and empty")
                    cur.executemany("INSERT INTO mods (id,game,size) VALUES (%s,%s,%s)",
                        [(mid, 6 if index == 0 else 1, (source / str(mid) / "main.zip").stat().st_size)
                         for index, mid in enumerate(ids)])
                    # Explicit missing source; do not rely on leftovers from
                    # a different test in a shared catalog.
                    cur.execute("INSERT INTO mods (id,game,size) VALUES (%s,%s,%s)",
                                (first_id + 2, 1, 123))
                catalog_db.commit()
                url = f"mysql://{quote(user, safe='')}:{quote(password, safe='')}@127.0.0.1:{params['port']}/{dbname}"
                env = os.environ.copy()
                env.update({"OW_DEDUP_SOCKET": str(runtime / "loader.sock"),
                    "OW_DEDUP_SOURCE_ROOT": str(source), "OW_DEDUP_FILE_SOURCE_ROOT": str(file_source),
                    "OW_DEDUP_STAGING_ROOT": str(staging),
                    "OW_DEDUP_DATABASE_URL": url, "OW_DEDUP_DATABASE_NAME": dbname,
                    "OW_DEDUP_S3_ENDPOINT": os.environ["AWS_ENDPOINT_URL"],
                    "OW_DEDUP_S3_BUCKET": os.environ["GARAGE_DEFAULT_BUCKET"],
                    "OW_DEDUP_S3_REGION": os.environ.get("AWS_DEFAULT_REGION", "garage"),
                    "OW_DEDUP_S3_ACCESS_KEY": os.environ["GARAGE_DEFAULT_ACCESS_KEY"],
                    "OW_DEDUP_S3_SECRET_KEY": os.environ["GARAGE_DEFAULT_SECRET_KEY"],
                    "OW_DEDUP_S3_PREFIX": prefix,
                    "OW_DEDUP_DISK_RESERVE_BYTES": "0", "OW_DEDUP_READ_BYTES_PER_SECOND": "100000000",
                    "OW_DEDUP_PACK_BYTES": "1048576", "OW_DEDUP_LAYOUT_CHECKPOINT_INTERVAL": "4", "OW_DEDUP_LAYOUT_MAX_CHECKPOINTS": "4096", "OW_DEDUP_LAYOUT_MAX_BYTES": "1048576", "OW_DEDUP_LAYOUT_MAX_RANGE_BYTES": "1048576", "OW_DEDUP_PACK_UPLOAD_CONCURRENCY": "2", "OW_DEDUP_PACK_UPLOAD_MEMORY_BYTES": "5242880", "OW_DEDUP_RESOURCE_UPLOAD_CONCURRENCY": "8", "OW_DEDUP_RESOURCE_UPLOAD_MEMORY_BYTES": "16777216",
                    "OW_DEDUP_CHUNK_MIN_BYTES": "32768",
                    "OW_DEDUP_CHUNK_AVERAGE_BYTES": "131072",
                    "OW_DEDUP_CHUNK_MAX_BYTES": "524288",
                    "OW_DEDUP_COMPRESSION_LEVEL": "1",
                    "OW_DEDUP_MAX_ARCHIVE_ENTRIES": "100000",
                    "OW_DEDUP_STAGING_LIMIT_BYTES": "1073741824",
                    "OW_DEDUP_STAGING_TOTAL_BYTES": "1073741824",
                    "OW_DEDUP_CHECKPOINT_MAX_CHUNKS": "10000",
                    "OW_DEDUP_CHECKPOINT_MAX_MANIFEST_BYTES": "1048576",
                    "OW_DEDUP_MAX_SOURCE_BYTES": "1073741824",
                    "OW_DEDUP_MAX_UNPACKED_BYTES": "1073741824",
                    "OW_DEDUP_S3_TIMEOUT_SECONDS": "60",
                    "OW_DEDUP_PACK_CONFIRM_TIMEOUT_SECONDS": "3",
                    "OW_DEDUP_PACK_CONFIRM_INTERVAL_SECONDS": "1",
                    "OW_DEDUP_PUBLIC_ARCHIVE_UPLOADS": "0", "OW_DEDUP_GC_ENABLED": "0",
                    "OW_DEDUP_PUBLIC_IMAGE_UPLOADS": "0",
                    "OW_DEDUP_MANAGER_CALLBACKS": "0",
                    "OW_DEDUP_S3_VERIFY_MODE": os.environ.get("OW_E2E_VERIFY_MODE", "readback"),
                    "RUST_LOG": "warn"})
                log = open(root / "loader.log", "w+")
                process = subprocess.Popen([os.environ["OW_E2E_LOADER_BIN"], "--dedup"], env=env, stdout=log, stderr=log)
                sock = str(runtime / "loader.sock")
                for _ in range(300):
                    if process.poll() is not None:
                        log.seek(0)
                        self.fail("local Loader exited: " + log.read()[-3000:])
                    if Path(sock).exists():
                        break
                    time.sleep(0.1)
                if not Path(sock).exists():
                    log.seek(0)
                    self.fail("Loader did not start: " + log.read()[-3000:])
                # The production disk watchdog is separate. Keep only the
                # isolated E2E database heartbeat fresh during slow cloud I/O,
                # without changing disk_paused, which individual tests use.
                def heartbeat():
                    with pymysql.connect(database=dbname, **params) as connection:
                        while not watchdog_stop.wait(10):
                            with connection.cursor() as cur:
                                cur.execute("UPDATE ow_dedup_control SET updated_at=CURRENT_TIMESTAMP() WHERE id=1")
                            connection.commit()
                watchdog = threading.Thread(target=heartbeat, daemon=True)
                watchdog.start()
                with storage.cursor() as cur:
                    # Queue both jobs first so the real worker must exercise
                    # the multi-archive batch, independently of timing.
                    cur.execute("UPDATE ow_dedup_control SET disk_paused=TRUE,updated_at=CURRENT_TIMESTAMP() WHERE id=1")
                storage.commit()
                migration.schema(mig)
                migration_schema_created = True
                migration.plan(mig, run, catalog, set(), 3)
                self.assertEqual(migration.submit(mig, run, sock, str(source), 20 * 1024**3, 100, 100), 2)
                with storage.cursor() as cur:
                    cur.execute("UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1")
                storage.commit()
                deadline = time.monotonic() + (240 if remote else 60)
                while time.monotonic() < deadline:
                    migration.reconcile(mig, run, sock, 100)
                    states = {v["status"]: v["count"] for v in migration.report(mig, run)["states"]}
                    if states.get("complete", 0) == 2:
                        break
                    if states.get("failed", 0):
                        log.seek(0)
                        self.fail("local ingest failed: " + log.read()[-3000:])
                    time.sleep(0.2)
                self.assertEqual(states.get("complete"), 2)
                self.assertEqual(states.get("missing"), 1)
                # Whole resources go through the same actual worker and queue.
                whole_key = "e2e/image/" + token
                whole_source = file_source / "picture.webp"
                whole_bytes = b"test-image-" + token.encode()
                whole_source.write_bytes(whole_bytes)
                whole_id = str(uuid.uuid4())
                req = {"object_key": whole_key, "source": "picture.webp", "request_id": whole_id,
                       "attributes": {"content_type": "image/webp"}}
                self.assertEqual(migration.loader_request(sock, "POST", "/jobs/files/put", req)["id"], whole_id)
                deadline = time.monotonic() + (120 if remote else 30)
                while time.monotonic() < deadline:
                    whole_job = migration.loader_request(sock, "GET", "/jobs/" + whole_id)
                    if whole_job["status"] in ("complete", "failed"):
                        break
                    time.sleep(0.2)
                self.assertEqual(whole_job["status"], "complete", whole_job.get("error"))
                storage.commit()
                with storage.cursor() as cur:
                    cur.execute("SELECT v.s3_key,v.sha256,v.size_bytes FROM ow_dedup_files f JOIN ow_dedup_file_versions v ON v.id=f.version_id WHERE f.object_key=%s", (whole_key.encode(),))
                    whole_s3_key, whole_sha, whole_size = cur.fetchone()
                    self.assertEqual(whole_sha, hashlib.sha256(whole_bytes).digest())
                    self.assertEqual(whole_size, len(whole_bytes))
                s3 = boto3.client("s3", endpoint_url=os.environ["AWS_ENDPOINT_URL"],
                    aws_access_key_id=os.environ["GARAGE_DEFAULT_ACCESS_KEY"],
                    aws_secret_access_key=os.environ["GARAGE_DEFAULT_SECRET_KEY"],
                    region_name=os.environ.get("AWS_DEFAULT_REGION", "garage"))
                s3_key = (prefix + "/" if prefix else "") + whole_s3_key.decode()
                self.assertEqual(s3.get_object(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Key=s3_key)["Body"].read(), whole_bytes)
                # Exercise the actual resource worker with several independent
                # small files in flight, not only its lower-level upload helper.
                parallel = []
                for index in range(6):
                    payload = (f"parallel-{token}-{index}").encode()
                    filename = f"parallel-{index}.webp"
                    (file_source / filename).write_bytes(payload)
                    job_id = str(uuid.uuid4())
                    key = f"e2e/parallel/{token}/{index}"
                    request = {"object_key": key, "source": filename, "request_id": job_id,
                               "attributes": {"content_type": "image/webp"}}
                    self.assertEqual(migration.loader_request(sock, "POST", "/jobs/files/put", request)["id"], job_id)
                    parallel.append((job_id, key, payload))
                for job_id, key, payload in parallel:
                    deadline = time.monotonic() + (120 if remote else 30)
                    while time.monotonic() < deadline:
                        job = migration.loader_request(sock, "GET", "/jobs/" + job_id)
                        if job["status"] in ("complete", "failed"):
                            break
                        time.sleep(0.1)
                    self.assertEqual(job["status"], "complete", job.get("error"))
                    storage.commit()
                    with storage.cursor() as cur:
                        cur.execute("SELECT v.s3_key FROM ow_dedup_files f JOIN ow_dedup_file_versions v ON v.id=f.version_id WHERE f.object_key=%s", (key.encode(),))
                        object_key = cur.fetchone()[0].decode()
                    physical_key = (prefix + "/" if prefix else "") + object_key
                    self.assertEqual(s3.get_object(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Key=physical_key)["Body"].read(), payload)
                # Exercise the separate resource migrator against the real
                # Loader and its distinct whole-file source root.
                (file_source / 'avatar').mkdir()
                resource_dir = file_source / 'resource' / 'mods' / token
                resource_dir.mkdir(parents=True)
                resource_bytes = b'resource-migration-' + token.encode()
                (resource_dir / 'main.webp').write_bytes(resource_bytes)
                resource_key = f'resource/mods/{token}/main.webp'
                file_migration.schema(mig)
                file_schema_created = True
                file_migration.init_run(mig, file_run, str(file_source))
                while file_migration.scan_directory(mig, file_run, str(file_source)):
                    pass
                self.assertEqual(file_migration.submit(mig, file_run, str(file_source), sock, 100, 100, max_inflight=50, workers=1), 1)
                deadline = time.monotonic() + (120 if remote else 30)
                while time.monotonic() < deadline:
                    file_migration.reconcile(mig, file_run, sock, 100, workers=1)
                    file_states = {x['status']: x['count'] for x in file_migration.report(mig, file_run)['files']}
                    if file_states.get('complete') == 1 or file_states.get('failed'):
                        break
                    time.sleep(0.2)
                self.assertEqual(file_states.get('complete'), 1, file_states)
                storage.commit()
                with storage.cursor() as cur:
                    cur.execute("SELECT v.s3_key FROM ow_dedup_files f JOIN ow_dedup_file_versions v ON v.id=f.version_id WHERE f.object_key=%s", (resource_key.encode(),))
                    resource_s3_key = cur.fetchone()[0].decode()
                self.assertEqual(s3.get_object(Bucket=os.environ['GARAGE_DEFAULT_BUCKET'],
                    Key=(prefix + '/' if prefix else '') + resource_s3_key)['Body'].read(), resource_bytes)
                # A queued resource must not be published under stale scan
                # metadata if it changes after the migration submitted it.
                changing = resource_dir / 'changing.webp'
                changing.write_bytes(b'old')
                initial = changing.stat()
                changed_id = str(uuid.uuid4())
                changed_key = f'resource/mods/{token}/changing.webp'
                with storage.cursor() as cur:
                    cur.execute("UPDATE ow_dedup_control SET disk_paused=TRUE,updated_at=CURRENT_TIMESTAMP() WHERE id=1")
                storage.commit()
                migration.loader_request(sock, 'POST', '/jobs/files/put', {
                    'request_id': changed_id, 'object_key': changed_key, 'source': changed_key,
                    'attributes': {'source_size_bytes': initial.st_size, 'source_mtime_ns': initial.st_mtime_ns}})
                changing.write_bytes(b'new content')
                with storage.cursor() as cur:
                    cur.execute("UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1")
                storage.commit()
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    changed_job = migration.loader_request(sock, 'GET', '/jobs/' + changed_id)
                    if changed_job['status'] in ('complete', 'failed'):
                        break
                    time.sleep(0.2)
                self.assertEqual(changed_job['status'], 'failed')
                storage.commit()
                with storage.cursor() as cur:
                    cur.execute('SELECT COUNT(*) FROM ow_dedup_files WHERE object_key=%s', (changed_key.encode(),))
                    self.assertEqual(cur.fetchone()[0], 0)
                replacement_bytes = os.urandom(8 * 1024 * 1024 + 17)
                whole_source.write_bytes(replacement_bytes)
                replace_id = str(uuid.uuid4())
                req["request_id"] = replace_id
                self.assertEqual(migration.loader_request(sock, "POST", "/jobs/files/replace", req)["id"], replace_id)
                deadline = time.monotonic() + (240 if remote else 60)
                while time.monotonic() < deadline:
                    whole_job = migration.loader_request(sock, "GET", "/jobs/" + replace_id)
                    if whole_job["status"] in ("complete", "failed"):
                        break
                    time.sleep(0.2)
                self.assertEqual(whole_job["status"], "complete", whole_job.get("error"))
                storage.commit()
                with storage.cursor() as cur:
                    cur.execute("SELECT v.s3_key,v.sha256,v.size_bytes,m.part_count FROM ow_dedup_files f JOIN ow_dedup_file_versions v ON v.id=f.version_id JOIN ow_dedup_file_metrics m ON m.version_id=v.id WHERE f.object_key=%s", (whole_key.encode(),))
                    new_key, new_sha, new_size, parts = cur.fetchone()
                    self.assertEqual(new_sha, hashlib.sha256(replacement_bytes).digest())
                    self.assertEqual(new_size, len(replacement_bytes))
                    self.assertEqual(parts, 2)
                new_s3_key = (prefix + "/" if prefix else "") + new_key.decode()
                self.assertEqual(s3.get_object(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Key=new_s3_key)["Body"].read(), replacement_bytes)
                self.assertEqual(s3.get_object(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Key=s3_key)["Body"].read(), whole_bytes)
                whole_delete = str(uuid.uuid4())
                migration.loader_request(sock, "POST", "/jobs/files/delete", {"object_key": whole_key, "request_id": whole_delete})
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    whole_job = migration.loader_request(sock, "GET", "/jobs/" + whole_delete)
                    if whole_job["status"] in ("complete", "failed"):
                        break
                    time.sleep(0.2)
                self.assertEqual(whole_job["status"], "complete", whole_job.get("error"))
                lookup_hits, batch_hits, batch_ids = [], [], []
                shared_chunk = None
                for index, mod_id in enumerate(ids):
                    key = f"archive/mods/{mod_id}/main.zip".encode()
                    with storage.cursor() as cur:
                        cur.execute("SELECT manifest FROM ow_dedup_archives WHERE object_key=%s", (key,))
                        blob = cur.fetchone()[0]
                        cur.execute("SELECT existing_chunks,existing_plain_bytes FROM ow_dedup_lookup_metrics WHERE object_key=%s", (key,))
                        lookup_hits.append(cur.fetchone())
                        cur.execute("SELECT batch_id,batch_reused_chunks,batch_reused_plain_bytes FROM ow_dedup_batch_items WHERE object_key=%s", (key,))
                        batch_id, reused_chunks, reused_bytes = cur.fetchone()
                        batch_ids.append(batch_id)
                        batch_hits.append((reused_chunks, reused_bytes))
                        cur.execute("SELECT CAST(a.status AS CHAR) FROM ow_dedup_job_attempts a JOIN ow_dedup_jobs j ON j.id=a.job_id WHERE j.object_key=%s ORDER BY a.attempt DESC LIMIT 1", (key,))
                        self.assertEqual(cur.fetchone()[0], "complete")
                    self.assertEqual(blob[:4], b"OWM1")
                    manifest = msgpack.unpackb(zstandard.ZstdDecompressor().decompress(blob[4:]), raw=False)
                    self.assertEqual(manifest["version"], 3)
                    # The future reader can emit TAR metadata frames and the
                    # stored independent data frames without recompression.
                    tar_zstd = bytearray()
                    zstd = zstandard.ZstdCompressor(level=1)
                    for file in manifest["files"]:
                        info = tarfile.TarInfo(file["path"])
                        info.size = file["plain_size"]
                        info.mode = file["unix_mode"] & 0o777
                        tar_zstd.extend(zstd.compress(info.tobuf(format=tarfile.PAX_FORMAT)))
                        restored = bytearray()
                        for chunk in file["chunks"]:
                            with storage.cursor() as cur:
                                cur.execute("SELECT p.s3_key,c.pack_offset,c.stored_bytes FROM ow_dedup_chunks c JOIN ow_dedup_packs p ON p.id=c.pack_id WHERE c.digest=%s", (chunk["id"],))
                                pack, offset, length = cur.fetchone()
                            key_in_s3 = (prefix + "/" if prefix else "") + pack.decode()
                            data = s3.get_object(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Key=key_in_s3,
                                Range=f"bytes={offset}-{offset + length - 1}")["Body"].read()
                            tar_zstd.extend(data)
                            restored.extend(zstandard.ZstdDecompressor().decompress(data))
                        self.assertEqual(file["source_metrics"]["sha256"], hashlib.sha256(restored).digest())
                        if file["path"] == "data/shared.bin":
                            self.assertEqual(bytes(restored), shared)
                            if index == 0:
                                shared_chunk = file["chunks"][0]["id"]
                        if file["path"] == "data/context.xml":
                            sketch = file["source_metrics"]["text_sketch"]
                            self.assertEqual(sketch["version"], 1)
                            self.assertEqual(sketch["windows"], len(xml_content.encode()) - 31)
                            self.assertLessEqual(len(sketch["hashes"]), 128)
                        padding = (-file["plain_size"]) % 512
                        if padding:
                            tar_zstd.extend(zstd.compress(bytes(padding)))
                    for link in manifest["symlinks"]:
                        info = tarfile.TarInfo(link["path"])
                        info.type = tarfile.SYMTYPE
                        info.linkname = link["target"].decode()
                        info.mode = link["unix_mode"] & 0o777
                        tar_zstd.extend(zstd.compress(info.tobuf(format=tarfile.PAX_FORMAT)))
                    tar_zstd.extend(zstd.compress(bytes(1024)))
                    with zstandard.ZstdDecompressor().stream_reader(io.BytesIO(tar_zstd)) as reader:
                        tar = reader.read()
                    with tarfile.open(fileobj=io.BytesIO(tar), mode="r:") as archive:
                        self.assertEqual(archive.extractfile("data/shared.bin").read(), shared)
                        self.assertEqual(archive.extractfile("data/unique.txt").read(), f"{token}-{index}".encode())
                        self.assertEqual(archive.extractfile("data/context.xml").read(), xml_content.encode())
                        self.assertEqual(archive.extractfile(long_name).read(), long_content.encode())
                        self.assertEqual(archive.getmember("link-to-shared").linkname, "data/shared.bin")
                self.assertEqual(lookup_hits[0][0], 0)
                self.assertEqual(lookup_hits[1][0], 0)
                self.assertEqual(batch_ids[0], batch_ids[1])
                self.assertGreater(batch_hits[1][0], 0)
                self.assertGreaterEqual(batch_hits[1][1], len(shared))
                with storage.cursor() as cur:
                    cur.execute("SELECT archives,packs FROM ow_dedup_batches WHERE id=%s", (batch_ids[0],))
                    self.assertEqual(cur.fetchone(), (2, 1))
                # Exercise a single real archive spanning several S3 packs;
                # reconstruct from the committed index after parallel PUTs.
                large_data = os.urandom(3 * 1024 * 1024 + 19)
                with zipfile.ZipFile(source / 'multi-pack.zip', 'w', zipfile.ZIP_STORED) as z:
                    z.writestr('multi.bin', large_data)
                large_id = str(uuid.uuid4())
                large_key = 'e2e/multi-pack/' + token
                migration.loader_request(sock, 'POST', '/jobs', {'request_id': large_id,
                    'object_key': large_key, 'source': 'multi-pack.zip'})
                deadline = time.monotonic() + (300 if remote else 60)
                while time.monotonic() < deadline:
                    large_job = migration.loader_request(sock, 'GET', '/jobs/' + large_id)
                    if large_job['status'] in ('complete', 'failed'):
                        break
                    time.sleep(0.2)
                self.assertEqual(large_job['status'], 'complete', large_job.get('error'))
                storage.commit()
                with storage.cursor() as cur:
                    cur.execute('SELECT manifest FROM ow_dedup_archives WHERE object_key=%s', (large_key.encode(),))
                    large_blob = cur.fetchone()[0]
                large_manifest = msgpack.unpackb(zstandard.ZstdDecompressor().decompress(large_blob[4:]), raw=False)
                cached_packs, verification_methods, restored = {}, set(), bytearray()
                for chunk in large_manifest['files'][0]['chunks']:
                    with storage.cursor() as cur:
                        cur.execute('SELECT p.s3_key,c.pack_offset,c.stored_bytes,p.verification_method FROM ow_dedup_chunks c JOIN ow_dedup_packs p ON p.id=c.pack_id WHERE c.digest=%s AND p.state=%s', (chunk['id'], 'committed'))
                        pack, offset, length, method = cur.fetchone()
                    verification_methods.add(method)
                    key_in_s3 = (prefix + '/' if prefix else '') + pack.decode()
                    if key_in_s3 not in cached_packs:
                        cached_packs[key_in_s3] = s3.get_object(Bucket=os.environ['GARAGE_DEFAULT_BUCKET'], Key=key_in_s3)['Body'].read()
                    restored.extend(zstandard.ZstdDecompressor().decompress(cached_packs[key_in_s3][offset:offset+length]))
                self.assertGreaterEqual(len(cached_packs), 3)
                self.assertEqual(restored, large_data)
                if os.environ.get('OW_E2E_VERIFY_MODE', 'readback') == 'checksum':
                    self.assertTrue(verification_methods <= {'checksum', 'checksum_sample', 'readback_recovered'}, verification_methods)
                else:
                    self.assertEqual(verification_methods, {'readback'})
                # Kill the real Loader after at least one pack is verified,
                # then verify that the same pack is used after a restart.
                # Use only the local isolated S3 so this fault test never
                # interrupts a real upload or operates on a production bucket.
                if not remote:
                    interrupted_data = os.urandom(24 * 1024 * 1024)
                    with zipfile.ZipFile(source / 'interrupted.zip', 'w', zipfile.ZIP_STORED) as z:
                        z.writestr('interrupted.bin', interrupted_data)
                    interrupted_id = str(uuid.uuid4())
                    interrupted_key = 'e2e/interrupted/' + token
                    migration.loader_request(sock, 'POST', '/jobs', {'request_id': interrupted_id,
                        'object_key': interrupted_key, 'source': 'interrupted.zip'})
                    uploaded = []
                    deadline = time.monotonic() + 60
                    while time.monotonic() < deadline:
                        storage.commit()
                        with storage.cursor() as cur:
                            cur.execute("SELECT p.id FROM ow_dedup_operation_jobs j JOIN ow_dedup_operation_packs a ON a.intent_id=j.intent_id JOIN ow_dedup_packs p ON p.id=a.pack_id WHERE j.job_id=%s AND p.state='uploaded'", (interrupted_id,))
                            uploaded = [row[0] for row in cur.fetchall()]
                        if uploaded:
                            break
                        if process.poll() is not None:
                            self.fail('Loader exited before the interruption test')
                        time.sleep(0.005)
                    self.assertTrue(uploaded, 'no verified pack observed before interruption')
                    process.kill()
                    process.wait(timeout=10)
                    process = subprocess.Popen([os.environ['OW_E2E_LOADER_BIN'], '--dedup'], env=env, stdout=log, stderr=log)
                    deadline = time.monotonic() + 90
                    interrupted_job = None
                    while time.monotonic() < deadline:
                        if process.poll() is not None:
                            log.flush()
                            log.seek(0)
                            self.fail('Loader failed after restart: ' + log.read()[-3000:])
                        try:
                            interrupted_job = migration.loader_request(sock, 'GET', '/jobs/' + interrupted_id)
                        except (OSError, ConnectionError):
                            time.sleep(0.1)
                            continue
                        if interrupted_job['status'] in ('complete', 'failed'):
                            break
                        time.sleep(0.1)
                    self.assertIsNotNone(interrupted_job)
                    self.assertEqual(interrupted_job['status'], 'complete', interrupted_job.get('error'))
                    storage.commit()
                    with storage.cursor() as cur:
                        cur.execute('SELECT manifest FROM ow_dedup_archives WHERE object_key=%s', (interrupted_key.encode(),))
                        interrupted_blob = cur.fetchone()[0]
                        interrupted_manifest = msgpack.unpackb(zstandard.ZstdDecompressor().decompress(interrupted_blob[4:]), raw=False)
                        referenced = set()
                        for chunk in interrupted_manifest['files'][0]['chunks']:
                            cur.execute('SELECT pack_id FROM ow_dedup_chunks WHERE digest=%s', (chunk['id'],))
                            referenced.add(cur.fetchone()[0])
                        for pack_id in uploaded:
                            cur.execute("SELECT state FROM ow_dedup_packs WHERE id=%s", (pack_id,))
                            self.assertEqual(cur.fetchone(), ('committed',), 'verified pack was not reused')
                            self.assertIn(pack_id, referenced, 'restarted archive must reference its already uploaded pack')
                # Replace an existing archive through the real queue while
                # keeping a shared chunk referenced by the second archive.
                first_key = f"archive/mods/{ids[0]}/main.zip"
                bad_id = str(uuid.uuid4())
                bad_request = {"object_key": first_key, "source": "missing/main.zip", "request_id": bad_id}
                self.assertEqual(migration.loader_request(sock, "POST", "/jobs/replace", bad_request)["id"], bad_id)
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    job = migration.loader_request(sock, "GET", "/jobs/" + bad_id)
                    if job["status"] in ("complete", "failed"):
                        break
                    time.sleep(0.2)
                self.assertEqual(job["status"], "failed")
                storage.commit()
                with storage.cursor() as cur:
                    cur.execute("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=%s", (first_key.encode(),))
                    self.assertEqual(cur.fetchone()[0], 1, "failed replacement leaves the old archive available")
                with zipfile.ZipFile(source / str(ids[0]) / "main.zip", "w", zipfile.ZIP_DEFLATED) as z:
                    z.writestr("data/shared.bin", shared)
                    z.writestr("data/new.txt", "replacement " + token)
                replacement_id = str(uuid.uuid4())
                replacement = {"object_key": first_key, "source": f"{ids[0]}/main.zip", "request_id": replacement_id, "attributes": {"revision": 2}}
                self.assertEqual(migration.loader_request(sock, "POST", "/jobs/replace", replacement)["id"], replacement_id)
                self.assertEqual(migration.loader_request(sock, "POST", "/jobs/replace", replacement)["id"], replacement_id)
                deadline = time.monotonic() + (120 if remote else 30)
                while time.monotonic() < deadline:
                    job = migration.loader_request(sock, "GET", "/jobs/" + replacement_id)
                    if job["status"] in ("complete", "failed"):
                        break
                    time.sleep(0.2)
                self.assertEqual(job["status"], "complete", job.get("error"))
                storage.commit()
                with storage.cursor() as cur:
                    cur.execute("SELECT manifest FROM ow_dedup_archives WHERE object_key=%s", (first_key.encode(),))
                    updated_blob = cur.fetchone()[0]
                    updated_manifest = msgpack.unpackb(zstandard.ZstdDecompressor().decompress(updated_blob[4:]), raw=False)
                    self.assertEqual({f["path"] for f in updated_manifest["files"]}, {"data/shared.bin", "data/new.txt"})
                    cur.execute("SELECT reference_count FROM ow_dedup_chunks WHERE digest=%s", (shared_chunk,))
                    self.assertEqual(cur.fetchone()[0], 2)
                # Exercise the actual service's sequential delete API. The
                # second archive and its shared chunks must survive.
                delete_id = str(uuid.uuid4())
                request = {"object_key": first_key, "request_id": delete_id}
                self.assertEqual(migration.loader_request(sock, "POST", "/jobs/delete", request)["id"], delete_id)
                self.assertEqual(migration.loader_request(sock, "POST", "/jobs/delete", request)["id"], delete_id)
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    job = migration.loader_request(sock, "GET", "/jobs/" + delete_id)
                    if job["status"] in ("complete", "failed"):
                        break
                    time.sleep(0.2)
                self.assertEqual(job["status"], "complete", job.get("error"))
                storage.commit()
                with storage.cursor() as cur:
                    cur.execute("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=%s", (first_key.encode(),))
                    self.assertEqual(cur.fetchone()[0], 0)
                    cur.execute("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=%s", (f"archive/mods/{ids[1]}/main.zip".encode(),))
                    self.assertEqual(cur.fetchone()[0], 1)
                    cur.execute("SELECT reference_count FROM ow_dedup_chunks WHERE digest=%s", (shared_chunk,))
                    self.assertEqual(cur.fetchone()[0], 1)
                log.close()
        finally:
            watchdog_stop.set()
            if watchdog is not None:
                watchdog.join(timeout=15)
            if process is not None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            if remote:
                # This test owns only its random prefix, never the bucket.
                s3 = boto3.client("s3", endpoint_url=os.environ["AWS_ENDPOINT_URL"],
                    aws_access_key_id=os.environ["GARAGE_DEFAULT_ACCESS_KEY"],
                    aws_secret_access_key=os.environ["GARAGE_DEFAULT_SECRET_KEY"],
                    region_name=os.environ.get("AWS_DEFAULT_REGION", "ru-1"))
                for page in s3.get_paginator("list_objects_v2").paginate(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Prefix=prefix + "/"):
                    for obj in page.get("Contents", []):
                        self.assertTrue(obj["Key"].startswith(prefix + "/"))
                        s3.delete_object(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Key=obj["Key"])
            with mig.cursor() as cur:
                if file_schema_created:
                    for table in ('ow_file_migration_issues', 'ow_file_migration_items', 'ow_file_migration_dirs', 'ow_file_migration_runs'):
                        cur.execute(f'DELETE FROM {table} WHERE run_id=%s', (file_run,))
                if migration_schema_created:
                    cur.execute("DELETE FROM ow_migration_items_v2 WHERE run_id=%s", (run,))
                    cur.execute("DELETE FROM ow_migration_runs_v2 WHERE run_id=%s", (run,))
            mig.commit()
            with catalog_db.cursor() as cur:
                cur.execute("DELETE FROM mods WHERE id IN (%s,%s,%s)", (*ids, first_id + 2))
            catalog_db.commit()
            mig.close()
            catalog_db.close()
            storage.close()


if __name__ == "__main__":
    unittest.main()
