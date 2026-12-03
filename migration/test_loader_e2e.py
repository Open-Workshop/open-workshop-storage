"""Opt-in end-to-end migration test against isolated MySQL and S3."""

import hashlib
import io
import json
import os
import subprocess
import tempfile
import tarfile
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
        params = dict(host="127.0.0.1", user=user, password=password, autocommit=False)
        storage = pymysql.connect(database=dbname, **params)
        mig = pymysql.connect(database=migration_db, **params)
        catalog_db = pymysql.connect(database=catalog, **params)
        token = uuid.uuid4().hex
        prefix = "__ow_probe__/loader-" + token if remote else ""
        first_id = 1_000_000_000_000 + int(token[:10], 16)
        ids = (first_id, first_id + 1)
        run = "e2e-" + token
        process = None
        try:
            with tempfile.TemporaryDirectory(prefix="ow-loader-e2e-") as temp:
                root = Path(temp)
                source, staging, runtime = (root / "source", root / "staging", root / "run")
                for directory in (source, staging, runtime):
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
                    cur.executemany("INSERT INTO mods (id,game,size) VALUES (%s,%s,%s)",
                        [(mid, 6 if index == 0 else 1, (source / str(mid) / "main.zip").stat().st_size)
                         for index, mid in enumerate(ids)])
                catalog_db.commit()
                url = f"mysql://{quote(user, safe='')}:{quote(password, safe='')}@127.0.0.1/{dbname}"
                env = os.environ.copy()
                env.update({"OW_DEDUP_SOCKET": str(runtime / "loader.sock"),
                    "OW_DEDUP_SOURCE_ROOT": str(source), "OW_DEDUP_STAGING_ROOT": str(staging),
                    "OW_DEDUP_DATABASE_URL": url, "OW_DEDUP_DATABASE_NAME": dbname,
                    "OW_DEDUP_S3_ENDPOINT": os.environ["AWS_ENDPOINT_URL"],
                    "OW_DEDUP_S3_BUCKET": os.environ["GARAGE_DEFAULT_BUCKET"],
                    "OW_DEDUP_S3_REGION": os.environ.get("AWS_DEFAULT_REGION", "garage"),
                    "OW_DEDUP_S3_ACCESS_KEY": os.environ["GARAGE_DEFAULT_ACCESS_KEY"],
                    "OW_DEDUP_S3_SECRET_KEY": os.environ["GARAGE_DEFAULT_SECRET_KEY"],
                    "OW_DEDUP_S3_PREFIX": prefix,
                    "OW_DEDUP_DISK_RESERVE_BYTES": "0", "OW_DEDUP_READ_BYTES_PER_SECOND": "100000000",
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
                with storage.cursor() as cur:
                    # Queue both jobs first so the real worker must exercise
                    # the multi-archive batch, independently of timing.
                    cur.execute("UPDATE ow_dedup_control SET disk_paused=TRUE,updated_at=CURRENT_TIMESTAMP() WHERE id=1")
                storage.commit()
                migration.schema(mig)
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
                self.assertEqual(states.get("missing"), 7)
                s3 = boto3.client("s3", endpoint_url=os.environ["AWS_ENDPOINT_URL"],
                    aws_access_key_id=os.environ["GARAGE_DEFAULT_ACCESS_KEY"],
                    aws_secret_access_key=os.environ["GARAGE_DEFAULT_SECRET_KEY"],
                    region_name=os.environ.get("AWS_DEFAULT_REGION", "garage"))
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
                cur.execute("DELETE FROM ow_migration_items_v2 WHERE run_id=%s", (run,))
                cur.execute("DELETE FROM ow_migration_runs_v2 WHERE run_id=%s", (run,))
            mig.commit()
            with catalog_db.cursor() as cur:
                cur.execute("DELETE FROM mods WHERE id IN (%s,%s)", ids)
            catalog_db.commit()
            mig.close()
            catalog_db.close()
            storage.close()


if __name__ == "__main__":
    unittest.main()
