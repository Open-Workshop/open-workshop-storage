"""Opt-in concurrent archive test; requires isolated local MySQL and Garage."""

import os
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import uuid
import zipfile
from pathlib import Path
from urllib.parse import quote

import boto3
import pymysql

from tests.integration.loader.dedup.test_loader_recovery_e2e import _Forward, _Server
from tests.integration.loader.dedup.test_loader_recovery_e2e import migrate_catalog


class _ParallelForward(_Forward):
    arrived = threading.Event()
    release = threading.Event()
    gate = threading.Lock()
    puts = []
    block_objects = False

    def handle(self):
        try:
            header = b""
            while b"\r\n\r\n" not in header and len(header) < 65536:
                part = self.request.recv(4096)
                if not part:
                    return
                header += part
            end = header.index(b"\r\n\r\n") + 4
            lines = header[:end].split(b"\r\n")
            lengths = [line.split(b":", 1)[1].strip() for line in lines if line.lower().startswith(b"content-length:")]
            size = int(lengths[0]) if lengths else 0
            body = header[end:]
            while len(body) < size:
                part = self.request.recv(min(65536, size - len(body)))
                if not part:
                    return
                body += part
            target = header.split(b"\r\n", 1)[0]
            if header.startswith(b"PUT ") and (b"/packs/" in target or (self.block_objects and b"/objects/" in target)):
                with self.gate:
                    type(self).puts.append(header.split(b"\r\n", 1)[0])
                    self.arrived.set()
                if not self.release.wait(15):
                    return
            lines = [line for line in lines if line and not line.lower().startswith(b"connection:")]
            request = b"\r\n".join(lines) + b"\r\nConnection: close\r\n\r\n" + body
            with socket.create_connection(("127.0.0.1", 3900), timeout=5) as upstream:
                upstream.sendall(request)
                while True:
                    data = upstream.recv(65536)
                    if not data:
                        break
                    self.request.sendall(data)
        except OSError:
            return


@unittest.skipUnless(os.getenv("OW_STORAGE_E2E_TEST") == "1", "requires isolated local test services")
class ParallelArchives(unittest.TestCase):
    def test_disjoint_archives_overlap_but_shared_chunks_wait(self):
        database = os.environ["OW_E2E_PARALLEL_DATABASE"]
        self.assertTrue(database.startswith("ow_dedup_") and database.endswith("_test"))
        self.assertEqual(os.environ["AWS_ENDPOINT_URL"], "http://127.0.0.1:3900")
        user, password = os.environ["MYSQL_USER"], os.environ["MYSQL_PASSWORD"]
        db = pymysql.connect(host="127.0.0.1", user=user, password=password, database=database,
                             autocommit=True)
        prefix = "__ow_probe__/parallel-" + uuid.uuid4().hex
        s3 = boto3.client("s3", endpoint_url="http://127.0.0.1:3900",
                          aws_access_key_id=os.environ["GARAGE_DEFAULT_ACCESS_KEY"],
                          aws_secret_access_key=os.environ["GARAGE_DEFAULT_SECRET_KEY"],
                          region_name=os.environ.get("AWS_DEFAULT_REGION", "garage"))
        process = None
        proxy = None
        _ParallelForward.arrived.clear()
        _ParallelForward.release.clear()
        _ParallelForward.puts.clear()
        _ParallelForward.block_objects = False
        try:
            with tempfile.TemporaryDirectory(prefix="ow-parallel-e2e-") as temp:
                root = Path(temp)
                for directory in ("source", "staging", "run"):
                    (root / directory).mkdir(mode=0o700)
                for name in ("first", "second"):
                    with zipfile.ZipFile(root / "source" / (name + ".zip"), "w", zipfile.ZIP_STORED) as archive:
                        archive.writestr("file.bin", os.urandom(256 * 1024))
                proxy = _Server(("127.0.0.1", 0), _ParallelForward)
                threading.Thread(target=proxy.serve_forever, daemon=True).start()
                sock = str(root / "run" / "loader.sock")
                env = os.environ.copy()
                env.update({"OW_DEDUP_SOCKET": sock, "OW_DEDUP_SOURCE_ROOT": str(root / "source"),
                    "OW_DEDUP_FILE_SOURCE_ROOT": str(root / "source"), "OW_DEDUP_STAGING_ROOT": str(root / "staging"),
                    "OW_DEDUP_DATABASE_URL": f"mysql://{quote(user, safe='')}:{quote(password, safe='')}@127.0.0.1/{database}",
                    "OW_DEDUP_DATABASE_NAME": database, "OW_DEDUP_S3_ENDPOINT": f"http://127.0.0.1:{proxy.server_address[1]}",
                    "OW_DEDUP_S3_BUCKET": os.environ["GARAGE_DEFAULT_BUCKET"], "OW_DEDUP_S3_PREFIX": prefix,
                    "OW_DEDUP_S3_REGION": os.environ.get("AWS_DEFAULT_REGION", "garage"),
                    "OW_DEDUP_S3_ACCESS_KEY": os.environ["GARAGE_DEFAULT_ACCESS_KEY"],
                    "OW_DEDUP_S3_SECRET_KEY": os.environ["GARAGE_DEFAULT_SECRET_KEY"],
                    "OW_DEDUP_DISK_RESERVE_BYTES": "0", "OW_DEDUP_STAGING_LIMIT_BYTES": "67108864",
                    "OW_DEDUP_STAGING_TOTAL_BYTES": "67108864", "OW_DEDUP_PACK_BYTES": "1048576", "OW_DEDUP_LAYOUT_CHECKPOINT_INTERVAL": "4", "OW_DEDUP_LAYOUT_MAX_CHECKPOINTS": "4096", "OW_DEDUP_LAYOUT_MAX_BYTES": "1048576", "OW_DEDUP_LAYOUT_MAX_RANGE_BYTES": "1048576",
                    "OW_DEDUP_ARCHIVE_WORKERS": "2", "OW_DEDUP_RESOURCE_WORKERS": "4", "OW_DEDUP_DB_MAX_CONNECTIONS": "12",
                    "OW_DEDUP_PACK_UPLOAD_CONCURRENCY": "2", "OW_DEDUP_PACK_UPLOAD_MEMORY_BYTES": "6291456",
                    "OW_DEDUP_RESOURCE_UPLOAD_CONCURRENCY": "8", "OW_DEDUP_RESOURCE_UPLOAD_MEMORY_BYTES": "67108864",
                    "OW_DEDUP_S3_TIMEOUT_SECONDS": "30", "OW_DEDUP_WORKER_IDLE_SECONDS": "1",
                    "OW_DEDUP_PACK_CONFIRM_TIMEOUT_SECONDS": "5", "OW_DEDUP_PACK_CONFIRM_INTERVAL_SECONDS": "1",
                    "OW_DEDUP_PUBLIC_ARCHIVE_UPLOADS": "0", "OW_DEDUP_PUBLIC_IMAGE_UPLOADS": "0", "OW_DEDUP_GC_ENABLED": "0",
                    "OW_DEDUP_MANAGER_CALLBACKS": "0", "OW_DEDUP_S3_VERIFY_MODE": "readback", "RUST_LOG": "warn"})
                with open(root / "loader.log", "w+") as log:
                    process = subprocess.Popen([os.environ["OW_E2E_LOADER_BIN"], "--dedup"], env=env,
                                               stdout=log, stderr=log)
                    for _ in range(300):
                        if process.poll() is not None:
                            log.flush(); log.seek(0)
                            self.fail("Loader exited: " + log.read()[-4000:])
                        try:
                            with socket.socket(socket.AF_UNIX) as probe:
                                probe.connect(sock)
                            break
                        except OSError:
                            time.sleep(0.1)
                    else:
                        self.fail("Loader socket did not become ready")
                    with db.cursor() as cur:
                        cur.execute("UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1")
                    jobs = [str(uuid.uuid4()), str(uuid.uuid4())]
                    for index, name in enumerate(("first", "second")):
                        migrate_catalog.loader_request(sock, "POST", "/jobs", {"request_id": jobs[index],
                            "object_key": "e2e/parallel/" + jobs[index], "source": name + ".zip"})
                        if index == 0:
                            self.assertTrue(_ParallelForward.arrived.wait(15), "first PUT did not start")
                    deadline = time.monotonic() + 15
                    while len(_ParallelForward.puts) < 2 and time.monotonic() < deadline:
                        time.sleep(0.1)
                    self.assertGreaterEqual(len(_ParallelForward.puts), 2, "second PUT did not start while first was blocked")
                    self.assertNotEqual(_ParallelForward.puts[0], _ParallelForward.puts[1])
                    _ParallelForward.release.set()
                    deadline = time.monotonic() + 45
                    while time.monotonic() < deadline:
                        states = [migrate_catalog.loader_request(sock, "GET", "/jobs/" + job)["status"] for job in jobs]
                        if states == ["complete", "complete"]:
                            break
                        self.assertNotIn("failed", states)
                        time.sleep(0.2)
                    else:
                        self.fail("parallel archives did not complete: " + repr(states))

                    # The second pair shares every chunk. The first upload is
                    # held open; the other job must wait rather than write the
                    # same chunks into a second pack at the same time.
                    shared = os.urandom(256 * 1024)
                    for name in ("third", "fourth"):
                        with zipfile.ZipFile(root / "source" / (name + ".zip"), "w", zipfile.ZIP_STORED) as archive:
                            archive.writestr("file.bin", shared)
                    _ParallelForward.arrived.clear()
                    _ParallelForward.release.clear()
                    _ParallelForward.puts.clear()
                    shared_jobs = [str(uuid.uuid4()), str(uuid.uuid4())]
                    for index, name in enumerate(("third", "fourth")):
                        migrate_catalog.loader_request(sock, "POST", "/jobs", {"request_id": shared_jobs[index],
                            "object_key": "e2e/parallel/" + shared_jobs[index], "source": name + ".zip"})
                        if index == 0:
                            self.assertTrue(_ParallelForward.arrived.wait(15), "shared PUT did not start")
                    deadline = time.monotonic() + 10
                    while time.monotonic() < deadline:
                        with db.cursor() as cur:
                            cur.execute("SELECT COUNT(*) FROM ow_dedup_retry_schedule WHERE job_id=%s", (shared_jobs[1],))
                            if cur.fetchone()[0]:
                                break
                        time.sleep(0.1)
                    else:
                        self.fail("shared chunks did not cause a deferred retry")
                    self.assertEqual(len(_ParallelForward.puts), 1, "shared chunks were uploaded concurrently")
                    _ParallelForward.release.set()
                    deadline = time.monotonic() + 45
                    while time.monotonic() < deadline:
                        states = [migrate_catalog.loader_request(sock, "GET", "/jobs/" + job)["status"] for job in shared_jobs]
                        if states == ["complete", "complete"]:
                            break
                        self.assertNotIn("failed", states)
                        time.sleep(0.2)
                    else:
                        self.fail("shared archives did not complete: " + repr(states))
                    self.assertEqual(len(_ParallelForward.puts), 1, "the shared chunks were not reused")

                    # Two separate resources may upload in parallel while
                    # preserving the contents and versions of both objects.
                    payloads = [os.urandom(16384), os.urandom(16384)]
                    for index, content in enumerate(payloads):
                        (root / "source" / f"resource-{index}.bin").write_bytes(content)
                    _ParallelForward.puts.clear()
                    _ParallelForward.arrived.clear()
                    _ParallelForward.release.clear()
                    _ParallelForward.block_objects = True
                    resource_jobs = [str(uuid.uuid4()), str(uuid.uuid4())]
                    for index, job in enumerate(resource_jobs):
                        migrate_catalog.loader_request(sock, "POST", "/jobs/files/put", {
                            "request_id": job, "object_key": f"resource/e2e/{job}.bin",
                            "source": f"resource-{index}.bin",
                            "attributes": {"content_type": "application/octet-stream"},
                        })
                    deadline = time.monotonic() + 20
                    while len(_ParallelForward.puts) < 2 and time.monotonic() < deadline:
                        time.sleep(0.1)
                    self.assertGreaterEqual(len(_ParallelForward.puts), 2, "resource PUTs did not overlap")
                    _ParallelForward.release.set()
                    deadline = time.monotonic() + 45
                    while time.monotonic() < deadline:
                        states = [migrate_catalog.loader_request(sock, "GET", "/jobs/" + job)["status"] for job in resource_jobs]
                        if states == ["complete", "complete"]:
                            break
                        self.assertNotIn("failed", states)
                        time.sleep(0.2)
                    else:
                        self.fail("parallel resources did not complete: " + repr(states))
                    for index, job in enumerate(resource_jobs):
                        with db.cursor() as cur:
                            cur.execute("SELECT s3_key FROM ow_dedup_file_versions WHERE job_id=%s AND state='live'", (job,))
                            row = cur.fetchone()
                        self.assertIsNotNone(row)
                        key = row[0].decode() if isinstance(row[0], bytes) else row[0]
                        content = s3.get_object(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Key=prefix + "/" + key)["Body"].read()
                        self.assertEqual(content, payloads[index])

                    # Two jobs for the same key cannot write at the same time.
                    _ParallelForward.puts.clear()
                    _ParallelForward.arrived.clear()
                    _ParallelForward.release.clear()
                    same_key = "resource/e2e/shared-" + uuid.uuid4().hex + ".bin"
                    conflict_jobs = [str(uuid.uuid4()), str(uuid.uuid4())]
                    for index, job in enumerate(conflict_jobs):
                        migrate_catalog.loader_request(sock, "POST", "/jobs/files/put", {
                            "request_id": job, "object_key": same_key,
                            "source": f"resource-{index}.bin",
                            "attributes": {"content_type": "application/octet-stream"},
                        })
                        if index == 0:
                            self.assertTrue(_ParallelForward.arrived.wait(15), "first resource PUT did not start")
                    time.sleep(2)
                    self.assertEqual(len(_ParallelForward.puts), 1, "same-key resources overlapped")
                    _ParallelForward.release.set()
                    deadline = time.monotonic() + 45
                    while time.monotonic() < deadline:
                        states = [migrate_catalog.loader_request(sock, "GET", "/jobs/" + job)["status"] for job in conflict_jobs]
                        if all(state in ("complete", "failed") for state in states):
                            break
                        time.sleep(0.2)
                    else:
                        self.fail("same-key jobs did not finish: " + repr(states))
                    self.assertEqual(states[0], "complete")

                    # A process crash while independent writes are in flight
                    # must not lose either job or corrupt either object.
                    _ParallelForward.puts.clear()
                    _ParallelForward.arrived.clear()
                    _ParallelForward.release.clear()
                    restart_jobs = [str(uuid.uuid4()), str(uuid.uuid4())]
                    for index, job in enumerate(restart_jobs):
                        migrate_catalog.loader_request(sock, "POST", "/jobs/files/put", {
                            "request_id": job, "object_key": f"resource/e2e/restart-{job}.bin",
                            "source": f"resource-{index}.bin",
                            "attributes": {"content_type": "application/octet-stream"},
                        })
                    deadline = time.monotonic() + 20
                    while len(_ParallelForward.puts) < 2 and time.monotonic() < deadline:
                        time.sleep(0.1)
                    self.assertGreaterEqual(len(_ParallelForward.puts), 2, "restart PUTs did not overlap")
                    process.kill()
                    process.wait(timeout=10)
                    _ParallelForward.release.set()
                    process = subprocess.Popen([os.environ["OW_E2E_LOADER_BIN"], "--dedup"], env=env,
                                               stdout=log, stderr=log)
                    for _ in range(300):
                        if process.poll() is not None:
                            log.flush(); log.seek(0)
                            self.fail("Loader failed to restart: " + log.read()[-4000:])
                        try:
                            with socket.socket(socket.AF_UNIX) as probe:
                                probe.connect(sock)
                            break
                        except OSError:
                            time.sleep(0.1)
                    else:
                        self.fail("Loader socket did not return after crash")
                    deadline = time.monotonic() + 90
                    while time.monotonic() < deadline:
                        states = [migrate_catalog.loader_request(sock, "GET", "/jobs/" + job)["status"] for job in restart_jobs]
                        if states == ["complete", "complete"]:
                            break
                        self.assertNotIn("failed", states)
                        time.sleep(0.2)
                    else:
                        self.fail("resources did not recover after crash: " + repr(states))
                    for index, job in enumerate(restart_jobs):
                        with db.cursor() as cur:
                            cur.execute("SELECT s3_key FROM ow_dedup_file_versions WHERE job_id=%s AND state='live'", (job,))
                            row = cur.fetchone()
                        self.assertIsNotNone(row)
                        key = row[0].decode() if isinstance(row[0], bytes) else row[0]
                        content = s3.get_object(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Key=prefix + "/" + key)["Body"].read()
                        self.assertEqual(content, payloads[index])
        finally:
            _ParallelForward.release.set()
            if process is not None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill(); process.wait()
            if proxy is not None:
                proxy.shutdown(); proxy.server_close()
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Prefix=prefix + "/"):
                objects = [{"Key": item["Key"]} for item in page.get("Contents", [])]
                if objects:
                    s3.delete_objects(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Delete={"Objects": objects})
            db.close()
