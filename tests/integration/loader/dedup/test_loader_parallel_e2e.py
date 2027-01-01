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


@unittest.skipUnless(os.getenv("OW_LOADER_GC_RACE") == "1", "requires isolated MySQL, Garage and NATS")
class ReclaimedCheckpoint(unittest.TestCase):
    """Hold only a new chunk, so GC can reclaim the omitted shared one."""

    def sql(self, stmt, *args):
        with self.db.cursor() as cur:
            cur.execute(stmt, args)
            return cur.fetchall()

    def wait_for(self, condition, message):
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            self.assertIsNone(self.loader.poll(), "Loader exited")
            if condition():
                return
            time.sleep(0.05)
        self.fail(message)

    def launch(self, argv, **kwargs):
        process = subprocess.Popen(argv, **kwargs)

        def stop():
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()

        self.addCleanup(stop)
        return process

    def setUp(self):
        import asyncio
        import nats
        from urllib.parse import urlsplit, unquote

        env = os.environ
        db_name = env["OW_DEDUP_TEST_DATABASE_NAME"]
        db_url = env["OW_DEDUP_TEST_DATABASE_URL"]
        parsed = urlsplit(db_url)
        self.assertEqual(parsed.hostname, "127.0.0.1")
        self.assertEqual(parsed.path, "/" + db_name)
        self.assertRegex(db_name, r"^ow_dedup_[a-zA-Z0-9_]+_test$")
        self.db = pymysql.connect(
            host=parsed.hostname,
            port=parsed.port or 3306,
            user=unquote(parsed.username),
            password=unquote(parsed.password or ""),
            database=db_name,
            autocommit=True,
        )
        self.addCleanup(self.db.close)
        self.assertFalse(self.sql("SHOW TABLES"), "use an empty test database")
        self.bucket = env["OW_CHURN_BUCKET"]
        self.assertTrue(self.bucket.startswith("ow-churn-test-"))
        self.assertIn(env["AWS_ENDPOINT_URL"], ("http://127.0.0.1:3900", "http://127.0.0.1:13900"))
        self.s3 = boto3.client(
            "s3", endpoint_url=env["AWS_ENDPOINT_URL"], region_name=env["AWS_DEFAULT_REGION"]
        )
        self.assertEqual(self.s3.list_objects_v2(Bucket=self.bucket)["KeyCount"], 0)

        temp = tempfile.TemporaryDirectory(prefix="ow-gc-race-")
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        for directory in ("source", "staging", "state", "run"):
            (root / directory).mkdir(mode=0o700)
        self.source = root / "source"
        self.sock = str(root / "run" / "loader.sock")
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        broker = self.launch(
            [
                env["OW_DEDUP_TEST_NATS_BINARY"],
                "-a",
                "127.0.0.1",
                "-p",
                str(port),
                "-js",
                "-sd",
                str(root / "nats"),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        url = f"nats://127.0.0.1:{port}"

        async def create_stream():
            for _ in range(150):
                self.assertIsNone(broker.poll(), "NATS exited")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                        break
                except OSError:
                    await asyncio.sleep(0.05)
            else:
                self.fail("NATS startup timed out")
            nc = await nats.connect(url, connect_timeout=2, max_reconnect_attempts=1)
            try:
                await nc.jetstream().add_stream(name="OW_CHURN", subjects=["ow.test.gc"])
            finally:
                await nc.close()

        asyncio.run(create_stream())

        config = env.copy()
        for name in ("common", "dedup-loader", "hot-queue"):
            template = Path(__file__).resolve().parents[4] / "config" / (name + ".env.example")
            for line in template.read_text(encoding="utf-8-sig").splitlines():
                if line and not line.startswith("#") and "=" in line:
                    key, value = line.split("=", 1)
                    config[key] = value
        config.update(MAIN_DIR=str(root / "state"), RUST_LOG="warn", TRANSFER_JWT_TTL_SECONDS="900")
        opts = dict(
            SOCKET=self.sock,
            SOURCE_ROOT=self.source,
            FILE_SOURCE_ROOT=self.source,
            STAGING_ROOT=root / "staging",
            DATABASE_URL=db_url,
            DATABASE_NAME=db_name,
            S3_ENDPOINT=env["AWS_ENDPOINT_URL"],
            S3_BUCKET=self.bucket,
            S3_REGION=env["AWS_DEFAULT_REGION"],
            S3_ACCESS_KEY=env["AWS_ACCESS_KEY_ID"],
            S3_SECRET_KEY=env["AWS_SECRET_ACCESS_KEY"],
            DISK_RESERVE_BYTES=0,
            STAGING_LIMIT_BYTES=67108864,
            STAGING_TOTAL_BYTES=134217728,
            PACK_BYTES=1048576,
            ARCHIVE_WORKERS=4,
            RESOURCE_WORKERS=1,
            DB_MAX_CONNECTIONS=18,
            PACK_UPLOAD_CONCURRENCY=4,
            PACK_UPLOAD_MEMORY_BYTES=16777216,
            WORKER_RETRY_SECONDS=1,
            WORKER_IDLE_SECONDS=1,
            PACK_CONFIRM_INTERVAL_SECONDS=1,
            GC_ENABLED=1,
            GC_MANIFEST_READERS_PROTECTED=1,
            GC_BUCKET_UNVERSIONED=1,
            GC_NATS_URL=url,
            GC_NATS_STREAM="OW_CHURN",
            GC_NATS_SUBJECT="ow.test.gc",
            GC_INTERVAL_SECONDS=1,
        )
        config.update({"OW_DEDUP_" + key: str(value) for key, value in opts.items()})
        self.config = config
        self.start_loader()

    def start_loader(self):
        self.loader = self.launch([os.environ["OW_E2E_LOADER_BIN"], "--dedup"], env=self.config)

        def listening():
            with socket.socket(socket.AF_UNIX) as probe:
                return probe.connect_ex(self.sock) == 0

        self.wait_for(listening, "Loader socket missing")
        self.sql("UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP(6) WHERE id=1")

    def submit(self, name, delete=False):
        request_id = str(uuid.uuid4())
        body = {"request_id": request_id, "object_key": "overlap/" + name}
        if not delete:
            body["source"] = name + ".zip"
        reply = migrate_catalog.loader_request(self.sock, "POST", "/jobs/delete" if delete else "/jobs", body)
        self.assertEqual(reply["id"], request_id)
        return request_id

    def test_reclaimed_frame_and_source_identity(self):
        import hashlib
        import zstandard

        for changed in (False, True):
            with self.subTest(changed=changed):
                old, new = "old" + str(changed), "new" + str(changed)
                shared, unique = os.urandom(16384), os.urandom(16384)
                shared_id = hashlib.sha256(shared).digest()
                gate = hashlib.sha256(unique).digest()

                def archive(name, files):
                    with zipfile.ZipFile(self.source / (name + ".zip"), "w") as archive_file:
                        for index, data in enumerate(files):
                            archive_file.writestr(str(index), data)

                archive(old, [shared, os.urandom(16384)])
                archive(new, [shared, unique, shared])
                source = self.source / (new + ".zip")
                original = source.read_bytes()
                first = self.submit(old)

                def state(job):
                    return self.sql("SELECT status,error FROM ow_dedup_jobs WHERE id=%s", job)[0]

                self.wait_for(lambda: state(first)[0] == "complete", "first archive did not commit")
                intent = uuid.uuid4().bytes
                self.sql("INSERT INTO ow_dedup_operation_intents(id,phase) VALUES (%s,'reserved')", intent)
                try:
                    self.sql(
                        "INSERT INTO ow_dedup_operation_resources(kind,resource,intent_id) "
                        "VALUES ('chunk',%s,%s)",
                        gate,
                        intent,
                    )
                    job = self.submit(new)
                    self.wait_for(
                        lambda: self.sql(
                            "SELECT c.digest FROM ow_dedup_prepared_chunks c JOIN ow_dedup_retry_schedule r "
                            "ON r.job_id=c.job_id WHERE c.job_id=%s AND c.digest=%s",
                            job,
                            gate,
                        ),
                        "new job did not postpone its checkpoint",
                    )
                    self.assertFalse(
                        self.sql(
                            "SELECT digest FROM ow_dedup_prepared_chunks " "WHERE job_id=%s AND digest=%s",
                            job,
                            shared_id,
                        )
                    )
                    deletion = self.submit(old, delete=True)
                    self.wait_for(
                        lambda: not self.sql("SELECT digest FROM ow_dedup_chunks WHERE digest=%s", shared_id),
                        "GC did not reclaim shared frame",
                    )
                    self.assertEqual(state(deletion)[0], "complete")
                    if changed:
                        replacement = os.urandom(len(shared))
                        archive(new, [replacement, unique, replacement])
                        self.assertEqual(source.stat().st_size, len(original))
                finally:
                    self.sql("DELETE FROM ow_dedup_operation_intents WHERE id=%s", intent)
                self.wait_for(lambda: state(job)[0] in ("complete", "failed"), "no final result")
                self.assertFalse(
                    self.sql("SELECT job_id FROM ow_dedup_prepared_archives WHERE job_id=%s", job)
                )
                self.assertFalse(self.sql("SELECT job_id FROM ow_dedup_operation_jobs WHERE job_id=%s", job))
                if changed:
                    self.assertEqual(state(job)[0], "failed")
                    self.assertIn("source changed", state(job)[1])
                    self.assertFalse(
                        self.sql(
                            "SELECT object_key FROM ow_dedup_archives WHERE object_key=%s",
                            ("overlap/" + new).encode(),
                        )
                    )
                    self.assertFalse(
                        self.sql(
                            "SELECT digest FROM ow_dedup_chunks WHERE digest IN (%s,%s)", shared_id, gate
                        )
                    )
                    # The expected identity survives a process restart and a
                    # manual retry. Reinstating the exact original must work.
                    self.loader.terminate()
                    self.loader.wait(timeout=15)
                    self.start_loader()
                    for restore in (False, True):
                        if restore:
                            source.write_bytes(original)
                        reply = migrate_catalog.loader_request(self.sock, "POST", "/jobs/" + job + "/retry")
                        self.assertEqual(reply["id"], job)
                        self.wait_for(lambda: state(job)[0] in ("complete", "failed"), "no retry result")
                        if not restore:
                            self.assertEqual(state(job)[0], "failed")
                            self.assertIn("source changed", state(job)[1])
                self.assertEqual(state(job), ("complete", None))
                self.assertFalse(self.sql("SELECT job_id FROM ow_dedup_restage_sources WHERE job_id=%s", job))
                for digest, expected in ((shared_id, shared), (gate, unique)):
                    rows = self.sql(
                        "SELECT c.reference_count,p.s3_key,c.pack_offset,c.stored_bytes "
                        "FROM ow_dedup_chunks c JOIN ow_dedup_packs p ON p.id=c.pack_id "
                        "WHERE c.digest=%s AND p.state='committed'",
                        digest,
                    )
                    self.assertEqual(len(rows), 1)
                    count, key, offset, size = rows[0]
                    self.assertEqual(count, 1, "duplicates within one archive must count once")
                    pack = self.s3.get_object(Bucket=self.bucket, Key=key.decode())["Body"].read()
                    self.assertEqual(
                        zstandard.ZstdDecompressor().decompress(pack[offset : offset + size]), expected
                    )
