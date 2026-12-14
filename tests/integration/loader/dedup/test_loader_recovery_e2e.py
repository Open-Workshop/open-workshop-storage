"""Opt-in process restart test; requires isolated local MySQL and Garage."""

import os
import select
import socket
import socketserver
import subprocess
import sys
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

sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "migration"))
import migrate_catalog


class _Forward(socketserver.BaseRequestHandler):
    fail_next_pack = False
    held_request = None
    observed = []
    gate = threading.Lock()

    def handle(self):
        try:
            header = b""
            while b"\r\n\r\n" not in header and len(header) < 65536:
                chunk = self.request.recv(4096)
                if not chunk:
                    return
                header += chunk
            with self.gate:
                type(self).observed.append(header.split(b"\r\n", 1)[0].decode("ascii", errors="replace"))
                fail = self.fail_next_pack and header.startswith(b"PUT ") and b"/packs/" in header.split(b"\r\n", 1)[0]
                if fail:
                    type(self).fail_next_pack = False
            if fail:
                # Keep the original request in memory and release it to the
                # local S3 later, simulating a PUT whose response was lost.
                end = header.index(b"\r\n\r\n") + 4
                lines = header[:end].split(b"\r\n")
                sizes = [line.split(b":", 1)[1].strip() for line in lines if line.lower().startswith(b"content-length:")]
                if len(sizes) != 1:
                    return
                expected = end + int(sizes[0])
                while len(header) < expected:
                    chunk = self.request.recv(min(65536, expected - len(header)))
                    if not chunk:
                        return
                    header += chunk
                with self.gate:
                    type(self).held_request = header
                self.request.sendall(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                return
            with socket.create_connection(("127.0.0.1", 3900), timeout=5) as upstream:
                upstream.sendall(header)
                peers = (self.request, upstream)
                while True:
                    ready, _, _ = select.select(peers, [], [], 10)
                    if not ready:
                        break
                    for peer in ready:
                        data = peer.recv(65536)
                        if not data:
                            return
                        (upstream if peer is self.request else self.request).sendall(data)
        except OSError:
            return


class _Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


@unittest.skipUnless(os.getenv("OW_STORAGE_E2E_TEST") == "1", "requires isolated local test services")
class RestartAfterRefusedUpload(unittest.TestCase):
    def test_refused_pack_resumes_after_process_restart(self):
        database = os.environ["OW_E2E_RECOVERY_DATABASE"]
        self.assertTrue(database.startswith("ow_dedup_") and database.endswith("_test"))
        self.assertEqual(os.environ["AWS_ENDPOINT_URL"], "http://127.0.0.1:3900")
        user, password = os.environ["MYSQL_USER"], os.environ["MYSQL_PASSWORD"]
        db = pymysql.connect(host="127.0.0.1", user=user, password=password, database=database,
                             autocommit=True)
        prefix = "__ow_probe__/restart-" + uuid.uuid4().hex
        job_id = str(uuid.uuid4())
        process = None
        proxy = None
        proxy_thread = None
        s3 = boto3.client("s3", endpoint_url="http://127.0.0.1:3900",
                          aws_access_key_id=os.environ["GARAGE_DEFAULT_ACCESS_KEY"],
                          aws_secret_access_key=os.environ["GARAGE_DEFAULT_SECRET_KEY"],
                          region_name=os.environ.get("AWS_DEFAULT_REGION", "garage"))
        try:
            with tempfile.TemporaryDirectory(prefix="ow-recovery-e2e-") as temp:
                root = Path(temp)
                for directory in ("source", "staging", "run"):
                    (root / directory).mkdir(mode=0o700)
                with zipfile.ZipFile(root / "source" / "input.zip", "w", zipfile.ZIP_STORED) as archive:
                    archive.writestr("file.bin", os.urandom(2 * 1024 * 1024))
                # The endpoint remains closed until the first PUT fails.
                with socket.socket() as reservation:
                    reservation.bind(("127.0.0.1", 0))
                    port = reservation.getsockname()[1]
                endpoint = f"http://127.0.0.1:{port}"
                sock = str(root / "run" / "loader.sock")
                env = os.environ.copy()
                env.update({"OW_DEDUP_SOCKET": sock, "OW_DEDUP_SOURCE_ROOT": str(root / "source"),
                    "OW_DEDUP_FILE_SOURCE_ROOT": str(root / "source"), "OW_DEDUP_STAGING_ROOT": str(root / "staging"),
                    "OW_DEDUP_DATABASE_URL": f"mysql://{quote(user, safe='')}:{quote(password, safe='')}@127.0.0.1/{database}",
                    "OW_DEDUP_DATABASE_NAME": database, "OW_DEDUP_S3_ENDPOINT": endpoint,
                    "OW_DEDUP_S3_BUCKET": os.environ["GARAGE_DEFAULT_BUCKET"], "OW_DEDUP_S3_PREFIX": prefix,
                    "OW_DEDUP_S3_REGION": os.environ.get("AWS_DEFAULT_REGION", "garage"),
                    "OW_DEDUP_S3_ACCESS_KEY": os.environ["GARAGE_DEFAULT_ACCESS_KEY"],
                    "OW_DEDUP_S3_SECRET_KEY": os.environ["GARAGE_DEFAULT_SECRET_KEY"],
                    "OW_DEDUP_DISK_RESERVE_BYTES": "0", "OW_DEDUP_STAGING_LIMIT_BYTES": "67108864",
                    "OW_DEDUP_STAGING_TOTAL_BYTES": "67108864", "OW_DEDUP_PACK_BYTES": "1048576", "OW_DEDUP_LAYOUT_CHECKPOINT_INTERVAL": "4", "OW_DEDUP_LAYOUT_MAX_CHECKPOINTS": "4096", "OW_DEDUP_LAYOUT_MAX_BYTES": "1048576", "OW_DEDUP_LAYOUT_MAX_RANGE_BYTES": "1048576",
                    "OW_DEDUP_ARCHIVE_WORKERS": "1",
                    "OW_DEDUP_PACK_UPLOAD_CONCURRENCY": "2", "OW_DEDUP_PACK_UPLOAD_MEMORY_BYTES": "5242880",
                    # Longer than the independent-job deadline below: a worker
                    # must not sit in the old confirmation polling loop.
                    "OW_DEDUP_S3_TIMEOUT_SECONDS": "5", "OW_DEDUP_PACK_CONFIRM_TIMEOUT_SECONDS": "30",
                    "OW_DEDUP_PACK_CONFIRM_INTERVAL_SECONDS": "3", "OW_DEDUP_WORKER_RETRY_SECONDS": "30",
                    "OW_DEDUP_PUBLIC_ARCHIVE_UPLOADS": "0", "OW_DEDUP_PUBLIC_IMAGE_UPLOADS": "0", "OW_DEDUP_GC_ENABLED": "0",
                    "OW_DEDUP_MANAGER_CALLBACKS": "0", "OW_DEDUP_S3_VERIFY_MODE": "readback", "RUST_LOG": "warn"})
                with open(root / "loader.log", "w+") as log:
                    def start():
                        child = subprocess.Popen([os.environ["OW_E2E_LOADER_BIN"], "--dedup"], env=env,
                                                 stdout=log, stderr=log)
                        for _ in range(300):
                            if child.poll() is not None:
                                log.flush(); log.seek(0)
                                self.fail("Loader exited: " + log.read()[-4000:])
                            try:
                                with socket.socket(socket.AF_UNIX) as probe:
                                    probe.connect(sock)
                                return child
                            except OSError:
                                time.sleep(0.1)
                        child.kill(); child.wait()
                        self.fail("Loader socket did not become ready")
                    process = start()
                    with db.cursor() as cur:
                        cur.execute("UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1")
                    migrate_catalog.loader_request(sock, "POST", "/jobs", {"request_id": job_id,
                        "object_key": "e2e/recovery/" + job_id, "source": "input.zip"})
                    pack_id = None
                    deadline = time.monotonic() + 60
                    while time.monotonic() < deadline:
                        with db.cursor() as cur:
                            cur.execute("UPDATE ow_dedup_control SET updated_at=CURRENT_TIMESTAMP() WHERE id=1")
                            cur.execute("SELECT a.pack_id FROM ow_dedup_operation_packs a JOIN ow_dedup_operation_jobs j ON j.intent_id=a.intent_id JOIN ow_dedup_prepared_archives s ON s.job_id=j.job_id WHERE j.job_id=%s AND a.state='ready'", (job_id,))
                            row = cur.fetchone()
                        if row:
                            pack_id = row[0]
                            break
                        if process.poll() is not None:
                            self.fail("Loader exited before creating the durable checkpoint")
                        time.sleep(0.1)
                    self.assertIsNotNone(pack_id, "refused pack did not become ready for retry")
                    process.kill(); process.wait(timeout=10)
                    # The second process must use the sealed checkpoint even
                    # when the original test archive is no longer available.
                    (root / "source" / "input.zip").unlink()
                    proxy = _Server(("127.0.0.1", port), _Forward)
                    proxy_thread = threading.Thread(target=proxy.serve_forever, daemon=True)
                    proxy_thread.start()
                    process = start()
                    deadline = time.monotonic() + 90
                    job = None
                    while time.monotonic() < deadline:
                        with db.cursor() as cur:
                            cur.execute("UPDATE ow_dedup_control SET updated_at=CURRENT_TIMESTAMP() WHERE id=1")
                        job = migrate_catalog.loader_request(sock, "GET", "/jobs/" + job_id)
                        if job["status"] in ("complete", "failed"):
                            break
                        time.sleep(0.2)
                    self.assertIsNotNone(job)
                    self.assertEqual(job["status"], "complete", job.get("error"))
                    with db.cursor() as cur:
                        cur.execute("SELECT CAST(state AS CHAR) FROM ow_dedup_packs WHERE id=%s", (pack_id,))
                        self.assertEqual(cur.fetchone()[0], "committed")

                    # A lost/failed response with no visible object is
                    # ambiguous. It retains its intent but must not prevent a
                    # separate archive from making progress.
                    # Restart to close the previous keep-alive connection, so
                    # the proxy can intercept the next independent PUT.
                    process.kill(); process.wait(timeout=10)
                    process = start()
                    shared_bytes = os.urandom(180000)
                    with zipfile.ZipFile(root / "source" / "unknown.zip", "w", zipfile.ZIP_STORED) as archive:
                        archive.writestr("file.bin", shared_bytes)
                    with zipfile.ZipFile(root / "source" / "conflict.zip", "w", zipfile.ZIP_STORED) as archive:
                        archive.writestr("file.bin", shared_bytes)
                    with zipfile.ZipFile(root / "source" / "other.zip", "w", zipfile.ZIP_STORED) as archive:
                        archive.writestr("file.bin", os.urandom(180000))
                    uncertain_id, conflict_id, other_id = str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())
                    with _Forward.gate:
                        _Forward.fail_next_pack = True
                    migrate_catalog.loader_request(sock, "POST", "/jobs", {"request_id": uncertain_id,
                        "object_key": "e2e/unknown/" + uncertain_id, "source": "unknown.zip"})
                    scheduled = False
                    deadline = time.monotonic() + 30
                    while time.monotonic() < deadline:
                        with db.cursor() as cur:
                            cur.execute("UPDATE ow_dedup_control SET updated_at=CURRENT_TIMESTAMP() WHERE id=1")
                            cur.execute("SELECT COUNT(*) FROM ow_dedup_retry_schedule WHERE job_id=%s AND retry_at>CURRENT_TIMESTAMP()", (uncertain_id,))
                            scheduled = cur.fetchone()[0] == 1
                        if scheduled:
                            break
                        time.sleep(0.05)
                    self.assertTrue(scheduled, f"uncertain job was not delayed; requests: {_Forward.observed[-20:]}")
                    with db.cursor() as cur:
                        cur.execute("SELECT p.id,p.s3_key FROM ow_dedup_operation_jobs j JOIN ow_dedup_operation_packs a ON a.intent_id=j.intent_id JOIN ow_dedup_packs p ON p.id=a.pack_id WHERE j.job_id=%s", (uncertain_id,))
                        uncertain_pack, uncertain_key = cur.fetchone()
                        uncertain_key = uncertain_key.decode()
                        cur.execute("SELECT CAST(r.kind AS CHAR),COUNT(*) FROM ow_dedup_operation_jobs j JOIN ow_dedup_operation_resources r ON r.intent_id=j.intent_id WHERE j.job_id=%s GROUP BY r.kind", (uncertain_id,))
                        reservations = dict(cur.fetchall())
                        self.assertGreater(reservations.get("chunk", 0), 0)
                        self.assertGreater(reservations.get("pack", 0), 0)
                    migrate_catalog.loader_request(sock, "POST", "/jobs", {"request_id": conflict_id,
                        "object_key": "e2e/conflict/" + conflict_id, "source": "conflict.zip"})
                    migrate_catalog.loader_request(sock, "POST", "/jobs", {"request_id": other_id,
                        "object_key": "e2e/other/" + other_id, "source": "other.zip"})
                    other = None
                    deadline = time.monotonic() + 15
                    while time.monotonic() < deadline:
                        other = migrate_catalog.loader_request(sock, "GET", "/jobs/" + other_id)
                        if other["status"] in ("complete", "failed"):
                            break
                        time.sleep(0.1)
                    self.assertIsNotNone(other)
                    self.assertEqual(other["status"], "complete", other.get("error"))
                    deadline = time.monotonic() + 30
                    while time.monotonic() < deadline:
                        with db.cursor() as cur:
                            cur.execute("UPDATE ow_dedup_control SET updated_at=CURRENT_TIMESTAMP() WHERE id=1")
                        uncertain = migrate_catalog.loader_request(sock, "GET", "/jobs/" + uncertain_id)
                        conflict = migrate_catalog.loader_request(sock, "GET", "/jobs/" + conflict_id)
                        if uncertain["status"] == "complete" and conflict["status"] == "complete":
                            break
                        time.sleep(0.1)
                    self.assertEqual(uncertain["status"], "complete", uncertain.get("error"))
                    self.assertEqual(conflict["status"], "complete", conflict.get("error"))
                    with _Forward.gate:
                        held = _Forward.held_request
                    self.assertIsNotNone(held, "proxy did not retain the ambiguous PUT")
                    self.assertIn(uncertain_key.encode(), held.split(b"\r\n", 1)[0])
                    with db.cursor() as cur:
                        cur.execute("SELECT COUNT(*) FROM ow_dedup_late_put_guards WHERE pack_id=%s", (uncertain_pack,))
                        self.assertEqual(cur.fetchone()[0], 1, "a late PUT must protect the pack from deletion")
                    object_key = prefix + "/" + uncertain_key
                    before = s3.get_object(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Key=object_key)["Body"].read()
                    # Let the original request arrive after the retry published.
                    with socket.create_connection(("127.0.0.1", 3900), timeout=5) as upstream:
                        upstream.sendall(held)
                        response = upstream.recv(4096)
                    self.assertIn(response.split(b"\r\n", 1)[0].split()[1], (b"200", b"412"))
                    after = s3.get_object(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Key=object_key)["Body"].read()
                    self.assertEqual(before, after, "late original PUT must not alter pack bytes")
        finally:
            if process is not None and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill(); process.wait()
            if proxy is not None:
                proxy.shutdown(); proxy.server_close()
            if proxy_thread is not None:
                proxy_thread.join(timeout=5)
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Prefix=prefix + "/"):
                for obj in page.get("Contents", []):
                    self.assertTrue(obj["Key"].startswith(prefix + "/"))
                    s3.delete_object(Bucket=os.environ["GARAGE_DEFAULT_BUCKET"], Key=obj["Key"])
            db.close()


if __name__ == "__main__":
    unittest.main()
