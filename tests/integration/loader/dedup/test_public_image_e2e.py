"""Opt-in end-to-end image upload using an isolated local MySQL and Garage bucket.

OW_IMAGE_E2E=1 requires OW_IMAGE_TEST_DB_URL, OW_IMAGE_TEST_DB_NAME (ending
in _test), OW_IMAGE_TEST_LOADER_BIN, AWS_ENDPOINT_URL=http://127.0.0.1:3900,
OW_IMAGE_TEST_BUCKET, OW_IMAGE_TEST_HOT_BUCKET and the usual AWS credentials.
Both buckets must be dedicated to this test run. This test never connects to
remote services. Set OW_IMAGE_TEST_NGINX_BIN to also exercise the proxy template.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import http.client
import http.server
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.parse
import uuid
import zipfile

import boto3
import pymysql

SECRET = b"local-image-e2e-secret"
MANAGE_TOKEN = "ow-e2e-manage-token"
MANAGE_HASH = "$2b$04$NLFy4fZ2wr7SPRRlH82c5OHzPwHC1p.yKdGGfwAIhuuhTK0mO1Q.2"


def signed(payload):
    def part(value):
        return base64.urlsafe_b64encode(value).rstrip(b"=")

    head = part(b'{"alg":"HS256","typ":"JWT"}')
    body = part(json.dumps(payload, separators=(",", ":")).encode())
    message = head + b"." + body
    return (
        message + b"." + part(hmac.digest(SECRET, message, hashlib.sha256))
    ).decode()


def management_headers(operation, fields):
    grant = signed({
        **fields,
        "operation": operation,
        "aud": "storage-management",
        "iss": "manager",
        "exp": int(time.time()) + 60,
    })
    return {
        "Content-Type": "application/x-www-form-urlencoded",
        "Authorization": f"Bearer {grant}",
    }


def decode(token):
    head, body, signature = token.encode().split(b".")
    expected = base64.urlsafe_b64encode(
        hmac.digest(SECRET, head + b"." + body, hashlib.sha256)
    ).rstrip(b"=")
    if not hmac.compare_digest(signature, expected):
        raise ValueError("bad callback signature")
    return json.loads(base64.urlsafe_b64decode(body + b"=" * (-len(body) % 4)))


class UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("localhost", timeout=10)
        self.path = str(path)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


def call_unix(path, method, route, body=b"", headers=None):
    conn = UnixHTTP(path)
    try:
        conn.request(method, route, body=body, headers=headers or {})
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


def call_public(port, method, route, body=b"", headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        conn.request(method, route, body=body, headers=headers or {})
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


def websocket_first_state(port, job_id, token):
    key = base64.b64encode(os.urandom(16)).decode()
    request = (
        f"GET /transfer/ws/{job_id}?token={urllib.parse.quote(token)} HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
    ).encode()
    with socket.create_connection(("127.0.0.1", port), timeout=10) as conn:
        conn.sendall(request)
        buffer = b""
        while b"\r\n\r\n" not in buffer:
            data = conn.recv(4096)
            if not data:
                raise ValueError("websocket handshake ended early")
            buffer += data
        headers, buffer = buffer.split(b"\r\n\r\n", 1)
        if not headers.startswith(b"HTTP/1.1 101 "):
            raise ValueError("websocket upgrade failed")
        def read(count):
            nonlocal buffer
            while len(buffer) < count:
                data = conn.recv(4096)
                if not data:
                    raise ValueError("websocket frame ended early")
                buffer += data
            value, buffer = buffer[:count], buffer[count:]
            return value
        frame = read(2)
        if frame[0] & 15 != 1 or frame[1] & 128:
            raise ValueError("unexpected websocket frame")
        length = frame[1] & 127
        if length == 126:
            length = int.from_bytes(read(2), "big")
        elif length == 127:
            length = int.from_bytes(read(8), "big")
        if length > 16384:
            raise ValueError("oversized websocket frame")
        return json.loads(read(length))


@unittest.skipUnless(
    os.getenv("OW_IMAGE_E2E") == "1", "requires dedicated local services"
)
class PublicImageE2E(unittest.TestCase):
    def test_signed_image_upload_callback_and_s3_publication(self):
        dbname = os.environ["OW_IMAGE_TEST_DB_NAME"]
        bucket = os.environ["OW_IMAGE_TEST_BUCKET"]
        hot_bucket = os.environ["OW_IMAGE_TEST_HOT_BUCKET"]
        database_url = os.environ["OW_IMAGE_TEST_DB_URL"]
        parsed = urllib.parse.urlsplit(database_url)
        self.assertTrue(dbname.startswith("ow_dedup_") and dbname.endswith("_test"))
        self.assertEqual(parsed.hostname, "127.0.0.1")
        self.assertEqual(parsed.path.lstrip("/"), dbname)
        self.assertEqual(os.environ["AWS_ENDPOINT_URL"], "http://127.0.0.1:3900")
        self.assertTrue(bucket.startswith("ow-image-e2e-"))
        self.assertTrue(hot_bucket.startswith("ow-image-e2e-"))
        self.assertNotEqual(bucket, hot_bucket)
        database = pymysql.connect(
            host=parsed.hostname,
            port=parsed.port or 3306,
            user=urllib.parse.unquote(parsed.username),
            password=urllib.parse.unquote(parsed.password),
            database=dbname,
            autocommit=True,
        )
        s3 = boto3.client(
            "s3", endpoint_url=os.environ["AWS_ENDPOINT_URL"], region_name="us-east-1"
        )
        fixture = (
            Path(__file__).resolve().parents[3] / "fixtures" / "webp-color-index.webp"
        )
        image_bytes = fixture.read_bytes()
        with tempfile.TemporaryDirectory(prefix="ow-image-e2e-") as temp:
            root = Path(temp)
            source, staging, runtime = (root / "source", root / "staging", root / "run")
            for directory in (source, staging, runtime):
                directory.mkdir(mode=0o700)
            loader_socket = runtime / "loader.sock"
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as temporary:
                temporary.bind(("127.0.0.1", 0))
                loader_port = temporary.getsockname()[1]
            proxy_port = loader_port
            proxy = None
            nginx_bin = os.environ.get("OW_IMAGE_TEST_NGINX_BIN")
            if nginx_bin:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as temporary:
                    temporary.bind(("127.0.0.1", 0))
                    proxy_port = temporary.getsockname()[1]
                template = (Path(__file__).resolve().parents[4] / "config" / "nginx-dedup-loader.conf.example").read_text()
                values = {
                    "__LOADER_LOOPBACK_ADDRESS_AND_PORT__": f"127.0.0.1:{loader_port}",
                    "__PREPARE_BODY_LIMIT__": "1m", "__UPLOAD_BODY_LIMIT__": "10m",
                    "__CLIENT_BODY_TIMEOUT__": "60s", "__CONNECT_TIMEOUT__": "5s",
                    "__UPSTREAM_TIMEOUT__": "60s", "__WEBSOCKET_TIMEOUT__": "60s",
                    "__MANAGER_ADDRESS__": "127.0.0.1",
                }
                for name, value in values.items():
                    template = template.replace(name, value)
                upstream, locations = template.split("location = /transfer/prepare", 1)
                temp_paths = "".join(f"{name}_temp_path {root / name}; " for name in ("client_body", "proxy", "fastcgi", "uwsgi", "scgi"))
                nginx_config = root / "nginx.conf"
                nginx_config.write_text(f"pid {root / 'nginx.pid'}; error_log stderr; events {{}} http {{ access_log off; {temp_paths}{upstream} server {{ listen 127.0.0.1:{proxy_port}; location = /transfer/prepare{locations} }} }}")
                proxy = subprocess.Popen([nginx_bin, "-p", str(root), "-c", str(nginx_config), "-g", "daemon off;"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            received = []

            class Manager(http.server.BaseHTTPRequestHandler):
                def log_message(self, _format, *_args):
                    pass

                def do_POST(self):
                    try:
                        payload = decode(
                            self.headers["Authorization"].removeprefix("Bearer ")
                        )
                        if payload["status"] != "success":
                            raise ValueError("unexpected notification")
                        if payload["transfer_kind"] == "img":
                            storage_type = payload["storage_type"]
                            target_path = payload["target_path"]
                        elif payload["transfer_kind"] == "archive":
                            storage_type = "archive"
                            target_path = f"mods/{payload['mod_id']}/main.zip"
                        else:
                            raise ValueError("unexpected transfer kind")
                        move = {
                            "job_id": payload["job_id"],
                            "type": storage_type,
                            "path": target_path,
                        }
                        body = urllib.parse.urlencode(move).encode()
                        status, data = call_public(
                            proxy_port,
                            "POST",
                            "/transfer/move",
                            body,
                            management_headers("move", move),
                        )
                        if status == 200:
                            result = json.loads(data)
                            if result["final_bytes"] <= 0:
                                raise ValueError("empty published object")
                            received.append(payload)
                            self.send_response(200)
                        else:
                            self.send_response(503)
                    except Exception:
                        self.send_response(500)
                    self.end_headers()

            server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Manager)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            env = os.environ.copy()
            env.update(
                {
                    "OW_DEDUP_SOCKET": str(loader_socket),
                    "OW_DEDUP_SOURCE_ROOT": str(source),
                    "OW_DEDUP_FILE_SOURCE_ROOT": str(source),
                    "OW_DEDUP_STAGING_ROOT": str(staging),
                    "OW_DEDUP_DATABASE_URL": database_url,
                    "OW_DEDUP_DATABASE_NAME": dbname,
                    "OW_DEDUP_S3_ENDPOINT": os.environ["AWS_ENDPOINT_URL"],
                    "OW_DEDUP_S3_BUCKET": bucket,
                    "OW_DEDUP_S3_REGION": "us-east-1",
                    "OW_DEDUP_S3_ACCESS_KEY": os.environ["AWS_ACCESS_KEY_ID"],
                    "OW_DEDUP_S3_SECRET_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
                    "OW_DEDUP_S3_PREFIX": "",
                    "OW_DEDUP_DISK_RESERVE_BYTES": "0",
                    "OW_DEDUP_READ_BYTES_PER_SECOND": "100000000",
                    "OW_DEDUP_WORKER_RETRY_SECONDS": "1",
                    "OW_DEDUP_WORKER_IDLE_SECONDS": "1",
                    "OW_DEDUP_RECOVERY_INTERVAL_SECONDS": "60",
                    "OW_DEDUP_CLEANUP_INTERVAL_SECONDS": "600",
                    "OW_DEDUP_CLEANUP_TIMEOUT_SECONDS": "30",
                    "OW_DEDUP_CLEANUP_GRACE_SECONDS": "86400",
                    "OW_DEDUP_CLEANUP_BATCH_SIZE": "10",
                    "OW_DEDUP_CALLBACK_POLL_SECONDS": "1",
                    "OW_DEDUP_CALLBACK_BATCH_SIZE": "20",
                    "OW_DEDUP_INCOMING_UPLOAD_TIMEOUT_SECONDS": "60",
                    "OW_DEDUP_STAGING_LIMIT_BYTES": "1073741824",
                    "OW_DEDUP_STAGING_TOTAL_BYTES": "1073741824",
                    "OW_DEDUP_CHECKPOINT_MAX_CHUNKS": "10000",
                    "OW_DEDUP_CHECKPOINT_MAX_MANIFEST_BYTES": "1048576",
                    "OW_DEDUP_MAX_SOURCE_BYTES": "1073741824",
                    "OW_DEDUP_MAX_UNPACKED_BYTES": "1073741824",
                    "OW_DEDUP_PACK_BYTES": "1048576", "OW_DEDUP_LAYOUT_CHECKPOINT_INTERVAL": "4", "OW_DEDUP_LAYOUT_MAX_CHECKPOINTS": "4096", "OW_DEDUP_LAYOUT_MAX_BYTES": "1048576", "OW_DEDUP_LAYOUT_MAX_RANGE_BYTES": "1048576", "OW_DEDUP_PACK_UPLOAD_CONCURRENCY": "2", "OW_DEDUP_PACK_UPLOAD_MEMORY_BYTES": "5242880", "OW_DEDUP_RESOURCE_UPLOAD_CONCURRENCY": "2", "OW_DEDUP_RESOURCE_UPLOAD_MEMORY_BYTES": "33554432",
                    "OW_DEDUP_CHUNK_MIN_BYTES": "32768",
                    "OW_DEDUP_CHUNK_AVERAGE_BYTES": "131072",
                    "OW_DEDUP_CHUNK_MAX_BYTES": "524288",
                    "OW_DEDUP_COMPRESSION_LEVEL": "1",
                    "OW_DEDUP_MAX_ARCHIVE_ENTRIES": "100000",
                    "OW_DEDUP_S3_TIMEOUT_SECONDS": "60",
                    "OW_DEDUP_PACK_CONFIRM_TIMEOUT_SECONDS": "3",
                    "OW_DEDUP_PACK_CONFIRM_INTERVAL_SECONDS": "1",
                    "OW_DEDUP_S3_VERIFY_MODE": "readback",
                    "OW_DEDUP_INCOMING_LIMIT_BYTES": "10485760",
                    "OW_DEDUP_PUBLIC_ARCHIVE_UPLOADS": "1", "OW_DEDUP_GC_ENABLED": "0",
                    "OW_DEDUP_PUBLIC_IMAGE_UPLOADS": "1",
                    "OW_DEDUP_MANAGER_CALLBACKS": "1",
                    "OW_HOT_PUBLIC_LISTEN": f"127.0.0.1:{loader_port}",
                    "OW_HOT_S3_ENDPOINT": os.environ["AWS_ENDPOINT_URL"],
                    "OW_HOT_S3_BUCKET": hot_bucket,
                    "OW_HOT_S3_REGION": "us-east-1",
                    "OW_HOT_S3_ACCESS_KEY": os.environ["AWS_ACCESS_KEY_ID"],
                    "OW_HOT_S3_SECRET_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
                    "OW_HOT_QUEUE_MAX_FILES": "3",
                    "OW_HOT_QUEUE_MAX_BYTES": "10485760",
                    "OW_HOT_S3_PART_BYTES": "5242880",
                    "OW_HOT_S3_TIMEOUT_SECONDS": "30",
                    "OW_HOT_QUEUE_UPLOAD_IDLE_SECONDS": "30",
                    "OW_HOT_S3_MAX_CONCURRENT_UPLOADS": "2",
                    "OW_HOT_QUEUE_TICKET_TTL_SECONDS": "120",
                    "OW_HOT_QUEUE_NOTIFY_INTERVAL_MS": "100",
                    "OW_HOT_QUEUE_MAX_IMAGE_BYTES": "10485760",
                    "OW_DEDUP_IMAGE_MAX_OUTPUT_BYTES": "20971520",
                    "OW_DEDUP_IMAGE_MAX_PIXELS": "8388608",
                    "OW_HOT_QUEUE_RECOVERY_BATCH_SIZE": "10",
                    "OW_HOT_S3_RECOVERY_GRACE_SECONDS": "60",
                    "MAIN_DIR": str(staging),
                    "MANAGER_URL": f"http://127.0.0.1:{server.server_port}",
                    "ACCESS_SERVICE_URL": "http://127.0.0.1:7777",
                    "REDIS_PREFIX": "ow-image-e2e",
                    "TRANSFER_CALLBACK_TTL_SECONDS": "600",
                    "TRANSFER_CALLBACK_TIMEOUT_SECONDS": "30",
                    "TRANSFER_UPLOAD_CONCURRENCY": "1",
                    "TRANSFER_DOWNLOAD_CONCURRENCY": "1",
                    "TRANSFER_REPACK_CONCURRENCY": "1",
                    "ACCESS_SERVICE_TIMEOUT_SECONDS": "30",
                    "BLURHASH_COMPUTE_CONCURRENCY": "1",
                    "BLURHASH_REPORT_QUEUE_CAPACITY": "1024",
                    "BLURHASH_REPORT_MAX_PENDING": "1024",
                    "BLURHASH_REPORT_BATCH_SIZE": "128",
                    "BLURHASH_REPORT_MAX_TOUCHES": "16",
                    "BLURHASH_REPORT_INTERVAL_SECONDS": "10",
                    "BLURHASH_REPORT_TIMEOUT_SECONDS": "3",
                    "BLURHASH_METADATA_CONCURRENCY": "1",
                    "BLURHASH_MAX_IMAGES": "64",
                    "BLURHASH_MAX_DECODED_PIXELS": "8388608",
                    "BLURHASH_CACHE_SIZE": "64",
                    "BLURHASH_CACHE_MAX_BYTES": "1048576",
                    "BLURHASH_CACHE_TTL_SECONDS": "60",
                    "CLEANUP_INTERVAL_SECONDS": "60",
                    "JOB_TTL_SECONDS": "60",
                    "MANAGER_TRANSFER_CALLBACK_URL": f"http://127.0.0.1:{server.server_port}/callback",
                    "TRANSFER_JWT_SECRET": SECRET.decode(),
                    "STORAGE_MANAGE_TOKEN": MANAGE_HASH,
                    "RUST_LOG": "warn",
                }
            )
            with (root / "loader.log").open("w+") as log:
                process = subprocess.Popen(
                    [os.environ["OW_IMAGE_TEST_LOADER_BIN"], "--dedup"],
                    env=env,
                    stdout=log,
                    stderr=log,
                )
                try:
                    deadline = time.monotonic() + 30
                    while time.monotonic() < deadline:
                        if process.poll() is not None:
                            self.fail("Loader exited during startup")
                        try:
                            status, _ = call_public(proxy_port, "OPTIONS", "/transfer/prepare")
                            if status == 200:
                                break
                        except OSError:
                            pass
                        time.sleep(0.1)
                    self.assertTrue(loader_socket.exists(), "Loader did not start")
                    self.assertEqual(call_public(proxy_port, "GET", "/jobs")[0], 404)
                    self.assertEqual(call_unix(loader_socket, "POST", "/transfer/prepare")[0], 404)
                    with database.cursor() as cur:
                        cur.execute(
                            "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1"
                        )
                    # A Manager restart after ticket expiry must be able to
                    # distinguish a tombstone and create a fresh upload ID.
                    expired_id = uuid.uuid4().hex
                    expired_token = signed({
                        "job_id": expired_id, "aud": "storage", "iss": "manager",
                        "exp": int(time.time()) + 300, "transfer_kind": "img",
                        "file_kind": "img", "storage_type": "avatar", "callback_action": "avatar_set",
                        "callback_context": {"user_id": 9}, "target_path": "9.webp",
                        "queue_priority": "service", "reservation_max_bytes": 256,
                    })
                    expired_headers = {"Authorization": "Bearer " + expired_token, "Content-Type": "application/json"}
                    expired_body = json.dumps({"size": 256}).encode()
                    status, _ = call_public(proxy_port, "POST", "/transfer/prepare", expired_body, expired_headers)
                    self.assertEqual(status, 200)
                    with database.cursor() as cur:
                        cur.execute("UPDATE ow_hot_admission SET state='released' WHERE upload_id=%s", (str(uuid.UUID(expired_id)),))
                    status, body = call_public(proxy_port, "POST", "/transfer/prepare", expired_body, expired_headers)
                    self.assertEqual(status, 200)
                    self.assertEqual(json.loads(body)["status"], "expired")
                    # Keep an earlier archive ticket reserved without sending
                    # it: image processing must proceed in the other lane.
                    archive = io.BytesIO()
                    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as zipped:
                        zipped.writestr("mod/readme.txt", "archive through nginx")
                    archive_bytes = archive.getvalue()
                    archive_job = uuid.uuid4().hex
                    archive_token = signed({
                        "job_id": archive_job, "aud": "storage", "iss": "manager",
                        "exp": int(time.time()) + 300, "transfer_kind": "archive",
                        "mod_id": 42, "mode": "create", "pack_format": "zip",
                    })
                    status, prepared = call_public(proxy_port, "POST", "/transfer/prepare",
                        json.dumps({"size": len(archive_bytes)}).encode(),
                        {"Authorization": "Bearer " + archive_token, "Content-Type": "application/json"})
                    self.assertEqual(status, 200)
                    self.assertEqual(json.loads(prepared)["status"], "ready")
                    requests = []
                    for kind in ("avatar", "resource"):
                        job_id = uuid.uuid4().hex
                        common = {
                            "job_id": job_id,
                            "aud": "storage",
                            "iss": "manager",
                            "exp": int(time.time()) + 300,
                            "transfer_kind": "img",
                            "file_kind": "img",
                            "storage_type": kind,
                        }
                        if kind == "avatar":
                            common.update(
                                callback_action="avatar_set",
                                callback_context={"user_id": 7},
                                target_path="7.webp",
                                queue_priority="service",
                                reservation_max_bytes=len(image_bytes) + 128,
                            )
                        else:
                            common.update(
                                callback_action="resource_add",
                                callback_context={"resource_id": 12},
                                target_path="mods/42/12.webp",
                            )
                        token = signed(common)
                        status, prepared = call_public(
                            proxy_port,
                            "POST",
                            "/transfer/prepare",
                            json.dumps({"size": common.get("reservation_max_bytes", len(image_bytes))}).encode(),
                            {"Authorization": "Bearer " + token, "Content-Type": "application/json"},
                        )
                        if status != 200:
                            log.flush()
                            log.seek(0)
                            print(log.read()[-4000:])
                        self.assertEqual(status, 200)
                        self.assertEqual(json.loads(prepared)["status"], "ready")
                        self.assertEqual(websocket_first_state(proxy_port, job_id, token)["status"], "ready")
                        status, _ = call_public(
                            proxy_port,
                            "POST",
                            "/transfer/upload",
                            image_bytes,
                            {
                                "Authorization": "Bearer " + token,
                                "Content-Type": "application/octet-stream",
                            },
                        )
                        self.assertEqual(status, 202)
                        requests.append(common)
                    deadline = time.monotonic() + 60
                    while len(received) < 2 and time.monotonic() < deadline:
                        time.sleep(0.25)
                    self.assertEqual(
                        len(received), 2, "callbacks were not acknowledged"
                    )
                    with database.cursor() as cur:
                        cur.execute("SELECT COUNT(*) FROM ow_dedup_jobs WHERE id=%s", (str(uuid.UUID(archive_job)),))
                        self.assertEqual(cur.fetchone()[0], 0)
                    deadline = time.monotonic() + 30
                    while time.monotonic() < deadline:
                        status, prepared = call_public(proxy_port, "POST", "/transfer/prepare",
                            json.dumps({"size": len(archive_bytes)}).encode(),
                            {"Authorization": "Bearer " + archive_token, "Content-Type": "application/json"})
                        self.assertEqual(status, 200)
                        if json.loads(prepared)["status"] == "ready":
                            break
                        time.sleep(0.1)
                    self.assertEqual(json.loads(prepared)["status"], "ready")
                    self.assertEqual(websocket_first_state(proxy_port, archive_job, archive_token)["status"], "ready")
                    status, _ = call_public(proxy_port, "POST", "/transfer/upload", archive_bytes,
                        {"Authorization": "Bearer " + archive_token, "Content-Type": "application/octet-stream"})
                    self.assertEqual(status, 202)
                    deadline = time.monotonic() + 60
                    while len(received) < 3 and time.monotonic() < deadline:
                        time.sleep(0.25)
                    self.assertEqual(len(received), 3, "archive callback was not acknowledged")
                    with database.cursor() as cur:
                        for item in requests:
                            key = (
                                f"{item['storage_type']}/{item['target_path']}".encode()
                            )
                            cur.execute(
                                "SELECT v.s3_key,v.size_bytes FROM ow_dedup_files f JOIN ow_dedup_file_versions v ON f.version_id=v.id WHERE f.object_key=%s AND v.state='live'",
                                (key,),
                            )
                            row = cur.fetchone()
                            self.assertIsNotNone(row)
                            blob = s3.get_object(Bucket=bucket, Key=row[0].decode())[
                                "Body"
                            ].read()
                            self.assertEqual(len(blob), row[1])
                            self.assertEqual(blob[:4], b"RIFF")
                            self.assertEqual(blob[8:12], b"WEBP")
                        cur.execute("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=%s", (b"archive/mods/42/main.zip",))
                        self.assertEqual(cur.fetchone()[0], 1)
                    # Delete a whole resource and archive through the same
                    # Manager-only route; retries retain the original ID.
                    for kind, path in (("resource", "mods/42/12.webp"), ("archive", "mods/42/main.zip")):
                        delete = {"request_id": str(uuid.uuid4()), "type": kind, "path": path}
                        delete_body = urllib.parse.urlencode(delete).encode()
                        headers = management_headers("delete", delete)
                        deadline = time.monotonic() + 30
                        while time.monotonic() < deadline:
                            status, data = call_public(proxy_port, "POST", "/transfer/delete", delete_body, headers)
                            if status == 200:
                                break
                            self.assertEqual(status, 202)
                            time.sleep(0.1)
                        self.assertEqual(status, 200)
                        self.assertEqual(json.loads(data)["object_key"], f"{kind}/{path}")
                    with database.cursor() as cur:
                        cur.execute("SELECT COUNT(*) FROM ow_dedup_files WHERE object_key=%s", (b"resource/mods/42/12.webp",))
                        self.assertEqual(cur.fetchone()[0], 0)
                        cur.execute("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=%s", (b"archive/mods/42/main.zip",))
                        self.assertEqual(cur.fetchone()[0], 0)
                finally:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                    server.shutdown()
                    server.server_close()
                    thread.join(timeout=5)
                    if proxy:
                        proxy.terminate()
                        try:
                            proxy.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            proxy.kill()
                            proxy.wait(timeout=5)
                    if process.returncode not in (0, -15):
                        log.seek(0)
                        print(log.read()[-4000:])
        database.close()
