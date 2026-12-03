"""Opt-in integration test against dedicated local MySQL test databases."""

import json
import hashlib
import os
import socketserver
import subprocess
import sys
import tempfile
import threading
import unittest
import uuid
from http.server import BaseHTTPRequestHandler
from pathlib import Path

import pymysql
import migrate_catalog as migration


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def reply(self, body, status=200):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/queue":
            self.reply({"queued_jobs": 0, "running_jobs": 0})
        else:
            job_id = self.path.removeprefix("/jobs/")
            self.reply(self.server.jobs[job_id])

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        if self.path == "/jobs":
            job_id = body["request_id"]
            self.server.calls[job_id] = self.server.calls.get(job_id, 0) + 1
            previous = self.server.jobs.setdefault(job_id, {"id": job_id, "status": "queued", "payload": body})
            if previous["payload"] != body:
                self.reply({"error": "ID reused"}, 409)
                return
            if self.server.drop_once:
                self.server.drop_once = False
                self.close_connection = True
                return
            self.reply({"id": job_id}, 202)
        else:
            job_id = self.path.split("/")[2]
            self.server.jobs[job_id]["status"] = "queued"
            self.reply({"id": job_id}, 202)


@unittest.skipUnless(os.getenv("OW_MIGRATION_TEST") == "1", "requires dedicated local test DBs")
class MigrationTest(unittest.TestCase):
    def test_resume_missing_mismatch_ark_and_reconcile(self):
        catalog = os.environ.get("OW_MIGRATION_TEST_CATALOG", "ow_dedup_adapter_catalog_test")
        database = os.environ.get("OW_MIGRATION_TEST_DATABASE", "ow_dedup_migration_test")
        self.assertTrue(catalog.endswith("_test") and database.endswith("_test"))
        self.assertIn(os.environ.get("OW_MIGRATION_DB_HOST", "127.0.0.1"), ("127.0.0.1", "localhost"))
        db = pymysql.connect(host=os.environ.get("OW_MIGRATION_DB_HOST", "127.0.0.1"),
            port=int(os.environ.get("OW_MIGRATION_DB_PORT", "3306")),
            user=os.environ["OW_MIGRATION_DB_USER"], password=os.environ["OW_MIGRATION_DB_PASSWORD"],
            database=database, autocommit=False)
        run = "test-" + uuid.uuid4().hex
        try:
            migration.schema(db)
            migration.plan(db, run, catalog, set(), 2)
            migration.plan(db, run, catalog, set(), 2)
            with db.cursor() as cur:
                cur.execute("SELECT mod_id,game_id FROM ow_migration_items_v2 WHERE run_id=%s ORDER BY mod_id", (run,))
                items = cur.fetchall()
            self.assertEqual(len(items), 7)
            self.assertIn(6, [game for _, game in items])  # ARK is included by default.
            with tempfile.TemporaryDirectory() as temp:
                root = Path(temp) / "source"
                root.mkdir()
                for mod_id, _ in items:
                    if mod_id == 7:
                        continue
                    folder = root / str(mod_id)
                    folder.mkdir()
                    (folder / "main.zip").write_bytes(b"x" * (30 if mod_id == 5 else 5))
                path = str(Path(temp) / "loader.sock")
                server = socketserver.UnixStreamServer(path, Handler)
                server.jobs, server.calls, server.drop_once = {}, {}, True
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    # The Loader commits the job, but the client loses its
                    # response. Restarting must resend the same request ID.
                    with self.assertRaises((OSError, RuntimeError)):
                        migration.submit(db, run, path, str(root), 20, 100, 100)
                    self.assertEqual(migration.submit(db, run, path, str(root), 20, 100, 100), 5)
                    self.assertEqual(len(server.jobs), 5)
                    self.assertIn(2, server.calls.values())
                    self.assertTrue(any(job["payload"]["attributes"]["game"] == 6 for job in server.jobs.values()))
                    for index, job in enumerate(server.jobs.values()):
                        job["status"] = "failed" if index == 0 else "complete"
                    migration.reconcile(db, run, path, 100)
                    result = {v["status"]: v for v in migration.report(db, run)["states"]}
                    self.assertEqual(result["complete"]["count"], 4)
                    self.assertEqual(result["failed"]["count"], 1)
                    self.assertEqual(result["missing"]["count"], 1)
                    self.assertEqual(result["oversize"]["count"], 1)
                    self.assertEqual(result["complete"]["mismatches"] + result["failed"]["mismatches"], 5)
                    diagnostics = migration.diagnostics(db, run)["source_anomalies"]
                    self.assertEqual(sum(row["size_mismatches"] for row in diagnostics), 6)
                    self.assertEqual(sum(row["count"] for row in diagnostics if row["status"] == "missing"), 1)
                    self.assertEqual(sum(row["count"] for row in diagnostics if row["status"] == "oversize"), 1)
                    # Monitoring must work concurrently with the watcher,
                    # while a second writer must still be rejected.
                    lock = "ow_migration_v2:" + hashlib.sha256(run.encode()).hexdigest()[:40]
                    with db.cursor() as cur:
                        cur.execute("SELECT GET_LOCK(%s,0)", (lock,))
                        self.assertEqual(cur.fetchone()[0], 1)
                    env = os.environ.copy()
                    env["OW_MIGRATION_DB_NAME"] = database
                    script = str(Path(migration.__file__).resolve())
                    for command in ("report", "diagnostics"):
                        result = subprocess.run([sys.executable, script, command, "--run-id", run], env=env, capture_output=True, text=True, timeout=15)
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(json.loads(result.stdout)["run_id"], run)
                    writer = subprocess.run([sys.executable, script, "plan", "--run-id", run, "--catalog-db", catalog], env=env, capture_output=True, text=True, timeout=15)
                    self.assertNotEqual(writer.returncode, 0)
                    self.assertIn("another client already owns", writer.stderr)
                    with db.cursor() as cur:
                        cur.execute("SELECT RELEASE_LOCK(%s)", (lock,))
                finally:
                    server.shutdown()
                    server.server_close()
                    thread.join()
        finally:
            with db.cursor() as cur:
                cur.execute("DELETE FROM ow_migration_items_v2 WHERE run_id=%s", (run,))
                cur.execute("DELETE FROM ow_migration_runs_v2 WHERE run_id=%s", (run,))
            db.commit()
            db.close()


if __name__ == "__main__":
    unittest.main()
