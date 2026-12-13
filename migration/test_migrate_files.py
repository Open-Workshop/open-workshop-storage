"""Opt-in integration tests for the separate whole-resource migrator."""

import json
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
import migrate_files as migration


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *_):
        pass

    def reply(self, body, status=200):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == '/queue':
            self.reply({'queued_jobs': self.server.queued_jobs, 'running_jobs': 0})
        else:
            self.reply(self.server.jobs[self.path.removeprefix('/jobs/')])

    def do_POST(self):
        if self.path != '/jobs/files/put':
            self.reply({}, 404)
            return
        data = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        if getattr(self.server, 'retry_once', False):
            self.server.retry_once = False
            self.reply({}, 503)
            return
        job_id = data['request_id']
        previous = self.server.jobs.setdefault(job_id, {'id': job_id, 'status': 'queued', 'payload': data})
        if previous['payload'] != data:
            self.reply({}, 409)
            return
        self.server.calls[job_id] = self.server.calls.get(job_id, 0) + 1
        if self.server.drop_once:
            self.server.drop_once = False
            self.close_connection = True
            return
        if getattr(self.server, 'complete_immediately', False):
            previous['status'] = 'complete'
        self.reply({'id': job_id}, 202)


@unittest.skipUnless(os.getenv('OW_MIGRATION_TEST') == '1', 'requires dedicated local test DB')
class FileMigrationTest(unittest.TestCase):
    def test_watch_scans_and_schedules_until_complete(self):
        database = os.environ['OW_MIGRATION_TEST_DATABASE']
        self.assertTrue(database.endswith('_test'))
        self.assertIn(os.environ.get('OW_MIGRATION_DB_HOST', '127.0.0.1'), ('localhost', '127.0.0.1'))
        db = pymysql.connect(host=os.environ.get('OW_MIGRATION_DB_HOST', '127.0.0.1'),
            user=os.environ['OW_MIGRATION_DB_USER'], password=os.environ['OW_MIGRATION_DB_PASSWORD'],
            database=database, autocommit=False)
        run = 'watch-test-' + uuid.uuid4().hex
        server = None
        try:
            migration.schema(db)
            with tempfile.TemporaryDirectory() as temp:
                root = Path(temp) / 'root'
                (root / 'avatar').mkdir(parents=True)
                (root / 'resource').mkdir()
                (root / 'avatar' / 'a.webp').write_bytes(b'a')
                (root / 'resource' / 'b.webp').write_bytes(b'b')
                sock = str(Path(temp) / 'loader.sock')
                server = socketserver.UnixStreamServer(sock, Handler)
                server.jobs, server.calls, server.drop_once, server.queued_jobs = {}, {}, False, 0
                server.retry_once = True
                server.complete_immediately = True
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                env = os.environ.copy()
                env['OW_MIGRATION_DB_NAME'] = database
                result = subprocess.run([sys.executable, migration.__file__, 'watch', '--run-id', run,
                    '--source-root', str(root), '--socket', sock, '--max-inflight', '2', '--requests-parallel', '1'],
                    env=env, capture_output=True, text=True, timeout=30)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn('retrying the same resource request', result.stderr)
                states = {x['status']: x['count'] for x in json.loads(result.stdout)['files']}
                self.assertEqual(states, {'complete': 2})
                self.assertEqual(len(server.jobs), 2)
                server.shutdown()
                server.server_close()
                thread.join()
                server = None
        finally:
            if server is not None:
                server.shutdown()
                server.server_close()
            with db.cursor() as cur:
                for table in ('ow_file_migration_issues', 'ow_file_migration_items', 'ow_file_migration_dirs', 'ow_file_migration_runs'):
                    cur.execute(f'DELETE FROM {table} WHERE run_id=%s', (run,))
            db.commit()
            db.close()

    def test_large_directory_scan_is_batched_and_replayable(self):
        database = os.environ['OW_MIGRATION_TEST_DATABASE']
        self.assertTrue(database.endswith('_test'))
        self.assertIn(os.environ.get('OW_MIGRATION_DB_HOST', '127.0.0.1'), ('localhost', '127.0.0.1'))
        db = pymysql.connect(host=os.environ.get('OW_MIGRATION_DB_HOST', '127.0.0.1'),
            user=os.environ['OW_MIGRATION_DB_USER'], password=os.environ['OW_MIGRATION_DB_PASSWORD'],
            database=database, autocommit=False)
        run = 'batch-test-' + uuid.uuid4().hex
        try:
            migration.schema(db)
            with tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                (root / 'avatar').mkdir()
                (root / 'resource').mkdir()
                for n in range(260):
                    (root / 'resource' / f'{n:04}.webp').write_bytes(b'x')
                migration.init_run(db, run, str(root))
                while migration.scan_directory(db, run, str(root)):
                    pass
                self.assertEqual(migration.report(db, run)['files'][0]['count'], 260)
                with db.cursor() as cur:
                    cur.execute("UPDATE ow_file_migration_dirs SET status='pending' WHERE run_id=%s AND path=%s", (run, b'resource'))
                db.commit()
                self.assertTrue(migration.scan_directory(db, run, str(root)))
                self.assertEqual(migration.report(db, run)['files'][0]['count'], 260)
        finally:
            with db.cursor() as cur:
                for table in ('ow_file_migration_issues', 'ow_file_migration_items', 'ow_file_migration_dirs', 'ow_file_migration_runs'):
                    cur.execute(f'DELETE FROM {table} WHERE run_id=%s', (run,))
            db.commit()
            db.close()

    def test_scan_resume_idempotent_submit_and_anomalies(self):
        database = os.environ['OW_MIGRATION_TEST_DATABASE']
        self.assertTrue(database.endswith('_test'))
        self.assertIn(os.environ.get('OW_MIGRATION_DB_HOST', '127.0.0.1'), ('localhost', '127.0.0.1'))
        db = pymysql.connect(host=os.environ.get('OW_MIGRATION_DB_HOST', '127.0.0.1'),
            user=os.environ['OW_MIGRATION_DB_USER'], password=os.environ['OW_MIGRATION_DB_PASSWORD'],
            database=database, autocommit=False)
        run = 'files-test-' + uuid.uuid4().hex
        try:
            migration.schema(db)
            with tempfile.TemporaryDirectory() as temp:
                root = Path(temp) / 'root'
                (root / 'avatar').mkdir(parents=True)
                images = root / 'resource' / 'mods' / '42'
                images.mkdir(parents=True)
                (root / 'avatar' / 'user.webp').write_bytes(b'avatar')
                (images / 'main.webp').write_bytes(b'image')
                (images / 'changed.webp').write_bytes(b'before')
                (images / 'missing.webp').write_bytes(b'missing')
                (images / 'link.webp').symlink_to(root / 'avatar' / 'user.webp')
                migration.init_run(db, run, str(root))
                while migration.scan_directory(db, run, str(root)):
                    pass
                before = migration.report(db, run)
                json.dumps(before)  # Reports must be printable as JSON with real MySQL SUM values.
                env = os.environ.copy()
                env['OW_MIGRATION_DB_NAME'] = database
                result = subprocess.run([sys.executable, migration.__file__, 'report', '--run-id', run],
                                        env=env, capture_output=True, text=True, timeout=15)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(json.loads(result.stdout)['run_id'], run)
                self.assertEqual(sum(x['count'] for x in before['files']), 4)
                self.assertEqual(before['issues'][0]['count'], 1)
                # Simulate interruption after partial work in the directory.
                with db.cursor() as cur:
                    cur.execute("UPDATE ow_file_migration_dirs SET status='pending' WHERE run_id=%s AND path=%s", (run, b'resource/mods/42'))
                db.commit()
                self.assertTrue(migration.scan_directory(db, run, str(root)))
                self.assertEqual(sum(x['count'] for x in migration.report(db, run)['files']), 4)
                (images / 'changed.webp').write_bytes(b'after-longer')
                (images / 'missing.webp').unlink()
                sock = str(Path(temp) / 'loader.sock')
                server = socketserver.UnixStreamServer(sock, Handler)
                server.jobs, server.calls, server.drop_once, server.queued_jobs = {}, {}, True, 0
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    with self.assertRaises((OSError, RuntimeError)):
                        migration.submit(db, run, str(root), sock, 100, 100, max_inflight=50, workers=1)
                    # The Loader may have accepted the request before the
                    # response was lost. Keep tracking the same request even
                    # if its source changes before the retry.
                    (root / 'avatar' / 'user.webp').write_bytes(b'changed after send')
                    server.queued_jobs = 100
                    self.assertEqual(migration.submit(db, run, str(root), sock, 100, 100, max_inflight=50, workers=1), 1)
                    server.queued_jobs = 0
                    self.assertEqual(migration.submit(db, run, str(root), sock, 100, 100, max_inflight=1, workers=1), 0)
                    self.assertEqual(migration.submit(db, run, str(root), sock, 100, 100, max_inflight=50, workers=1), 0)
                    self.assertIn(2, server.calls.values())
                    self.assertEqual({job['payload']['object_key'] for job in server.jobs.values()},
                                     {'avatar/user.webp', 'resource/mods/42/main.webp'})
                    for job in server.jobs.values():
                        job['status'] = 'failed' if job['payload']['object_key'].startswith('avatar/') else 'complete'
                    migration.reconcile(db, run, sock, 100, workers=1)
                    counts = {x['status']: x['count'] for x in migration.report(db, run)['files']}
                    self.assertEqual(counts, {'complete': 1, 'failed': 1, 'changed': 1, 'missing': 1})
                    # Once the source is restored, explicit retry records a
                    # fresh snapshot and uses new IDs for terminal jobs.
                    (images / 'missing.webp').write_bytes(b'restored')
                    old_ids = set(server.jobs)
                    self.assertEqual(migration.retry(db, run, str(root), {'failed', 'missing', 'changed'}, False, 100), 3)
                    self.assertEqual(migration.submit(db, run, str(root), sock, 100, 100, max_inflight=50, workers=1), 3)
                    self.assertEqual(len(set(server.jobs) - old_ids), 3)
                    for job in server.jobs.values():
                        job['status'] = 'complete'
                    migration.reconcile(db, run, sock, 100, workers=1)
                    counts = {x['status']: x['count'] for x in migration.report(db, run)['files']}
                    self.assertEqual(counts, {'complete': 4})
                finally:
                    server.shutdown()
                    server.server_close()
                    thread.join()
        finally:
            with db.cursor() as cur:
                for table in ('ow_file_migration_issues', 'ow_file_migration_items', 'ow_file_migration_dirs', 'ow_file_migration_runs'):
                    cur.execute(f'DELETE FROM {table} WHERE run_id=%s', (run,))
            db.commit()
            db.close()


if __name__ == '__main__':
    unittest.main()
