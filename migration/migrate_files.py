#!/usr/bin/env python3
"""Resumable migration of whole resources, separate from Loader and ZIP migration."""

import argparse
import hashlib
import json
import mimetypes
import os
import queue
import stat
import sys
import threading
import time
import uuid

import pymysql
import migrate_catalog as common

NAMESPACE = uuid.UUID("663eed92-ef0e-49c6-b189-b5ef5147a977")
ROOTS = ("avatar", "resource")
MAX_KEY_BYTES = 512


def schema(db):
    with db.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS ow_file_migration_runs (
            run_id VARBINARY(80) PRIMARY KEY, source_root TEXT NOT NULL,
            created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ) ENGINE=InnoDB""")
        cur.execute("""CREATE TABLE IF NOT EXISTS ow_file_migration_dirs (
            run_id VARBINARY(80) NOT NULL, path VARBINARY(512) NOT NULL,
            status ENUM('pending','complete','failed') NOT NULL DEFAULT 'pending',
            error TEXT NULL, PRIMARY KEY(run_id,path), KEY pending(run_id,status,path),
            FOREIGN KEY(run_id) REFERENCES ow_file_migration_runs(run_id)
        ) ENGINE=InnoDB""")
        cur.execute("""CREATE TABLE IF NOT EXISTS ow_file_migration_items (
            run_id VARBINARY(80) NOT NULL, path VARBINARY(512) NOT NULL,
            request_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
            status ENUM('pending','submitting','submitted','complete','failed','missing','changed','stat_error')
                NOT NULL DEFAULT 'pending',
            size_bytes BIGINT UNSIGNED NOT NULL, mtime_ns BIGINT UNSIGNED NOT NULL,
            error TEXT NULL, last_checked TIMESTAMP(6) NULL,
            PRIMARY KEY(run_id,path), KEY pending(run_id,status,path),
            KEY reconcile(run_id,status,last_checked,path),
            FOREIGN KEY(run_id) REFERENCES ow_file_migration_runs(run_id)
        ) ENGINE=InnoDB""")
        cur.execute("SELECT COLUMN_TYPE FROM information_schema.columns WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='ow_file_migration_items' AND COLUMN_NAME='status'")
        current = cur.fetchone()[0].lower()
        expected = "enum('pending','submitting','submitted','complete','failed','missing','changed','stat_error')"
        old = "enum('pending','submitted','complete','failed','missing','changed','stat_error')"
        if current == old:
            cur.execute("ALTER TABLE ow_file_migration_items MODIFY status ENUM('pending','submitting','submitted','complete','failed','missing','changed','stat_error') NOT NULL DEFAULT 'pending'")
        elif current != expected:
            raise RuntimeError('unsupported file migration status schema')
        cur.execute("""CREATE TABLE IF NOT EXISTS ow_file_migration_issues (
            run_id VARBINARY(80) NOT NULL, path_hash BINARY(32) NOT NULL,
            raw_path BLOB NOT NULL, reason VARCHAR(255) NOT NULL,
            PRIMARY KEY(run_id,path_hash),
            FOREIGN KEY(run_id) REFERENCES ow_file_migration_runs(run_id)
        ) ENGINE=InnoDB""")
    db.commit()


def init_run(db, run_id, root):
    root = os.path.realpath(root)
    if not os.path.isdir(root):
        raise ValueError("file source root is not a directory")
    with db.cursor() as cur:
        cur.execute("SELECT source_root FROM ow_file_migration_runs WHERE run_id=%s", (run_id,))
        saved = cur.fetchone()
        if saved and saved[0] != root:
            raise ValueError("run is already bound to another source root")
        if not saved:
            cur.execute("INSERT INTO ow_file_migration_runs(run_id,source_root) VALUES(%s,%s)", (run_id, root))
            cur.executemany("INSERT INTO ow_file_migration_dirs(run_id,path) VALUES(%s,%s)",
                            [(run_id, x.encode()) for x in ROOTS])
    db.commit()
    return root


def issue(cur, run_id, path, reason):
    raw = os.fsencode(path)
    cur.execute("INSERT INTO ow_file_migration_issues(run_id,path_hash,raw_path,reason) VALUES(%s,%s,%s,%s) "
                "ON DUPLICATE KEY UPDATE reason=VALUES(reason)",
                (run_id, hashlib.sha256(raw).digest(), raw, reason[:255]))


def scan_directory(db, run_id, root):
    """Scan one persisted directory. Replaying a partially scanned directory is safe."""
    with db.cursor() as cur:
        cur.execute("SELECT path FROM ow_file_migration_dirs WHERE run_id=%s AND status='pending' ORDER BY path LIMIT 1", (run_id,))
        row = cur.fetchone()
        if not row:
            return False
        relative = row[0].decode('utf-8')
        base = os.path.join(root, relative)
        try:
            # Never follow a directory replaced with a symlink after planning.
            if not stat.S_ISDIR(os.lstat(base).st_mode) or os.path.commonpath((root, os.path.realpath(base))) != root:
                raise OSError("directory is not inside the source root")
            scanned = 0
            directories, files = [], []

            def flush_entries():
                if directories:
                    cur.executemany("INSERT IGNORE INTO ow_file_migration_dirs(run_id,path) VALUES(%s,%s)", directories)
                    directories.clear()
                if files:
                    cur.executemany("INSERT IGNORE INTO ow_file_migration_items(run_id,path,request_id,size_bytes,mtime_ns) VALUES(%s,%s,%s,%s,%s)", files)
                    files.clear()
                db.commit()

            with os.scandir(base) as entries:
                for entry in entries:
                    path = relative + "/" + entry.name
                    try:
                        encoded = path.encode('utf-8')
                    except UnicodeEncodeError:
                        issue(cur, run_id, path, "path is not valid UTF-8")
                        continue
                    if len(encoded) > MAX_KEY_BYTES:
                        issue(cur, run_id, path, "path exceeds Loader key limit")
                        continue
                    try:
                        info = entry.stat(follow_symlinks=False)
                    except OSError as exc:
                        issue(cur, run_id, path, f"stat failed: errno {exc.errno}")
                        continue
                    if stat.S_ISDIR(info.st_mode):
                        directories.append((run_id, encoded))
                    elif stat.S_ISREG(info.st_mode):
                        request_id = str(uuid.uuid5(NAMESPACE, run_id + "\0" + path))
                        files.append((run_id, encoded, request_id, info.st_size, info.st_mtime_ns))
                    else:
                        issue(cur, run_id, path, "not a regular file or directory")
                    scanned += 1
                    if scanned % 256 == 0:
                        flush_entries()
            flush_entries()
            cur.execute("UPDATE ow_file_migration_dirs SET status='complete',error=NULL WHERE run_id=%s AND path=%s", (run_id, row[0]))
        except OSError as exc:
            cur.execute("UPDATE ow_file_migration_dirs SET status='failed',error=%s WHERE run_id=%s AND path=%s",
                        (f"directory scan failed: {exc}"[:4096], run_id, row[0]))
        db.commit()
    return True


def submit(db, run_id, root, socket_path, max_queued, limit, max_inflight=50):
    depth = common.loader_request(socket_path, "GET", "/queue")
    capacity = min(limit, max(0, max_queued - int(depth['queued_jobs']) - int(depth['running_jobs'])))
    with db.cursor() as cur:
        # A previous POST can have succeeded despite a lost response. Retry
        # those stable IDs even when the queue has since become full.
        cur.execute("SELECT path,request_id,size_bytes,mtime_ns,status FROM ow_file_migration_items WHERE run_id=%s AND status='submitting' ORDER BY path LIMIT %s", (run_id, limit))
        rows = list(cur.fetchall())
        cur.execute("SELECT COUNT(*) FROM ow_file_migration_items WHERE run_id=%s AND status IN ('submitting','submitted')", (run_id,))
        own_inflight = int(cur.fetchone()[0])
        new_capacity = min(capacity, max(0, max_inflight - own_inflight), max(0, limit - len(rows)))
        if new_capacity:
            cur.execute("SELECT path,request_id,size_bytes,mtime_ns,status FROM ow_file_migration_items WHERE run_id=%s AND status='pending' ORDER BY path LIMIT %s", (run_id, new_capacity))
            rows.extend(cur.fetchall())
        sent = 0
        for raw, request_id, size, mtime_ns, phase in rows:
            path = raw.decode('utf-8')
            if phase == 'pending':
                try:
                    full_path = os.path.join(root, path)
                    info = os.lstat(full_path)
                    if not stat.S_ISREG(info.st_mode) or os.path.commonpath((root, os.path.realpath(full_path))) != root:
                        raise OSError("file is not a regular file inside the source root")
                    if info.st_size != size or info.st_mtime_ns != mtime_ns:
                        status, error = 'changed', 'source changed after planning'
                    else:
                        status, error = None, None
                except FileNotFoundError:
                    status, error = 'missing', 'source disappeared after planning'
                except OSError as exc:
                    status, error = 'stat_error', str(exc)[:4096]
                if status:
                    cur.execute("UPDATE ow_file_migration_items SET status=%s,error=%s WHERE run_id=%s AND path=%s AND status='pending'", (status, error, run_id, raw))
                    db.commit()
                    continue
                # Persist the intent before the request. If the response is
                # lost, retry the same immutable payload and request ID even
                # when the source subsequently changes.
                cur.execute("UPDATE ow_file_migration_items SET status='submitting' WHERE run_id=%s AND path=%s AND status='pending'", (run_id, raw))
                db.commit()
            content_type = mimetypes.guess_type(path)[0] or 'application/octet-stream'
            payload = {'request_id': request_id, 'object_key': path, 'source': path,
                       'attributes': {'migration_run': run_id, 'content_type': content_type,
                                      'source_size_bytes': size, 'source_mtime_ns': mtime_ns}}
            result = common.loader_request(socket_path, 'POST', '/jobs/files/put', payload)
            if result.get('id') != request_id:
                raise RuntimeError('Loader acknowledged a different request ID')
            cur.execute("UPDATE ow_file_migration_items SET status='submitted' WHERE run_id=%s AND path=%s AND status='submitting'", (run_id, raw))
            db.commit()
            sent += 1
        db.commit()  # End read-only snapshots too, so another scanner is visible.
    return sent


def reconcile(db, run_id, socket_path, limit):
    with db.cursor() as cur:
        cur.execute("SELECT path,request_id FROM ow_file_migration_items WHERE run_id=%s AND status='submitted' ORDER BY last_checked,path LIMIT %s", (run_id, limit))
        rows = cur.fetchall()
        for path, request_id in rows:
            job = common.loader_request(socket_path, 'GET', '/jobs/' + request_id)
            if job.get('id') != request_id or job.get('status') not in ('queued', 'running', 'complete', 'failed'):
                raise RuntimeError('Loader returned invalid job state')
            status = job['status'] if job['status'] in ('complete', 'failed') else 'submitted'
            cur.execute("UPDATE ow_file_migration_items SET status=%s,error=%s,last_checked=CURRENT_TIMESTAMP(6) WHERE run_id=%s AND path=%s AND status='submitted'",
                        (status, (job.get('error') or '')[:4096] or None, run_id, path))
        db.commit()
    return len(rows)


def report(db, run_id):
    with db.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM ow_file_migration_runs WHERE run_id=%s", (run_id,))
        if not cur.fetchone()[0]:
            raise ValueError('run does not exist')
        cur.execute("SELECT status,COUNT(*) FROM ow_file_migration_dirs WHERE run_id=%s GROUP BY status", (run_id,))
        dirs = {status: int(count) for status, count in cur.fetchall()}
        cur.execute("SELECT status,COUNT(*),COALESCE(SUM(size_bytes),0) FROM ow_file_migration_items WHERE run_id=%s GROUP BY status", (run_id,))
        items = [{'status': status, 'count': int(count), 'bytes': int(size)} for status, count, size in cur.fetchall()]
        cur.execute("SELECT reason,COUNT(*) FROM ow_file_migration_issues WHERE run_id=%s GROUP BY reason", (run_id,))
        issues = [{'reason': reason, 'count': int(count)} for reason, count in cur.fetchall()]
    return {'run_id': run_id, 'directories': dirs, 'files': items, 'issues': issues}


def retry(db, run_id, root, statuses, retry_directories, limit):
    """Explicitly retry terminal failures with a new immutable request ID."""
    allowed = {'failed', 'missing', 'changed', 'stat_error'}
    if not statuses <= allowed or (not statuses and not retry_directories):
        raise ValueError('select at least one supported retry category')
    changed = 0
    with db.cursor() as cur:
        if retry_directories:
            cur.execute("UPDATE ow_file_migration_dirs SET status='pending',error=NULL WHERE run_id=%s AND status='failed'", (run_id,))
        if statuses:
            placeholders = ','.join(['%s'] * len(statuses))
            cur.execute(f"SELECT path FROM ow_file_migration_items WHERE run_id=%s AND status IN ({placeholders}) ORDER BY path LIMIT %s",
                        (run_id, *sorted(statuses), limit))
            for (raw,) in cur.fetchall():
                path = raw.decode('utf-8')
                try:
                    full = os.path.join(root, path)
                    info = os.lstat(full)
                    if not stat.S_ISREG(info.st_mode) or os.path.commonpath((root, os.path.realpath(full))) != root:
                        continue
                except OSError:
                    continue
                cur.execute(f"UPDATE ow_file_migration_items SET status='pending',request_id=%s,size_bytes=%s,mtime_ns=%s,error=NULL,last_checked=NULL WHERE run_id=%s AND path=%s AND status IN ({placeholders})",
                            (str(uuid.uuid4()), info.st_size, info.st_mtime_ns, run_id, raw, *sorted(statuses)))
                changed += cur.rowcount
        db.commit()
    return changed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('watch', 'report', 'retry'))
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--source-root', default=os.getenv('OW_DEDUP_FILE_SOURCE_ROOT'))
    parser.add_argument('--socket', default=os.getenv('OW_DEDUP_SOCKET'))
    parser.add_argument('--max-queued', type=int, default=500)
    parser.add_argument('--max-inflight', type=int, default=50)
    parser.add_argument('--batch-size', type=int, default=100)
    parser.add_argument('--retry-status', action='append', choices=('failed', 'missing', 'changed', 'stat_error'), default=[])
    parser.add_argument('--retry-directories', action='store_true')
    args = parser.parse_args()
    if not args.run_id or len(args.run_id.encode()) > 80 or args.max_queued < 1 or args.max_inflight < 1 or args.batch_size < 1:
        parser.error('invalid run or limits')
    db_options = dict(host=os.getenv('OW_MIGRATION_DB_HOST', '127.0.0.1'),
        port=int(os.getenv('OW_MIGRATION_DB_PORT', '3306')), user=os.environ['OW_MIGRATION_DB_USER'],
        password=os.environ['OW_MIGRATION_DB_PASSWORD'], database=os.environ['OW_MIGRATION_DB_NAME'],
        autocommit=False, connect_timeout=10, read_timeout=60, write_timeout=60)
    db = pymysql.connect(**db_options)
    scanner_stop = threading.Event()
    scanner = None
    try:
        schema(db)
        if args.command == 'report':
            print(json.dumps(report(db, args.run_id), ensure_ascii=False))
            return
        if not args.source_root or (args.command == 'watch' and not args.socket):
            parser.error('watch requires a source root and Loader socket; retry requires a source root')
        if args.command == 'retry':
            report(db, args.run_id)  # Do not silently create a misspelled run.
        root = init_run(db, args.run_id, args.source_root)
        lock = 'ow_file_migration:' + hashlib.sha256(args.run_id.encode()).hexdigest()[:40]
        with db.cursor() as cur:
            cur.execute('SELECT GET_LOCK(%s,0)', (lock,))
            if cur.fetchone()[0] != 1:
                raise RuntimeError('another client already owns this migration run')
        if args.command == 'retry':
            print(json.dumps({'retried': retry(db, args.run_id, root, set(args.retry_status), args.retry_directories, args.batch_size)}))
            return
        # A single directory can contain tens of thousands of entries on a
        # slow HDD. Scan on a separate DB connection so already discovered
        # files can enter the queue without waiting for that directory to end.
        failures = queue.Queue()

        def scan_worker():
            connection = None
            try:
                connection = pymysql.connect(**db_options)
                while not scanner_stop.is_set() and scan_directory(connection, args.run_id, root):
                    pass
            except Exception as exc:
                failures.put(exc)
            finally:
                if connection is not None:
                    connection.close()

        scanner = threading.Thread(target=scan_worker, name='resource-scanner', daemon=True)
        scanner.start()
        while True:
            if not failures.empty():
                raise RuntimeError('resource scanner failed') from failures.get()
            reconcile(db, args.run_id, args.socket, args.batch_size)
            try:
                submit(db, args.run_id, root, args.socket, args.max_queued, args.batch_size, args.max_inflight)
            except common.LoaderRequestError as error:
                if error.status != 503 or error.method != 'POST' or error.path != '/jobs/files/put':
                    raise
                # The durable 'submitting' intent keeps the same request ID.
                # A temporary database conflict must not restart this watcher.
                print('Loader temporarily unavailable; retrying the same resource request', file=sys.stderr, flush=True)
                time.sleep(2)
                continue
            current = report(db, args.run_id)
            db.commit()
            if not scanner.is_alive():
                if not failures.empty():
                    raise RuntimeError('resource scanner failed') from failures.get()
                if not current['directories'].get('pending', 0) and not any(x['status'] in ('pending', 'submitting', 'submitted') for x in current['files']):
                    print(json.dumps(current, ensure_ascii=False), flush=True)
                    break
            time.sleep(2)
    finally:
        scanner_stop.set()
        if scanner is not None:
            scanner.join(timeout=5)
        db.close()


if __name__ == '__main__':
    main()
