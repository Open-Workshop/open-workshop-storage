#!/usr/bin/env python3
"""Send a resumable catalog snapshot to the local deduplicating Loader.

This is a separate migration client. It never writes to the catalog, the
original files, or S3. Jobs have stable IDs, so a lost HTTP response is safe
to retry. The Loader remains responsible for hashing and publishing data.
"""

import argparse
import http.client
import hashlib
import json
import os
import re
import socket
import stat
import sys
import time
import uuid

import pymysql

NAMESPACE = uuid.UUID("3dec0b1f-e7ca-48a6-af38-d46dcc8ff69a")
IDENTIFIER = re.compile(r"^[A-Za-z0-9_]{1,64}$")


class LoaderRequestError(RuntimeError):
    def __init__(self, method, path, status):
        super().__init__(f"Loader {method} {path}: HTTP {status}")
        self.method, self.path, self.status = method, path, status


class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("localhost", timeout=30)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


def loader_request(socket_path, method, path, payload=None):
    body = None if payload is None else json.dumps(payload, separators=(",", ":"))
    conn = UnixHTTPConnection(socket_path)
    try:
        conn.request(method, path, body, {"Content-Type": "application/json"})
        response = conn.getresponse()
        raw = response.read(1024 * 1024 + 1)
        if len(raw) > 1024 * 1024:
            raise RuntimeError("Loader response exceeds limit")
        if response.status >= 400:
            raise LoaderRequestError(method, path, response.status)
        return json.loads(raw)
    finally:
        conn.close()


def schema(db):
    with db.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS ow_migration_runs_v2 (
            run_id VARBINARY(80) PRIMARY KEY, config JSON NOT NULL,
            state ENUM('planning','planned') NOT NULL, scan_max BIGINT UNSIGNED NOT NULL,
            scan_cursor BIGINT UNSIGNED NOT NULL DEFAULT 0,
            created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ) ENGINE=InnoDB""")
        cur.execute("""CREATE TABLE IF NOT EXISTS ow_migration_items_v2 (
            run_id VARBINARY(80) NOT NULL, mod_id BIGINT UNSIGNED NOT NULL,
            game_id BIGINT NULL, catalog_bytes BIGINT NULL,
            request_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
            status ENUM('pending','submitted','complete','failed','missing','oversize','stat_error')
                NOT NULL DEFAULT 'pending',
            observed_bytes BIGINT UNSIGNED NULL, size_mismatch BOOLEAN NOT NULL DEFAULT FALSE,
            error TEXT NULL, last_checked TIMESTAMP(6) NULL,
            PRIMARY KEY (run_id,mod_id), KEY pending (run_id,status,mod_id),
            KEY reconcile (run_id,status,last_checked,mod_id),
            FOREIGN KEY (run_id) REFERENCES ow_migration_runs_v2(run_id)
        ) ENGINE=InnoDB""")
    db.commit()


def plan(db, run_id, catalog, excluded_games, batch_size):
    """Record a bounded, resumable ID scan; no file content is read here."""
    config = {"catalog": catalog, "excluded_games": sorted(excluded_games)}
    with db.cursor() as cur:
        cur.execute("SELECT config,state,scan_max,scan_cursor FROM ow_migration_runs_v2 WHERE run_id=%s", (run_id,))
        row = cur.fetchone()
        if row:
            saved, state, scan_max, cursor = row
            if json.loads(saved) != config:
                raise ValueError("run already exists with different catalog or exclusions")
        else:
            cur.execute(f"SELECT COALESCE(MAX(id),0) FROM `{catalog}`.mods")
            scan_max = int(cur.fetchone()[0])
            cursor, state = 0, "planning"
            cur.execute("INSERT INTO ow_migration_runs_v2 (run_id,config,state,scan_max) VALUES (%s,%s,'planning',%s)",
                        (run_id, json.dumps(config, separators=(",", ":")), scan_max))
            db.commit()
        if state == "planned":
            return
        while cursor < scan_max:
            # Cursor advances over excluded records as well; run configuration
            # is immutable once a plan has been created.
            cur.execute(f"SELECT id,game,size FROM `{catalog}`.mods WHERE id>%s AND id<=%s ORDER BY id LIMIT %s",
                        (cursor, scan_max, batch_size))
            rows = cur.fetchall()
            if not rows:
                break
            values = []
            for mod_id, game, size in rows:
                mod_id = int(mod_id)
                if game is not None and int(game) in excluded_games:
                    continue
                request_id = str(uuid.uuid5(NAMESPACE, run_id + ":" + str(mod_id)))
                values.append((run_id, mod_id, game, size, request_id))
            if values:
                cur.executemany("INSERT INTO ow_migration_items_v2 (run_id,mod_id,game_id,catalog_bytes,request_id) VALUES (%s,%s,%s,%s,%s) ON DUPLICATE KEY UPDATE mod_id=mod_id", values)
            cursor = int(rows[-1][0])
            cur.execute("UPDATE ow_migration_runs_v2 SET scan_cursor=%s WHERE run_id=%s", (cursor, run_id))
            db.commit()
        cur.execute("UPDATE ow_migration_runs_v2 SET state='planned' WHERE run_id=%s", (run_id,))
        db.commit()


def source_stat(root, mod_id, max_bytes):
    """Report missing/mismatched sources without modifying original files."""
    path = os.path.realpath(os.path.join(root, str(mod_id), "main.zip"))
    if os.path.commonpath((root, path)) != root:
        return "stat_error", None, "source path escapes configured root"
    try:
        st = os.stat(path)
    except FileNotFoundError:
        return "missing", None, "source archive not found"
    except OSError as exc:
        return "stat_error", None, f"source stat failed: errno {exc.errno}"
    if not stat.S_ISREG(st.st_mode):
        return "stat_error", None, "source is not a regular file"
    if st.st_size > max_bytes:
        return "oversize", st.st_size, "source exceeds configured Loader limit"
    return "pending", st.st_size, None


def reconcile(db, run_id, socket_path, limit):
    with db.cursor() as cur:
        cur.execute("SELECT mod_id,request_id FROM ow_migration_items_v2 WHERE run_id=%s AND status='submitted' ORDER BY last_checked,mod_id LIMIT %s", (run_id, limit))
        rows = cur.fetchall()
        for mod_id, request_id in rows:
            job = loader_request(socket_path, "GET", "/jobs/" + request_id)
            if job.get("id") != request_id:
                raise RuntimeError("Loader returned a different job ID")
            status = job.get("status")
            if status not in ("queued", "running", "complete", "failed"):
                raise RuntimeError("Loader returned an unknown job state")
            new = status if status in ("complete", "failed") else "submitted"
            error = (job.get("error") or "")[:4096] or None
            cur.execute("UPDATE ow_migration_items_v2 SET status=%s,error=%s,last_checked=CURRENT_TIMESTAMP(6) WHERE run_id=%s AND mod_id=%s AND status='submitted'", (new, error, run_id, mod_id))
        db.commit()
    return len(rows)


def submit(db, run_id, socket_path, source_root, max_bytes, max_queued, limit):
    stats = loader_request(socket_path, "GET", "/queue")
    capacity = max(0, max_queued - int(stats["queued_jobs"]) - int(stats["running_jobs"]))
    capacity = min(capacity, limit)
    sent = 0
    root = os.path.realpath(source_root)
    if not os.path.isdir(root):
        raise ValueError("source root is not an existing directory")
    with db.cursor() as cur:
        # A bounded scan prevents an unbounded transaction or queue burst.
        cur.execute("SELECT mod_id,game_id,catalog_bytes,request_id FROM ow_migration_items_v2 WHERE run_id=%s AND status='pending' ORDER BY mod_id LIMIT %s", (run_id, capacity))
        for mod_id, game, expected, request_id in cur.fetchall():
            state, observed, error = source_stat(root, mod_id, max_bytes)
            mismatch = expected is not None and observed is not None and int(expected) != observed
            if state != "pending":
                cur.execute("UPDATE ow_migration_items_v2 SET status=%s,observed_bytes=%s,size_mismatch=%s,error=%s WHERE run_id=%s AND mod_id=%s AND status='pending'", (state, observed, mismatch, error, run_id, mod_id))
                db.commit()
                continue
            payload = {"request_id": request_id, "object_key": f"archive/mods/{mod_id}/main.zip",
                       "source": f"{mod_id}/main.zip", "attributes": {"migration_run": run_id,
                       "game": int(game) if game is not None else None, "mod_id": int(mod_id),
                       "catalog_size_bytes": int(expected) if expected is not None else None}}
            result = loader_request(socket_path, "POST", "/jobs", payload)
            if result.get("id") != request_id:
                raise RuntimeError("Loader acknowledged a different request ID")
            cur.execute("UPDATE ow_migration_items_v2 SET status='submitted',observed_bytes=%s,size_mismatch=%s,error=NULL WHERE run_id=%s AND mod_id=%s AND status='pending'", (observed, mismatch, run_id, mod_id))
            db.commit()
            sent += 1
    return sent


def report(db, run_id):
    with db.cursor() as cur:
        cur.execute("SELECT state,scan_max,scan_cursor FROM ow_migration_runs_v2 WHERE run_id=%s", (run_id,))
        run = cur.fetchone()
        if run is None:
            raise ValueError("run does not exist")
        cur.execute("SELECT status,COUNT(*),COALESCE(SUM(catalog_bytes),0),COALESCE(SUM(observed_bytes),0),COALESCE(SUM(size_mismatch),0) FROM ow_migration_items_v2 WHERE run_id=%s GROUP BY status ORDER BY status", (run_id,))
        states = [{"status": s, "count": int(n), "catalog_bytes": int(c), "observed_bytes": int(o), "mismatches": int(m)} for s, n, c, o, m in cur.fetchall()]
    return {"run_id": run_id, "plan_state": run[0], "scan_max_id": run[1], "scan_cursor": run[2], "states": states}


def diagnostics(db, run_id):
    """Summarize source anomalies using recorded metadata, without rereading files."""
    report(db, run_id)  # Reject absent runs.
    with db.cursor() as cur:
        cur.execute("""SELECT game_id,status,COUNT(*),
            COALESCE(SUM(observed_bytes=0),0),COALESCE(SUM(size_mismatch),0),
            COALESCE(SUM(catalog_bytes),0),COALESCE(SUM(observed_bytes),0)
            FROM ow_migration_items_v2
            WHERE run_id=%s AND (status IN ('failed','missing','oversize','stat_error') OR size_mismatch=1)
            GROUP BY game_id,status ORDER BY game_id,status""", (run_id,))
        rows = [{"game_id": game, "status": status, "count": int(count),
                 "empty_sources": int(empty), "size_mismatches": int(mismatch),
                 "catalog_bytes": int(catalog_bytes), "observed_bytes": int(observed)}
                for game, status, count, empty, mismatch, catalog_bytes, observed in cur.fetchall()]
    return {"run_id": run_id, "source_anomalies": rows}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("command", choices=("plan", "submit", "reconcile", "report", "diagnostics", "watch", "retry"))
    p.add_argument("--run-id", required=True)
    p.add_argument("--catalog-db", default=os.getenv("OW_MIGRATION_CATALOG_DB", "catalog"))
    p.add_argument("--exclude-game", action="append", type=int, default=[])
    p.add_argument("--batch-size", type=int, default=1000)
    p.add_argument("--socket", default=os.getenv("OW_DEDUP_SOCKET"))
    p.add_argument("--source-root", default=os.getenv("OW_DEDUP_SOURCE_ROOT"))
    p.add_argument("--max-source-bytes", type=int, default=20 * 1024**3)
    p.add_argument("--max-queued", type=int, default=500)
    p.add_argument("--limit", type=int, default=200)
    p.add_argument("--interval", type=int, default=30)
    p.add_argument("--auto-plan", action="store_true", help="create or resume the plan before watching")
    p.add_argument("--retry-status", action="append", default=[], choices=("missing", "oversize", "stat_error", "failed"))
    args = p.parse_args()
    dbname = os.environ["OW_MIGRATION_DB_NAME"]
    if not re.fullmatch(r"ow_dedup_migration[A-Za-z0-9_]{0,40}", dbname):
        raise ValueError("migration DB must be separately named ow_dedup_migration...")
    if not IDENTIFIER.fullmatch(args.catalog_db) or not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", args.run_id):
        raise ValueError("invalid catalog DB or run ID")
    if min(args.batch_size, args.max_source_bytes, args.max_queued, args.limit, args.interval) <= 0:
        raise ValueError("limits must be positive")
    if (args.command in ("submit", "reconcile", "watch") or (args.command == "retry" and "failed" in args.retry_status)) and not args.socket:
        raise ValueError("--socket is required")
    if args.command in ("submit", "watch") and not args.source_root:
        raise ValueError("--source-root is required")
    db = pymysql.connect(host=os.getenv("OW_MIGRATION_DB_HOST", "127.0.0.1"), port=int(os.getenv("OW_MIGRATION_DB_PORT", "3306")),
        user=os.environ["OW_MIGRATION_DB_USER"], password=os.environ["OW_MIGRATION_DB_PASSWORD"], database=dbname,
        charset="utf8mb4", autocommit=False, connect_timeout=10, read_timeout=60, write_timeout=60)
    try:
        # Observers must remain usable while the long-running worker owns the
        # exclusive lock. Only commands that change a run need that lock.
        if args.command not in ("report", "diagnostics"):
            lock = "ow_migration_v2:" + hashlib.sha256(args.run_id.encode()).hexdigest()[:40]
            with db.cursor() as cur:
                cur.execute("SELECT GET_LOCK(%s,0)", (lock,))
                if cur.fetchone()[0] != 1:
                    raise RuntimeError("another client already owns this migration run")
            schema(db)
        if args.command == "plan":
            plan(db, args.run_id, args.catalog_db, set(args.exclude_game), args.batch_size)
        elif args.command == "retry":
            if not args.retry_status:
                raise ValueError("retry requires at least one --retry-status")
            report(db, args.run_id)  # Reject a misspelled or absent run.
            with db.cursor() as cur:
                for status in sorted(set(args.retry_status) - {"failed"}):
                    cur.execute("UPDATE ow_migration_items_v2 SET status='pending',error=NULL,last_checked=NULL WHERE run_id=%s AND status=%s", (args.run_id, status))
                db.commit()
                if "failed" in args.retry_status:
                    cur.execute("SELECT mod_id,request_id FROM ow_migration_items_v2 WHERE run_id=%s AND status='failed' ORDER BY mod_id LIMIT %s", (args.run_id, args.limit))
                    for mod_id, request_id in cur.fetchall():
                        job = loader_request(args.socket, "POST", "/jobs/" + request_id + "/retry", {})
                        if job.get("id") != request_id:
                            raise RuntimeError("Loader acknowledged a different retry ID")
                        cur.execute("UPDATE ow_migration_items_v2 SET status='submitted',error=NULL,last_checked=NULL WHERE run_id=%s AND mod_id=%s AND status='failed'", (args.run_id, mod_id))
                        db.commit()
        elif args.command == "diagnostics":
            print(json.dumps(diagnostics(db, args.run_id), ensure_ascii=False), flush=True)
            return
        elif args.command in ("submit", "reconcile", "watch"):
            if args.command == "watch" and args.auto_plan:
                plan(db, args.run_id, args.catalog_db, set(args.exclude_game), args.batch_size)
            state = report(db, args.run_id)
            if state["plan_state"] != "planned":
                raise RuntimeError("complete the plan before submitting or reconciling")
            while True:
                if args.command in ("reconcile", "watch"):
                    reconcile(db, args.run_id, args.socket, args.limit)
                if args.command in ("submit", "watch"):
                    submit(db, args.run_id, args.socket, args.source_root, args.max_source_bytes, args.max_queued, args.limit)
                state = report(db, args.run_id)
                print(json.dumps(state, ensure_ascii=False), flush=True)
                if args.command != "watch" or not any(s["status"] in ("pending", "submitted") for s in state["states"]):
                    return
                time.sleep(args.interval)
        print(json.dumps(report(db, args.run_id), ensure_ascii=False), flush=True)
    finally:
        db.close()


if __name__ == "__main__":
    try:
        main()
    except (ValueError, RuntimeError, OSError, pymysql.MySQLError) as exc:
        print(f"migration error: {exc}", file=sys.stderr)
        sys.exit(1)
