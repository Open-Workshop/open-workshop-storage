#!/usr/bin/env python3
"""One-time offline cutover. Staging and verification are safe with readers online."""

import argparse
import base64
from collections import Counter
import hashlib
import re
import subprocess
import time

import msgpack
import pymysql
import zstandard

LIMIT = 64 * 1024 * 1024
MAGIC = b"OWM1"
COMPRESSION = "zstd-independent-frames"
TABLES = {
    "archives": ("object_key",),
    "prepared_archives": ("job_id",),
    "operation_archives": ("intent_id", "job_id"),
}
KEY_TYPES = {
    "object_key": "VARBINARY(512)",
    "intent_id": "BINARY(16)",
    "job_id": "CHAR(36) CHARACTER SET ascii COLLATE ascii_bin",
}
ZIP_FIELDS = ("zip_method", "zip_crc32", "zip_compressed_bytes")


def decode(blob):
    if not blob.startswith(MAGIC):
        raise ValueError("invalid manifest header")
    frame = blob[len(MAGIC):]
    if zstandard.frame_content_size(frame) > LIMIT:
        raise ValueError("manifest exceeds limit")
    data = zstandard.ZstdDecompressor(max_window_size=LIMIT).decompress(
        frame, max_output_size=LIMIT, allow_extra_data=False
    )
    if len(data) > LIMIT:
        raise ValueError("manifest exceeds limit")
    return msgpack.unpackb(data, raw=False)


def convert(blob):
    manifest = decode(blob)
    version = manifest["version"]
    if version not in (1, 2, 3) or (version == 1 and manifest.get("symlinks")):
        raise ValueError("invalid source version or already migrated")
    if manifest["compression"] != COMPRESSION:
        match = re.fullmatch(r"zstd-([1-9]|1[0-9]|2[0-2])", manifest["compression"])
        if not match:
            raise ValueError("invalid compression")
        manifest["compression"] = COMPRESSION
        manifest.setdefault("new_chunks_compression_level", int(match[1]))
    for collection in ("files", "directory_metadata", "symlinks"):
        for member in manifest.get(collection, []):
            if "mtime" in member:
                raise ValueError("ambiguous timestamp")
            member["mtime"] = member.pop("zip_datetime")
            if collection == "files":
                metrics = member.get("source_metrics")
                if (metrics is not None) != (version == 3):
                    raise ValueError("unexpected metrics")
                if metrics is not None:
                    for field in ZIP_FIELDS:
                        metrics.pop(field)
    manifest["version"] = 4
    payload = msgpack.packb(manifest, use_bin_type=True)
    if len(payload) > LIMIT:
        raise ValueError("converted manifest exceeds limit")
    return version, MAGIC + zstandard.ZstdCompressor(level=1).compress(payload)


def sha(blob):
    return hashlib.sha256(blob).digest()


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


class Snapshot:
    def __init__(self, name):
        self.table = "ow_dedup_" + name
        self.backup = "ow_v4_backup_" + name
        self.keys = TABLES[name]
        self.columns = ",".join(self.keys)
        self.join = " AND ".join(f"a.{key}=b.{key}" for key in self.keys)
        self.select = ",".join(f"a.{key}" for key in self.keys)
        self.layout = name == "archives"
        self.layout_join = (
            " LEFT JOIN ow_dedup_archive_layout l ON a.object_key=l.object_key"
            if self.layout else ""
        )
        self.layout_field = "l.manifest_sha256" if self.layout else "NULL"
        self.join_hint = "/*+ NO_BNL(b,l) */" if self.layout else "/*+ NO_BNL(b) */"
        self.live_hash = "l.manifest_sha256" if self.layout else "UNHEX(SHA2(a.manifest,256))"

    def create(self, cur):
        fields = ",".join(f"{key} {KEY_TYPES[key]} NOT NULL" for key in self.keys)
        cur.execute(f"""CREATE TABLE IF NOT EXISTS {self.backup} (
            {fields}, original LONGBLOB NOT NULL, upgraded LONGBLOB NOT NULL,
            original_hash BINARY(32) NOT NULL, upgraded_hash BINARY(32) NOT NULL,
            PRIMARY KEY ({self.columns})) ENGINE=InnoDB""")

    def stage(self, cur, validator):
        self.create(cur)
        counts = Counter()
        start = time.monotonic()
        last = None
        processed = 0
        while True:
            after = (f"AND ({self.select}) > ({','.join(['%s'] * len(self.keys))})"
                     if last is not None else "")
            cur.execute(f"""SELECT {self.join_hint} {self.select},a.manifest,{self.layout_field}
                FROM {self.table} a FORCE INDEX (PRIMARY) LEFT JOIN {self.backup} b ON {self.join}
                {self.layout_join}
                WHERE (b.original_hash IS NULL OR NOT (b.original_hash <=> {self.live_hash}))
                {after} ORDER BY {self.select} LIMIT 64""", last or ())
            rows = cur.fetchall()
            if not rows:
                break
            values = []
            for row in rows:
                last, blob, layout_sha = row[:-2], row[-2], row[-1]
                before = sha(blob)
                check(not self.layout or before == layout_sha, "layout mismatch before migration")
                version, target = convert(blob)
                validator.stdin.write(base64.b64encode(target) + b"\n")
                validator.stdin.flush()
                check(validator.stdout.readline() == b"ok\n", "v4 reader failed to validate data")
                counts[version] += 1
                values.append((*last, blob, target, before, sha(target)))
            params = ",".join(["%s"] * (len(self.keys) + 4))
            cur.executemany(f"""REPLACE INTO {self.backup}
                ({self.columns},original,upgraded,original_hash,upgraded_hash)
                VALUES ({params})""", values)
            processed += len(rows)
            if processed % 8192 == 0:
                print(self.table, processed, f"{time.monotonic()-start:.1f}s", flush=True)
        print(self.table, "staged", dict(counts), flush=True)

    def verify(self, cur, side, deep=False):
        extra = (f" AND l.manifest_sha256=b.{side}_hash" if self.layout else "")
        if deep:
            extra += (" AND UNHEX(SHA2(b.original,256))=b.original_hash"
                      " AND UNHEX(SHA2(b.upgraded,256))=b.upgraded_hash")
        cur.execute(f"""SELECT {self.join_hint} COUNT(*), COALESCE(SUM(
            IF(b.original_hash IS NOT NULL AND a.manifest=b.{side}
               AND UNHEX(SHA2(a.manifest,256))=b.{side}_hash {extra},1,0)),0)
            FROM {self.table} a FORCE INDEX (PRIMARY) LEFT JOIN {self.backup} b ON {self.join} {self.layout_join}""")
        total, matching = cur.fetchone()
        print(self.table, side, int(matching), "/", total, flush=True)
        check(total == matching, "missing, stale or corrupt snapshot or layout")

    def switch(self, db, cur, rollback=False):
        source, target = ("upgraded", "original") if rollback else ("original", "upgraded")
        layout_set = f", l.manifest_sha256=b.{target}_hash" if self.layout else ""
        layout_guard = f" AND l.manifest_sha256=b.{source}_hash" if self.layout else ""
        last = None
        changed = processed = 0
        start = time.monotonic()
        while True:
            key_params = ",".join(["%s"] * len(self.keys))
            after = f"WHERE ({self.columns}) > ({key_params})" if last else ""
            cur.execute(f"""SELECT {self.columns} FROM {self.backup} {after}
                ORDER BY {self.columns} LIMIT 1024""", last or ())
            rows = cur.fetchall()
            if not rows:
                break
            # Keep each manifest and its HTTP layout hash in the same transaction.
            # A partial cutover is reversible. Never replace a changed live row.
            key = ",".join("b." + k for k in self.keys)
            db.begin()
            try:
                cur.execute(f"""UPDATE {self.backup} b JOIN {self.table} a ON {self.join}
                    {self.layout_join}
                    SET a.manifest=b.{target} {layout_set}
                    WHERE ({key}) >= ({key_params}) AND ({key}) <= ({key_params})
                    AND a.manifest=b.{source} {layout_guard}""", (*rows[0], *rows[-1]))
                changed += cur.rowcount
                db.commit()
            except BaseException:
                db.rollback()
                raise
            last = rows[-1]
            processed += len(rows)
            if processed % 8192 == 0:
                print(self.table, target, processed, f"{time.monotonic()-start:.1f}s", flush=True)
        print(self.table, "changed rows including layout", changed, flush=True)


def run(db, action, validator=None):
    tables = [Snapshot(name) for name in TABLES]
    with db.cursor() as cur:
        cur.execute("SELECT GET_LOCK(CONCAT('manifest_v4_',DATABASE()),0)")
        check(cur.fetchone()[0] == 1, "migration already running")
        try:
            if action == "stage":
                for table in tables:
                    table.stage(cur, validator)
            if action in ("apply", "rollback"):
                cur.execute("SELECT COUNT(*) FROM ow_dedup_manifest_readers WHERE expires_at>NOW(6)")
                check(cur.fetchone()[0] == 0, "active archive readers")
                cur.execute("SELECT COUNT(*) FROM ow_hot_admission WHERE state IN ('waiting','reserved','stored')")
                check(cur.fetchone()[0] == 0, "drain public upload queue first")
                cur.execute("SELECT COUNT(*) FROM ow_dedup_jobs WHERE status IN ('queued','running')")
                check(cur.fetchone()[0] == 0, "drain jobs first")
                if action == "apply":
                    for table in tables:
                        table.verify(cur, "original", deep=True)
                for table in tables:
                    table.switch(db, cur, rollback=action == "rollback")
            expected = "upgraded" if action in ("apply", "verify") else "original"
            for table in tables:
                table.verify(cur, expected, deep=action in ("stage", "check"))
        finally:
            cur.execute("SELECT RELEASE_LOCK(CONCAT('manifest_v4_',DATABASE()))")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["stage", "check", "apply", "verify", "rollback"])
    parser.add_argument("--socket", default="/var/run/mysqld/mysqld.sock")
    parser.add_argument("--user", default="root")
    parser.add_argument("--database", required=True)
    parser.add_argument("--validator", help="path to v4 dedup_manifest_local binary")
    parser.add_argument("--services-stopped", action="store_true")
    args = parser.parse_args()
    if not re.fullmatch(r"ow_dedup_[a-z0-9_]{1,39}", args.database):
        parser.error("explicit dedup database required")
    if args.action in ("apply", "rollback") and not args.services_stopped:
        parser.error("stop Loader and Distributor first, then pass --services-stopped")
    if args.action == "stage" and not args.validator:
        parser.error("stage requires --validator")
    with pymysql.connect(unix_socket=args.socket, user=args.user, database=args.database,
                         autocommit=True, binary_prefix=True) as db:
        if args.action == "stage":
            with subprocess.Popen([args.validator, "--validate"], stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE) as validator:
                run(db, args.action, validator)
                validator.stdin.close()
                check(validator.wait() == 0, "validator process failed")
        else:
            run(db, args.action)


if __name__ == "__main__":
    main()
