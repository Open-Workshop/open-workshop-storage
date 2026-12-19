#!/usr/bin/env python3
"""Backfill torrent payload bytes using only the Storage MySQL metadata.

Run on the Storage host with local MySQL access. The temporary, sorted file
holds one 40-byte record per chunk. Archive updates are guarded by manifest
identity and never change existing HTTP layouts. No S3 traffic is generated.
"""
import argparse
import hashlib
import mmap
import re
import struct
import tempfile
import time
from pathlib import Path

import msgpack
import pymysql
import zstandard

RECORD = struct.Struct(">32sII")
KEY = re.compile(rb"archive/mods/([0-9]+)/main\.zip")
MAX_MANIFEST = 64 * 1024 * 1024


def connect(args, streaming=False):
    return pymysql.connect(
        unix_socket=args.socket,
        user=args.user,
        database=args.database,
        autocommit=True,
        cursorclass=pymysql.cursors.SSCursor if streaming else pymysql.cursors.Cursor,
    )


def build_chunk_index(args, path):
    prefix_offsets = [0] * 65537
    count = 0
    prefix = 0
    with connect(args, streaming=True) as db, db.cursor() as cur, path.open("wb") as target:
        cur.execute("SELECT digest,plain_bytes,stored_bytes FROM ow_dedup_chunks FORCE INDEX (PRIMARY) ORDER BY digest")
        for digest, plain, stored in cur:
            current = int.from_bytes(digest[:2], "big")
            while prefix <= current:
                prefix_offsets[prefix] = count
                prefix += 1
            if len(digest) != 32 or plain <= 0 or stored <= 0:
                raise ValueError("Invalid chunk record")
            target.write(RECORD.pack(digest, plain, stored))
            count += 1
        while prefix < len(prefix_offsets):
            prefix_offsets[prefix] = count
            prefix += 1
    print(f"chunk_index={count}", flush=True)
    return prefix_offsets


def find_chunk(index, offsets, digest, plain_size):
    prefix = int.from_bytes(digest[:2], "big")
    lo, hi = offsets[prefix], offsets[prefix + 1]
    while lo < hi:
        mid = (lo + hi) // 2
        offset = mid * RECORD.size
        value = index[offset:offset + 32]
        if value < digest:
            lo = mid + 1
        elif value > digest:
            hi = mid
        else:
            _, plain, stored = RECORD.unpack_from(index, offset)
            if plain != plain_size:
                raise ValueError("Chunk length mismatch")
            return stored
    raise ValueError("Chunk missing from snapshot")


def archive_size(blob, index, offsets, decompressor):
    if not blob.startswith(b"OWM1"):
        raise ValueError("Unsupported manifest")
    with decompressor.stream_reader(blob[4:]) as reader:
        content = reader.read(MAX_MANIFEST + 1)
    if len(content) > MAX_MANIFEST:
        raise ValueError("Manifest exceeds size limit")
    manifest = msgpack.unpackb(content, raw=False)
    if manifest["version"] not in (1, 2, 3):
        raise ValueError("Unsupported manifest version")
    seen = set()
    total = logical = occurrences = 0
    for file in manifest["files"]:
        file_size = 0
        for chunk in file["chunks"]:
            digest, plain = chunk["id"], chunk["plain_size"]
            if len(digest) != 32 or plain <= 0:
                raise ValueError("Invalid chunk reference")
            file_size += plain
            occurrences += 1
            if digest not in seen:
                total += find_chunk(index, offsets, digest, plain)
                seen.add(digest)
        if file_size != file["plain_size"]:
            raise ValueError("File length mismatch")
        logical += file_size
    logical += sum(len(link["target"]) for link in manifest.get("symlinks", ()))
    return total, logical, len(seen), occurrences


def run(args):
    with tempfile.TemporaryDirectory(prefix="ow-distribution-sizes-", dir=args.temp_dir) as work:
        path = Path(work) / "chunks.bin"
        offsets = build_chunk_index(args, path)
        decoder = zstandard.ZstdDecompressor()
        processed = failed = 0
        started = time.monotonic()
        after = b""
        with path.open("rb") as file, mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as index, connect(args) as db, db.cursor() as cur:
            while True:
                cur.execute(
                    "SELECT a.object_key,a.manifest,a.logical_bytes,a.distinct_chunks,a.chunk_occurrences,"
                    "l.total_bytes,l.manifest_sha256 FROM ow_dedup_archive_layout l FORCE INDEX (PRIMARY) "
                    "STRAIGHT_JOIN ow_dedup_archives a ON a.object_key=l.object_key "
                    "WHERE l.object_key>%s AND l.torrent_bytes IS NULL "
                    "ORDER BY l.object_key LIMIT %s",
                    (after, args.batch_size),
                )
                rows = cur.fetchall()
                if not rows:
                    break
                after = rows[-1][0]
                updates = []
                for key, blob, logical, distinct, occurrences, direct, manifest_sha in rows:
                    try:
                        if hashlib.sha256(blob).digest() != manifest_sha:
                            raise ValueError("Layout manifest hash mismatch")
                        size, real_logical, real_distinct, real_occurrences = archive_size(blob, index, offsets, decoder)
                        if (real_logical, real_distinct, real_occurrences) != (logical, distinct, occurrences) or size > direct:
                            raise ValueError("Stored archive statistics mismatch")
                        updates.append((size, key, manifest_sha))
                    except (ValueError, KeyError, TypeError, zstandard.ZstdError, msgpack.UnpackException) as exc:
                        print(f"failed {key!r}: {exc}", flush=True)
                        failed += 1
                db.begin()
                try:
                    cur.executemany(
                        "UPDATE ow_dedup_archive_layout SET torrent_bytes=%s "
                        "WHERE object_key=%s AND manifest_sha256=%s AND torrent_bytes IS NULL",
                        updates,
                    )
                    db.commit()
                except BaseException:
                    db.rollback()
                    raise
                processed += len(updates)
                if processed % (args.batch_size * 10) < args.batch_size:
                    print(f"processed={processed} failed={failed} elapsed={time.monotonic()-started:.1f}", flush=True)
            cur.execute("SELECT COUNT(*) FROM ow_dedup_archive_layout WHERE torrent_bytes IS NULL")
            remaining = cur.fetchone()[0]
        print(f"finished processed={processed} failed={failed} remaining={remaining} elapsed={time.monotonic()-started:.1f}", flush=True)
        if failed or remaining:
            raise SystemExit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", required=True)
    parser.add_argument("--user", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--temp-dir", required=True)
    parser.add_argument("--batch-size", required=True, type=int)
    args = parser.parse_args()
    if not args.database.startswith("ow_dedup_") or not 1 <= args.batch_size <= 1000:
        parser.error("Invalid database or batch size")
    run(args)
