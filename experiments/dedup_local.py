#!/usr/bin/env python3
"""Local-only, sequential OW dedup experiment.

Do not use for production or migration. Input ZIPs are read-only; only the local
development MySQL database and S3 bucket are written. A pack is uploaded before
the database transaction, so a failed transaction can leave an orphan pack.
"""
import argparse
import collections
import ctypes
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import tempfile
import tarfile
import uuid
import zipfile

import boto3
import msgpack
import pymysql
import zstandard

MAX_FILES = 100_000
MAX_UNPACKED = 2 * 1024**3
MIN_FREE = 5 * 1024**3


def check_space():
    if shutil.disk_usage('/mnt/c').free < MIN_FREE:
        raise RuntimeError('Less than 5 GiB remains on Windows disk; stopping')


def block_id(chunk):
    return bytes(chunk["id"])


def safe_name(name, is_dir):
    name = name[:-1] if is_dir and name.endswith('/') else name
    parts = name.split('/')
    if (not name or name.startswith('/') or '\\' in name or '\0' in name
            or any(p in ('', '.', '..') for p in parts) or ':' in parts[0]):
        raise ValueError('Unsafe ZIP member path: ' + repr(name))
    return name


def read_exact_response(proc):
    line = proc.stdout.readline()
    if not line:
        raise RuntimeError('Rust helper stopped unexpectedly')
    data = json.loads(line)
    if data.get('error'):
        raise RuntimeError('Rust preparation failed: ' + data['error'])
    return data['manifest']


def tables(db):
    statements = [
        """CREATE TABLE IF NOT EXISTS exp_packs (
        id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
        s3_key VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
        size_bytes BIGINT UNSIGNED NOT NULL, created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS exp_chunks (
        digest BINARY(32) PRIMARY KEY, plain_bytes INT UNSIGNED NOT NULL,
        pack_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        pack_offset BIGINT UNSIGNED NOT NULL, stored_bytes INT UNSIGNED NOT NULL,
        FOREIGN KEY (pack_id) REFERENCES exp_packs(id)
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS exp_archives (
        object_key VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
        source_sha256 BINARY(32) NOT NULL, manifest JSON NOT NULL,
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS exp_archive_chunks (
        object_key VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        digest BINARY(32) NOT NULL,
        PRIMARY KEY (object_key, digest), KEY by_chunk (digest, object_key),
        FOREIGN KEY (object_key) REFERENCES exp_archives(object_key),
        FOREIGN KEY (digest) REFERENCES exp_chunks(digest)
        ) ENGINE=InnoDB""",
    ]
    with db.cursor() as cursor:
        for statement in statements:
            cursor.execute(statement)
    db.commit()


def lookup_chunks(cursor, ids):
    found = {}
    for offset in range(0, len(ids), 300):
        batch = ids[offset:offset + 300]
        marks = ','.join(['%s'] * len(batch))
        cursor.execute(
            "SELECT digest, plain_bytes, pack_id, pack_offset, stored_bytes "
            "FROM exp_chunks WHERE digest IN (" + marks + ")", batch,
        )
        found.update((row[0], row[1:]) for row in cursor.fetchall())
    return found


def verify_object(s3, bucket, db, manifest, originals):
    """Read packs with range GETs and verify decoded bytes against ZIP content."""
    import ctypes
    zstd = ctypes.CDLL('libzstd.so.1')
    zstd.ZSTD_decompress.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t]
    zstd.ZSTD_decompress.restype = ctypes.c_size_t
    zstd.ZSTD_isError.argtypes = [ctypes.c_size_t]
    zstd.ZSTD_isError.restype = ctypes.c_uint
    all_ids = list({block_id(c) for item in manifest["files"] for c in item["chunks"]})
    with db.cursor() as cursor:
        loc = lookup_chunks(cursor, all_ids)
        cursor.execute("SELECT id, s3_key FROM exp_packs")
        packs = dict(cursor.fetchall())
    # Verify in manifest order while coalescing frames even across file
    # boundaries. The map preserves a separate file digest for each file.
    hashes = [hashlib.sha256() for _ in manifest['files']]
    chunks = []
    owners = []
    for index, item in enumerate(manifest['files']):
        for chunk in item['chunks']:
            chunks.append(chunk)
            owners.append(index)
    owner_pos = 0
    for pack, offset, size, group in grouped_ranges(chunks, loc):
        obj = s3.get_object(Bucket=bucket, Key=packs[pack],
                            Range=f'bytes={offset}-{offset + size - 1}')
        body = obj['Body']
        try:
            payload = body.read(size + 1)
        finally:
            body.close()
        if len(payload) != size:
            raise RuntimeError('Unexpected S3 range length')
        pos = 0
        for digest, plain_size, stored_size in group:
            frame = payload[pos:pos + stored_size]
            pos += stored_size
            out = ctypes.create_string_buffer(plain_size)
            src = ctypes.create_string_buffer(frame)
            got = zstd.ZSTD_decompress(out, plain_size, src, len(frame))
            if zstd.ZSTD_isError(got) or got != plain_size:
                raise RuntimeError('Invalid Zstd frame')
            plain = out.raw[:got]
            if hashlib.sha256(plain).digest() != digest:
                raise RuntimeError('Chunk hash mismatch')
            hashes[owners[owner_pos]].update(plain)
            owner_pos += 1
    for index, item in enumerate(manifest['files']):
        if hashes[index].hexdigest() != originals[item['path']]:
            raise RuntimeError('File differs from original ZIP: ' + item['path'])


def grouped_ranges(chunks, locations, max_bytes=4 * 1024 * 1024):
    """Merge consecutive ordered frames from a single pack within a RAM limit."""
    pending = None
    for chunk in chunks:
        digest = block_id(chunk)
        if digest not in locations:
            raise RuntimeError('Chunk missing from database')
        plain, pack, offset, size = locations[digest]
        if plain != chunk['plain_size'] or size <= 0 or size > max_bytes:
            raise RuntimeError('Invalid chunk location or size')
        if pending and pending[0] == pack and pending[1] + pending[2] == offset and pending[2] + size <= max_bytes:
            pending[2] += size
            pending[3].append((digest, plain, size))
        else:
            if pending:
                yield pending
            pending = [pack, offset, size, [(digest, plain, size)]]
    if pending:
        yield pending


def plan_ranges(chunks, locations, max_bytes=4 * 1024 * 1024):
    for pack, offset, size, _ in grouped_ranges(chunks, locations, max_bytes):
        yield (pack, offset, size)


def decode_stored_manifest(value):
    """Decode JSON benchmark baseline or compact OWM1 value from MySQL."""
    if isinstance(value, str):
        return json.loads(value)
    if not isinstance(value, bytes) or not value.startswith(b'OWM1'):
        raise ValueError('Unsupported manifest format')
    with zstandard.ZstdDecompressor().stream_reader(io.BytesIO(value[4:])) as source:
        packed = source.read(64 * 1024 * 1024 + 1)
    if len(packed) > 64 * 1024 * 1024:
        raise ValueError('Manifest exceeds decompression limit')
    return msgpack.unpackb(packed, raw=False)


def export_archive(s3, bucket, db, object_key, output):
    """Build a .tar.zst from stored independent frames without recompressing data."""
    with db.cursor() as cur:
        cur.execute("SELECT manifest FROM exp_archives WHERE object_key=%s", (object_key,))
        row = cur.fetchone()
        if not row:
            raise RuntimeError('Archive not found')
        manifest = decode_stored_manifest(row[0])
        if manifest.get('version') != 1:
            raise ValueError('Experimental exporter does not support this manifest version')
        ids = list({block_id(c) for item in manifest["files"] for c in item["chunks"]})
        locations = lookup_chunks(cur, ids)
        cur.execute("SELECT id,s3_key FROM exp_packs")
        packs = dict(cur.fetchall())
    zstd = ctypes.CDLL('libzstd.so.1')
    zstd.ZSTD_compressBound.argtypes = [ctypes.c_size_t]
    zstd.ZSTD_compressBound.restype = ctypes.c_size_t
    zstd.ZSTD_compress.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]
    zstd.ZSTD_compress.restype = ctypes.c_size_t
    zstd.ZSTD_isError.argtypes = [ctypes.c_size_t]
    zstd.ZSTD_isError.restype = ctypes.c_uint

    def metadata_frame(data):
        src = ctypes.create_string_buffer(data)
        cap = zstd.ZSTD_compressBound(len(data))
        dst = ctypes.create_string_buffer(cap)
        size = zstd.ZSTD_compress(dst, cap, src, len(data), 3)
        if zstd.ZSTD_isError(size):
            raise RuntimeError('Cannot compress TAR metadata')
        return dst.raw[:size]

    def header(name, size, is_dir, mode):
        info = tarfile.TarInfo(name)
        info.type = tarfile.DIRTYPE if is_dir else tarfile.REGTYPE
        info.size = size
        info.mode = (mode & 0o777) if mode else (0o755 if is_dir else 0o644)
        info.mtime = 0
        return info.tobuf(format=tarfile.PAX_FORMAT, encoding='utf-8')

    # Exclusive create: never overwrite an existing file. On failure retain the
    # partial file, explicitly marked by the caller's chosen output path.
    with output.open('xb') as dest:
        for name in manifest['directories']:
            dest.write(metadata_frame(header(name, 0, True, 0)))
        for item in manifest['files']:
            dest.write(metadata_frame(header(item['path'], item['plain_size'], False,
                                             item.get('unix_mode', 0))))
            for pack, offset, size in plan_ranges(item['chunks'], locations):
                response = s3.get_object(Bucket=bucket, Key=packs[pack],
                                         Range=f'bytes={offset}-{offset + size - 1}')
                body = response['Body']
                received = 0
                try:
                    while data := body.read(min(1024 * 1024, size - received + 1)):
                        received += len(data)
                        if received > size:
                            raise RuntimeError('Oversized S3 range read')
                        dest.write(data)
                finally:
                    body.close()
                if received != size:
                    raise RuntimeError('Short S3 range read')
            pad = (-item['plain_size']) % 512
            if pad:
                dest.write(metadata_frame(bytes(pad)))
        dest.write(metadata_frame(bytes(1024)))
    return {'object': object_key, 'status': 'exported', 'bytes': output.stat().st_size}


def import_archive(source, object_key, worker, s3, bucket, db, staging_root, expected_sha256, compression_level=1):
    check_space()
    with source.open('rb') as stream:
        source_sha = hashlib.file_digest(stream, 'sha256').digest()
    if source_sha.hex() != expected_sha256:
        raise RuntimeError('Source checksum differs from verified sample')
    with db.cursor() as cur:
        cur.execute("SELECT source_sha256 FROM exp_archives WHERE object_key=%s", (object_key,))
        existing = cur.fetchone()
        if existing:
            if existing[0] != source_sha:
                raise RuntimeError('Existing logical key has different source content')
            return {"object": object_key, "status": "already_imported"}

    with tempfile.TemporaryDirectory(prefix='import-', dir=staging_root) as tmp:
        tmp = Path(tmp)
        chunks_dir = tmp / 'chunks'
        chunks_dir.mkdir()
        staged_file = tmp / 'current-file'
        proc = subprocess.Popen([str(worker), str(chunks_dir), str(compression_level)], stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, text=True, encoding='utf-8', bufsize=1)
        manifest = {"version": 1, "chunker": "fastcdc-2020",
                    "parameters": [32768, 131072, 524288],
                    "compression": "zstd-independent-frames",
                    "new_chunks_compression_level": compression_level,
                    "files": [], "directories": []}
        originals = {}
        seen_names = set()
        try:
            with zipfile.ZipFile(source) as archive:
                members = archive.infolist()
                if len(members) > MAX_FILES or sum(i.file_size for i in members) > MAX_UNPACKED:
                    raise ValueError('Archive exceeds experiment limits')
                for member in members:
                    mode = (member.external_attr >> 16) & 0xffff
                    if stat.S_ISLNK(mode) or member.flag_bits & 1:
                        raise ValueError('Symbolic link or encrypted file is not supported')
                    name = safe_name(member.filename, member.is_dir())
                    if name in seen_names:
                        raise ValueError('Duplicate ZIP member: ' + name)
                    seen_names.add(name)
                    if member.is_dir():
                        manifest["directories"].append(name)
                        continue
                    check_space()
                    h = hashlib.sha256()
                    with archive.open(member) as src, staged_file.open('wb') as dst:
                        while data := src.read(1024 * 1024):
                            dst.write(data)
                            h.update(data)
                    originals[name] = h.hexdigest()
                    request = {"name": name, "source": str(staged_file)}
                    proc.stdin.write(json.dumps(request, ensure_ascii=False) + '\n')
                    proc.stdin.flush()
                    item = read_exact_response(proc)
                    if item["plain_size"] != member.file_size:
                        raise RuntimeError('Unexpected unpacked size')
                    item["unix_mode"] = mode
                    item["zip_datetime"] = list(member.date_time)
                    manifest["files"].append(item)
            proc.stdin.close()
            if proc.wait() != 0:
                raise RuntimeError('Rust helper failed')
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            if proc.stdin and not proc.stdin.closed:
                proc.stdin.close()
            if proc.stdout:
                proc.stdout.close()

        refs = collections.Counter(block_id(c) for item in manifest["files"] for c in item["chunks"])
        with db.cursor() as cur:
            found = lookup_chunks(cur, list(refs))
        new = [digest for digest in refs if digest not in found]
        pack_id = uuid.uuid4().hex
        s3_key = 'experiments/packs/' + pack_id
        pack = tmp / 'pack.bin'
        locations = []
        with pack.open('wb') as dst:
            for digest in new:
                p = chunks_dir / digest.hex()
                offset = dst.tell()
                with p.open('rb') as src:
                    shutil.copyfileobj(src, dst, 1024 * 1024)
                locations.append((digest, offset, dst.tell() - offset))
        pack_bytes = pack.stat().st_size
        if new:
            with pack.open('rb') as src:
                s3.upload_fileobj(src, bucket, s3_key)
        # If the DB commit outcome is unknown, leave the immutable pack for
        # later reconciliation rather than risking deletion of committed data.
        with db.cursor() as cur:
            if new:
                cur.execute("INSERT INTO exp_packs (id,s3_key,size_bytes) VALUES (%s,%s,%s)",
                            (pack_id, s3_key, pack_bytes))
                size_by_id = {block_id(c): c["plain_size"] for item in manifest["files"]
                              for c in item["chunks"]}
                cur.executemany(
                    "INSERT INTO exp_chunks (digest,plain_bytes,pack_id,pack_offset,stored_bytes) "
                    "VALUES (%s,%s,%s,%s,%s)",
                    [(d, size_by_id[d], pack_id, off, size) for d, off, size in locations],
                )
            cur.execute("INSERT INTO exp_archives (object_key,source_sha256,manifest) VALUES (%s,%s,%s)",
                        (object_key, source_sha, json.dumps(manifest, ensure_ascii=False)))
            if refs:
                cur.executemany("INSERT INTO exp_archive_chunks (object_key,digest) VALUES (%s,%s)",
                                [(object_key, digest) for digest in refs])
        verify_object(s3, bucket, db, manifest, originals)
        db.commit()
        return {"object": object_key, "status": "verified", "source_zip_bytes": source.stat().st_size,
                "files": len(manifest["files"]), "chunk_refs": sum(refs.values()),
                "unique_chunks": len(refs), "reused_chunks": len(found),
                "new_chunks": len(new), "new_pack_bytes": pack_bytes}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sample', required=True, type=Path, help='Downloaded corpus folder')
    parser.add_argument('--worker', required=True, type=Path, help='Rust helper executable')
    parser.add_argument('--count', type=int, default=3)
    parser.add_argument('--compression-level', type=int, choices=(1, 2, 3), default=1)
    parser.add_argument('--export-key', help='Export an already imported logical key')
    parser.add_argument('--output', type=Path, help='Output .tar.zst; must not already exist')
    args = parser.parse_args()
    if bool(args.export_key) != bool(args.output):
        parser.error('--export-key and --output must be specified together')
    if args.count < 1 or args.count > 2000:
        parser.error('--count must be between 1 and 2000')
    database = os.getenv('MYSQL_DATABASE')
    if database not in ('ow_storage_dev', 'ow_storage_opt_dev') or os.getenv('AWS_ENDPOINT_URL') != 'http://127.0.0.1:3900' or os.getenv('GARAGE_DEFAULT_BUCKET') != 'ow-storage-dev':
        raise RuntimeError('Refusing non-local or non-development storage')
    if database == 'ow_storage_opt_dev' and not args.export_key:
        raise RuntimeError('Optimized benchmark database is read-only in this prototype')
    sample = json.loads((args.sample / 'sample.json').read_text(encoding='utf-8'))
    if not (args.sample / 'COMPLETE.txt').is_file():
        raise RuntimeError('Downloaded sample not verified as complete')
    verified = {}
    for line in (args.sample / 'verified.jsonl').read_text(encoding='utf-8').splitlines():
        record = json.loads(line)
        verified[str(record['id'])] = record
    rows = [x for x in sample["mods"] if x["game"] != 6][:args.count]
    if len(rows) != args.count:
        raise RuntimeError('Not enough sample archives')

    db = pymysql.connect(host='127.0.0.1', user=os.environ['MYSQL_USER'],
                         password=os.environ['MYSQL_PASSWORD'], database=database,
                         charset='utf8mb4', autocommit=False)
    s3 = boto3.client('s3', endpoint_url=os.environ['AWS_ENDPOINT_URL'],
                      region_name=os.environ['AWS_DEFAULT_REGION'])
    bucket = os.environ['GARAGE_DEFAULT_BUCKET']
    if args.export_key:
        print(json.dumps(export_archive(s3, bucket, db, args.export_key, args.output)), flush=True)
        db.close()
        return
    staging = Path.home() / '.local/share/ow-storage-dev/staging'
    staging.mkdir(parents=True, exist_ok=True)
    with db.cursor() as cur:
        cur.execute("SELECT GET_LOCK('ow_storage_experiment', 0)")
        if cur.fetchone()[0] != 1:
            raise RuntimeError('Another experimental writer is running')
    try:
        tables(db)
        failures = 0
        for row in rows:
            source = args.sample / f'game-{row["game"]}' / f'mod-{row["id"]}.zip'
            object_key = f'game/{row["game"]}/mod/{row["id"]}'
            try:
                check_space()
                if source.stat().st_size != row["zip_bytes"]:
                    raise RuntimeError('Sample source size changed')
                record = verified.get(str(row['id']))
                if not record or record['game'] != row['game'] or record['bytes'] != row['zip_bytes']:
                    raise RuntimeError('Missing or inconsistent source verification')
                result = import_archive(source, object_key, args.worker, s3, bucket,
                                        db, staging, record['sha256'], args.compression_level)
            except Exception as error:
                db.rollback()
                failures += 1
                result = {"object": object_key, "status": "error", "error": str(error)}
                print(json.dumps(result, ensure_ascii=False), flush=True)
                # The reserve is shared by all subsequent operations.
                check_space()
                continue
            print(json.dumps(result, ensure_ascii=False), flush=True)
        if failures:
            raise RuntimeError(f'{failures} archives could not be processed; see individual errors')
    finally:
        with db.cursor() as cur:
            cur.execute("SELECT RELEASE_LOCK('ow_storage_experiment')")
        db.close()


if __name__ == '__main__':
    main()
