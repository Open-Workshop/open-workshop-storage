#!/usr/bin/env python3
"""Measure compact metadata candidates in a new isolated local MySQL table."""
import argparse
import copy
import json
import os
from pathlib import Path
import random
import statistics
import time
import uuid

import msgpack
import pymysql
import zstandard


def compact(manifest):
    value = copy.deepcopy(manifest)
    for file in value['files']:
        for chunk in file['chunks']:
            chunk['id'] = bytes(chunk['id'])
    return value


def expand(manifest):
    value = copy.deepcopy(manifest)
    for file in value['files']:
        for chunk in file['chunks']:
            chunk['id'] = list(chunk['id'])
    return value


def summary(values):
    values = sorted(values)
    return {'median_ms': statistics.median(values) / 1e6,
            'p95_ms': values[min(len(values) - 1, int(0.95 * len(values)))] / 1e6}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        raise RuntimeError('Refusing to overwrite report')
    if (os.getenv('MYSQL_DATABASE') != 'ow_storage_dev'
            or os.getenv('AWS_ENDPOINT_URL') != 'http://127.0.0.1:3900'):
        raise RuntimeError('Refusing non-local database')
    db = pymysql.connect(host='127.0.0.1', user=os.environ['MYSQL_USER'],
                         password=os.environ['MYSQL_PASSWORD'], database='ow_storage_dev',
                         charset='utf8mb4', autocommit=False)
    table = 'bench_manifest_' + uuid.uuid4().hex[:12]
    encoder = zstandard.ZstdCompressor(level=1)
    decoder = zstandard.ZstdDecompressor()
    start = time.monotonic()
    with db.cursor() as c:
        c.execute("SELECT object_key,manifest,OCTET_LENGTH(manifest),source_sha256,created_at FROM exp_archives ORDER BY object_key")
        rows = c.fetchall()
        if len(rows) != 1892:
            raise RuntimeError(f'Expected the complete no-ARK sample, got {len(rows)}')
        c.execute("CREATE TABLE " + table + " (object_key VARCHAR(128) CHARACTER SET ascii "
                  "COLLATE ascii_bin PRIMARY KEY, source_sha256 BINARY(32) NOT NULL, "
                  "manifest LONGBLOB NOT NULL, created_at TIMESTAMP NOT NULL) ENGINE=InnoDB")
    db.commit()
    sizes = {'mysql_json_bytes': 0, 'json_text_utf8_bytes': 0, 'msgpack_bytes': 0,
             'msgpack_zstd1_bytes': 0}
    encode_sec = 0.0
    for index, (key, text, db_size, source_sha, created_at) in enumerate(rows):
        doc = json.loads(text)
        t = time.thread_time()
        packed = msgpack.packb(compact(doc), use_bin_type=True)
        compressed = encoder.compress(packed)
        encode_sec += time.thread_time() - t
        if expand(msgpack.unpackb(decoder.decompress(compressed), raw=False)) != doc:
            raise RuntimeError('Manifest round trip differs: ' + key)
        sizes['mysql_json_bytes'] += db_size
        sizes['json_text_utf8_bytes'] += len(text.encode('utf-8'))
        sizes['msgpack_bytes'] += len(packed)
        sizes['msgpack_zstd1_bytes'] += len(compressed)
        with db.cursor() as c:
            c.execute("INSERT INTO " + table + " (object_key,source_sha256,manifest,created_at) "
                      "VALUES (%s,%s,%s,%s)", (key, source_sha, compressed, created_at))
        if index % 100 == 99:
            db.commit()
            print(f'encoded {index + 1}/{len(rows)}', flush=True)
    db.commit()
    # Alternate order to reduce ordering bias. Timings include local DB round trip
    # and decode, on an uncontrolled warm cache with no parallel writer.
    keys = [r[0] for r in rows]
    random.Random(20261129).shuffle(keys)
    keys = keys[:300]
    timings = {'json': [], 'compact_zstd1': []}
    for turn in range(3):
        for idx, key in enumerate(keys):
            order = ('json', 'compact_zstd1') if (idx + turn) % 2 == 0 else ('compact_zstd1', 'json')
            for method in order:
                t = time.perf_counter_ns()
                with db.cursor() as c:
                    if method == 'json':
                        c.execute("SELECT manifest FROM exp_archives WHERE object_key=%s", (key,))
                        parsed = json.loads(c.fetchone()[0])
                    else:
                        c.execute("SELECT manifest FROM " + table + " WHERE object_key=%s", (key,))
                        parsed = msgpack.unpackb(decoder.decompress(c.fetchone()[0]), raw=False)
                timings[method].append(time.perf_counter_ns() - t)
    with db.cursor() as c:
        c.execute("ANALYZE TABLE " + table)
        c.fetchall()
        c.execute("SELECT DATA_LENGTH,INDEX_LENGTH FROM information_schema.TABLES "
                  "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s", (table,))
        data_bytes, index_bytes = c.fetchone()
    result = {'sample_archives': len(rows), 'candidate_table': table, **sizes,
              'candidate_table_data_bytes_approx': data_bytes,
              'candidate_table_index_bytes_approx': index_bytes,
              'encode_cpu_seconds': encode_sec,
              'timing_including_local_mysql_and_decode': {k: summary(v) for k,v in timings.items()},
              'timing_samples_per_variant': len(timings['json']),
              'wall_seconds': time.monotonic() - start,
              'caveat': 'Warm local MySQL only; table sizes are estimates; no S3 or archive download latency measured.'}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x', encoding='utf-8') as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    print(json.dumps(result, ensure_ascii=False), flush=True)
    db.close()


if __name__ == '__main__':
    main()
