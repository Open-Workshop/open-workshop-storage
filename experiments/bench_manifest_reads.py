#!/usr/bin/env python3
"""Compare warm local MySQL manifest lookup and decoding without concurrent work."""
import argparse
import json
import os
from pathlib import Path
import random
import re
import statistics
import time

import msgpack
import pymysql
import zstandard


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--table', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r'bench_manifest_[0-9a-f]{12}', args.table):
        raise RuntimeError('Unexpected benchmark table')
    if args.output.exists():
        raise RuntimeError('Refusing to overwrite result')
    if os.getenv('MYSQL_DATABASE') != 'ow_storage_dev':
        raise RuntimeError('Refusing non-local development database')
    db = pymysql.connect(host='127.0.0.1', user=os.environ['MYSQL_USER'],
                         password=os.environ['MYSQL_PASSWORD'], database='ow_storage_dev',
                         charset='utf8mb4')
    with db.cursor() as cur:
        cur.execute('SELECT object_key FROM exp_archives ORDER BY object_key')
        keys = [row[0] for row in cur.fetchall()]
    if len(keys) != 1892:
        raise RuntimeError('Expected complete corpus')
    random.Random(20261129).shuffle(keys)
    keys = keys[:300]
    decoder = zstandard.ZstdDecompressor()
    timings = {'json': [], 'compact_zstd1': []}
    for turn in range(5):
        for idx,key in enumerate(keys):
            order = ('json', 'compact_zstd1') if (idx + turn) % 2 == 0 else ('compact_zstd1', 'json')
            for variant in order:
                start = time.perf_counter_ns()
                with db.cursor() as cur:
                    if variant == 'json':
                        cur.execute('SELECT manifest FROM exp_archives WHERE object_key=%s', (key,))
                        value = json.loads(cur.fetchone()[0])
                    else:
                        cur.execute('SELECT manifest FROM ' + args.table + ' WHERE object_key=%s', (key,))
                        value = msgpack.unpackb(decoder.decompress(cur.fetchone()[0]), raw=False)
                timings[variant].append(time.perf_counter_ns()-start)
    report = {'samples_per_variant': len(timings['json']), 'table': args.table,
              'read_latency_ms': {}, 'caveat': 'Local MySQL with warm uncontrolled cache and Python decoder; no concurrency or S3.'}
    for variant, values in timings.items():
        values.sort()
        report['read_latency_ms'][variant] = {
            'median': statistics.median(values) / 1e6,
            'p95': values[int(.95 * len(values))] / 1e6,
        }
    with args.output.open('x', encoding='utf-8') as f:
        json.dump(report, f, indent=2, ensure_ascii=False)
    db.close()
    print(json.dumps(report, ensure_ascii=False))


if __name__ == '__main__':
    main()
