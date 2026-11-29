#!/usr/bin/env python3
"""Read and verify all locally stored frames; compare existing Zstd 3 to Zstd 9.

Read-only: never changes database rows, S3 objects, or production storage.
"""
import argparse
from collections import defaultdict
import hashlib
import json
import os
from pathlib import Path
import time

import boto3
import pymysql
import zstandard


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        raise RuntimeError('Refusing to overwrite report')
    if (os.getenv('MYSQL_DATABASE') != 'ow_storage_dev'
            or os.getenv('AWS_ENDPOINT_URL') != 'http://127.0.0.1:3900'
            or os.getenv('GARAGE_DEFAULT_BUCKET') != 'ow-storage-dev'):
        raise RuntimeError('Refusing non-local development environment')
    db = pymysql.connect(host='127.0.0.1', user=os.environ['MYSQL_USER'],
                         password=os.environ['MYSQL_PASSWORD'], database='ow_storage_dev')
    try:
        with db.cursor() as cur:
            cur.execute('SELECT COUNT(*) FROM exp_archives')
            if cur.fetchone()[0] != 1892:
                raise RuntimeError('Expected complete no-ARK corpus')
            cur.execute('SELECT id,s3_key,size_bytes FROM exp_packs ORDER BY id')
            packs = cur.fetchall()
            cur.execute('SELECT pack_id,digest,pack_offset,stored_bytes,plain_bytes '
                        'FROM exp_chunks ORDER BY pack_id,pack_offset')
            blocks = defaultdict(list)
            for pack, digest, offset, stored, plain in cur.fetchall():
                blocks[pack].append((digest, offset, stored, plain))
    finally:
        db.close()
    s3 = boto3.client('s3', endpoint_url=os.environ['AWS_ENDPOINT_URL'],
                      region_name=os.environ['AWS_DEFAULT_REGION'])
    decoder = zstandard.ZstdDecompressor()
    compressor = zstandard.ZstdCompressor(level=9)
    stats = {'packs': 0, 'blocks': 0, 'plain_bytes': 0, 'stored3_bytes': 0,
             'candidate9_bytes': 0, 'best_of_3_and_9_bytes': 0,
             'better9_blocks': 0, 'worse9_blocks': 0, 'same_size_blocks': 0,
             'compress9_cpu_ns': 0, 'decode3_cpu_ns': 0, 'decode9_cpu_ns': 0,
             'decode_repetitions': 3}
    started = time.monotonic()
    for index, (pack, key, pack_size) in enumerate(packs):
        obj = s3.get_object(Bucket='ow-storage-dev', Key=key)
        body = obj['Body']
        offset = 0
        try:
            for digest, pos, stored, plain_size in blocks[pack]:
                if pos != offset:
                    raise RuntimeError('Pack layout has an unexpected gap')
                frame = body.read(stored)
                if len(frame) != stored:
                    raise RuntimeError('Short frame from local S3')
                offset += stored
                before = time.thread_time_ns()
                for _ in range(stats['decode_repetitions']):
                    plain = decoder.decompress(frame, max_output_size=plain_size)
                stats['decode3_cpu_ns'] += time.thread_time_ns() - before
                if len(plain) != plain_size or hashlib.sha256(plain).digest() != digest:
                    raise RuntimeError('Source block checksum mismatch')
                before = time.thread_time_ns()
                candidate = compressor.compress(plain)
                stats['compress9_cpu_ns'] += time.thread_time_ns() - before
                before = time.thread_time_ns()
                for _ in range(stats['decode_repetitions']):
                    restored = decoder.decompress(candidate, max_output_size=plain_size)
                stats['decode9_cpu_ns'] += time.thread_time_ns() - before
                if restored != plain:
                    raise RuntimeError('Level 9 block checksum mismatch')
                n = len(candidate)
                stats['blocks'] += 1
                stats['plain_bytes'] += plain_size
                stats['stored3_bytes'] += stored
                stats['candidate9_bytes'] += n
                stats['best_of_3_and_9_bytes'] += min(stored, n)
                stats['better9_blocks' if n < stored else 'worse9_blocks' if n > stored else 'same_size_blocks'] += 1
            if offset != pack_size or body.read(1):
                raise RuntimeError('Pack size does not match block metadata')
        finally:
            body.close()
        stats['packs'] += 1
        if index % 100 == 99:
            print(json.dumps({'packs': index + 1, 'total_packs': len(packs),
                              'blocks': stats['blocks'], 'elapsed_seconds': round(time.monotonic()-started, 1)}),
                  flush=True)
    result = {'corpus': 'All unique committed local blocks; ARK excluded.',
              'zstandard_python_version': zstandard.__version__,
              'candidate_zstd_library_version': zstandard.ZSTD_VERSION,
              'existing_encoder': 'Rust zstd-sys 1.6.0, level 3',
              'candidate_encoder': 'Python zstandard, level 9',
              'stats': stats, 'wall_seconds': time.monotonic()-started,
              'limitations': ['CPU timings are in-memory on one thread and include Python call overhead; no S3 or client download latency.',
                              'The level-9 frames are only measured in memory, not stored or deployed.',
                              'MySQL metadata, pack structure and provider S3 charges are not included in these byte totals.']}
    with args.output.open('x', encoding='utf-8') as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    print('COMPLETE', json.dumps(result, ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
