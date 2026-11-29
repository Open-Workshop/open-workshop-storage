#!/usr/bin/env python3
"""Compare Zstd levels on existing chunks, without rewriting storage."""
import argparse
from collections import Counter, defaultdict
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import random
import time

import boto3
import pymysql
import zstandard


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--per-game', type=int, default=384)
    args = parser.parse_args()
    if args.output.exists():
        raise RuntimeError('Refusing to overwrite report')
    if not 1 <= args.per_game <= 2000:
        raise RuntimeError('Sample size must be 1..2000')
    if (os.getenv('MYSQL_DATABASE') != 'ow_storage_dev'
            or os.getenv('AWS_ENDPOINT_URL') != 'http://127.0.0.1:3900'
            or os.getenv('GARAGE_DEFAULT_BUCKET') != 'ow-storage-dev'):
        raise RuntimeError('Refusing non-local development environment')
    spec = importlib.util.spec_from_file_location('dedup_local', Path(__file__).with_name('dedup_local.py'))
    helpers = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helpers)
    db = pymysql.connect(host='127.0.0.1', user=os.environ['MYSQL_USER'],
                         password=os.environ['MYSQL_PASSWORD'], database='ow_storage_dev',
                         charset='utf8mb4')
    try:
        with db.cursor() as cur:
            cur.execute("SELECT object_key, manifest FROM exp_archives")
            rows = cur.fetchall()
            by_game = defaultdict(set)
            for key, manifest in rows:
                game = key.split('/')[1]
                if game == '6':
                    raise RuntimeError('ARK found in sample')
                for file in json.loads(manifest)['files']:
                    for ref in file['chunks']:
                        by_game[game].add(helpers.block_id(ref))
            if len(rows) != 1892:
                raise RuntimeError(f'Expected complete no-ARK sample, got {len(rows)}')
            selected = {}
            for game in sorted(by_game):
                choices = sorted(by_game[game])
                rng = random.Random(20261129 + int(game))
                selected[game] = rng.sample(choices, min(args.per_game, len(choices)))
            ids = list(set().union(*map(set, selected.values())))
            locations = helpers.lookup_chunks(cur, ids)
            cur.execute("SELECT id,s3_key FROM exp_packs")
            packs = dict(cur.fetchall())
    finally:
        db.close()
    if len(locations) != len(ids):
        raise RuntimeError('Missing chunk locations')
    s3 = boto3.client('s3', endpoint_url=os.environ['AWS_ENDPOINT_URL'],
                      region_name=os.environ['AWS_DEFAULT_REGION'])
    codecs = {level: zstandard.ZstdCompressor(level=level) for level in (1, 2, 3, 6, 9)}
    decoder = zstandard.ZstdDecompressor()
    data = {}
    for game, group in selected.items():
        ordered = sorted(group, key=lambda digest: (locations[digest][1], locations[digest][2]))
        refs = [{'id': list(digest), 'plain_size': locations[digest][0]} for digest in ordered]
        results = {str(level): {'bytes': 0, 'compress_cpu_ns': 0, 'decompress_cpu_ns': 0}
                   for level in codecs}
        plain_bytes = stored_bytes = requests = 0
        for pack, offset, size, members in helpers.grouped_ranges(refs, locations):
            result = s3.get_object(Bucket='ow-storage-dev', Key=packs[pack],
                                   Range=f'bytes={offset}-{offset + size - 1}')
            body = result['Body']
            try:
                frames = body.read(size + 1)
            finally:
                body.close()
            if len(frames) != size:
                raise RuntimeError('Short or oversized range from S3')
            requests += 1
            pos = 0
            for digest, plain_size, compressed_size in members:
                frame = frames[pos:pos+compressed_size]
                pos += compressed_size
                plain = decoder.decompress(frame, max_output_size=plain_size)
                if len(plain) != plain_size or hashlib.sha256(plain).digest() != digest:
                    raise RuntimeError('Existing block integrity mismatch')
                plain_bytes += plain_size
                stored_bytes += compressed_size
                # Rotate execution order to avoid a consistent warm-cache/order advantage.
                levels = list(codecs)
                rotate = plain_bytes % len(levels)
                levels = levels[rotate:] + levels[:rotate]
                for level in levels:
                    t = time.thread_time_ns()
                    encoded = codecs[level].compress(plain)
                    elapsed = time.thread_time_ns() - t
                    t = time.thread_time_ns()
                    decoded = decoder.decompress(encoded, max_output_size=plain_size)
                    read_elapsed = time.thread_time_ns() - t
                    if decoded != plain:
                        raise RuntimeError('Recompressed chunk does not round-trip')
                    d = results[str(level)]
                    d['bytes'] += len(encoded)
                    d['compress_cpu_ns'] += elapsed
                    d['decompress_cpu_ns'] += read_elapsed
        data[game] = {'available_unique_chunks': len(by_game[game]),
                      'sample_chunks': len(group), 'plain_bytes': plain_bytes,
                      'existing_bytes': stored_bytes, 's3_gets': requests, 'levels': results}
        print('game', game, 'chunks', len(group), 'plain_mb', round(plain_bytes/1e6, 1), flush=True)
    totals = {'sample_chunks': sum(x['sample_chunks'] for x in data.values()),
              'plain_bytes': sum(x['plain_bytes'] for x in data.values()),
              'existing_bytes': sum(x['existing_bytes'] for x in data.values()),
              'levels': {}}
    for level in codecs:
        totals['levels'][str(level)] = {
            k: sum(x['levels'][str(level)][k] for x in data.values())
            for k in ('bytes', 'compress_cpu_ns', 'decompress_cpu_ns')}
    report = {'selection': 'Fixed-seed random sample of unique chunks separately per game; equal chunk count per game, not proportional to corpus size.',
              'python_zstandard_version': zstandard.__version__,
              'zstd_library_version': zstandard.ZSTD_VERSION,
              'games': data, 'totals': totals,
              'caveats': ['CPU time measured in-memory on one thread, excludes I/O and network.',
                          'Sample is stratified by game, not a representative global-weighted measurement.',
                          'Local S3 and existing frames are only read; no production data or Desync is changed.']}
    with args.output.open('x', encoding='utf-8') as f:
        json.dump(report, f, indent=2, ensure_ascii=False)
    print('COMPLETED', str(args.output), json.dumps(totals), flush=True)


if __name__ == '__main__':
    main()
