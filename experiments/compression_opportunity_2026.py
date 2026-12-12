#!/usr/bin/env python3
"""Read-only analysis of a previously created, isolated no-ARK corpus."""
import collections
import hashlib
import json
import os
import sys
import time

import boto3
import pymysql
import zstandard

if (os.environ.get('MYSQL_DATABASE') != 'ow_storage_dev'
        or os.environ.get('AWS_ENDPOINT_URL') != 'http://127.0.0.1:3900'
        or os.environ.get('GARAGE_DEFAULT_BUCKET') != 'ow-storage-dev'):
    sys.exit('Only the isolated local experiment is supported')

db = pymysql.connect(host='127.0.0.1', user=os.environ['MYSQL_USER'],
                     password=os.environ['MYSQL_PASSWORD'], database='ow_storage_dev')
with db.cursor() as cur:
    cur.execute('SELECT COUNT(*) FROM exp_archives')
    if cur.fetchone()[0] != 1892:
        sys.exit('Unexpected corpus')
    cur.execute('SELECT id,s3_key,size_bytes FROM exp_packs ORDER BY id')
    packs = cur.fetchall()
    cur.execute('SELECT pack_id,digest,pack_offset,stored_bytes,plain_bytes FROM exp_chunks ORDER BY pack_id,pack_offset')
    chunks = collections.defaultdict(list)
    for row in cur:
        chunks[row[0]].append(row[1:])
    cur.execute('SELECT manifest FROM exp_archives')
    manifests = [json.loads(row[0]) for row in cur.fetchall()]
db.close()

s3 = boto3.client('s3', endpoint_url=os.environ['AWS_ENDPOINT_URL'], region_name=os.environ['AWS_DEFAULT_REGION'])
decoder = zstandard.ZstdDecompressor()
encoders = {level: zstandard.ZstdCompressor(level=level) for level in (6, 9)}
summary = {str(level): {'new_bytes': 0, 'best_bytes': 0, 'cpu_ns': 0,
                        'eligible_pack_count': 0, 'eligible_pack_bytes': 0,
                        'eligible_pack_savings': 0, 'eligible_chunk_count': 0,
                        'eligible_chunk_bytes': 0, 'eligible_chunk_savings': 0,
                        'sample_predictions': {'tp': 0, 'fp': 0, 'tn': 0, 'fn': 0}}
           for level in encoders}
totals = {'packs': 0, 'chunks': 0, 'plain_bytes': 0, 'stored_bytes': 0}
by_digest = {}
started = time.monotonic()
for n, (pack, key, size) in enumerate(packs):
    body = s3.get_object(Bucket='ow-storage-dev', Key=key)['Body']
    offsets = 0
    per_pack = {level: {'new': 0, 'sample_old': 0, 'sample_new': 0} for level in encoders}
    rows = chunks[pack]
    sample_indexes = set(range(0, len(rows), max(1, len(rows) // 4)))
    try:
        for i, (digest, pos, stored, plain_size) in enumerate(rows):
            if pos != offsets:
                raise RuntimeError('Unexpected pack gap')
            frame = body.read(stored)
            if len(frame) != stored:
                raise RuntimeError('Short frame')
            offsets += stored
            data = decoder.decompress(frame, max_output_size=plain_size)
            if len(data) != plain_size or hashlib.sha256(data).digest() != digest:
                raise RuntimeError('Original digest mismatch')
            chunk_sizes = {'old': stored}
            for level, encoder in encoders.items():
                before = time.thread_time_ns()
                result = encoder.compress(data)
                summary[str(level)]['cpu_ns'] += time.thread_time_ns() - before
                if decoder.decompress(result, max_output_size=plain_size) != data:
                    raise RuntimeError('Candidate mismatch')
                st, pk, new = summary[str(level)], per_pack[level], len(result)
                chunk_sizes[str(level)] = new
                st['new_bytes'] += new
                st['best_bytes'] += min(stored, new)
                pk['new'] += new
                if i in sample_indexes:
                    pk['sample_old'] += stored
                    pk['sample_new'] += new
                if new <= stored * .95:
                    st['eligible_chunk_count'] += 1
                    st['eligible_chunk_bytes'] += stored
                    st['eligible_chunk_savings'] += stored - new
            totals['chunks'] += 1
            totals['plain_bytes'] += plain_size
            by_digest[digest.hex()] = chunk_sizes
        if offsets != size or body.read(1):
            raise RuntimeError('Pack size mismatch')
    finally:
        body.close()
    totals['packs'] += 1
    totals['stored_bytes'] += size
    for level in encoders:
        st, pk = summary[str(level)], per_pack[level]
        yes = pk['new'] <= size * .95
        predict = pk['sample_new'] <= pk['sample_old'] * .95
        st['sample_predictions'][('t' if predict == yes else 'f') + ('p' if predict else 'n')] += 1
        if yes:
            st['eligible_pack_count'] += 1
            st['eligible_pack_bytes'] += size
            st['eligible_pack_savings'] += size - pk['new']
    if (n + 1) % 250 == 0:
        print(json.dumps({'packs': n + 1, 'chunks': totals['chunks'], 'elapsed_s': round(time.monotonic() - started, 1)}), flush=True)

archive_summary = {str(level): {'count': 0, 'logical_old_bytes': 0,
                                 'logical_savings_bytes': 0} for level in encoders}
archive_unique_ids = {str(level): set() for level in encoders}
for manifest in manifests:
    old = 0
    new = {str(level): 0 for level in encoders}
    manifest_ids = set()
    for file in manifest['files']:
        for chunk in file['chunks']:
            chunk_id = bytes(chunk['id']).hex()
            manifest_ids.add(chunk_id)
            sizes = by_digest[chunk_id]
            old += sizes['old']
            for level in new:
                new[level] += sizes[level]
    if old:
        for level in new:
            if new[level] <= old * .95:
                archive_summary[level]['count'] += 1
                archive_summary[level]['logical_old_bytes'] += old
                archive_summary[level]['logical_savings_bytes'] += old - new[level]
                archive_unique_ids[level].update(manifest_ids)

for level, ids in archive_unique_ids.items():
    archive_summary[level]['unique_chunk_count'] = len(ids)
    archive_summary[level]['unique_chunk_old_bytes'] = sum(by_digest[i]['old'] for i in ids)
    archive_summary[level]['unique_chunk_savings_bytes'] = sum(by_digest[i]['old'] - by_digest[i][level] for i in ids)

result = {'corpus': 'isolated no-ARK sample, 1892 archives; stored Zstd level 3',
          'levels': summary, 'totals': totals, 'wall_seconds': time.monotonic() - started,
          'archive_candidates': archive_summary,
          'note': 'Per-pack results concern the old experiment pack layout, not current 16 MiB production packs. CPU is local WSL, not the storage server.'}
with open(sys.argv[1], 'x', encoding='utf8') as out:
    json.dump(result, out, indent=2)
print(json.dumps(result), flush=True)
