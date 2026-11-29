#!/usr/bin/env python3
"""Report a local run against the saved server baseline; never runs Desync."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path

import boto3
import pymysql


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sample', required=True, type=Path)
    args = parser.parse_args()
    if (os.getenv('MYSQL_DATABASE') != 'ow_storage_dev'
            or os.getenv('AWS_ENDPOINT_URL') != 'http://127.0.0.1:3900'
            or os.getenv('GARAGE_DEFAULT_BUCKET') != 'ow-storage-dev'):
        raise RuntimeError('Refusing non-local development environment')
    sample = json.loads((args.sample / 'sample.json').read_text(encoding='utf-8'))['mods']
    expected = {f'game/{r["game"]}/mod/{r["id"]}': r for r in sample if r['game'] != 6}
    db = pymysql.connect(host='127.0.0.1', user=os.environ['MYSQL_USER'],
                         password=os.environ['MYSQL_PASSWORD'], database='ow_storage_dev',
                         charset='utf8mb4')
    try:
        with db.cursor() as cur:
            cur.execute("SELECT object_key, manifest, OCTET_LENGTH(manifest) FROM exp_archives")
            archives = cur.fetchall()
            cur.execute("SELECT COUNT(*), COALESCE(SUM(plain_bytes),0), "
                        "COALESCE(SUM(stored_bytes),0) FROM exp_chunks")
            chunk_count, unique_plain, chunk_bytes = cur.fetchone()
            cur.execute("SELECT COUNT(*), COALESCE(SUM(size_bytes),0) FROM exp_packs")
            pack_count, pack_bytes = cur.fetchone()
            cur.execute("SELECT TABLE_NAME, DATA_LENGTH, INDEX_LENGTH FROM information_schema.TABLES "
                        "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME LIKE 'exp\\_%'")
            table_sizes = {row[0]: {'data': row[1], 'indexes': row[2]} for row in cur.fetchall()}
    finally:
        db.close()

    selected = [(key, json.loads(manifest), manifest_len)
                for key, manifest, manifest_len in archives if key in expected]
    all_keys = {key for key, _, _ in archives}
    extras = sorted(all_keys - set(expected))
    refs = 0
    raw = 0
    game_counts = Counter()
    for key, manifest, _ in selected:
        game_counts[str(expected[key]['game'])] += 1
        for file in manifest['files']:
            raw += file['plain_size']
            refs += len(file['chunks'])
    s3 = boto3.client('s3', endpoint_url=os.environ['AWS_ENDPOINT_URL'],
                      region_name=os.environ['AWS_DEFAULT_REGION'])
    objects = []
    for page in s3.get_paginator('list_objects_v2').paginate(
            Bucket='ow-storage-dev', Prefix='experiments/packs/'):
        objects.extend(page.get('Contents', []))
    report = {
        'sample_archives': len(expected),
        'imported_sample_archives': len(selected),
        'complete': len(selected) == len(expected) and not extras,
        'extra_database_archive_keys': extras,
        'imported_by_game': dict(game_counts),
        'source_zip_bytes_for_imported': sum(expected[key]['zip_bytes'] for key, _, _ in selected),
        'logical_file_bytes': raw,
        'chunk_references': refs,
        'db_unique_chunks': chunk_count,
        'db_unique_plain_bytes': int(unique_plain),
        'db_compressed_chunk_bytes': int(chunk_bytes),
        'db_pack_count': pack_count,
        'db_pack_bytes': int(pack_bytes),
        's3_pack_objects': len(objects),
        's3_pack_bytes_including_unreferenced': sum(item['Size'] for item in objects),
        'manifest_json_bytes': sum(length for _, _, length in selected),
        'mysql_approx_table_sizes': table_sizes,
        'notes': 'Database and bucket totals include any extra archives and in-flight uploads. They are sampled separately and may not be mutually consistent while a run is active. MySQL table sizes are estimates; S3 size excludes provider overhead.',
    }
    if report['complete']:
        baseline = json.loads((args.sample / 'reference-stats.json').read_text(encoding='utf-8'))
        report['server_desync_baseline'] = baseline.get('both_without_ark')
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
