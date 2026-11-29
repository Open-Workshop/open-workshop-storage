#!/usr/bin/env python3
"""Compare indexed reverse links with per-block reference counts locally.

Creates separate benchmark tables. Existing S3 objects and tables are unchanged;
timed deletion/update probes are rolled back.
"""
import argparse
import json
import os
from pathlib import Path
import random
import statistics
import time
import uuid

import pymysql


def summarize(ns):
    ns = sorted(ns)
    return {'median_ms': statistics.median(ns) / 1e6,
            'p95_ms': ns[int(len(ns) * .95)] / 1e6}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        raise RuntimeError('Refusing to overwrite report')
    if os.getenv('MYSQL_DATABASE') != 'ow_storage_dev':
        raise RuntimeError('Refusing non-local dev DB')
    db = pymysql.connect(host='127.0.0.1', user=os.environ['MYSQL_USER'],
                         password=os.environ['MYSQL_PASSWORD'], database='ow_storage_dev',
                         autocommit=False, charset='utf8mb4')
    suffix = uuid.uuid4().hex[:12]
    packs = 'bench_packs_' + suffix
    chunks = 'bench_refs_' + suffix
    with db.cursor() as c:
        c.execute("SELECT GET_LOCK('ow_storage_experiment',0)")
        if c.fetchone()[0] != 1:
            raise RuntimeError('An experimental writer is active')
        c.execute(f"""CREATE TABLE {packs} (
          id BINARY(16) PRIMARY KEY,
          s3_key VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
          size_bytes BIGINT UNSIGNED NOT NULL,
          created_at TIMESTAMP NOT NULL
          ) ENGINE=InnoDB""")
        c.execute(f"""CREATE TABLE {chunks} (
          digest BINARY(32) PRIMARY KEY,
          plain_bytes INT UNSIGNED NOT NULL,
          pack_id BINARY(16) NOT NULL,
          pack_offset BIGINT UNSIGNED NOT NULL,
          stored_bytes INT UNSIGNED NOT NULL,
          reference_count INT UNSIGNED NOT NULL,
          orphaned_at TIMESTAMP NULL DEFAULT NULL,
          KEY pack_id (pack_id),
          FOREIGN KEY (pack_id) REFERENCES {packs}(id)
          ) ENGINE=InnoDB""")
        c.execute(f"INSERT INTO {packs} (id,s3_key,size_bytes,created_at) "
                  "SELECT UNHEX(id),s3_key,size_bytes,created_at FROM exp_packs")
        c.execute(f"""INSERT INTO {chunks}
          (digest,plain_bytes,pack_id,pack_offset,stored_bytes,reference_count)
          SELECT c.digest,c.plain_bytes,UNHEX(c.pack_id),c.pack_offset,c.stored_bytes,COUNT(a.object_key)
          FROM exp_chunks c LEFT JOIN exp_archive_chunks a ON a.digest=c.digest
          GROUP BY c.digest,c.plain_bytes,c.pack_id,c.pack_offset,c.stored_bytes""")
    db.commit()
    with db.cursor() as c:
        c.execute(f"SELECT COUNT(*),SUM(reference_count),SUM(reference_count=0) FROM {chunks}")
        unique_count, refs_sum, orphans = c.fetchone()
        c.execute("SELECT COUNT(*) FROM exp_archive_chunks")
        original_refs = c.fetchone()[0]
        if int(refs_sum) != original_refs:
            raise RuntimeError('Reference-count total does not match distinct archive links')
        c.execute("SELECT object_key,manifest FROM exp_archives")
        rows = c.fetchall()
    rng = random.Random(20261129)
    cases = []
    for key,text in rows:
        manifest = json.loads(text)
        ids = sorted({bytes(ch['id']) for item in manifest['files'] for ch in item['chunks']})
        if 1 <= len(ids) <= 100:
            cases.append((key,ids))
    rng.shuffle(cases)
    cases = cases[:200]
    if len(cases) != 200:
        raise RuntimeError('Insufficient sample cases')
    timings = {'reverse_links': [], 'refcounts': []}
    for index, (key, ids) in enumerate(cases):
        marks = ','.join(['%s'] * len(ids))
        outcomes = {}
        order = ('reverse_links','refcounts') if index % 2 == 0 else ('refcounts','reverse_links')
        for method in order:
            start = time.perf_counter_ns()
            with db.cursor() as c:
                if method == 'reverse_links':
                    c.execute("DELETE FROM exp_archive_chunks WHERE object_key=%s", (key,))
                    c.execute("SELECT c.digest FROM exp_chunks c LEFT JOIN exp_archive_chunks a "
                              "ON a.digest=c.digest WHERE c.digest IN ("+marks+") AND a.digest IS NULL", ids)
                    outcomes[method] = {r[0] for r in c.fetchall()}
                else:
                    c.execute(f"UPDATE {chunks} SET reference_count=reference_count-1 "
                              "WHERE digest IN ("+marks+") AND reference_count>0", ids)
                    if c.rowcount != len(ids):
                        raise RuntimeError('Reference count update did not cover all blocks')
                    c.execute("SELECT digest FROM "+chunks+" WHERE digest IN ("+marks+") AND reference_count=0", ids)
                    outcomes[method] = {r[0] for r in c.fetchall()}
            db.rollback()
            timings[method].append(time.perf_counter_ns() - start)
        if outcomes['reverse_links'] != outcomes['refcounts']:
            raise RuntimeError('Deletion probe disagrees for archive '+key)
    with db.cursor() as c:
        c.execute("SELECT SUM(reference_count) FROM "+chunks)
        if int(c.fetchone()[0]) != original_refs:
            raise RuntimeError('Probe rollback did not restore counts')
        for table in (packs, chunks):
            c.execute("ANALYZE TABLE "+table)
            c.fetchall()
        c.execute("SELECT TABLE_NAME,DATA_LENGTH,INDEX_LENGTH FROM information_schema.TABLES "
                  "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN (%s,%s,%s,%s,%s)",
                  (packs, chunks, 'exp_packs','exp_chunks','exp_archive_chunks'))
        sizes = {name:{'data':data,'indexes':idx} for name,data,idx in c.fetchall()}
        c.execute("SELECT RELEASE_LOCK('ow_storage_experiment')")
    report = {'packs_table': packs, 'chunks_table': chunks, 'unique_blocks': unique_count,
              'distinct_archive_block_links': original_refs, 'sum_reference_counts': int(refs_sum),
              'orphan_blocks': int(orphans or 0), 'tables_approx_bytes': sizes,
              'sample_deletion_probes': len(cases), 'probe_latency_ms': {k:summarize(v) for k,v in timings.items()},
              'caveats': ['Warm local MySQL; probes rolled back; no concurrent readers or real object deletion.',
                          'Counts distinct archive-to-chunk links, not multiple occurrences in one archive.',
                          'Storage estimate excludes manifest table and S3 packs.']}
    with args.output.open('x',encoding='utf-8') as f:
        json.dump(report,f,ensure_ascii=False,indent=2)
    db.close()
    print(json.dumps(report,ensure_ascii=False),flush=True)


if __name__ == '__main__':
    main()
