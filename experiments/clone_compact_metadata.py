#!/usr/bin/env python3
"""Copy measured candidate metadata into an isolated local experimental DB.

This is a benchmark fixture, not a production migration.
"""
import argparse
import copy
import json
import os
import re

import msgpack
import pymysql
import zstandard


def expand(value):
    value = copy.deepcopy(value)
    for file in value['files']:
        for chunk in file['chunks']:
            chunk['id'] = list(chunk['id'])
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--packs-table', required=True)
    parser.add_argument('--chunks-table', required=True)
    parser.add_argument('--manifest-table', required=True)
    args = parser.parse_args()
    for name, prefix in ((args.packs_table, 'bench_packs_'),
                         (args.chunks_table, 'bench_refs_'),
                         (args.manifest_table, 'bench_manifest_')):
        if not re.fullmatch(prefix + r'[0-9a-f]{12}', name):
            raise RuntimeError('Invalid benchmark table name')
    if os.getenv('AWS_ENDPOINT_URL') != 'http://127.0.0.1:3900':
        raise RuntimeError('Refusing non-local environment')
    db = pymysql.connect(host='127.0.0.1', user=os.environ['MYSQL_USER'],
                         password=os.environ['MYSQL_PASSWORD'], database='ow_storage_opt_dev',
                         charset='utf8mb4', autocommit=False)
    source = 'ow_storage_dev'
    with db.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()")
        if cur.fetchone()[0] != 0:
            raise RuntimeError('Optimized database is not empty')
        cur.execute("SELECT GET_LOCK('ow_storage_experiment',0)")
        if cur.fetchone()[0] != 1:
            raise RuntimeError('Another experimental writer is active')
        cur.execute("""CREATE TABLE exp_packs (
          id BINARY(16) PRIMARY KEY,
          s3_key VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
          size_bytes BIGINT UNSIGNED NOT NULL,
          created_at TIMESTAMP NOT NULL
        ) ENGINE=InnoDB""")
        cur.execute("""CREATE TABLE exp_chunks (
          digest BINARY(32) PRIMARY KEY,
          plain_bytes INT UNSIGNED NOT NULL,
          pack_id BINARY(16) NOT NULL,
          pack_offset BIGINT UNSIGNED NOT NULL,
          stored_bytes INT UNSIGNED NOT NULL,
          reference_count INT UNSIGNED NOT NULL,
          orphaned_at TIMESTAMP NULL DEFAULT NULL,
          KEY pack_id (pack_id),
          FOREIGN KEY (pack_id) REFERENCES exp_packs(id)
        ) ENGINE=InnoDB""")
        cur.execute("""CREATE TABLE exp_archives (
          object_key VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
          source_sha256 BINARY(32) NOT NULL,
          manifest LONGBLOB NOT NULL,
          created_at TIMESTAMP NOT NULL
        ) ENGINE=InnoDB""")
        cur.execute("INSERT INTO exp_packs SELECT * FROM "
                    + source + "." + args.packs_table)
        cur.execute("""INSERT INTO exp_chunks
          (digest,plain_bytes,pack_id,pack_offset,stored_bytes,reference_count,orphaned_at)
          SELECT digest,plain_bytes,pack_id,pack_offset,stored_bytes,reference_count,orphaned_at
          FROM """ + source + "." + args.chunks_table)
        cur.execute("""INSERT INTO exp_archives (object_key,source_sha256,manifest,created_at)
          SELECT object_key,source_sha256,CONCAT(UNHEX('4F574D31'),manifest),created_at
          FROM """ + source + "." + args.manifest_table)
    db.commit()
    decoder = zstandard.ZstdDecompressor()
    with db.cursor() as cur:
        cur.execute("SELECT a.object_key,a.source_sha256,a.manifest,a.created_at,"
                    "b.source_sha256,b.manifest,b.created_at "
                    "FROM " + source + ".exp_archives a JOIN exp_archives b "
                    "ON a.object_key=b.object_key ORDER BY a.object_key")
        rows = cur.fetchall()
        if len(rows) != 1892:
            raise RuntimeError('Unexpected archive count')
        for key, sha, old, created, new_sha, packed, new_created in rows:
            if sha != new_sha or created != new_created or not packed.startswith(b'OWM1'):
                raise RuntimeError('Archive fields differ: ' + key)
            restored = expand(msgpack.unpackb(decoder.decompress(packed[4:]), raw=False))
            if restored != json.loads(old):
                raise RuntimeError('Manifest differs: ' + key)
        cur.execute("SELECT COUNT(*),COALESCE(SUM(reference_count),0) FROM exp_chunks")
        count, refs = cur.fetchone()
        cur.execute("SELECT COUNT(*) FROM " + source + ".exp_archive_chunks")
        if refs != cur.fetchone()[0] or count != 44285:
            raise RuntimeError('Chunk or reference counts differ')
        cur.execute("SELECT COUNT(*) FROM exp_chunks o LEFT JOIN " + source +
                    ".exp_chunks d ON d.digest=o.digest WHERE d.digest IS NULL "
                    "OR o.pack_id<>UNHEX(d.pack_id) OR o.pack_offset<>d.pack_offset "
                    "OR o.plain_bytes<>d.plain_bytes OR o.stored_bytes<>d.stored_bytes")
        if cur.fetchone()[0] != 0:
            raise RuntimeError('Chunk positions or sizes differ')
        cur.execute("SELECT COUNT(*) FROM (SELECT o.digest FROM exp_chunks o LEFT JOIN " +
                    source + ".exp_archive_chunks a ON a.digest=o.digest "
                    "GROUP BY o.digest,o.reference_count "
                    "HAVING o.reference_count<>COUNT(a.object_key)) mismatches")
        if cur.fetchone()[0] != 0:
            raise RuntimeError('Per-chunk reference count differs')
        cur.execute("SELECT RELEASE_LOCK('ow_storage_experiment')")
    db.close()
    print(f'Verified {len(rows)} manifests and {count} chunk records in isolated optimized DB.')


if __name__ == '__main__':
    main()
