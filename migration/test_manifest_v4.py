import os
import subprocess
import unittest
from pathlib import Path

import msgpack
import pymysql
import zstandard

import manifest_v4 as m


def fixture(version):
    old = Path(__file__).parents[1] / "tests/fixtures/dedup-manifest-v1.msgpack.zst"
    data = m.decode(old.read_bytes())
    data["version"] = version
    if version >= 2:
        data["symlinks"] = [dict(path="alias", target=b"assets", unix_mode=0o120777,
                                 zip_datetime=[2022, 1, 1, 1, 1, 1])]
        data["directory_metadata"] = [dict(path="assets", unix_mode=0o40755,
                                           zip_datetime=[2022, 1, 1, 1, 1, 1])]
    if version >= 3:
        data["files"][0]["source_metrics"] = dict(sha256=b"\x05" * 32,
            zip_compressed_bytes=33, zip_method=9, zip_crc32=10)
    return m.MAGIC + zstandard.ZstdCompressor().compress(msgpack.packb(data, use_bin_type=True))


class Migration(unittest.TestCase):
    def test_only_container_specific_metadata_changes(self):
        for version in [1, 2, 3]:
            source = fixture(version)
            old = m.decode(source)
            found, target = m.convert(source)
            self.assertEqual(found, version)
            v4 = m.decode(target)
            self.assertEqual(v4["version"], 4)
            self.assertEqual(v4["compression"], m.COMPRESSION)
            self.assertEqual(v4["new_chunks_compression_level"], 3)
            self.assertEqual(old["files"][0]["chunks"], v4["files"][0]["chunks"])
            for collection in ("files", "symlinks", "directory_metadata"):
                for entry in v4.get(collection, []):
                    self.assertIn("mtime", entry)
                    self.assertNotIn("zip_datetime", entry)
            if version == 3:
                self.assertEqual(v4["files"][0]["source_metrics"], {"sha256": b"\x05" * 32})
            if version >= 2:
                self.assertEqual(v4["symlinks"][0]["target"], b"assets")
            with self.assertRaises(ValueError):
                m.convert(target)
            with self.assertRaises((ValueError, zstandard.ZstdError)):
                m.convert(source[:-1])

    @unittest.skipUnless(os.environ.get("OW_MANIFEST_TEST_SOCKET"), "requires dedicated local MySQL")
    def test_database_cutover(self):
        # Temporary tables are scoped to one isolated connection.
        with pymysql.connect(unix_socket=os.environ["OW_MANIFEST_TEST_SOCKET"],
                             database="ow_test_manifest_v4", user="root", autocommit=True,
                             binary_prefix=True) as db, db.cursor() as cur:
            for name in m.TABLES:
                table = m.Snapshot(name)
                columns = ",".join(f"{key} {m.KEY_TYPES[key]}" for key in table.keys)
                cur.execute(f"CREATE TEMPORARY TABLE {table.table} ({columns},"
                            f"manifest LONGBLOB NOT NULL, PRIMARY KEY ({table.columns}))")
                cur.execute(f"CREATE TEMPORARY TABLE {table.backup} ({columns},"
                            "original LONGBLOB,upgraded LONGBLOB,original_hash BINARY(32),"
                            f"upgraded_hash BINARY(32),PRIMARY KEY ({table.columns}))")
            for table, field in (("manifest_readers", "expires_at DATETIME"), ("jobs", "status TEXT")):
                cur.execute(f"CREATE TEMPORARY TABLE ow_dedup_{table} ({field})")
            cur.execute("CREATE TEMPORARY TABLE ow_hot_admission (state TEXT)")
            cur.execute("CREATE TEMPORARY TABLE ow_dedup_archive_layout (object_key VARBINARY(512) "
                        "PRIMARY KEY,manifest_sha256 BINARY(32),checkpoints LONGBLOB)")
            for i in range(1025):
                key = str(i).encode()
                old = fixture(i % 3 + 1)
                cur.execute("INSERT INTO ow_dedup_archives VALUES(%s,%s)", (key, old))
                cur.execute("INSERT INTO ow_dedup_archive_layout VALUES(%s,%s,%s)", (key, m.sha(old), b"same"))
            cur.execute("INSERT INTO ow_dedup_prepared_archives VALUES('job',%s)", (fixture(2),))
            cur.execute("INSERT INTO ow_dedup_operation_archives VALUES(%s,'job',%s)", (b"i"*16, fixture(3)))
            with subprocess.Popen([os.environ["OW_MANIFEST_VALIDATOR"], "--validate"],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE) as validator:
                m.run(db, "stage", validator)
                # Changes while staging must be detected, including inserts before the last key.
                additional = fixture(3)
                cur.execute("INSERT INTO ow_dedup_archives VALUES('000',%s)", (additional,))
                cur.execute("INSERT INTO ow_dedup_archive_layout VALUES('000',%s,%s)",
                            (m.sha(additional), b"same"))
                with self.assertRaises(RuntimeError):
                    m.run(db, "check")
                m.run(db, "stage", validator)
                m.run(db, "stage", validator)
                validator.stdin.close()
                self.assertEqual(validator.wait(), 0)
            cur.execute("UPDATE ow_dedup_archive_layout SET manifest_sha256=%s WHERE object_key='1'", (b"X"*32,))
            with self.assertRaises(RuntimeError):
                m.run(db, "apply")
            cur.execute("UPDATE ow_dedup_archive_layout SET manifest_sha256=%s WHERE object_key='1'", (m.sha(fixture(2)),))
            cur.execute("UPDATE ow_v4_backup_archives SET upgraded_hash=%s WHERE object_key='1'", (b"X"*32,))
            with self.assertRaises(RuntimeError):
                m.run(db, "apply")
            cur.execute("UPDATE ow_v4_backup_archives SET upgraded_hash=UNHEX(SHA2(upgraded,256)) "
                        "WHERE object_key='1'")
            cur.execute("INSERT INTO ow_dedup_jobs VALUES('running')")
            with self.assertRaises(RuntimeError):
                m.run(db, "apply")
            cur.execute("DELETE FROM ow_dedup_jobs WHERE status='running'")
            m.run(db, "apply")
            m.run(db, "verify")
            cur.execute("SELECT a.manifest,l.checkpoints FROM ow_dedup_archives a "
                        "JOIN ow_dedup_archive_layout l USING(object_key)")
            for blob, checkpoints in cur.fetchall():
                self.assertEqual(m.decode(blob)["version"], 4)
                self.assertEqual(checkpoints, b"same")
            m.run(db, "rollback")
            m.run(db, "check")
            cur.execute("SELECT object_key,manifest FROM ow_dedup_archives")
            for key, blob in cur.fetchall():
                self.assertEqual(blob, additional if key == b"000" else fixture(int(key) % 3 + 1))
            # Rollback also works if only one table has been switched.
            m.Snapshot("prepared_archives").switch(db, cur)
            m.run(db, "rollback")


if __name__ == "__main__":
    unittest.main()
