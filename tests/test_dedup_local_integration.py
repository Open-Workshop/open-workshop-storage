"""Opt-in integration tests for the isolated local MySQL/S3 test environment."""
import hashlib
import json
import subprocess
import importlib.util
import os
import tempfile
import tarfile
import zipfile
from pathlib import Path
import unittest
import uuid

ENABLED = os.getenv('OW_DEDUP_LOCAL_INTEGRATION') == '1'


@unittest.skipUnless(ENABLED, 'requires explicitly enabled local MySQL and S3')
class LocalStorageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if (os.getenv('MYSQL_DATABASE') != 'ow_storage_dev'
                or os.getenv('AWS_ENDPOINT_URL') != 'http://127.0.0.1:3900'
                or os.getenv('GARAGE_DEFAULT_BUCKET') != 'ow-storage-dev'):
            raise RuntimeError('Refusing non-local integration test environment')
        import boto3
        import pymysql
        spec = importlib.util.spec_from_file_location(
            'dedup_local', Path(__file__).resolve().parents[1] / 'experiments' / 'dedup_local.py'
        )
        cls.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.module)
        cls.db = pymysql.connect(
            host='127.0.0.1', user=os.environ['MYSQL_USER'],
            password=os.environ['MYSQL_PASSWORD'], database='ow_storage_dev',
            charset='utf8mb4', autocommit=False,
        )
        cls.s3 = boto3.client('s3', endpoint_url=os.environ['AWS_ENDPOINT_URL'],
                              region_name=os.environ['AWS_DEFAULT_REGION'])
        cls.sample = Path(os.environ['OW_DEDUP_SAMPLE']) / 'game-1' / 'mod-25908.zip'
        cls.worker = Path(os.environ['OW_DEDUP_WORKER'])
        cls.staging = Path.home() / '.local/share/ow-storage-dev/staging'
        with cls.db.cursor() as cur:
            cur.execute("SELECT GET_LOCK('ow_storage_experiment', 0)")
            if cur.fetchone()[0] != 1:
                raise RuntimeError('Another experimental writer is running')
        cls.module.tables(cls.db)

    @classmethod
    def tearDownClass(cls):
        with cls.db.cursor() as cur:
            cur.execute("SELECT RELEASE_LOCK('ow_storage_experiment')")
        cls.db.close()

    def setUp(self):
        self.key = 'test/' + uuid.uuid4().hex
        with self.sample.open('rb') as f:
            self.sha = hashlib.file_digest(f, 'sha256').hexdigest()

    def tearDown(self):
        self.db.rollback()
        with self.db.cursor() as cur:
            cur.execute("DELETE FROM exp_archive_chunks WHERE object_key=%s", (self.key,))
            cur.execute("DELETE FROM exp_archives WHERE object_key=%s", (self.key,))
        self.db.commit()

    def run_import(self):
        return self.module.import_archive(
            self.sample, self.key, self.worker, self.s3, 'ow-storage-dev',
            self.db, self.staging, self.sha,
        )

    def test_duplicate_content_reuses_existing_chunks(self):
        result = self.run_import()
        self.assertEqual(result['status'], 'verified')
        self.assertGreater(result['reused_chunks'], 0)
        self.assertEqual(result['new_chunks'], 0)
        self.assertEqual(result['new_pack_bytes'], 0)

    def test_exported_tar_zst_matches_source_zip(self):
        import zstandard
        result = self.run_import()
        self.assertEqual(result['status'], 'verified')
        with tempfile.TemporaryDirectory(prefix='ow-export-test-') as folder:
            output = Path(folder) / 'mod.tar.zst'
            self.module.export_archive(self.s3, 'ow-storage-dev', self.db, self.key, output)
            with zipfile.ZipFile(self.sample) as source:
                expected = {entry.filename: hashlib.sha256(source.read(entry)).hexdigest()
                            for entry in source.infolist() if not entry.is_dir()}
            actual = {}
            with output.open('rb') as raw:
                with zstandard.ZstdDecompressor().stream_reader(raw, read_across_frames=True) as decoded:
                    with tarfile.open(fileobj=decoded, mode='r|') as archive:
                        for entry in archive:
                            if entry.isfile():
                                with archive.extractfile(entry) as file:
                                    actual[entry.name] = hashlib.file_digest(file, 'sha256').hexdigest()
            self.assertEqual(actual, expected)

    def test_adjacent_frames_are_merged_without_reordering(self):
        ids = [bytes([i]) * 32 for i in range(1, 5)]
        chunks = [{'id': list(ident), 'plain_size': 30} for ident in ids]
        locs = {
            ids[0]: (30, 'one', 0, 10),
            ids[1]: (30, 'one', 10, 20),
            ids[2]: (30, 'one', 80, 15),
            ids[3]: (30, 'two', 95, 10),
        }
        self.assertEqual(list(self.module.plan_ranges(chunks, locs, 100)),
                         [('one', 0, 30), ('one', 80, 15), ('two', 95, 10)])
        self.assertEqual(list(self.module.plan_ranges(chunks, locs, 25)),
                         [('one', 0, 10), ('one', 10, 20),
                          ('one', 80, 15), ('two', 95, 10)])

    def test_verification_coalesces_adjacent_frames_across_files(self):
        result = self.run_import()
        self.assertEqual(result['status'], 'verified')
        with self.db.cursor() as cur:
            cur.execute("SELECT manifest FROM exp_archives WHERE object_key=%s", (self.key,))
            manifest = json.loads(cur.fetchone()[0])
        with zipfile.ZipFile(self.sample) as source:
            expected = {entry.filename: hashlib.sha256(source.read(entry)).hexdigest()
                        for entry in source.infolist() if not entry.is_dir()}
        class CountingS3:
            def __init__(self, wrapped):
                self.wrapped = wrapped
                self.calls = 0
            def get_object(self, **kwargs):
                self.calls += 1
                return self.wrapped.get_object(**kwargs)
        client = CountingS3(self.s3)
        self.module.verify_object(client, 'ow-storage-dev', self.db, manifest, expected)
        refs = sum(len(item['chunks']) for item in manifest['files'])
        self.assertGreaterEqual(refs, 2)
        self.assertLess(client.calls, refs)

    def test_compact_database_export_matches_original(self):
        import pymysql
        import zstandard
        compact_db = pymysql.connect(
            host='127.0.0.1', user=os.environ['MYSQL_USER'],
            password=os.environ['MYSQL_PASSWORD'], database='ow_storage_opt_dev',
            charset='utf8mb4', autocommit=False,
        )
        try:
            with tempfile.TemporaryDirectory(prefix='ow-compact-export-') as folder:
                output = Path(folder) / 'mod.tar.zst'
                self.module.export_archive(self.s3, 'ow-storage-dev', compact_db,
                                           'game/1/mod/25908', output)
                with zipfile.ZipFile(self.sample) as source:
                    expected = {entry.filename: hashlib.sha256(source.read(entry)).hexdigest()
                                for entry in source.infolist() if not entry.is_dir()}
                actual = {}
                with output.open('rb') as raw:
                    with zstandard.ZstdDecompressor().stream_reader(raw, read_across_frames=True) as decoded:
                        with tarfile.open(fileobj=decoded, mode='r|') as archive:
                            for entry in archive:
                                if entry.isfile():
                                    with archive.extractfile(entry) as file:
                                        actual[entry.name] = hashlib.file_digest(file, 'sha256').hexdigest()
                self.assertEqual(actual, expected)
        finally:
            compact_db.close()

    def test_rust_worker_accepts_low_levels_and_keeps_frames_readable(self):
        import zstandard
        with tempfile.TemporaryDirectory(prefix='ow-level-test-') as folder:
            folder = Path(folder)
            source = folder / 'source'
            source.write_bytes(bytes(range(256)) * 4000)
            frames_by_level = {}
            for level in (None, 1, 2):
                staging = folder / ('stage-default' if level is None else f'stage-{level}')
                args = [str(self.worker), str(staging)]
                if level is not None:
                    args.append(str(level))
                request = json.dumps({'name': 'path/file', 'source': str(source)}) + '\n'
                result = subprocess.run(args, input=request, text=True,
                                        capture_output=True, check=True)
                manifest = json.loads(result.stdout)['manifest']
                decoded = bytearray()
                frames = []
                for chunk in manifest['chunks']:
                    frame = (staging / bytes(chunk['id']).hex()).read_bytes()
                    frames.append(frame)
                    decoded.extend(zstandard.ZstdDecompressor().decompress(frame))
                self.assertEqual(bytes(decoded), source.read_bytes())
                frames_by_level[level] = frames
            self.assertEqual(frames_by_level[None], frames_by_level[1])
            self.assertNotEqual(
                subprocess.run([str(self.worker), str(folder / 'invalid'), '0'],
                               capture_output=True).returncode, 0
            )

    def test_verification_failure_does_not_commit_manifest(self):
        original = self.module.verify_object
        def fail(*args):
            raise RuntimeError('injected verification failure')
        self.module.verify_object = fail
        try:
            with self.assertRaisesRegex(RuntimeError, 'injected'):
                self.run_import()
            self.db.rollback()
            with self.db.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM exp_archives WHERE object_key=%s", (self.key,))
                self.assertEqual(cur.fetchone()[0], 0)
        finally:
            self.module.verify_object = original


if __name__ == '__main__':
    unittest.main()
