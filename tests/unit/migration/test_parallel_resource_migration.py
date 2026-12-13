import importlib.util
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / 'migration'))
import migrate_files as mod
common = mod.common


class Cursor:
    def __init__(self, db): self.db, self.rows = db, []
    def __enter__(self): return self
    def __exit__(self, *args): pass
    def execute(self, query, args):
        d = self.db.items
        if query.startswith('SELECT COUNT(*)'):
            self.rows = [(sum(x['status'] in ('submitting', 'submitted') for x in d.values()),)]
        elif query.startswith('SELECT path,request_id,size_bytes'):
            state = 'submitting' if "status='submitting'" in query else 'pending'
            self.rows = [(p,x['id'],x['size'],x['mtime'],x['status']) for p,x in d.items() if x['status'] == state][:args[-1]]
        elif query.startswith('SELECT path,request_id FROM'):
            self.rows = [(p,x['id']) for p,x in d.items() if x['status'] == 'submitted'][:args[-1]]
        elif query.startswith('UPDATE ow_file_migration_items'):
            target, error, _run, source, *paths = args
            for path in paths:
                if d[path]['status'] == source:
                    d[path]['status'], d[path]['error'] = target, error
        else: raise AssertionError(query)
    def fetchone(self): return self.rows.pop(0)
    def fetchall(self): return self.rows


class Database:
    def __init__(self, items): self.items, self.committed = items, {}
    def cursor(self): return Cursor(self)
    def commit(self): self.committed = {k:v['status'] for k,v in self.items.items()}


class TestFast(unittest.TestCase):
    def test_partial_failure_retry_and_reconcile(self):
        with tempfile.TemporaryDirectory() as root:
            items = {}
            for n in range(6):
                p = Path(root) / str(n)
                p.write_text('data')
                info = p.stat()
                items[str(n).encode()] = {'id':str(n), 'size':info.st_size, 'mtime':info.st_mtime_ns, 'status':'pending'}
            db = Database(items)
            accepted = set()
            calls = []
            fail_once = {'3'}
            def request(_socket, method, path, payload=None):
                if path == '/queue': return {'queued_jobs':0, 'running_jobs':0}
                if method == 'POST':
                    rid = payload['request_id']
                    assert db.committed[rid.encode()] == 'submitting'
                    calls.append(rid)
                    time.sleep(.02)
                    if rid in fail_once:
                        fail_once.remove(rid)
                        raise RuntimeError('lost response')
                    accepted.add(rid)
                    return {'id':rid}
                rid = path.rsplit('/',1)[1]
                return {'id':rid, 'status':'complete' if rid in accepted else 'queued'}
            with patch.object(common, 'loader_request', request, create=True):
                with self.assertRaisesRegex(RuntimeError,'lost response'):
                    mod.submit(db, 'run', root, 'sock', 100, 100, 20, 4)
                self.assertEqual(items[b'3']['status'], 'submitting')
                self.assertTrue(all(v['status']=='submitted' for k,v in items.items() if k != b'3'))
                self.assertEqual(mod.submit(db, 'run', root, 'sock', 100, 100, 20, 4), 1)
                self.assertEqual(calls.count('3'), 2)
                self.assertEqual(mod.reconcile(db, 'run', 'sock', 100, 4), 6)
                self.assertTrue(all(v['status']=='complete' for v in items.values()))


if __name__ == '__main__': unittest.main()
