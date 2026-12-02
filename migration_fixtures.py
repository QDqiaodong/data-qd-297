"""Cross-process acceptance fixtures for the strict-jitter migration."""
import json
import subprocess
import sys
from pathlib import Path

# A frozen copy of the original client contract, recreated verbatim so tests
# can exercise an already-deployed process against the migrated database.
ORIGINAL_SOURCE = '''\
"""Serve two deployed versions of a persistent retry policy contract."""
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class LegacyPolicy:
    timeout_seconds: int
    retries: int


@dataclass(frozen=True)
class CurrentPolicy:
    timeout_seconds: int
    retries: int
    jitter_ms: Optional[int]


class IncompatiblePolicy(ValueError):
    pass


class Policies:
    def __init__(self, path):
        self.path = path
        with self._db(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS policies (service TEXT PRIMARY KEY, '
                       'timeout_seconds INTEGER NOT NULL, retries INTEGER NOT NULL, jitter_ms INTEGER, '
                       'CHECK(jitter_ms IS NULL OR jitter_ms <= timeout_seconds * 1000))')

    @contextmanager
    def _db(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    @staticmethod
    def _check(service, timeout_seconds, retries):
        if (not isinstance(service, str) or not service or type(timeout_seconds) is not int
                or not 1 <= timeout_seconds <= 3600 or type(retries) is not int or not 0 <= retries <= 100):
            raise ValueError('invalid retry policy')

    def write_legacy(self, service, policy):
        self._check(service, policy.timeout_seconds, policy.retries)
        with self._db(write=True) as db:
            row = db.execute('SELECT jitter_ms FROM policies WHERE service=?', (service,)).fetchone()
            if row and row[0] is not None and row[0] > policy.timeout_seconds * 1000:
                raise IncompatiblePolicy('timeout is below persisted jitter')
            db.execute('INSERT INTO policies VALUES (?,?,?,NULL) ON CONFLICT(service) DO UPDATE SET '
                       'timeout_seconds=excluded.timeout_seconds, retries=excluded.retries',
                       (service, policy.timeout_seconds, policy.retries))

    def write_current(self, service, policy):
        self._check(service, policy.timeout_seconds, policy.retries)
        if policy.jitter_ms is not None and (type(policy.jitter_ms) is not int
                                            or not 0 <= policy.jitter_ms <= policy.timeout_seconds * 1000):
            raise IncompatiblePolicy('jitter must fit inside the timeout')
        with self._db(write=True) as db:
            db.execute('INSERT INTO policies VALUES (?,?,?,?) ON CONFLICT(service) DO UPDATE SET '
                       'timeout_seconds=excluded.timeout_seconds, retries=excluded.retries, jitter_ms=excluded.jitter_ms',
                       (service, policy.timeout_seconds, policy.retries, policy.jitter_ms))

    def read_legacy(self, service):
        with self._db() as db:
            row = db.execute('SELECT timeout_seconds,retries FROM policies WHERE service=?', (service,)).fetchone()
            return LegacyPolicy(*row) if row else None

    def read_current(self, service):
        with self._db() as db:
            row = db.execute('SELECT timeout_seconds,retries,jitter_ms FROM policies WHERE service=?',
                             (service,)).fetchone()
            return CurrentPolicy(*row) if row else None
'''

CLIENT_DRIVER = '''\
import json, sys
sys.path.insert(0, sys.argv[1])
import compat_store as module
from compat_store import CurrentPolicy, LegacyPolicy

path = sys.argv[2]
client = module.Policies(path)  # keep this instance for the whole run
print(json.dumps({"ready": True}), flush=True)

for raw in sys.stdin:
    request = json.loads(raw)
    op = request["op"]
    try:
        if op == "write_legacy":
            client.write_legacy(request["service"], LegacyPolicy(*(request["args"])))
            result = {"ok": True}
        elif op == "write_current":
            client.write_current(request["service"], CurrentPolicy(*(request["args"])))
            result = {"ok": True}
        elif op == "read_legacy":
            result = {"ok": True, "value": repr(client.read_legacy(request["service"]))}
        elif op == "read_current":
            result = {"ok": True, "value": repr(client.read_current(request["service"]))}
        elif op == "prepare":
            result = {"ok": True, "value": client.prepare_strict_jitter(request["max_rows"])}
        elif op == "activate":
            result = {"ok": True, "value": client.activate_strict_jitter()}
        elif op == "start_snapshot":
            result = {"ok": True, "value": client.start_policy_snapshot()}
        elif op == "read_snapshot":
            page = client.read_policy_snapshot(request["snapshot_id"],
                                               request.get("after"),
                                               request.get("limit", 256))
            result = {"ok": True, "value": [[service, policy.timeout_seconds,
                                             policy.retries, policy.jitter_ms]
                                            for service, policy in page]}
        elif op == "release_snapshot":
            result = {"ok": True, "value": client.release_policy_snapshot(request["snapshot_id"])}
        elif op == "raw":
            import sqlite3
            with sqlite3.connect(path, timeout=2) as db:
                db.execute("BEGIN IMMEDIATE")
                db.execute(request["sql"])
            result = {"ok": True}
        elif op == "hold":
            # Hold a real write transaction until stdin says release.
            import sqlite3, threading
            conn = sqlite3.connect(path, timeout=2)
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("UPDATE policies SET retries=retries WHERE service=?",
                         (request["service"],))
            print(json.dumps({"ready": True, "holding": True}), flush=True)
            sys.stdin.readline()
            conn.commit()
            conn.close()
            result = {"ok": True, "released": True}
        else:
            result = {"ok": False, "error": "unknown operation"}
    except Exception as exc:
        result = {"ok": False, "error": type(exc).__name__, "message": str(exc)}
    print(json.dumps(result), flush=True)
'''


def ensure_fixtures(root):
    root = Path(root)
    old_dir = root / 'original'
    new_dir = root / 'current'
    for directory in (old_dir, new_dir):
        directory.mkdir(parents=True, exist_ok=True)
    (old_dir / 'compat_store.py').write_text(ORIGINAL_SOURCE)
    # Point the "new" fixture at this checkout's module rather than copying it.
    (new_dir / 'compat_store.py').write_text(
        'import importlib.util, sys\n'
        "spec = importlib.util.spec_from_file_location('compat_store', %r)\n"
        'module = importlib.util.module_from_spec(spec)\n'
        "sys.modules['compat_store'] = module\n"
        'spec.loader.exec_module(module)\n' % str(Path(__file__).with_name('compat_store.py')))
    return old_dir, new_dir


class ClientProcess:
    def __init__(self, module_dir, path):
        self.proc = subprocess.Popen(
            [sys.executable, '-B', '-c', CLIENT_DRIVER, str(module_dir), str(path)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
        self._read_until_ready()

    def _read_line(self):
        line = self.proc.stdout.readline()
        if not line:
            raise RuntimeError('client driver exited early')
        return json.loads(line)

    def _read_until_ready(self):
        return self._read_line()

    def call(self, **request):
        self.proc.stdin.write(json.dumps(request) + '\n')
        self.proc.stdin.flush()
        return self._read_line()

    def call_with_hold(self):
        """Send a hold request and return before it is released."""
        self.proc.stdin.write(json.dumps({'op': 'hold', 'service': 'relay'}) + '\n')
        self.proc.stdin.flush()
        return self._read_line()

    def release(self):
        self.proc.stdin.write('x\n')
        self.proc.stdin.flush()
        return self._read_line()

    def close(self):
        for stream in (self.proc.stdin, self.proc.stdout):
            try:
                stream.close()
            except Exception:
                pass
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()


def wal_bytes(path):
    wal = Path(str(path) + '-wal')
    return wal.stat().st_size if wal.exists() else 0


