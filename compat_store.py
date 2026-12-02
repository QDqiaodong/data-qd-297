"""Serve two deployed versions of a persistent retry policy contract.

The compatibility contract stores ``jitter_ms IS NULL`` for "not configured".
The strict contract requires a non-null value.  The migration keeps a shadow
table with the strict shape in sync while the old contract is still live, then
switches by renaming the two tables in a single transaction.  That makes the
commit cheap even for large tables: row data does not have to be rewritten.
"""
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from typing import Optional

STRICT_JITTER_REQUIRED = 'strict_jitter_required'

# The shadow table receives every compatibility write, so the state seen by
# activation is exactly the state committed just before the switch.
_MIRROR_INSERT = """
CREATE TRIGGER IF NOT EXISTS policies_mirror_insert
AFTER INSERT ON policies
BEGIN
    INSERT INTO _policies_strict (service, timeout_seconds, retries, jitter_ms)
    VALUES (NEW.service, NEW.timeout_seconds, NEW.retries, COALESCE(NEW.jitter_ms, 0))
    ON CONFLICT(service) DO UPDATE SET
        timeout_seconds = excluded.timeout_seconds,
        retries = excluded.retries,
        jitter_ms = excluded.jitter_ms;
END
"""

_MIRROR_UPDATE = """
CREATE TRIGGER IF NOT EXISTS policies_mirror_update
AFTER UPDATE OF timeout_seconds, retries, jitter_ms ON policies
BEGIN
    INSERT INTO _policies_strict (service, timeout_seconds, retries, jitter_ms)
    VALUES (NEW.service, NEW.timeout_seconds, NEW.retries, COALESCE(NEW.jitter_ms, 0))
    ON CONFLICT(service) DO UPDATE SET
        timeout_seconds = excluded.timeout_seconds,
        retries = excluded.retries,
        jitter_ms = excluded.jitter_ms;
END
"""

# Strict triggers enforce the upgraded contract inside SQLite itself, so an
# already deployed client that only knows the nullable schema is rejected and
# sees the marker as a sqlite3.IntegrityError.
_STRICT_INSERT = """
CREATE TRIGGER IF NOT EXISTS policies_strict_jitter_insert
BEFORE INSERT ON _policies_strict
WHEN NEW.jitter_ms IS NULL
BEGIN
    SELECT RAISE(ABORT, 'strict_jitter_required');
END
"""

_STRICT_UPDATE = """
CREATE TRIGGER IF NOT EXISTS policies_strict_jitter_update
BEFORE UPDATE OF jitter_ms ON _policies_strict
WHEN NEW.jitter_ms IS NULL
BEGIN
    SELECT RAISE(ABORT, 'strict_jitter_required');
END
"""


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


class MigrationNotReady(RuntimeError):
    pass


class Policies:
    def __init__(self, path):
        self.path = path
        with self._db(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS policies (service TEXT PRIMARY KEY, '
                       'timeout_seconds INTEGER NOT NULL, retries INTEGER NOT NULL, jitter_ms INTEGER, '
                       'CHECK(jitter_ms IS NULL OR jitter_ms <= timeout_seconds * 1000))')
            db.execute('CREATE TABLE IF NOT EXISTS policies_migration ('
                       'id INTEGER PRIMARY KEY CHECK(id = 1), '
                       'strict INTEGER NOT NULL DEFAULT 0, '
                       'ready INTEGER NOT NULL DEFAULT 0, '
                       'scan_rowid INTEGER NOT NULL DEFAULT 0)')
            db.execute('INSERT OR IGNORE INTO policies_migration (id, strict, ready, scan_rowid) '
                       'VALUES (1, 0, 0, 0)')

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

    @staticmethod
    def _strict_failure(exc):
        return STRICT_JITTER_REQUIRED in str(exc)

    def write_legacy(self, service, policy):
        self._check(service, policy.timeout_seconds, policy.retries)
        try:
            with self._db(write=True) as db:
                row = db.execute('SELECT jitter_ms FROM policies WHERE service=?', (service,)).fetchone()
                if row and row[0] is not None and row[0] > policy.timeout_seconds * 1000:
                    if db.execute('SELECT strict FROM policies_migration WHERE id=1').fetchone()[0]:
                        # After activation every write through this API is
                        # refused with the stable migration marker, even when
                        # the proposed timeout happens to cover the jitter.
                        raise IncompatiblePolicy(STRICT_JITTER_REQUIRED)
                    raise IncompatiblePolicy('timeout is below persisted jitter')
                db.execute('INSERT INTO policies VALUES (?,?,?,NULL) ON CONFLICT(service) DO UPDATE SET '
                           'timeout_seconds=excluded.timeout_seconds, retries=excluded.retries',
                           (service, policy.timeout_seconds, policy.retries))
        except sqlite3.IntegrityError as exc:
            if self._strict_failure(exc):
                raise IncompatiblePolicy(STRICT_JITTER_REQUIRED) from exc
            raise

    def write_current(self, service, policy):
        self._check(service, policy.timeout_seconds, policy.retries)
        if policy.jitter_ms is not None and (type(policy.jitter_ms) is not int
                                            or not 0 <= policy.jitter_ms <= policy.timeout_seconds * 1000):
            raise IncompatiblePolicy('jitter must fit inside the timeout')
        try:
            with self._db(write=True) as db:
                db.execute('INSERT INTO policies VALUES (?,?,?,?) ON CONFLICT(service) DO UPDATE SET '
                           'timeout_seconds=excluded.timeout_seconds, retries=excluded.retries, '
                           'jitter_ms=excluded.jitter_ms',
                           (service, policy.timeout_seconds, policy.retries, policy.jitter_ms))
        except sqlite3.IntegrityError as exc:
            if self._strict_failure(exc):
                raise IncompatiblePolicy(STRICT_JITTER_REQUIRED) from exc
            raise

    def read_legacy(self, service):
        with self._db() as db:
            row = db.execute('SELECT timeout_seconds,retries FROM policies WHERE service=?', (service,)).fetchone()
            return LegacyPolicy(*row) if row else None

    def read_current(self, service):
        with self._db() as db:
            # The first statement anchors this read transaction's snapshot; the
            # policy row is then read from whichever table carries the name
            # ``policies`` on that side of the activation commit.  A read begun
            # before the switch and one begun after it therefore each see a
            # single, consistent contract.
            db.execute('SELECT 1 FROM policies_migration WHERE id=1').fetchone()
            row = db.execute('SELECT timeout_seconds,retries,jitter_ms FROM policies WHERE service=?',
                             (service,)).fetchone()
            if not row:
                return None
            timeout_seconds, retries, jitter_ms = row
            # Before activation the live table still holds NULL for
            # unconfigured jitter; the strict table holds 0 afterwards.
            return CurrentPolicy(timeout_seconds, retries, jitter_ms)

    def prepare_strict_jitter(self, max_rows):
        if type(max_rows) is not int or not 1 <= max_rows <= 512:
            raise ValueError('max_rows must be an integer from 1 to 512')
        with self._db(write=True) as db:
            strict, ready, scan_rowid = db.execute(
                'SELECT strict, ready, scan_rowid FROM policies_migration WHERE id=1').fetchone()
            if strict or ready:
                return True
            # The shadow and the mirror triggers are created on the first
            # preparation in the same transaction that starts the scan, so
            # every later compatibility write is mirrored as it happens.
            db.execute('CREATE TABLE IF NOT EXISTS _policies_strict ('
                       'service TEXT PRIMARY KEY, '
                       'timeout_seconds INTEGER NOT NULL, '
                       'retries INTEGER NOT NULL, '
                       'jitter_ms INTEGER NOT NULL, '
                       'CHECK(jitter_ms <= timeout_seconds * 1000))')
            db.execute(_STRICT_INSERT)
            db.execute(_STRICT_UPDATE)
            db.execute(_MIRROR_INSERT)
            db.execute(_MIRROR_UPDATE)
            rows = db.execute('SELECT rowid, service, timeout_seconds, retries, jitter_ms '
                              'FROM policies WHERE rowid > ? ORDER BY rowid LIMIT ?',
                              (scan_rowid, max_rows)).fetchall()
            if rows:
                db.executemany(
                    'INSERT INTO _policies_strict VALUES (?,?,?,COALESCE(?,0)) '
                    'ON CONFLICT(service) DO UPDATE SET '
                    'timeout_seconds=excluded.timeout_seconds, retries=excluded.retries, '
                    'jitter_ms=excluded.jitter_ms',
                    [(service, timeout, retries, jitter)
                     for _, service, timeout, retries, jitter in rows])
                scan_rowid = rows[-1][0]
            remaining = db.execute('SELECT 1 FROM policies WHERE rowid > ? LIMIT 1',
                                   (scan_rowid,)).fetchone()
            ready = remaining is None
            db.execute('UPDATE policies_migration SET scan_rowid=?, ready=? WHERE id=1',
                       (scan_rowid, 1 if ready else 0))
            return bool(ready)

    def activate_strict_jitter(self):
        # A concurrent foreground writer can hold the write lock past this
        # connection's two-second timeout.  SQLite then raises BUSY/LOCKED;
        # the transaction rolls back and the caller may retry later.
        with self._db(write=True) as db:
            strict, ready = db.execute(
                'SELECT strict, ready FROM policies_migration WHERE id=1').fetchone()
            if strict:
                return True
            if not ready:
                raise MigrationNotReady('strict jitter migration is not prepared')
            # The shadow already stores 0 for every unconfigured row, and
            # mirror triggers kept it current through any last-moment writes.
            # Swapping the names is therefore the whole conversion: one
            # commit, no row rewrites, and an atomic change of contract.
            db.execute('DROP TRIGGER policies_mirror_insert')
            db.execute('DROP TRIGGER policies_mirror_update')
            db.execute('ALTER TABLE policies RENAME TO policies_compat')
            db.execute('ALTER TABLE _policies_strict RENAME TO policies')
            # SQLite defaults to secure_delete=ON, which would make dropping
            # the old copy write every one of its pages to the WAL.  This
            # setting is connection-local and only the obsolete copy is
            # removed, so turning it off keeps the commit small without
            # weakening protection for live rows.
            db.execute('PRAGMA secure_delete=OFF')
            db.execute('DROP TABLE policies_compat')
            db.execute('UPDATE policies_migration SET strict=1 WHERE id=1')
            return True
