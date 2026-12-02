"""Serve two deployed versions of a persistent retry policy contract.

The compatibility contract stores ``jitter_ms IS NULL`` for "not configured".
The strict contract requires a non-null value.  The migration keeps a shadow
table with the strict shape in sync while the old contract is still live, then
switches by renaming the two tables in a single transaction.  That makes the
commit cheap even for large tables: row data does not have to be rewritten.

The center can also freeze one committed ``policies`` view into a named,
re-readable snapshot so a substation can page through a stable batch and load
it under its own waiting budget.  Frozen rows live in a persistent auxiliary
store next to the database file, so snapshots survive process exits, WAL
checkpoints, and the strict-jitter switch without holding a SQLite
transaction open across requests.
"""
import os
import sqlite3
import uuid
from collections.abc import Mapping
from contextlib import closing, contextmanager
from dataclasses import dataclass
from typing import Optional

STRICT_JITTER_REQUIRED = 'strict_jitter_required'
SNAPSHOT_UNAVAILABLE = 'snapshot_unavailable'

# Rejection reasons carried by PolicySnapshotRejected.reason.
MISSING_SERVICE = 'missing_service'
TARGET_REQUIRES_JITTER = 'target_requires_jitter'
BUDGET_EXCEEDED = 'budget_exceeded'

_MAX_SERVICES = 32768
_MAX_BUDGET_MS = 723_600_000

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


class PolicySnapshotError(RuntimeError):
    """The requested policy snapshot cannot be read (unknown or released)."""


class PolicySnapshotRejected(Exception):
    """A frozen batch cannot be loaded into the substation as requested.

    ``service`` names the first offending service in name order and ``reason``
    is one of ``missing_service``, ``target_requires_jitter``, or
    ``budget_exceeded``.
    """

    def __init__(self, service, reason):
        self.service = service
        self.reason = reason
        super().__init__(f'{service}: {reason}')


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

    # --- re-readable policy snapshots ---------------------------------
    #
    # A snapshot copies one committed ``policies`` view into a persistent
    # auxiliary store next to the database file.  Paging therefore never
    # depends on a SQLite transaction surviving between requests: the source
    # database keeps accepting writes, its WAL can be checkpointed away, and
    # the strict-jitter switch can commit while a slow substation is paused
    # between pages.  At most one snapshot is open at a time per database.

    def _snapshot_store_path(self):
        return str(self.path) + '.snapshots.db'

    @contextmanager
    def _snapshot_db(self, *, write=False):
        with closing(sqlite3.connect(self._snapshot_store_path(), timeout=2)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    def _ensure_snapshot_store(self):
        with closing(sqlite3.connect(self._snapshot_store_path(), timeout=2)) as db:
            db.execute('PRAGMA journal_mode=WAL')
            with db:
                db.execute('BEGIN IMMEDIATE')
                db.execute('CREATE TABLE IF NOT EXISTS snapshot_meta ('
                           'id INTEGER PRIMARY KEY CHECK(id = 1), '
                           'snapshot_id TEXT NOT NULL)')
                db.execute('CREATE TABLE IF NOT EXISTS snapshot_rows ('
                           'snapshot_id TEXT NOT NULL, service TEXT NOT NULL, '
                           'timeout_seconds INTEGER NOT NULL, retries INTEGER NOT NULL, '
                           'jitter_ms INTEGER, '
                           'PRIMARY KEY (snapshot_id, service))')

    @staticmethod
    def _check_snapshot_id(snapshot_id):
        if not isinstance(snapshot_id, str) or not snapshot_id:
            raise ValueError('snapshot_id must be a non-empty string')

    def start_policy_snapshot(self):
        """Freeze the current committed policies view and return its ID.

        Only one snapshot is open at a time; calling again while one is open
        returns the same ID and the same frozen view.  The copy lives in the
        auxiliary store, so after this returns the snapshot can be paged by
        any later process holding the ID, independent of source writes, WAL
        checkpoints, and the strict-jitter switch.
        """
        self._ensure_snapshot_store()
        with self._snapshot_db() as db:
            row = db.execute('SELECT snapshot_id FROM snapshot_meta WHERE id=1').fetchone()
        if row:
            return row[0]
        # One read transaction pins the committed view being copied; it is
        # released before this call returns.
        with self._db() as db:
            rows = db.execute('SELECT service, timeout_seconds, retries, jitter_ms '
                              'FROM policies').fetchall()
        snapshot_id = uuid.uuid4().hex
        with self._snapshot_db(write=True) as db:
            # Re-check inside the write transaction: a concurrent starter may
            # have committed its own snapshot while ours was being copied.
            row = db.execute('SELECT snapshot_id FROM snapshot_meta WHERE id=1').fetchone()
            if row:
                return row[0]
            db.executemany('INSERT INTO snapshot_rows VALUES (?,?,?,?,?)',
                           [(snapshot_id, service, timeout, retries, jitter)
                            for service, timeout, retries, jitter in rows])
            db.execute('INSERT INTO snapshot_meta (id, snapshot_id) VALUES (1, ?)',
                       (snapshot_id,))
        return snapshot_id

    def read_policy_snapshot(self, snapshot_id, after=None, limit=256):
        """Return one page of the frozen batch as ``(service, policy)`` pairs.

        Pages list services in ascending name order.  ``after`` is an
        exclusive lower bound; ``None`` reads from the start.  Reading past
        the last page returns an empty list.  Unknown or released IDs raise
        ``PolicySnapshotError('snapshot_unavailable')``.
        """
        self._check_snapshot_id(snapshot_id)
        if after is not None and not isinstance(after, str):
            raise ValueError('after must be None or a service name')
        if type(limit) is not int or not 1 <= limit <= 256:
            raise ValueError('limit must be an integer from 1 to 256')
        if not os.path.exists(self._snapshot_store_path()):
            raise PolicySnapshotError(SNAPSHOT_UNAVAILABLE)
        self._ensure_snapshot_store()
        with self._snapshot_db() as db:
            row = db.execute('SELECT snapshot_id FROM snapshot_meta WHERE id=1').fetchone()
            if row is None or row[0] != snapshot_id:
                raise PolicySnapshotError(SNAPSHOT_UNAVAILABLE)
            if after is None:
                rows = db.execute('SELECT service, timeout_seconds, retries, jitter_ms '
                                  'FROM snapshot_rows WHERE snapshot_id=? '
                                  'ORDER BY service LIMIT ?', (snapshot_id, limit)).fetchall()
            else:
                rows = db.execute('SELECT service, timeout_seconds, retries, jitter_ms '
                                  'FROM snapshot_rows WHERE snapshot_id=? AND service>? '
                                  'ORDER BY service LIMIT ?', (snapshot_id, after, limit)).fetchall()
        return [(service, CurrentPolicy(timeout, retries, jitter))
                for service, timeout, retries, jitter in rows]

    def release_policy_snapshot(self, snapshot_id):
        """Release the frozen view and the data reserved for it.

        Releasing is idempotent and never disturbs a snapshot started later.
        A released ID can no longer be read; the next start gets a new ID.
        """
        self._check_snapshot_id(snapshot_id)
        if not os.path.exists(self._snapshot_store_path()):
            return True
        self._ensure_snapshot_store()
        with self._snapshot_db(write=True) as db:
            row = db.execute('SELECT snapshot_id FROM snapshot_meta WHERE id=1').fetchone()
            if row is not None and row[0] == snapshot_id:
                db.execute('DELETE FROM snapshot_meta WHERE id=1')
            db.execute('DELETE FROM snapshot_rows WHERE snapshot_id=?', (snapshot_id,))
        return True

    def apply_policy_snapshot(self, source, snapshot_id, limits):
        """Load frozen services from ``source`` under local waiting budgets.

        ``limits`` maps each service to load onto its waiting budget in
        milliseconds.  A service reserves ``(1 + retries) * timeout_seconds *
        1000`` plus one wait per retry; the wait is capped by ``jitter_ms``,
        or by a whole timeout when the frozen jitter is ``None``.  A
        reservation equal to the budget may load.  A strict-phase substation
        also refuses any frozen ``None``.  Either every listed service
        commits in one transaction (returning the count) or the first
        problem in name order is raised as ``PolicySnapshotRejected`` and the
        target stays unchanged.
        """
        if not isinstance(source, Policies):
            raise ValueError('source must be a Policies instance')
        self._check_snapshot_id(snapshot_id)
        if not isinstance(limits, Mapping) or not 1 <= len(limits) <= _MAX_SERVICES:
            raise ValueError('limits must map 1 to 32768 service names to budgets')
        for service, budget in limits.items():
            if not isinstance(service, str) or not service:
                raise ValueError('limits keys must be non-empty service names')
            if type(budget) is not int or not 0 <= budget <= _MAX_BUDGET_MS:
                raise ValueError('limits values must be integers from 0 to 723600000')
        frozen = {}
        after = None
        while len(frozen) < len(limits):
            page = source.read_policy_snapshot(snapshot_id, after=after, limit=256)
            if not page:
                break
            for service, policy in page:
                if service in limits:
                    frozen[service] = policy
            after = page[-1][0]
        with self._db() as db:
            strict = bool(db.execute('SELECT strict FROM policies_migration WHERE id=1')
                          .fetchone()[0])
        for service in sorted(limits):
            policy = frozen.get(service)
            if policy is None:
                raise PolicySnapshotRejected(service, MISSING_SERVICE)
            if strict and policy.jitter_ms is None:
                raise PolicySnapshotRejected(service, TARGET_REQUIRES_JITTER)
            wait = (policy.jitter_ms if policy.jitter_ms is not None
                    else policy.timeout_seconds * 1000)
            reserve = ((1 + policy.retries) * policy.timeout_seconds * 1000
                       + policy.retries * wait)
            if reserve > limits[service]:
                raise PolicySnapshotRejected(service, BUDGET_EXCEEDED)
        service = None
        try:
            with self._db(write=True) as db:
                for service in sorted(limits):
                    policy = frozen[service]
                    db.execute('INSERT INTO policies VALUES (?,?,?,?) '
                               'ON CONFLICT(service) DO UPDATE SET '
                               'timeout_seconds=excluded.timeout_seconds, '
                               'retries=excluded.retries, jitter_ms=excluded.jitter_ms',
                               (service, policy.timeout_seconds, policy.retries,
                                policy.jitter_ms))
        except sqlite3.IntegrityError as exc:
            if self._strict_failure(exc):
                # The target switched to the strict phase between the check
                # above and this commit; the transaction rolled back.
                raise PolicySnapshotRejected(service, TARGET_REQUIRES_JITTER) from exc
            raise
        return len(limits)
