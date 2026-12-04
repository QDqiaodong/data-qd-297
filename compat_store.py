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

Issued launch tickets are executed through :class:`RelayRuntime`, which pairs
the station database with a second SQLite file of delivery receipts.  Relay
workers can be replaced mid-attempt: a result committed by a process that
then dies is already visible to its replacement, and reporting never needs
the station database.

A station can also rehearse fully-failing traffic with
:meth:`Policies.inspect_retry_pressure`, which reports the exact retry count
starting at each probe millisecond under one committed policy view, and then
:meth:`Policies.apply_retry_rollout`, which enables the longest ordered
cohort prefix from a central snapshot whose retry pressure stays within the
uplink budget of every drill probe.  Pressure is computed with integer
arithmetic over retry lanes rather than a materialized millisecond timeline,
so multi-thousand-burst drills stay small and fast.
"""
import json
import os
import sqlite3
import sys
import uuid
from collections import deque
from collections.abc import Mapping
from contextlib import closing, contextmanager
from dataclasses import dataclass
from typing import Optional

sys.setrecursionlimit(10000)

STRICT_JITTER_REQUIRED = 'strict_jitter_required'
SNAPSHOT_UNAVAILABLE = 'snapshot_unavailable'

# Rejection reasons carried by PolicySnapshotRejected.reason.
MISSING_SERVICE = 'missing_service'
TARGET_REQUIRES_JITTER = 'target_requires_jitter'
BUDGET_EXCEEDED = 'budget_exceeded'

_MAX_SERVICES = 32768
_MAX_BUDGET_MS = 723_600_000

# --- launch window --------------------------------------------------
_MAX_WINDOWS = 32
_MAX_POOLS = 4
_MAX_CALENDAR_ENTRIES = 128
_MAX_OFFERS = 1024
_MAX_NAME_BYTES = 128
_MAX_TIME_MS = 2 ** 53 - 1
_MIN_CAPACITY = 1
_MAX_CAPACITY = 1024

WINDOW_OPEN = 'open'
WINDOW_BRIDGED = 'bridged'
WINDOW_REVEALED = 'revealed'
OUTCOME_PLANNED = 'planned'
OUTCOME_ROLLBACK = 'rollback'


class LaunchWindowError(Exception):
    """A launch-window request is rejected by the maintenance state machine.

    ``reason`` is one of the stable markers documented on the ``Policies``
    launch-window methods.
    """

    def __init__(self, reason):
        self.reason = reason
        super().__init__(reason)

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


# Retry-pressure drills and uplink-bounded rollout share these input bounds.
MAX_ROLLOUT_COHORTS = 8
MAX_ROLLOUT_SERVICES = 1024
MAX_DRILLS = 4
MAX_DRILL_BURSTS = 8192
MAX_DRILL_PROBES = 128
MAX_BURST_LENGTH_MS = 86_400_000
MAX_ARRIVALS_PER_MS = 1024
MAX_UPLINK_BUDGET = 2 ** 40

MISSING_CURRENT_POLICY = 'missing_current_policy'
NO_SAFE_PREFIX = 'no_safe_prefix'


class RetryRolloutError(Exception):
    """A retry-pressure drill or rollout request cannot be served.

    ``reason`` is ``missing_current_policy`` (a drill or candidate service has
    no committed policy at this station; ``service`` is the first missing name
    in sorted order) or ``no_safe_prefix`` (no non-empty cohort prefix keeps
    every drill probe within its uplink budget; ``service`` is ``None``).
    """

    def __init__(self, reason, service=None):
        self.reason = reason
        self.service = service
        super().__init__(f'{reason}: {service}')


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
            self._ensure_launch_tables(db)

    @staticmethod
    def _ensure_launch_tables(db):
        # The launch-window state machine lives beside the policy tables in the
        # same database and in the same write transactions, so a commit point
        # in one connection is a commit point for every commitment and ticket.
        db.execute('CREATE TABLE IF NOT EXISTS launch_windows ('
                   'window_id TEXT PRIMARY KEY, bridge_at_ms INTEGER NOT NULL, '
                   'bridge_capacity INTEGER NOT NULL, state TEXT NOT NULL, '
                   'outcome TEXT)')
        db.execute('CREATE TABLE IF NOT EXISTS launch_pools ('
                   'window_id TEXT NOT NULL, pool TEXT NOT NULL, '
                   'position INTEGER NOT NULL, PRIMARY KEY (window_id, pool))')
        db.execute('CREATE TABLE IF NOT EXISTS launch_calendar ('
                   'window_id TEXT NOT NULL, outcome TEXT NOT NULL, '
                   'start_ms INTEGER NOT NULL, pool TEXT NOT NULL, '
                   'capacity INTEGER NOT NULL, '
                   'PRIMARY KEY (window_id, outcome, start_ms, pool))')
        db.execute('CREATE TABLE IF NOT EXISTS launch_jobs ('
                   'window_id TEXT NOT NULL, job_id TEXT NOT NULL, '
                   'admission_seq INTEGER NOT NULL, service TEXT NOT NULL, '
                   'ready_ms INTEGER NOT NULL, deadline_ms INTEGER NOT NULL, '
                   'allowed_pools TEXT NOT NULL, reserve_ms INTEGER NOT NULL, '
                   'timeout_seconds INTEGER NOT NULL, retries INTEGER NOT NULL, '
                   'jitter_ms INTEGER, PRIMARY KEY (window_id, job_id))')
        db.execute('CREATE TABLE IF NOT EXISTS launch_tickets ('
                   'window_id TEXT NOT NULL, job_id TEXT NOT NULL, '
                   'phase TEXT NOT NULL, start_ms INTEGER NOT NULL, '
                   'pool TEXT, PRIMARY KEY (window_id, job_id))')
        db.execute('CREATE INDEX IF NOT EXISTS launch_jobs_seq '
                   'ON launch_jobs (window_id, admission_seq)')
        db.execute('CREATE INDEX IF NOT EXISTS launch_tickets_phase '
                   'ON launch_tickets (window_id, phase)')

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

    # --- retry-pressure drills and uplink-bounded rollouts ------------
    #
    # A drill replays fully-failing traffic against one committed policy view.
    # Every first send at integer millisecond m starts ``retries`` further
    # attempts at m + step, m + 2*step, ..., m + retries*step, where
    # step = timeout*1000 plus the configured wait cap (an explicit jitter, or
    # a whole timeout when the jitter is unconfigured; explicit 0 waits none).
    # Counting the retries that start exactly at a probe millisecond is pure
    # integer arithmetic, so an 8,192-burst drill never materializes a
    # millisecond-by-millisecond timeline.

    @staticmethod
    def _retry_step(policy):
        timeout_ms = policy.timeout_seconds * 1000
        wait = timeout_ms if policy.jitter_ms is None else policy.jitter_ms
        return timeout_ms + wait

    @staticmethod
    def _load_named_policies(db, services):
        """Committed policies for ``services`` via chunked ``IN`` queries.

        Chunking keeps every statement under the 999-parameter bound of the
        oldest SQLite builds this module supports.
        """
        policies = {}
        names = tuple(services)
        for offset in range(0, len(names), 900):
            chunk = names[offset:offset + 900]
            placeholders = ','.join('?' for _ in chunk)
            rows = db.execute(
                'SELECT service, timeout_seconds, retries, jitter_ms FROM policies '
                f'WHERE service IN ({placeholders})', chunk).fetchall()
            for service, timeout, retries, jitter in rows:
                policies[service] = CurrentPolicy(timeout, retries, jitter)
        return policies

    @staticmethod
    def _validate_bursts(bursts):
        if not isinstance(bursts, (list, tuple)) or not 1 <= len(bursts) <= MAX_DRILL_BURSTS:
            raise ValueError('bursts must be a list or tuple of 1 to 8192 entries')
        validated = []
        for burst in bursts:
            if not isinstance(burst, (list, tuple)) or len(burst) != 4:
                raise ValueError('each burst must be (service, start_ms, end_ms, '
                                 'arrivals_per_ms)')
            service, start_ms, end_ms, arrivals = burst
            if not isinstance(service, str) or not service or type(service) is bool:
                raise ValueError('burst service must be a non-empty string')
            if not Policies._valid_ms(start_ms) or not Policies._valid_ms(end_ms):
                raise ValueError('burst times must be integers from 0 to 2**53-1')
            if end_ms - start_ms < 1 or end_ms - start_ms > MAX_BURST_LENGTH_MS:
                raise ValueError('burst length must be from 1 to 86400000 milliseconds')
            if type(arrivals) is not int or not 1 <= arrivals <= MAX_ARRIVALS_PER_MS:
                raise ValueError('arrivals_per_ms must be an integer from 1 to 1024')
            validated.append((service, start_ms, end_ms, arrivals))
        return validated

    @staticmethod
    def _validate_probes(probes_ms):
        if not isinstance(probes_ms, (list, tuple)) or not 1 <= len(probes_ms) <= MAX_DRILL_PROBES:
            raise ValueError('probes_ms must be a list or tuple of 1 to 128 entries')
        seen = set()
        for probe in probes_ms:
            if not Policies._valid_ms(probe):
                raise ValueError('probe times must be integers from 0 to 2**53-1')
            if probe in seen:
                raise ValueError('probes_ms must not repeat a probe millisecond')
            seen.add(probe)
        return list(probes_ms)

    @staticmethod
    def _retry_pressure(bursts, probes_ms, policies):
        """Retry count per probe, summing every burst that starts one there."""
        counts = [0] * len(probes_ms)
        for service, start_ms, end_ms, arrivals in bursts:
            policy = policies[service]
            retries = policy.retries
            if retries <= 0:
                continue
            step = Policies._retry_step(policy)
            for index, probe_ms in enumerate(probes_ms):
                high = (probe_ms - start_ms) // step
                if high <= 0:
                    continue
                low = (probe_ms - end_ms) // step + 1
                if low < 1:
                    low = 1
                if high > retries:
                    high = retries
                if high >= low:
                    counts[index] += arrivals * (high - low + 1)
        return tuple(counts)

    def inspect_retry_pressure(self, bursts, probes_ms):
        """Replay fully-failing traffic against this station's committed view.

        Returns one retry-count tuple aligned with ``probes_ms``.  First sends
        are never counted; only retries that actually start at each probed
        millisecond are summed across all bursts, including overlapping ones
        and duplicate input entries.  A burst naming a service with no
        committed local policy raises
        ``RetryRolloutError('missing_current_policy')`` carrying the first
        missing service in name order.
        """
        bursts = self._validate_bursts(bursts)
        probes_ms = self._validate_probes(probes_ms)
        services = tuple(dict.fromkeys(service for service, *_ in bursts))
        with self._db() as db:
            policies = self._load_named_policies(db, services)
        missing = sorted(service for service in services if service not in policies)
        if missing:
            raise RetryRolloutError(MISSING_CURRENT_POLICY, missing[0])
        return self._retry_pressure(bursts, probes_ms, policies)

    def apply_retry_rollout(self, source, snapshot_id, limits, cohorts, drills):
        """Enable the longest safe cohort prefix from another center library.

        Candidate policies come from the frozen ``snapshot_id`` in ``source``
        and pass the same existence, strict-phase, and per-service waiting
        budget checks as :meth:`apply_policy_snapshot`; their
        :class:`PolicySnapshotError` / :class:`PolicySnapshotRejected`
        semantics and priority are unchanged.  Cohort and drill services must
        already hold a local policy.  For each non-empty prefix from longest
        to shortest, prefix services run the frozen policies and every other
        drill service keeps its local policy; a prefix is safe only when every
        drill probe stays within its uplink budget.  The first safe prefix is
        installed atomically and returned as ``(enabled, loads)``.  No safe
        prefix raises ``RetryRolloutError('no_safe_prefix')`` and changes
        nothing.
        """
        if not isinstance(source, Policies) or source is self:
            raise ValueError('source must be a different Policies instance')
        self._check_snapshot_id(snapshot_id)
        if not isinstance(limits, Mapping) or not 1 <= len(limits) <= MAX_ROLLOUT_SERVICES:
            raise ValueError('limits must map 1 to 1024 service names to budgets')
        for service, budget in limits.items():
            if not isinstance(service, str) or not service:
                raise ValueError('limits keys must be non-empty service names')
            if type(budget) is not int or not 0 <= budget <= _MAX_BUDGET_MS:
                raise ValueError('limits values must be integers from 0 to 723600000')
        if not isinstance(cohorts, (list, tuple)) or not 1 <= len(cohorts) <= MAX_ROLLOUT_COHORTS:
            raise ValueError('cohorts must be a list or tuple of 1 to 8 non-empty groups')
        ordered_services, seen_services = [], set()
        for cohort in cohorts:
            if not isinstance(cohort, (list, tuple)) or not cohort:
                raise ValueError('each cohort must be a non-empty list or tuple of services')
            for service in cohort:
                if not isinstance(service, str) or not service:
                    raise ValueError('cohort services must be non-empty strings')
                if service in seen_services:
                    raise ValueError(f'duplicate cohort service: {service!r}')
                seen_services.add(service)
                ordered_services.append(service)
        if len(ordered_services) > MAX_ROLLOUT_SERVICES:
            raise ValueError('cohorts must name at most 1024 services in total')
        if seen_services != set(limits):
            raise ValueError('cohort services must equal the limits keys exactly')
        if not isinstance(drills, (list, tuple)) or not 1 <= len(drills) <= MAX_DRILLS:
            raise ValueError('drills must be a list or tuple of 1 to 4 entries')
        prepared_drills = []
        total_bursts = 0
        for drill in drills:
            if not isinstance(drill, (list, tuple)) or len(drill) != 3:
                raise ValueError('each drill must be (bursts, probes_ms, budgets)')
            bursts, probes_ms, budgets = drill
            bursts = self._validate_bursts(bursts)
            probes_ms = self._validate_probes(probes_ms)
            if not isinstance(budgets, (list, tuple)) or len(budgets) != len(probes_ms):
                raise ValueError('budgets must align one-to-one with probes_ms')
            for budget in budgets:
                if type(budget) is not int or not 0 <= budget <= MAX_UPLINK_BUDGET:
                    raise ValueError('uplink budgets must be integers from 0 to 2**40')
            prepared_drills.append((bursts, probes_ms, tuple(budgets)))
            total_bursts += len(bursts)
        if total_bursts > MAX_DRILL_BURSTS:
            raise ValueError('drills may contain at most 8192 bursts in total')

        # Page the frozen center view through the existing snapshot contract,
        # keeping its PolicySnapshotError behavior unchanged.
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

        drill_services = {service for bursts, _probes, _budgets in prepared_drills
                          for service, *_ in bursts}
        with self._db(write=True) as db:
            strict = bool(db.execute('SELECT strict FROM policies_migration WHERE id=1')
                          .fetchone()[0])
            wanted = set(ordered_services) | drill_services
            local = self._load_named_policies(db, tuple(wanted))

            # Existing load rules, in name order and with the original
            # rejection priority: missing snapshot, strict jitter, budget.
            for service in sorted(limits):
                policy = frozen.get(service)
                if policy is None:
                    raise PolicySnapshotRejected(service, MISSING_SERVICE)
                if strict and policy.jitter_ms is None:
                    raise PolicySnapshotRejected(service, TARGET_REQUIRES_JITTER)
                if self._reserve_ms(policy) > limits[service]:
                    raise PolicySnapshotRejected(service, BUDGET_EXCEEDED)

            missing = sorted(service for service in wanted if service not in local)
            if missing:
                raise RetryRolloutError(MISSING_CURRENT_POLICY, missing[0])

            # Every evaluation uses exactly this committed local view, so the
            # installed prefix matches what was proven safe.
            prefix_sizes = []
            running = 0
            for cohort in cohorts:
                running += len(cohort)
                prefix_sizes.append(running)
            drill_service_sets = [{entry[0] for entry in bursts}
                                  for bursts, _probes, _budgets in prepared_drills]

            chosen = None
            chosen_loads = None
            for size in reversed(prefix_sizes):
                enabled = tuple(ordered_services[:size])
                prefix_set = set(enabled)
                loads = []
                safe = True
                for drill_index, (bursts, probes_ms, budgets) in enumerate(prepared_drills):
                    view = {service: (frozen[service] if service in prefix_set
                                      else local[service])
                            for service in drill_service_sets[drill_index]}
                    pressure = self._retry_pressure(bursts, probes_ms, view)
                    if any(pressure[index] > budgets[index]
                           for index in range(len(probes_ms))):
                        safe = False
                        break
                    loads.append(pressure)
                if safe:
                    chosen, chosen_loads = enabled, tuple(loads)
                    break
            if chosen is None:
                raise RetryRolloutError(NO_SAFE_PREFIX, None)

            service = None
            try:
                for service in chosen:
                    policy = frozen[service]
                    db.execute('INSERT INTO policies VALUES (?,?,?,?) '
                               'ON CONFLICT(service) DO UPDATE SET '
                               'timeout_seconds=excluded.timeout_seconds, '
                               'retries=excluded.retries, jitter_ms=excluded.jitter_ms',
                               (service, policy.timeout_seconds, policy.retries,
                                policy.jitter_ms))
            except sqlite3.IntegrityError as exc:
                if self._strict_failure(exc):
                    raise PolicySnapshotRejected(service, TARGET_REQUIRES_JITTER) from exc
                raise
        return chosen, chosen_loads

    # --- maintenance launch windows -----------------------------------
    #
    # A window bundles one bridge wave with two possible future capacity
    # calendars (planned and rollback).  Every admission must hold under BOTH
    # calendars at once: the set of requests deferred past the bridge is the
    # same set in each outcome.  That conjunctive guarantee is checked with a
    # lower-bound flow network; the bridge dispatch then reuses the same
    # network to find the largest, lexicographically earliest bridge set.

    @staticmethod
    def _valid_name(value):
        return (isinstance(value, str) and 1 <= len(value.encode('utf-8')) <= _MAX_NAME_BYTES
                and type(value) is not bool)

    @staticmethod
    def _valid_ms(value):
        return type(value) is int and 0 <= value <= _MAX_TIME_MS

    @staticmethod
    def _valid_capacity(value):
        return type(value) is int and _MIN_CAPACITY <= value <= _MAX_CAPACITY

    def _validate_calendar(self, calendar, bridge_at_ms, pools, label):
        if not isinstance(calendar, (list, tuple)):
            raise ValueError(f'{label} calendar must be a list or tuple')
        if not 0 <= len(calendar) <= _MAX_CALENDAR_ENTRIES:
            raise ValueError(f'{label} calendar must contain 0 to 128 entries')
        seen = set()
        for entry in calendar:
            if not isinstance(entry, (list, tuple)) or len(entry) != 3:
                raise ValueError(f'{label} entries must be (start_ms, pool, capacity)')
            start_ms, pool, capacity = entry
            if not self._valid_ms(start_ms) or start_ms <= bridge_at_ms:
                raise ValueError(f'{label} start_ms must be an integer later than the bridge wave')
            if not self._valid_name(pool) or pool not in pools:
                raise ValueError(f'{label} entry names an unregistered pool: {pool!r}')
            if not self._valid_capacity(capacity):
                raise ValueError(f'{label} capacity must be an integer from 1 to 1024')
            key = (start_ms, pool)
            if key in seen:
                raise ValueError(f'{label} calendar repeats (start_ms, pool): {key}')
            seen.add(key)

    def open_launch_window(self, window_id, bridge_at_ms, bridge_capacity, *, pools,
                           planned, rollback):
        """Register a maintenance window's bridge wave and both capacity calendars."""
        if not self._valid_name(window_id):
            raise ValueError('window_id must be a string of 1 to 128 UTF-8 bytes')
        if not self._valid_ms(bridge_at_ms):
            raise ValueError('bridge_at_ms must be an integer from 0 to 2**53-1')
        if type(bridge_capacity) is not int or not 0 <= bridge_capacity <= _MAX_CAPACITY:
            raise ValueError('bridge_capacity must be an integer from 0 to 1024')
        if not isinstance(pools, (list, tuple)) or not 1 <= len(pools) <= _MAX_POOLS:
            raise ValueError('pools must list 1 to 4 distinct pool names')
        pool_set = set()
        for pool in pools:
            if not self._valid_name(pool) or pool in pool_set:
                raise ValueError('pools must be 1 to 4 distinct strings of 1 to 128 UTF-8 bytes')
            pool_set.add(pool)
        self._validate_calendar(planned, bridge_at_ms, pool_set, 'planned')
        self._validate_calendar(rollback, bridge_at_ms, pool_set, 'rollback')
        with self._db(write=True) as db:
            if db.execute('SELECT 1 FROM launch_windows WHERE window_id=?',
                          (window_id,)).fetchone():
                raise LaunchWindowError('window_exists')
            stored = db.execute('SELECT COUNT(*) FROM launch_windows').fetchone()[0]
            if stored >= _MAX_WINDOWS:
                raise LaunchWindowError('window_limit')
            db.execute('INSERT INTO launch_windows (window_id, bridge_at_ms, bridge_capacity, '
                       'state, outcome) VALUES (?,?,?,?,?)',
                       (window_id, bridge_at_ms, bridge_capacity, WINDOW_OPEN, None))
            db.executemany('INSERT INTO launch_pools (window_id, pool, position) VALUES (?,?,?)',
                           [(window_id, pool, position)
                            for position, pool in enumerate(pools)])
            db.executemany('INSERT INTO launch_calendar (window_id, outcome, start_ms, pool, '
                           'capacity) VALUES (?,?,?,?,?)',
                           [(window_id, OUTCOME_PLANNED, start_ms, pool, capacity)
                            for start_ms, pool, capacity in planned])
            db.executemany('INSERT INTO launch_calendar (window_id, outcome, start_ms, pool, '
                           'capacity) VALUES (?,?,?,?,?)',
                           [(window_id, OUTCOME_ROLLBACK, start_ms, pool, capacity)
                            for start_ms, pool, capacity in rollback])
        return None

    @staticmethod
    def _reserve_ms(policy):
        wait = (policy.jitter_ms if policy.jitter_ms is not None
                else policy.timeout_seconds * 1000)
        return ((1 + policy.retries) * policy.timeout_seconds * 1000
                + policy.retries * wait)

    def _load_window(self, db, window_id):
        row = db.execute('SELECT bridge_at_ms, bridge_capacity, state, outcome '
                         'FROM launch_windows WHERE window_id=?', (window_id,)).fetchone()
        if row is None:
            raise LaunchWindowError('unknown_window')
        bridge_at_ms, bridge_capacity, state, outcome = row
        pools = [pool for (pool,) in db.execute(
            'SELECT pool FROM launch_pools WHERE window_id=? ORDER BY position',
            (window_id,)).fetchall()]
        calendars = {OUTCOME_PLANNED: [], OUTCOME_ROLLBACK: []}
        for outcome_name, start_ms, pool, capacity in db.execute(
                'SELECT outcome, start_ms, pool, capacity FROM launch_calendar '
                'WHERE window_id=? ORDER BY start_ms, pool', (window_id,)):
            calendars[outcome_name].append((start_ms, pool, capacity))
        return {
            'bridge_at_ms': bridge_at_ms,
            'bridge_capacity': bridge_capacity,
            'state': state,
            'outcome': outcome,
            'pools': pools,
            'calendars': calendars,
        }

    @staticmethod
    def _load_jobs(db, window_id):
        rows = db.execute(
            'SELECT job_id, admission_seq, service, ready_ms, deadline_ms, allowed_pools, '
            'reserve_ms, timeout_seconds, retries, jitter_ms FROM launch_jobs '
            'WHERE window_id=? ORDER BY admission_seq', (window_id,)).fetchall()
        jobs = []
        for (job_id, seq, service, ready_ms, deadline_ms, allowed_pools, reserve_ms,
             timeout_seconds, retries, jitter_ms) in rows:
            jobs.append({
                'job_id': job_id,
                'seq': seq,
                'service': service,
                'ready_ms': ready_ms,
                'deadline_ms': deadline_ms,
                'allowed_pools': tuple(json.loads(allowed_pools)),
                'reserve_ms': reserve_ms,
                'policy': CurrentPolicy(timeout_seconds, retries, jitter_ms),
            })
        return jobs

    def _validate_offers(self, offers, pools):
        if not isinstance(offers, (list, tuple)) or not 1 <= len(offers) <= _MAX_OFFERS:
            raise ValueError('offers must be a list or tuple of 1 to 1024 entries')
        pool_set = set(pools)
        validated = []
        seen = set()
        for offer in offers:
            if not isinstance(offer, (list, tuple)) or len(offer) != 5:
                raise ValueError('each offer must be (job_id, service, ready_ms, '
                                 'deadline_ms, allowed_pools)')
            job_id, service, ready_ms, deadline_ms, allowed_pools = offer
            if not self._valid_name(job_id):
                raise ValueError('job_id must be a string of 1 to 128 UTF-8 bytes')
            if not self._valid_name(service):
                raise ValueError('service must be a string of 1 to 128 UTF-8 bytes')
            if not self._valid_ms(ready_ms) or not self._valid_ms(deadline_ms):
                raise ValueError('ready_ms and deadline_ms must be integers from 0 to 2**53-1')
            if ready_ms > deadline_ms:
                raise ValueError('ready_ms must be <= deadline_ms')
            if not isinstance(allowed_pools, (list, tuple)) or not 1 <= len(allowed_pools) <= 2:
                raise ValueError('allowed_pools must list 1 or 2 distinct registered pools')
            allowed = []
            for pool in allowed_pools:
                if not self._valid_name(pool) or pool not in pool_set or pool in allowed:
                    raise ValueError('allowed_pools must contain 1 or 2 distinct registered pools')
                allowed.append(pool)
            if job_id in seen:
                raise ValueError(f'duplicate job_id inside the batch: {job_id!r}')
            seen.add(job_id)
            validated.append((job_id, service, ready_ms, deadline_ms, tuple(allowed)))
        return validated

    def admit_launches(self, window_id, offers):
        """Atomically reserve a whole batch under both maintenance calendars."""
        if not self._valid_name(window_id):
            raise ValueError('window_id must be a string of 1 to 128 UTF-8 bytes')
        # Shape and type validation happens before any window state is read.
        with self._db(write=True) as db:
            window = self._load_window(db, window_id)
            offers = self._validate_offers(offers, window['pools'])
            if window['state'] != WINDOW_OPEN:
                raise LaunchWindowError('admission_closed')
            existing = self._load_jobs(db, window_id)
            if len(existing) + len(offers) > _MAX_OFFERS:
                raise LaunchWindowError('job_limit')
            existing_ids = {job['job_id'] for job in existing}
            for job_id, *_ in offers:
                if job_id in existing_ids:
                    raise LaunchWindowError('duplicate_job')
            # Every service must have a currently committed policy at this
            # station; the full policy is frozen onto each accepted request.
            policies = {}
            for _, service, _, _, _ in offers:
                if service in policies:
                    continue
                row = db.execute(
                    'SELECT timeout_seconds, retries, jitter_ms FROM policies '
                    'WHERE service=?', (service,)).fetchone()
                if row is None:
                    raise LaunchWindowError('missing_service')
                policies[service] = CurrentPolicy(*row)
            candidates = list(existing)
            next_seq = (existing[-1]['seq'] + 1) if existing else 0
            for job_id, service, ready_ms, deadline_ms, allowed in offers:
                policy = policies[service]
                candidates.append({
                    'job_id': job_id,
                    'seq': next_seq,
                    'service': service,
                    'ready_ms': ready_ms,
                    'deadline_ms': deadline_ms,
                    'allowed_pools': allowed,
                    'reserve_ms': self._reserve_ms(policy),
                    'policy': policy,
                })
                next_seq += 1
            if not _conjunction_feasible(window, candidates):
                # Nothing is written: prior commitments and their order survive,
                # and IDs from the failed batch remain free to resubmit.
                raise LaunchWindowError('insufficient_guarantee')
            for job in candidates[len(existing):]:
                db.execute(
                    'INSERT INTO launch_jobs (window_id, job_id, admission_seq, service, '
                    'ready_ms, deadline_ms, allowed_pools, reserve_ms, timeout_seconds, '
                    'retries, jitter_ms) VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                    (window_id, job['job_id'], job['seq'], job['service'], job['ready_ms'],
                     job['deadline_ms'], json.dumps(list(job['allowed_pools']),
                                                    separators=(',', ':')),
                     job['reserve_ms'], job['policy'].timeout_seconds,
                     job['policy'].retries, job['policy'].jitter_ms))
            return len(offers)

    def _bridge_ticket_rows(self, db, window_id):
        return db.execute(
            'SELECT j.job_id, j.service, t.start_ms, t.pool, '
            'j.timeout_seconds, j.retries, j.jitter_ms FROM launch_tickets t '
            'JOIN launch_jobs j ON j.window_id=t.window_id AND j.job_id=t.job_id '
            'WHERE t.window_id=? AND t.phase=? ORDER BY j.admission_seq',
            (window_id, 'bridge')).fetchall()

    @staticmethod
    def _ticket_tuples(rows):
        return tuple((job_id, service, start_ms, pool,
                      CurrentPolicy(timeout_seconds, retries, jitter_ms))
                     for job_id, service, start_ms, pool, timeout_seconds, retries,
                     jitter_ms in rows)

    def dispatch_bridge(self, window_id):
        """Issue as many bridge tickets as still keep both outcomes deliverable."""
        if not self._valid_name(window_id):
            raise ValueError('window_id must be a string of 1 to 128 UTF-8 bytes')
        with self._db(write=True) as db:
            window = self._load_window(db, window_id)
            existing = self._load_jobs(db, window_id)
            prior = self._bridge_ticket_rows(db, window_id)
            if prior:
                # Repeated calls only hand back the already committed tickets,
                # even after later policy writes or a revealed outcome.
                return self._ticket_tuples(prior)
            if window['state'] == WINDOW_REVEALED:
                raise LaunchWindowError('bridge_not_dispatched')
            bridge_jobs = _maximum_bridge_set(window, existing)
            if bridge_jobs is None:
                raise LaunchWindowError('insufficient_guarantee')
            bridge_ids = {job['job_id'] for job in bridge_jobs}
            for job in existing:
                if job['job_id'] in bridge_ids:
                    db.execute('INSERT INTO launch_tickets (window_id, job_id, phase, '
                               'start_ms, pool) VALUES (?,?,?,?,?)',
                               (window_id, job['job_id'], 'bridge',
                                window['bridge_at_ms'], None))
            # An empty bridge result is still a successful dispatch and closes
            # further admission for the window.
            db.execute('UPDATE launch_windows SET state=? WHERE window_id=?',
                       (WINDOW_BRIDGED, window_id))
            return self._ticket_tuples(self._bridge_ticket_rows(db, window_id))

    def _future_ticket_rows(self, db, window_id):
        return db.execute(
            'SELECT j.job_id, j.service, t.start_ms, t.pool, '
            'j.timeout_seconds, j.retries, j.jitter_ms FROM launch_tickets t '
            'JOIN launch_jobs j ON j.window_id=t.window_id AND j.job_id=t.job_id '
            'WHERE t.window_id=? AND t.phase=? ORDER BY t.start_ms, t.pool, j.job_id',
            (window_id, 'future')).fetchall()

    def reveal_launch_outcome(self, window_id, outcome):
        """Assign every request still pending after the bridge to the real calendar."""
        if not self._valid_name(window_id):
            raise ValueError('window_id must be a string of 1 to 128 UTF-8 bytes')
        if outcome not in (OUTCOME_PLANNED, OUTCOME_ROLLBACK):
            raise ValueError('outcome must be "planned" or "rollback"')
        with self._db(write=True) as db:
            window = self._load_window(db, window_id)
            if window['state'] == WINDOW_OPEN:
                raise LaunchWindowError('bridge_not_dispatched')
            prior_future = self._future_ticket_rows(db, window_id)
            if window['state'] == WINDOW_REVEALED:
                if window['outcome'] != outcome:
                    # The first committed outcome wins; a second outcome in a
                    # concurrent transaction simply observes the conflict and
                    # changes nothing.
                    raise LaunchWindowError('outcome_conflict')
                # Same outcome repeated: hand back the identical tickets.
                return self._ticket_tuples(prior_future)
            existing = self._load_jobs(db, window_id)
            bridged = {job_id for (job_id,) in db.execute(
                'SELECT job_id FROM launch_tickets WHERE window_id=? AND phase=?',
                (window_id, 'bridge')).fetchall()}
            remaining = [job for job in existing if job['job_id'] not in bridged]
            assignment = _match_calendar(window, remaining, outcome)
            if assignment is None:
                # The admission guarantee makes this unreachable for an
                # untouched window; keep the state machine honest regardless.
                raise LaunchWindowError('insufficient_guarantee')
            for job, (start_ms, pool) in zip(remaining, assignment):
                db.execute('INSERT INTO launch_tickets (window_id, job_id, phase, '
                           'start_ms, pool) VALUES (?,?,?,?,?)',
                           (window_id, job['job_id'], 'future', start_ms, pool))
            db.execute('UPDATE launch_windows SET state=?, outcome=? WHERE window_id=?',
                       (WINDOW_REVEALED, outcome, window_id))
            return self._ticket_tuples(self._future_ticket_rows(db, window_id))


class _KuhnMatcher:
    """Bipartite b-matching of jobs onto one calendar's capacity slots.

    Maintains ``match[job]`` (its slot or -1) and ``occupants[slot]`` (the set
    of jobs filling it).  Augmenting paths follow the Kuhn algorithm, which is
    far cheaper here than rebuilding a flow network for every query.
    """

    def __init__(self, window, jobs, outcome):
        self.jobs = jobs
        self.slots = window['calendars'][outcome]
        self.adj = []
        for job in jobs:
            neighbors = []
            for slot_index, (start_ms, pool, _capacity) in enumerate(self.slots):
                if (pool in job['allowed_pools'] and start_ms >= job['ready_ms']
                        and start_ms + job['reserve_ms'] <= job['deadline_ms']):
                    neighbors.append(slot_index)
            self.adj.append(neighbors)
        self.match = [-1] * len(jobs)
        self.occupants = [set() for _ in self.slots]

    def _augment(self, job_index, seen):
        for slot in self.adj[job_index]:
            if slot in seen:
                continue
            seen.add(slot)
            if len(self.occupants[slot]) < self.slots[slot][2]:
                self.occupants[slot].add(job_index)
                self.match[job_index] = slot
                return True
            for occupant in list(self.occupants[slot]):
                if self._augment(occupant, seen):
                    self.occupants[slot].discard(occupant)
                    self.occupants[slot].add(job_index)
                    self.match[job_index] = slot
                    return True
        return False

    def rebuild(self, members):
        """Match every member; True iff the whole subset is independent."""
        self.match = [-1] * len(self.jobs)
        self.occupants = [set() for _ in self.slots]
        for job_index in sorted(members):
            if not self._augment(job_index, set()):
                return False
        return True

    def can_add(self, job_index):
        return self._augment(job_index, set())

    def remove(self, job_index):
        slot = self.match[job_index]
        if slot >= 0:
            self.occupants[slot].discard(job_index)
            self.match[job_index] = -1

    def size(self):
        return sum(1 for slot in self.match if slot >= 0)


class _IndependenceOracle:
    """Transversal-matroid independence oracle with reversible probes.

    The underlying Kuhn matching always covers the current common independent
    set.  Each add/exchange probe mutates the matching and is then reversed, so
    the canonical matching is restored without an O(n) rebuild.
    """

    def __init__(self, window, jobs, outcome):
        self.matcher = _KuhnMatcher(window, jobs, outcome)
        self._add_cache = {}
        self._exchange_cache = {}

    def reset(self, members):
        self._add_cache = {}
        self._exchange_cache = {}
        return self.matcher.rebuild(sorted(members))

    def addable(self, job_index):
        if job_index in self._add_cache:
            return self._add_cache[job_index]
        result = self.matcher.can_add(job_index)
        if result:
            self.matcher.remove(job_index)
        self._add_cache[job_index] = result
        return result

    def exchange(self, leave, enter):
        """Whether I - {leave} + {enter} is independent, restoring I after."""
        key = (leave, enter)
        cached = self._exchange_cache.get(key)
        if cached is not None:
            return cached
        original_slot = self.matcher.match[leave]
        self.matcher.remove(leave)
        if self.matcher.can_add(enter):
            self.matcher.remove(enter)
            result = True
        else:
            result = False
        if original_slot >= 0:
            self.matcher.occupants[original_slot].add(leave)
            self.matcher.match[leave] = original_slot
        self._exchange_cache[key] = result
        return result


def _matroid_intersection(window, jobs, forced=()):
    """Maximum common independent set of the two transversal matroids.

    A deferred request must occupy one slot in EACH calendar, so the deferred
    set is independent in both the planned and rollback transversal matroids.
    The standard augmenting-path matroid intersection grows that set to its
    maximum cardinality; independence probes use reversible Kuhn matchings.
    """
    forced = set(forced)
    planned = _IndependenceOracle(window, jobs, OUTCOME_PLANNED)
    rollback = _IndependenceOracle(window, jobs, OUTCOME_ROLLBACK)
    current = set(forced)
    if not (planned.reset(current) and rollback.reset(current)):
        return None
    total = len(jobs)
    while True:
        outside = [i for i in range(total) if i not in current]
        inside = list(current)
        planned_sources = [x for x in outside if planned.addable(x)]
        rollback_sinks = {x for x in outside if rollback.addable(x)}
        if not planned_sources:
            return current
        parent = {x: None for x in planned_sources}
        queue = deque((('p', x) for x in planned_sources))
        target = None
        while queue and target is None:
            side, node = queue.popleft()
            if side == 'p':
                if node in rollback_sinks:
                    target = node
                    break
                for leave in inside:
                    if leave not in parent and rollback.exchange(leave, node):
                        parent[leave] = node
                        queue.append(('r', leave))
            else:
                for enter in outside:
                    if enter not in parent and planned.exchange(node, enter):
                        parent[enter] = node
                        queue.append(('p', enter))
        if target is None:
            return current
        node = target
        while node is not None:
            if node in current:
                current.discard(node)
            else:
                current.add(node)
            node = parent[node]
        if not forced.issubset(current):
            return None
        if not (planned.reset(current) and rollback.reset(current)):
            return None


def _weighted_matroid_intersection(window, jobs, weights, forced=()):
    """Minimum-weight common independent set containing every forced element."""
    forced = set(forced)
    planned = _IndependenceOracle(window, jobs, OUTCOME_PLANNED)
    rollback = _IndependenceOracle(window, jobs, OUTCOME_ROLLBACK)
    current = set(forced)
    if not (planned.reset(current) and rollback.reset(current)):
        return None
    best = set(current)
    best_weight = sum(weights[i] for i in current)
    total = len(jobs)
    while True:
        outside = [i for i in range(total) if i not in current]
        inside = list(current)
        sources = [x for x in outside if planned.addable(x)]
        sinks = {x for x in outside if rollback.addable(x)}
        if not sources:
            break
        planned_arcs = {}
        rollback_arcs = {}
        for enter in outside:
            for leave in inside:
                if planned.exchange(leave, enter):
                    planned_arcs.setdefault(enter, []).append(leave)
                if rollback.exchange(leave, enter):
                    rollback_arcs.setdefault(leave, []).append(enter)
        infinity = float('inf')
        distance = {x: weights[x] for x in sources}
        previous = {x: -1 for x in sources}
        for _ in range(total + 1):
            changed = False
            for enter, leaves in planned_arcs.items():
                if enter not in distance:
                    continue
                base = distance[enter] + weights[enter]
                for leave in leaves:
                    candidate = base - weights[leave]
                    if candidate < distance.get(leave, infinity):
                        distance[leave] = candidate
                        previous[leave] = enter
                        changed = True
            for leave, enters in rollback_arcs.items():
                if leave not in distance:
                    continue
                here = distance[leave]
                for enter in enters:
                    if here < distance.get(enter, infinity):
                        distance[enter] = here
                        previous[enter] = leave
                        changed = True
            if not changed:
                break
        reachable = [x for x in sinks if x in distance]
        if not reachable:
            break
        target = min(reachable, key=lambda x: distance[x])
        node, path, seen = target, [], set()
        while node != -1:
            if node in seen:
                return best
            seen.add(node)
            path.append(node)
            node = previous[node]
        new_set = set(current)
        for element in path:
            if element in new_set:
                new_set.discard(element)
            else:
                new_set.add(element)
        if not forced.issubset(new_set):
            break
        if not (planned.reset(new_set) and rollback.reset(new_set)):
            break
        current = new_set
        weight = sum(weights[i] for i in current)
        if weight < best_weight:
            best_weight, best = weight, set(current)
    return best


def _bridge_eligible(window, job):
    bridge_at = window['bridge_at_ms']
    return (bridge_at >= job['ready_ms']
            and bridge_at + job['reserve_ms'] <= job['deadline_ms'])


def _all_deferrable(window, jobs):
    """Fast path: every job independently matchable in both calendars."""
    if not jobs:
        return True
    planned = _KuhnMatcher(window, jobs, OUTCOME_PLANNED)
    rollback = _KuhnMatcher(window, jobs, OUTCOME_ROLLBACK)
    return (planned.rebuild(range(len(jobs)))
            and rollback.rebuild(range(len(jobs))))


def _deferred_set_coverable(window, jobs, bridge_indices, forced):
    """True iff the non-bridged jobs are all deferrable, forced stay deferred."""
    if not forced.isdisjoint(bridge_indices):
        return False
    deferred = [job for index, job in enumerate(jobs)
                if index not in bridge_indices]
    if not deferred:
        return True
    return (_KuhnMatcher(window, deferred, OUTCOME_PLANNED)
            .rebuild(range(len(deferred)))
            and _KuhnMatcher(window, deferred, OUTCOME_ROLLBACK)
            .rebuild(range(len(deferred))))


def _conjunction_feasible(window, jobs):
    """True iff every job can be bridged or deferred under both calendars.

    A job with no viable placement in a calendar must take a bridge seat, so
    the minimum achievable bridge count has to fit the bridge capacity.
    """
    total = len(jobs)
    # Common case: every job is independently deferrable, no bridge needed.
    if _all_deferrable(window, jobs):
        return True
    forced = {i for i, job in enumerate(jobs) if not _bridge_eligible(window, job)}
    minimum_deferred = _matroid_intersection(window, jobs, forced)
    if minimum_deferred is None:
        return False
    minimum_bridge = total - len(minimum_deferred)
    return minimum_bridge <= window['bridge_capacity']


def _minimum_deferred_set(window, jobs, forced):
    """Smallest common independent set containing every forced element.

    The forced jobs cannot use the bridge, so they must be deferred.  Starting
    from that core, the weighted intersection minimizes the optional deferrals.
    A cheap cardinality fast path handles the common case where the forced core
    alone is already common-independent and no extra deferral is required.
    """
    forced = set(forced)
    if not forced:
        # The empty set is always common-independent, so zero deferral is best.
        return set()
    core_matcher_p = _KuhnMatcher(window, jobs, OUTCOME_PLANNED)
    core_matcher_r = _KuhnMatcher(window, jobs, OUTCOME_ROLLBACK)
    if not (core_matcher_p.rebuild(sorted(forced))
            and core_matcher_r.rebuild(sorted(forced))):
        return None
    weights = [0 if i in forced else 1 for i in range(len(jobs))]
    return _weighted_matroid_intersection(window, jobs, weights, forced)


def _maximum_bridge_set(window, jobs):
    """Lexicographically earliest maximum-size valid bridge set.

    Returns the bridge jobs in admission order.  The minimum achievable bridge
    count comes from the maximum common-independent deferred set.  The exact
    lexicographically earliest bridge set is then decided position by position
    with an exact recursive search whose feasibility tests are the same
    conjunction check, which has a cheap whole-set Kuhn fast path.
    """
    total = len(jobs)
    eligible = tuple(i for i, job in enumerate(jobs)
                     if _bridge_eligible(window, job))
    eligible_set = set(eligible)
    forced = frozenset(set(range(total)) - eligible_set)
    capacity = window['bridge_capacity']

    if _all_deferrable(window, jobs):
        return [jobs[i] for i in eligible[:capacity]]

    # Minimum-cardinality deferred set covering every non-bridge-eligible job;
    # its complement is the maximum achievable bridge count.
    minimum_deferred = _minimum_deferred_set(window, jobs, forced)
    if minimum_deferred is None:
        return None
    target = min(total - len(minimum_deferred), capacity)
    if target < 0:
        return None

    # Structural fast paths that avoid the exponential lexicographic search.
    # Every eligible job taking a bridge seat: no optional choice remains.
    if target >= len(eligible):
        return [jobs[i] for i in eligible[:capacity]]
    # The earliest eligible positions up to target form the lexicographically
    # first candidate; use it directly when its complement is fully deferrable.
    earliest = list(eligible[:target])
    if len(earliest) == target and _deferred_set_coverable(
            window, jobs, set(earliest), forced):
        return [jobs[i] for i in earliest]

    all_indices = set(range(total))

    def deferred_coverable(bridge_frozen):
        if not forced.isdisjoint(bridge_frozen):
            return False
        deferred = [jobs[j] for j in all_indices if j not in bridge_frozen]
        return (_KuhnMatcher(window, deferred, OUTCOME_PLANNED)
                .rebuild(range(len(deferred)))
                and _KuhnMatcher(window, deferred, OUTCOME_ROLLBACK)
                .rebuild(range(len(deferred))))

    # Exact lexicographic search with memoization.  The state is the admission
    # position and the frozen set of bridge decisions; feasibility of a partial
    # decision depends only on which jobs are already on the bridge.
    cover_memo = {}

    def coverable(bridge_frozen):
        if bridge_frozen in cover_memo:
            return cover_memo[bridge_frozen]
        result = deferred_coverable(bridge_frozen)
        cover_memo[bridge_frozen] = result
        return result

    chosen = []

    def search(position):
        if len(chosen) == target:
            return coverable(frozenset(chosen))
        if position >= total:
            return False
        if position in eligible_set and len(chosen) < target:
            later_eligible = sum(1 for k in range(position + 1, total)
                                 if k in eligible_set)
            if len(chosen) + 1 + later_eligible >= target:
                chosen.append(position)
                if search(position + 1):
                    return True
                chosen.pop()
        return search(position + 1)

    if not search(0):
        return None
    return [jobs[i] for i in chosen]


def _match_calendar(window, jobs, outcome):
    """Concrete (start_ms, pool) assignment of every job onto one real calendar."""
    if not jobs:
        return []
    matcher = _KuhnMatcher(window, jobs, outcome)
    if not matcher.rebuild(range(len(jobs))):
        return None
    assignment = []
    for job_index, slot_index in enumerate(matcher.match):
        if slot_index < 0:
            return None
        start_ms, pool, _capacity = window['calendars'][outcome][slot_index]
        assignment.append((start_ms, pool))
    return assignment


# --- relay runtime ----------------------------------------------------
#
# Issued launch tickets are executed by pairing the station database with a
# second SQLite file, the receipts database.  The station file stays the
# source of truth for commitments, tickets, and the frozen per-request
# policy; every attempt claim and every committed result lives in the
# receipts file.  A replacement worker resumes by re-reading the same pair:
# a result committed by a process that died before returning is already
# visible, and reporting a result never touches the station database, so a
# station write transaction held elsewhere cannot block a delivery.  Neither
# file's journal mode is changed.

_MAX_ATTEMPT_RESULTS = 101  # one initial attempt plus at most 100 retries


class RelayRuntimeError(Exception):
    """A relay-runtime request is rejected by the recorded attempt state.

    ``reason`` is one of ``unknown_window`` (no such window when claiming or
    querying), ``ticket_unavailable`` (the job has no issued ticket),
    ``invalid_permit`` (the reported permit does not match the issued
    records), ``attempt_expired`` (the attempt is decided ``timeout`` or its
    report window has passed), or ``result_conflict`` (the permit already has
    a different committed result).
    """

    def __init__(self, reason):
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True)
class AttemptPermit:
    window_id: str
    job_id: str
    pool: Optional[str]
    attempt_no: int
    opened_ms: int
    expires_ms: int


class RelayRuntime:
    """Claim and record delivery attempts for issued launch tickets.

    ``station`` is an existing :class:`Policies` instance and
    ``receipts_path`` is a second SQLite file paired with it; reopening the
    same pair of files resumes the work after a process exit.  Claims follow
    each ticket's frozen policy, so later center loads, station policy
    writes, or the strict-jitter switch never change an issued task.  All
    clocks are caller-supplied milliseconds.
    """

    def __init__(self, station, receipts_path):
        if not isinstance(station, Policies):
            raise ValueError('station must be a Policies instance')
        if not isinstance(receipts_path, (str, os.PathLike)):
            raise ValueError('receipts_path must be a filesystem path')
        self.station = station
        self.receipts_path = receipts_path
        with self._receipts(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS relay_attempts ('
                       'window_id TEXT NOT NULL, job_id TEXT NOT NULL, '
                       'attempt_no INTEGER NOT NULL, pool TEXT, '
                       'opened_ms INTEGER NOT NULL, expires_ms INTEGER NOT NULL, '
                       'PRIMARY KEY (window_id, job_id, attempt_no))')
            db.execute('CREATE TABLE IF NOT EXISTS relay_receipts ('
                       'window_id TEXT NOT NULL, job_id TEXT NOT NULL, '
                       'attempt_no INTEGER NOT NULL, result TEXT NOT NULL, '
                       'decided_at_ms INTEGER NOT NULL, '
                       'PRIMARY KEY (window_id, job_id, attempt_no))')
            db.execute('CREATE TABLE IF NOT EXISTS relay_exhausted ('
                       'window_id TEXT NOT NULL, job_id TEXT NOT NULL, '
                       'decided_at_ms INTEGER NOT NULL, '
                       'PRIMARY KEY (window_id, job_id))')

    @contextmanager
    def _receipts(self, *, write=False):
        # Same two-second busy budget as the station connections.  A genuine
        # BUSY/LOCKED surfaces as the original sqlite3.OperationalError; the
        # rolled-back attempt stays claimable and the permit stays valid.
        with closing(sqlite3.connect(self.receipts_path, timeout=2)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    @staticmethod
    def _check_window_id(window_id):
        if not Policies._valid_name(window_id):
            raise ValueError('window_id must be a string of 1 to 128 UTF-8 bytes')

    @staticmethod
    def _check_now(now_ms):
        if not Policies._valid_ms(now_ms):
            raise ValueError('now_ms must be an integer from 0 to 2**53-1')

    def _load_pool_tickets(self, window_id, pool):
        """Issued tickets of one pool with their frozen request data."""
        with self.station._db() as db:
            if db.execute('SELECT 1 FROM launch_windows WHERE window_id=?',
                          (window_id,)).fetchone() is None:
                raise RelayRuntimeError('unknown_window')
            if pool is not None and db.execute(
                    'SELECT 1 FROM launch_pools WHERE window_id=? AND pool=?',
                    (window_id, pool)).fetchone() is None:
                raise ValueError(f'unregistered pool: {pool!r}')
            if pool is None:
                rows = db.execute(
                    'SELECT t.job_id, t.start_ms, j.timeout_seconds, j.retries, '
                    'j.jitter_ms, j.deadline_ms FROM launch_tickets t '
                    'JOIN launch_jobs j ON j.window_id=t.window_id '
                    'AND j.job_id=t.job_id '
                    "WHERE t.window_id=? AND t.phase='bridge' ORDER BY t.job_id",
                    (window_id,)).fetchall()
            else:
                rows = db.execute(
                    'SELECT t.job_id, t.start_ms, j.timeout_seconds, j.retries, '
                    'j.jitter_ms, j.deadline_ms FROM launch_tickets t '
                    'JOIN launch_jobs j ON j.window_id=t.window_id '
                    'AND j.job_id=t.job_id '
                    "WHERE t.window_id=? AND t.phase='future' AND t.pool=? "
                    'ORDER BY t.job_id', (window_id, pool)).fetchall()
        return tuple({'job_id': job_id, 'start_ms': start_ms,
                      'timeout_seconds': timeout_seconds, 'retries': retries,
                      'jitter_ms': jitter_ms, 'deadline_ms': deadline_ms}
                     for job_id, start_ms, timeout_seconds, retries, jitter_ms,
                     deadline_ms in rows)

    @staticmethod
    def _settle_in_flight(db, window_id, pool, now_ms):
        """Return the pool's live permit, deciding any expired one as timeout."""
        rows = db.execute(
            'SELECT a.job_id, a.attempt_no, a.opened_ms, a.expires_ms '
            'FROM relay_attempts a LEFT JOIN relay_receipts r '
            'ON r.window_id=a.window_id AND r.job_id=a.job_id '
            'AND r.attempt_no=a.attempt_no '
            'WHERE a.window_id=? AND a.pool IS ? AND r.attempt_no IS NULL '
            'ORDER BY a.expires_ms', (window_id, pool)).fetchall()
        for job_id, attempt_no, opened_ms, expires_ms in rows:
            if now_ms < expires_ms:
                # Still valid: a replacement worker gets the same permit back.
                return AttemptPermit(window_id, job_id, pool, attempt_no,
                                     opened_ms, expires_ms)
            # Expired without a committed result: decide it at its own expiry
            # instant, then keep looking for a claimable ticket in this call.
            db.execute('INSERT INTO relay_receipts VALUES (?,?,?,?,?)',
                       (window_id, job_id, attempt_no, 'timeout', expires_ms))
        return None

    @staticmethod
    def _record_exhausted(db, window_id, job_id, now_ms):
        db.execute('INSERT OR IGNORE INTO relay_exhausted VALUES (?,?,?)',
                   (window_id, job_id, now_ms))

    def _claim_next(self, db, window_id, pool, tickets, now_ms):
        best = None
        for ticket in tickets:
            job_id = ticket['job_id']
            timeout_ms = ticket['timeout_seconds'] * 1000
            if db.execute('SELECT 1 FROM relay_exhausted WHERE window_id=? '
                          'AND job_id=?', (window_id, job_id)).fetchone():
                continue
            if db.execute("SELECT 1 FROM relay_receipts WHERE window_id=? "
                          "AND job_id=? AND result='delivered'",
                          (window_id, job_id)).fetchone():
                continue
            last = db.execute('SELECT MAX(attempt_no) FROM relay_attempts '
                              'WHERE window_id=? AND job_id=?',
                              (window_id, job_id)).fetchone()[0]
            if last is None:
                claimable_ms, next_no = ticket['start_ms'], 1
            else:
                if last >= 1 + ticket['retries']:
                    self._record_exhausted(db, window_id, job_id, now_ms)
                    continue
                decided = db.execute(
                    'SELECT decided_at_ms FROM relay_receipts '
                    'WHERE window_id=? AND job_id=? AND attempt_no=?',
                    (window_id, job_id, last)).fetchone()
                if decided is None:
                    continue  # in flight; settled above for this pool
                wait = (ticket['jitter_ms'] if ticket['jitter_ms'] is not None
                        else timeout_ms)
                claimable_ms, next_no = decided[0] + wait, last + 1
            if claimable_ms + timeout_ms > ticket['deadline_ms']:
                # Even from its next claimable time the job can never run a
                # full timeout inside the request deadline again.
                self._record_exhausted(db, window_id, job_id, now_ms)
                continue
            if claimable_ms > now_ms:
                continue  # scheduled or waiting out its retry pause
            if now_ms + timeout_ms > ticket['deadline_ms']:
                # It could have made its deadline, but the caller showed up
                # too late to run a full timeout from now.
                self._record_exhausted(db, window_id, job_id, now_ms)
                continue
            key = (claimable_ms, job_id)
            if best is None or key < best[0]:
                best = (key, next_no, timeout_ms)
        if best is None:
            return None
        (_claimable, job_id), next_no, timeout_ms = best
        db.execute('INSERT INTO relay_attempts VALUES (?,?,?,?,?,?)',
                   (window_id, job_id, next_no, pool, now_ms,
                    now_ms + timeout_ms))
        return AttemptPermit(window_id, job_id, pool, next_no, now_ms,
                             now_ms + timeout_ms)

    def poll_attempt(self, window_id, pool, now_ms):
        """Claim the next attempt for one pool, or return ``None`` when idle.

        ``pool=None`` selects bridge tickets; a pool name selects that pool's
        revealed tickets.  A still-valid unreported attempt is handed back
        unchanged to a replacement worker; an expired unreported one is first
        decided as ``timeout`` at its expiry instant.  Otherwise the ticket
        with the smallest ``(claimable_ms, job_id)`` that can still run a
        full timeout before its request deadline is opened at ``now_ms``.
        """
        self._check_window_id(window_id)
        if pool is not None and not Policies._valid_name(pool):
            raise ValueError('pool must be None or a registered pool name')
        self._check_now(now_ms)
        tickets = self._load_pool_tickets(window_id, pool)
        with self._receipts(write=True) as db:
            permit = self._settle_in_flight(db, window_id, pool, now_ms)
            if permit is not None:
                return permit
            return self._claim_next(db, window_id, pool, tickets, now_ms)

    def finish_attempt(self, permit, now_ms, result, *, after_target_commit=None):
        """Record a worker report for a claimed permit.

        ``result`` is ``delivered`` or ``retryable``; the actually recorded
        result string is returned.  A new report is accepted only inside
        ``[permit.opened_ms, permit.expires_ms)``.  Replaying the same permit
        with the same result returns the recorded result and keeps the first
        result time; a different result for a decided permit raises
        ``RelayRuntimeError('result_conflict')``, and a permit already
        decided as ``timeout`` raises ``RelayRuntimeError('attempt_expired')``.
        ``after_target_commit`` runs once, after the receipts commit and
        before returning, only when this call newly records a result.
        """
        if not isinstance(permit, AttemptPermit):
            raise ValueError('permit must be an AttemptPermit from poll_attempt')
        self._check_window_id(permit.window_id)
        if not Policies._valid_name(permit.job_id):
            raise ValueError('permit.job_id must be a string of 1 to 128 UTF-8 bytes')
        if permit.pool is not None and not Policies._valid_name(permit.pool):
            raise ValueError('permit.pool must be None or a valid pool name')
        if (type(permit.attempt_no) is not int
                or not 1 <= permit.attempt_no <= _MAX_ATTEMPT_RESULTS):
            raise ValueError('permit.attempt_no must be an integer from 1 to 101')
        if (not Policies._valid_ms(permit.opened_ms)
                or not Policies._valid_ms(permit.expires_ms)):
            raise ValueError('permit times must be integers from 0 to 2**53-1')
        self._check_now(now_ms)
        if result not in ('delivered', 'retryable'):
            raise ValueError('result must be "delivered" or "retryable"')
        if after_target_commit is not None and not callable(after_target_commit):
            raise ValueError('after_target_commit must be callable')
        committed = False
        with self._receipts(write=True) as db:
            attempt = db.execute(
                'SELECT pool, opened_ms, expires_ms FROM relay_attempts '
                'WHERE window_id=? AND job_id=? AND attempt_no=?',
                (permit.window_id, permit.job_id, permit.attempt_no)).fetchone()
            if (attempt is None or attempt[0] != permit.pool
                    or attempt[1] != permit.opened_ms
                    or attempt[2] != permit.expires_ms):
                raise RelayRuntimeError('invalid_permit')
            receipt = db.execute(
                'SELECT result FROM relay_receipts '
                'WHERE window_id=? AND job_id=? AND attempt_no=?',
                (permit.window_id, permit.job_id, permit.attempt_no)).fetchone()
            if receipt is not None:
                if receipt[0] == 'timeout':
                    raise RelayRuntimeError('attempt_expired')
                if receipt[0] == result:
                    # Replay of a recorded report: original result stands, no
                    # new commit, no hook, no effect on later permits.
                    return result
                raise RelayRuntimeError('result_conflict')
            if now_ms < permit.opened_ms:
                raise ValueError('report time precedes the permit open time')
            if now_ms >= permit.expires_ms:
                raise RelayRuntimeError('attempt_expired')
            db.execute('INSERT INTO relay_receipts VALUES (?,?,?,?,?)',
                       (permit.window_id, permit.job_id, permit.attempt_no,
                        result, now_ms))
            committed = True
        if committed and after_target_commit is not None:
            # The receipt is already committed, so another process can read
            # it (and keep claiming) while this hook runs.
            after_target_commit()
        return result

    def delivery_state(self, window_id, job_id):
        """Return ``(state, attempts_started)`` for one ticketed job.

        ``state`` is ``scheduled``, ``in_flight``, ``retry_wait``,
        ``delivered``, or ``exhausted``.  Only committed receipts and
        decisions made while claiming are reflected; the query itself never
        advances time.
        """
        self._check_window_id(window_id)
        if not Policies._valid_name(job_id):
            raise ValueError('job_id must be a string of 1 to 128 UTF-8 bytes')
        with self.station._db() as db:
            if db.execute('SELECT 1 FROM launch_windows WHERE window_id=?',
                          (window_id,)).fetchone() is None:
                raise RelayRuntimeError('unknown_window')
            ticket = db.execute(
                'SELECT j.timeout_seconds, j.retries, j.jitter_ms, j.deadline_ms '
                'FROM launch_tickets t '
                'JOIN launch_jobs j ON j.window_id=t.window_id AND j.job_id=t.job_id '
                'WHERE t.window_id=? AND t.job_id=?', (window_id, job_id)).fetchone()
            if ticket is None:
                raise RelayRuntimeError('ticket_unavailable')
        timeout_seconds, retries, jitter_ms, deadline_ms = ticket
        with self._receipts() as db:
            attempts = [row[0] for row in db.execute(
                'SELECT attempt_no FROM relay_attempts '
                'WHERE window_id=? AND job_id=? ORDER BY attempt_no',
                (window_id, job_id))]
            receipts = {attempt_no: (result, decided_at)
                        for attempt_no, result, decided_at in db.execute(
                            'SELECT attempt_no, result, decided_at_ms '
                            'FROM relay_receipts WHERE window_id=? AND job_id=?',
                            (window_id, job_id))}
            exhausted = db.execute(
                'SELECT 1 FROM relay_exhausted WHERE window_id=? AND job_id=?',
                (window_id, job_id)).fetchone() is not None
        started = len(attempts)
        if any(result == 'delivered' for result, _ in receipts.values()):
            return ('delivered', started)
        if exhausted:
            return ('exhausted', started)
        if not attempts:
            return ('scheduled', 0)
        last_receipt = receipts.get(attempts[-1])
        if last_receipt is None:
            return ('in_flight', started)
        if started >= 1 + retries:
            return ('exhausted', started)
        wait = jitter_ms if jitter_ms is not None else timeout_seconds * 1000
        if last_receipt[1] + wait + timeout_seconds * 1000 > deadline_ms:
            return ('exhausted', started)
        return ('retry_wait', started)

