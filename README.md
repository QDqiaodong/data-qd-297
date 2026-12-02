# Dual-version retry policy storage

Hosts running an older policy client use `read_legacy` and `write_legacy` for timeout and retry count. Upgraded hosts use `read_current` and `write_current` for the same fields plus optional jitter. Both versions share a SQLite file. The old client can change the original fields while preserving stored jitter. If a proposed timeout is below the current jitter, the write is rejected and the stored policy stays intact. A current client can explicitly clear the jitter, allowing a shorter legacy timeout again.

Timeouts are whole seconds from 1 to 3,600, retry counts range from 0 to 100, and jitter is a nonnegative millisecond value bounded by the timeout. The API assumes a shared local SQLite database on a supported filesystem. Clients use the version-specific API for writes. The baseline supports coexistence between these contracts but has no migration or retirement mechanism for clients. The upgraded client adds an explicit two-phase migration from optional to required jitter; see below.

## Run locally

Python 3.9+ with SQLite 3.24+ and the standard library. The demo uses synthetic relay settings and runs the old client as a separate Python process.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest discover -v
.venv/bin/python -B demo.py
```

Expected demonstration output:

```text
legacy_timeout=4 retries=4 jitter_ms=2200 incompatible_write=rejected
```

## Migrating to required jitter

The upgraded `Policies` class can retire the nullable-jitter contract without
stopping old clients. The table starts compatible, so ordinary reads and writes
need not touch the migration API. When you are ready:

1. Call `prepare_strict_jitter(max_rows)` on any upgraded client. `max_rows`
   is between 1 and 512. Each call copies the next batch of services into the
   strict shadow table and returns `True` once the whole table has been
   scanned. Preparation is resumable: any upgraded client shares the same
   persisted cursor, and repeated preparation after readiness returns `True`.
2. Keep running the old and new clients. Their writes are mirrored into the
   shadow table, so the last write before the switch is included automatically.
3. Call `activate_strict_jitter()`. This is one SQLite write transaction that
   swaps the two tables and installs strict triggers. It fails with
   `MigrationNotReady` if preparation is incomplete, and with a SQLite
   `OperationalError` (`database is locked`) if another process holds the write
   lock past the two-second timeout. The database is unchanged after a failure;
   retry the switch later.

The example below prepares in batches, switches, retries a lock conflict, and
shows what strict-phase rejections mean.

```python
import sqlite3
from compat_store import CurrentPolicy, Policies

policies = Policies('policies.db')
policies.write_current('relay', CurrentPolicy(5, 2, None))  # unconfigured jitter

# Phase 1: prepare incrementally until the whole table has been mirrored.
while not policies.prepare_strict_jitter(max_rows=256):
    pass

# Phase 2: switch. A lock conflict leaves the database unchanged; retry.
try:
    policies.activate_strict_jitter()
except sqlite3.OperationalError as exc:
    if 'locked' not in str(exc).lower():
        raise
    policies.activate_strict_jitter()

# The optional None is now the explicit stored value 0; explicit values survive.
print(policies.read_current('relay'))  # CurrentPolicy(5, 2, 0)
```

After the switch, a still-running original client whose write used to be legal
is rejected by SQLite with `sqlite3.IntegrityError('strict_jitter_required')`.
The upgraded `write_legacy` and any `write_current` carrying `jitter_ms=None`
raise `IncompatiblePolicy('strict_jitter_required')`. A rejected write inserts
no row and leaves the stored row untouched. Legal strict-phase writes supply an
integer jitter, including an explicit `0`; the nullable state no longer exists,
so there is nothing left to clear.

## Freezing a batch for a substation

Reading policies one by one can mix values from different center writes into a
single relay batch. Instead, the center freezes one committed view with
`start_policy_snapshot()` and the substation pages through it with
`read_policy_snapshot(snapshot_id, after=None, limit=256)` — services in
ascending name order, `after` exclusive, an empty list past the end. The
frozen copy lives in `<db>.snapshots.db` next to the source database, so
paging survives process restarts, source writes, WAL checkpoints, and the
strict-jitter switch, and `None` versus `0` jitter stays distinct. One
snapshot is open at a time; `release_policy_snapshot(snapshot_id)` frees it
(releasing is idempotent) and the next start hands out a new ID.

`station.apply_policy_snapshot(source, snapshot_id, limits)` loads the frozen
values for the services named in `limits`, but only if every one of them fits
the station's waiting budget. A service reserves
`(1 + retries) * timeout_seconds * 1000` plus one wait per retry; the wait is
capped by `jitter_ms`, or by a whole timeout when the frozen jitter is `None`.
A reservation equal to the budget may load. A strict-phase station also
rejects any frozen `None`. Failures raise `PolicySnapshotRejected` with
`service` and `reason` attributes (`missing_service`,
`target_requires_jitter`, `budget_exceeded`) and leave the target unchanged,
so the same snapshot can be retried after adjusting budgets.

```python
from compat_store import (CurrentPolicy, Policies, PolicySnapshotError,
                          PolicySnapshotRejected)

center = Policies('center.db')    # central policy library
station = Policies('station.db')  # the substation's own database

center.write_current('relay', CurrentPolicy(2, 1, 250))
snapshot_id = center.start_policy_snapshot()  # freeze one committed view

# Pages are stable: a slow substation can pause between them, and a restarted
# process resumes with the same ID and the same rows.
page = center.read_policy_snapshot(snapshot_id, limit=256)
batch = []
while page:
    batch.extend(page)
    page = center.read_policy_snapshot(snapshot_id, after=page[-1][0], limit=256)

# relay reserves (1 + 1) * 2000 + 1 * 250 = 4250 ms.
try:
    station.apply_policy_snapshot(center, snapshot_id, {'relay': 4000})
except PolicySnapshotRejected as exc:
    assert (exc.service, exc.reason) == ('relay', 'budget_exceeded')
    # Nothing was loaded. Raise the budget (or drop services) and retry the
    # same snapshot; a reservation equal to the budget may load.
    print('loaded:', station.apply_policy_snapshot(center, snapshot_id,
                                                   {'relay': 4250}))  # 1

center.release_policy_snapshot(snapshot_id)
try:
    center.read_policy_snapshot(snapshot_id)
except PolicySnapshotError:
    print('snapshot released')  # released IDs can no longer be read
```
