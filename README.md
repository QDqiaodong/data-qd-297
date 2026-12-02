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
