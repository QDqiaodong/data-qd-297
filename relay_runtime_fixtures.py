"""Shared child-process fixtures for the relay runtime tests and demo.

Both child scripts are intentionally tiny: the parent passes every parameter
on the command line, signals through marker files, and kills the child when
the scenario is done.
"""
import os
import subprocess
import sys
import time
from pathlib import Path

PROJECT = Path(__file__).resolve().parent

# Child: report one permit result.  The commit hook writes the marker file
# and then blocks forever, so the parent can verify the already-committed
# receipt (and keep claiming) before actually killing the worker process.
BLOCKING_REPORTER = '''\
import sys
import time

sys.path.insert(0, sys.argv[1])
from compat_store import AttemptPermit, Policies, RelayRuntime

(_project, station, receipts, marker, window_id, job_id, pool, attempt_no,
 opened_ms, expires_ms, now_ms, result) = sys.argv[1:13]
permit = AttemptPermit(window_id, job_id, pool or None, int(attempt_no),
                       int(opened_ms), int(expires_ms))
runtime = RelayRuntime(Policies(station), receipts)


def hook():
    with open(marker, "w") as fh:
        fh.write("committed")
    while True:
        time.sleep(3600)


runtime.finish_attempt(permit, int(now_ms), result, after_target_commit=hook)
'''

# Child: hold a real write transaction on a database file until the release
# marker appears, then roll back so the held writes never persist.
LOCK_HOLDER = '''\
import os
import sqlite3
import sys
import time

path, ready_marker, release_marker = sys.argv[1:4]
db = sqlite3.connect(path, timeout=2)
db.execute("BEGIN IMMEDIATE")
db.execute("CREATE TABLE IF NOT EXISTS lock_holder (id INTEGER)")
with open(ready_marker, "w") as fh:
    fh.write("holding")
while not os.path.exists(release_marker):
    time.sleep(0.02)
db.rollback()
db.close()
'''


def spawn(script, *args):
    return subprocess.Popen([sys.executable, '-B', '-c', script]
                            + [str(arg) for arg in args],
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                            text=True)


def wait_for_marker(path, proc, timeout=10.0):
    """Wait until the child's marker file exists; fail with its stderr."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(path):
            return
        if proc.poll() is not None:
            raise RuntimeError(f'child exited early: {proc.stderr.read()}')
        time.sleep(0.02)
    proc.kill()
    proc.wait()
    raise RuntimeError(f'timed out waiting for {path}: {proc.stderr.read()}')


def stop(proc):
    if proc.poll() is None:
        proc.kill()
    proc.wait()
    if proc.stderr is not None:
        proc.stderr.close()
