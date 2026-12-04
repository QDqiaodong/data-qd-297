"""Child-process fixtures for the RelayIncident isolation acceptance tests.

The management child is deliberately tiny: the parent writes a JSON request
file, the child drives the real ``RelayIncident`` API against the shared
control SQLite file and writes a JSON result file, then exits.  Marker files
and the existing lock-holder script provide deterministic handshakes between
processes.
"""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

PROJECT = Path(__file__).resolve().parent

# Child: run one management action in a fresh process.  Request JSON:
#   {"op": "isolate", "revision": 1, "targets": [["north", "relay"], ...]}
#   {"op": "advance"}
# Result JSON is always written, with either {"ok": true, "state",
# "guarded": [[station, pool-or-null], ...]} or {"ok": false, "reason"}.
MGMT_ISOLATION = r'''
import json
import sys

sys.path.insert(0, sys.argv[1])
from compat_store import RelayIncident, RelayIncidentError

_project, control_path, request_path, result_path = sys.argv[1:5]
with open(request_path, encoding="utf-8") as fh:
    request = json.load(fh)
incident = RelayIncident(control_path)
try:
    if request["op"] == "isolate":
        targets = [(station, pool) for station, pool in request["targets"]]
        state, guarded = incident.isolate(int(request["revision"]), targets)
    elif request["op"] == "advance":
        state, guarded = incident.advance_isolation()
    else:
        raise ValueError("unknown management op: %r" % (request["op"],))
    result = {"ok": True, "state": state,
              "guarded": [[station, pool] for station, pool in guarded]}
except RelayIncidentError as exc:
    result = {"ok": False, "reason": exc.reason}
except Exception as exc:  # noqa: BLE001 - reported back to the parent
    result = {"ok": False, "error": type(exc).__name__ + ": " + str(exc)}
with open(result_path, "w", encoding="utf-8") as fh:
    json.dump(result, fh, ensure_ascii=False)
'''


def spawn_mgmt(control_path, request, root, name):
    """Spawn the management child for ``request``; return (proc, result_path)."""
    request_path = Path(root) / f'{name}-request.json'
    result_path = Path(root) / f'{name}-result.json'
    with open(request_path, 'w', encoding='utf-8') as fh:
        json.dump(request, fh, ensure_ascii=False)
    proc = subprocess.Popen(
        [sys.executable, '-B', '-c', MGMT_ISOLATION, str(PROJECT),
         str(control_path), str(request_path), str(result_path)],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    return proc, result_path


def wait_for_result(result_path, proc, timeout=20.0):
    """Wait for the management child's JSON result; fail with its stderr."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(result_path):
            try:
                with open(result_path, encoding='utf-8') as fh:
                    return json.load(fh)
            except json.JSONDecodeError:
                pass
        if proc.poll() is not None:
            err = proc.stderr.read() if proc.stderr is not None else ''
            # The result file may have been written just as the process exited.
            if os.path.exists(result_path):
                with open(result_path, encoding='utf-8') as fh:
                    return json.load(fh)
            raise RuntimeError(f'management child exited without result: {err}')
        time.sleep(0.02)
    proc.kill()
    proc.wait()
    raise RuntimeError(f'timed out waiting for management result {result_path}')


def run_management(control_path, request, root, name):
    proc, result_path = spawn_mgmt(control_path, request, root, name)
    try:
        return wait_for_result(result_path, proc)
    finally:
        if proc.poll() is None:
            proc.wait(timeout=10)
        if proc.stderr is not None:
            proc.stderr.close()


def wait_proc_exit(proc, timeout=10.0):
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
