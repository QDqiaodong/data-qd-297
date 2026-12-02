# Dual-version retry policy storage

Hosts running an older policy client use `read_legacy` and `write_legacy` for timeout and retry count. Upgraded hosts use `read_current` and `write_current` for the same fields plus optional jitter. Both versions share a SQLite file. The old client can change the original fields while preserving stored jitter. If a proposed timeout is below the current jitter, the write is rejected and the stored policy stays intact. A current client can explicitly clear the jitter, allowing a shorter legacy timeout again.

Timeouts are whole seconds from 1 to 3,600, retry counts range from 0 to 100, and jitter is a nonnegative millisecond value bounded by the timeout. The API assumes a shared local SQLite database on a supported filesystem. Clients use the version-specific API for writes. The baseline supports coexistence between these contracts but has no migration or retirement mechanism for clients.

## Run locally

Python 3.9+ with SQLite 3.24+ and the standard library. The demo uses synthetic relay settings and runs the old client as a separate Python process.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output:

```text
legacy_timeout=4 retries=4 jitter_ms=2200 incompatible_write=rejected
```
