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
