import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from compat_store import (CurrentPolicy, IncompatiblePolicy, LegacyPolicy,
                          MigrationNotReady, Policies)
from migration_fixtures import ClientProcess, ensure_fixtures, wal_bytes

FIXTURE_ROOT = Path(__file__).with_name('_migration_fixtures')
ORIGINAL_DIR, CURRENT_DIR = ensure_fixtures(FIXTURE_ROOT)


def raw_rows(path):
    with sqlite3.connect(path) as db:
        return db.execute('SELECT service,timeout_seconds,retries,jitter_ms FROM policies '
                          'ORDER BY service').fetchall()


def sqlite_error(path, sql, args=()):
    with sqlite3.connect(path, timeout=0) as db:
        try:
            db.execute(sql, args)
        except sqlite3.IntegrityError as exc:
            return str(exc)
    raise AssertionError('expected sqlite3.IntegrityError')


class MigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = TemporaryDirectory()
        cls.root = Path(cls.tmp.name)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def path(self, name):
        return self.root / name

    def new_db(self, name):
        path = self.path(name)
        wal = Path(str(path) + '-wal')
        for stale in (path, wal):
            if stale.exists():
                stale.unlink()
        return Policies(path)

    def test_prepare_and_activate_across_live_legacy_process(self):
        path = self.path('scenario.db')
        policies = self.new_db('scenario.db')
        policies.write_legacy('default', LegacyPolicy(5, 1))
        policies.write_current('explicit_zero', CurrentPolicy(5, 2, 0))
        policies.write_current('non_zero', CurrentPolicy(5, 3, 1200))
        policies.write_current('clear_me', CurrentPolicy(5, 3, 800))

        old = ClientProcess(ORIGINAL_DIR, path)
        try:
            # A reused original instance cannot switch before readiness.
            with self.assertRaises(MigrationNotReady):
                policies.activate_strict_jitter()
            self.assertEqual(old.call(op='read_current', service='default')['value'],
                             repr(CurrentPolicy(5, 1, None)))
            self.assertEqual(old.call(op='read_current', service='explicit_zero')['value'],
                             repr(CurrentPolicy(5, 2, 0)))
            self.assertEqual(old.call(op='read_current', service='non_zero')['value'],
                             repr(CurrentPolicy(5, 3, 1200)))

            with self.assertRaises(ValueError):
                policies.prepare_strict_jitter(0)
            with self.assertRaises(ValueError):
                policies.prepare_strict_jitter(513)

            # Cross-process resume: alternating instances (and a separate
            # upgraded process) share the persisted cursor.
            other = Policies(path)
            upgraded = ClientProcess(CURRENT_DIR, path)
            try:
                self.assertFalse(policies.prepare_strict_jitter(1))
                self.assertFalse(other.prepare_strict_jitter(1))
                self.assertEqual(upgraded.call(op='prepare', max_rows=1)['value'], False)
                self.assertTrue(policies.prepare_strict_jitter(17))
                self.assertEqual(upgraded.call(op='prepare', max_rows=1)['value'], True)
            finally:
                upgraded.close()

            # Last writes after readiness participate in activation.
            self.assertEqual(old.call(op='write_legacy', service='late_legacy',
                                      args=[5, 4])['ok'], True)
            self.assertEqual(old.call(op='write_legacy', service='non_zero',
                                      args=[9, 5])['ok'], True)
            current = Policies(path)
            current.write_current('clear_me', CurrentPolicy(9, 5, None))
            current.write_current('late_current', CurrentPolicy(5, 1, None))
            self.assertTrue(policies.prepare_strict_jitter(4))

            # A timeout shorter than the persisted jitter is still refused
            # while the compatibility contract is live, and leaves data intact.
            snapshot = raw_rows(path)
            with self.assertRaises(IncompatiblePolicy) as caught:
                policies.write_legacy('non_zero', LegacyPolicy(1, 2))
            self.assertEqual(str(caught.exception), 'timeout is below persisted jitter')
            self.assertEqual(raw_rows(path), snapshot)

            # Compatibility reads stay on the old two-field contract.
            self.assertEqual(old.call(op='read_current', service='default')['value'],
                             repr(CurrentPolicy(5, 1, None)))
            self.assertEqual(old.call(op='read_current', service='explicit_zero')['value'],
                             repr(CurrentPolicy(5, 2, 0)))
            self.assertEqual(old.call(op='read_current', service='non_zero')['value'],
                             repr(CurrentPolicy(9, 5, 1200)))
            self.assertEqual(old.call(op='read_current', service='late_legacy')['value'],
                             repr(CurrentPolicy(5, 4, None)))
            self.assertEqual(old.call(op='read_current', service='clear_me')['value'],
                             repr(CurrentPolicy(9, 5, None)))
            self.assertEqual(old.call(op='read_legacy', service='non_zero')['value'],
                             repr(LegacyPolicy(9, 5)))

            self.assertTrue(policies.activate_strict_jitter())
            self.assertTrue(current.activate_strict_jitter())

            # An already-created new instance honours the committed phase.
            self.assertEqual(current.read_current('default'), CurrentPolicy(5, 1, 0))
            self.assertEqual(current.read_current('explicit_zero'), CurrentPolicy(5, 2, 0))
            self.assertEqual(current.read_current('non_zero'), CurrentPolicy(9, 5, 1200))
            self.assertEqual(current.read_current('late_legacy'), CurrentPolicy(5, 4, 0))
            self.assertEqual(current.read_current('clear_me'), CurrentPolicy(9, 5, 0))
            self.assertEqual(current.read_current('late_current'), CurrentPolicy(5, 1, 0))
            self.assertEqual(current.read_legacy('non_zero'), LegacyPolicy(9, 5))

            # Old reads still work against the strict data.
            self.assertEqual(old.call(op='read_current', service='default')['value'],
                             repr(CurrentPolicy(5, 1, 0)))
            self.assertEqual(old.call(op='read_legacy', service='default')['value'],
                             repr(LegacyPolicy(5, 1)))

            # Original writers are rejected inside SQLite even when the timeout
            # comfortably covers an existing jitter.
            rejected = old.call(op='write_legacy', service='non_zero', args=[9, 9])
            self.assertEqual(rejected['error'], 'IntegrityError')
            self.assertEqual(rejected['message'], 'strict_jitter_required')
            rejected_new = old.call(op='write_legacy', service='brand_new', args=[9, 9])
            self.assertEqual(rejected_new['error'], 'IntegrityError')
            self.assertEqual(rejected_new['message'], 'strict_jitter_required')
            self.assertNotIn('brand_new', [row[0] for row in raw_rows(path)])
            before_rejection = raw_rows(path)
            self.assertEqual(current.read_current('non_zero'), CurrentPolicy(9, 5, 1200))

            # The old writer left the rejected row untouched.
            self.assertEqual(raw_rows(path), before_rejection)

            # New API rejects legacy writes and explicit NULL, but accepts ints.
            with self.assertRaises(IncompatiblePolicy) as caught:
                current.write_legacy('non_zero', LegacyPolicy(9, 9))
            self.assertEqual(str(caught.exception), 'strict_jitter_required')
            # A short timeout also reports the migration marker in this phase,
            # rather than the old jitter-vs-timeout message.
            with self.assertRaises(IncompatiblePolicy) as caught:
                current.write_legacy('non_zero', LegacyPolicy(1, 2))
            self.assertEqual(str(caught.exception), 'strict_jitter_required')
            with self.assertRaises(IncompatiblePolicy) as caught:
                current.write_current('non_zero', CurrentPolicy(9, 9, None))
            self.assertEqual(str(caught.exception), 'strict_jitter_required')
            self.assertEqual(raw_rows(path), before_rejection)
            current.write_current('non_zero', CurrentPolicy(9, 9, 8000))
            self.assertEqual(current.read_current('non_zero'), CurrentPolicy(9, 9, 8000))

            # Direct NULL updates and NULL rows are rejected by SQLite itself.
            self.assertEqual(sqlite_error(
                path, 'UPDATE policies SET jitter_ms=NULL WHERE service=?', ('non_zero',)),
                'strict_jitter_required')
            self.assertEqual(sqlite_error(
                path, 'INSERT INTO policies VALUES (?,?,?,NULL)', ('direct_null', 3, 1)),
                'strict_jitter_required')

            # Operations are idempotent after activation.
            self.assertTrue(current.activate_strict_jitter())
            self.assertTrue(current.prepare_strict_jitter(2))
            self.assertTrue(Policies(path).prepare_strict_jitter(2))

            rows = raw_rows(path)
            self.assertEqual(len(rows), 6)
            self.assertTrue(all(row[3] is not None for row in rows))
        finally:
            old.close()

    def test_activation_fails_while_another_process_holds_writer(self):
        path = self.path('locked.db')
        policies = self.new_db('locked.db')
        policies.write_legacy('default', LegacyPolicy(4, 1))
        policies.write_current('non_zero', CurrentPolicy(4, 1, 1500))
        self.assertTrue(policies.prepare_strict_jitter(10))
        # A separate upgraded process attempts the switch.  Open it before the
        # lock is taken so that only the activation attempt itself is blocked.
        switcher = ClientProcess(CURRENT_DIR, path)

        holder = ClientProcess(ORIGINAL_DIR, path)
        try:
            self.assertTrue(holder.call_with_hold().get('holding'))
            failure = switcher.call(op='activate')
            self.assertFalse(failure['ok'])
            self.assertEqual(failure['error'], 'OperationalError')
            self.assertIn('locked', failure['message'].lower())
            self.assertTrue(holder.release()['released'])

            # A failed switch leaves the compatibility values and readiness
            # intact, and new connections still accept compatible writes.
            self.assertEqual(Policies(path).read_current('default'), CurrentPolicy(4, 1, None))
            self.assertEqual(Policies(path).read_current('non_zero'), CurrentPolicy(4, 1, 1500))
            self.assertTrue(holder.call(op='write_legacy', service='default', args=[5, 2])['ok'])
            self.assertTrue(policies.prepare_strict_jitter(1))
            self.assertNotEqual(Policies(path).read_current('default'),
                                CurrentPolicy(5, 2, 0))

            # The same process and instance can retry after the lock is gone.
            self.assertTrue(switcher.call(op='activate')['value'])
            self.assertEqual(Policies(path).read_current('default'), CurrentPolicy(5, 2, 0))
            self.assertEqual(Policies(path).read_current('non_zero'), CurrentPolicy(4, 1, 1500))

            # The still-running original client is now rejected in SQLite.
            rejected = holder.call(op='write_legacy', service='late', args=[6, 3])
            self.assertEqual(rejected['error'], 'IntegrityError')
            self.assertEqual(rejected['message'], 'strict_jitter_required')
            self.assertIsNone(Policies(path).read_current('late'))
            switcher.close()
        finally:
            holder.close()

    def test_reads_on_both_sides_of_switch_are_consistent(self):
        path = self.path('snapshot.db')
        policies = self.new_db('snapshot.db')
        with sqlite3.connect(path) as db:
            db.execute('PRAGMA journal_mode=WAL')
        policies.write_legacy('unset', LegacyPolicy(4, 1))
        policies.write_current('explicit', CurrentPolicy(4, 2, 0))
        policies.write_current('non_zero', CurrentPolicy(4, 3, 1500))
        self.assertTrue(policies.prepare_strict_jitter(3))

        reader = sqlite3.connect(path)
        reader.execute('BEGIN')
        pre = reader.execute('SELECT service,timeout_seconds,retries,jitter_ms FROM policies '
                             'ORDER BY service').fetchall()
        self.assertEqual(pre, [('explicit', 4, 2, 0), ('non_zero', 4, 3, 1500),
                               ('unset', 4, 1, None)])
        self.assertTrue(policies.activate_strict_jitter())

        # The read transaction holds a pre-switch snapshot.
        self.assertEqual(reader.execute('SELECT service,timeout_seconds,retries,jitter_ms '
                                        'FROM policies ORDER BY service').fetchall(), pre)
        self.assertEqual(reader.execute('SELECT * FROM policies_migration').fetchone(),
                         (1, 0, 1, 3))
        reader.rollback()
        reader.close()

        # A transaction begun after the commit sees the strict phase.
        reader = sqlite3.connect(path)
        reader.execute('BEGIN')
        post = reader.execute('SELECT service,timeout_seconds,retries,jitter_ms '
                              'FROM policies ORDER BY service').fetchall()
        self.assertEqual(post, [('explicit', 4, 2, 0), ('non_zero', 4, 3, 1500),
                                ('unset', 4, 1, 0)])
        self.assertEqual(reader.execute('SELECT * FROM policies_migration').fetchone(),
                         (1, 1, 1, 3))
        reader.rollback()
        reader.close()

    def test_switch_wal_budget_after_cleared_wal(self):
        path = self.path('budget.db')
        policies = self.new_db('budget.db')
        with sqlite3.connect(path) as db:
            db.execute('PRAGMA journal_mode=WAL')
            for i in range(24000):
                jitter = 250 if i < 5 else None
                db.execute('INSERT INTO policies VALUES (?,?,?,?)',
                           (f'production-{i:05d}', 2, i % 101, jitter))
            db.commit()
        while not policies.prepare_strict_jitter(512):
            pass
        self.assertTrue(policies.prepare_strict_jitter(1))
        # Last writes after readiness that must participate in activation:
        # a new legacy service, a legacy update preserving jitter, an explicit
        # clear of a service that had a nonzero jitter, and a new default row.
        policies.write_legacy('last-legacy', LegacyPolicy(6, 2))
        policies.write_legacy('production-00001', LegacyPolicy(6, 2))
        policies.write_current('production-00000', CurrentPolicy(6, 2, None))
        policies.write_current('last-current', CurrentPolicy(6, 2, None))
        self.assertEqual(policies.read_current('production-00000'), CurrentPolicy(6, 2, None))
        self.assertEqual(policies.read_current('production-00001'), CurrentPolicy(6, 2, 250))

        # Open the switching process before clearing the WAL; only the
        # activation commit is measured.
        switched = Policies(path)
        # Checkpoint the WAL and keep an independent connection open, holding
        # a read snapshot, while measuring the switch itself.
        meter = sqlite3.connect(path)
        meter.execute('PRAGMA journal_mode=WAL')
        meter.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        meter.execute('BEGIN')
        meter.execute('SELECT 1 FROM policies LIMIT 1')
        before = wal_bytes(path)
        self.assertTrue(switched.activate_strict_jitter())
        after = wal_bytes(path)
        growth = after - before
        self.assertLessEqual(growth, 128 * 1024, f'activation grew WAL by {growth} bytes')
        meter.rollback()
        meter.close()

        rows = raw_rows(path)
        self.assertEqual(len(rows), 24002)
        self.assertTrue(all(row[3] is not None for row in rows))
        self.assertEqual(sum(row[3] is None for row in rows), 0)
        self.assertEqual(switched.read_current('last-legacy'), CurrentPolicy(6, 2, 0))
        self.assertEqual(switched.read_current('production-00000'), CurrentPolicy(6, 2, 0))
        self.assertEqual(switched.read_current('production-00001'), CurrentPolicy(6, 2, 250))
        self.assertEqual(switched.read_current('last-current'), CurrentPolicy(6, 2, 0))

    def test_small_database_compatibility_scenarios(self):
        path = self.path('small.db')
        policies = self.new_db('small.db')
        with sqlite3.connect(path) as db:
            db.execute('PRAGMA journal_mode=WAL')
        policies.write_current('probe', CurrentPolicy(3, 0, 2500))
        with self.assertRaises(IncompatiblePolicy):
            policies.write_legacy('probe', LegacyPolicy(1, 10))
        policies.write_current('probe', CurrentPolicy(3, 0, None))
        policies.write_legacy('probe', LegacyPolicy(1, 10))
        self.assertEqual(policies.read_current('probe'), CurrentPolicy(1, 10, None))
        self.assertTrue(policies.prepare_strict_jitter(1))
        self.assertTrue(policies.activate_strict_jitter())
        self.assertEqual(policies.read_current('probe'), CurrentPolicy(1, 10, 0))
        with self.assertRaises(IncompatiblePolicy):
            policies.write_legacy('probe', LegacyPolicy(1, 10))
        policies.write_current('probe', CurrentPolicy(1, 10, 900))

    def test_capacity_and_boundaries(self):
        path = self.path('capacity.db')
        policies = self.new_db('capacity.db')
        with sqlite3.connect(path) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.executemany('INSERT INTO policies VALUES (?,?,?,?)',
                           ((f'service-{i:05d}', 2, i % 101, 250 if i < 3 else None)
                            for i in range(32768)))
            db.commit()
        batches = 0
        while not policies.prepare_strict_jitter(512):
            batches += 1
            self.assertLess(batches, 65)
        self.assertTrue(policies.activate_strict_jitter())
        self.assertEqual(len(raw_rows(path)), 32768)

        # The documented integer bounds still apply in the strict phase.
        policies.write_current('bounds', CurrentPolicy(3600, 100, 3600 * 1000))
        self.assertEqual(policies.read_current('bounds'), CurrentPolicy(3600, 100, 3600 * 1000))
        policies.write_current('bounds', CurrentPolicy(1, 0, 0))
        self.assertEqual(policies.read_current('bounds'), CurrentPolicy(1, 0, 0))
        for bad in (CurrentPolicy(0, 0, 0), CurrentPolicy(3601, 0, 0),
                    CurrentPolicy(1, 101, 0), CurrentPolicy(1, 0, 1001)):
            with self.assertRaises(ValueError):
                policies.write_current('bounds', bad)


if __name__ == '__main__':
    unittest.main()
