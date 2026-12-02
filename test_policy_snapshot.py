import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from compat_store import (BUDGET_EXCEEDED, MISSING_SERVICE, SNAPSHOT_UNAVAILABLE,
                          TARGET_REQUIRES_JITTER, CurrentPolicy, Policies,
                          PolicySnapshotError, PolicySnapshotRejected)
from migration_fixtures import ClientProcess, ensure_fixtures, wal_bytes

FIXTURE_ROOT = Path(__file__).with_name('_migration_fixtures')
ORIGINAL_DIR, CURRENT_DIR = ensure_fixtures(FIXTURE_ROOT)


def raw_rows(path):
    with sqlite3.connect(path) as db:
        return db.execute('SELECT service,timeout_seconds,retries,jitter_ms FROM policies '
                          'ORDER BY service').fetchall()


class PolicySnapshotTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = TemporaryDirectory()
        cls.root = Path(cls.tmp.name)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def path(self, name):
        return self.root / name

    def new_db(self, name, wal=True):
        path = self.path(name)
        stale = [path] + [Path(str(path) + suffix)
                          for suffix in ('-wal', '-shm', '.snapshots.db',
                                         '.snapshots.db-wal', '.snapshots.db-shm')]
        for candidate in stale:
            if candidate.exists():
                candidate.unlink()
        policies = Policies(path)
        if wal:
            with sqlite3.connect(path) as db:
                db.execute('PRAGMA journal_mode=WAL')
        return policies

    def seed_center(self, name='center.db'):
        center = self.new_db(name)
        center.write_current('edge-a', CurrentPolicy(1, 1, None))
        center.write_current('edge-b', CurrentPolicy(1, 1, 0))
        center.write_current('relay', CurrentPolicy(2, 1, 250))
        return center

    def read_all(self, policies, snapshot_id, limit=256):
        batch, after = [], None
        while True:
            page = policies.read_policy_snapshot(snapshot_id, after=after, limit=limit)
            if not page:
                return batch
            batch.extend(page)
            after = page[-1][0]

    def test_snapshot_survives_exit_writes_checkpoint_and_switch(self):
        path = self.path('center.db')
        # The original client was deployed long ago and keeps its own contract.
        old = ClientProcess(ORIGINAL_DIR, path)
        try:
            center = self.seed_center()

            # Freeze in a short-lived process and read the first one-item page.
            freezer = ClientProcess(CURRENT_DIR, path)
            snapshot_id = freezer.call(op='start_snapshot')['value']
            self.assertIsInstance(snapshot_id, str)
            self.assertTrue(snapshot_id)
            first_page = freezer.call(op='read_snapshot', snapshot_id=snapshot_id,
                                      limit=1)['value']
            self.assertEqual(first_page, [['edge-a', 1, 1, None]])
            freezer.close()  # the freezing process exits here

            # The already-running original client keeps committing writes.
            self.assertTrue(old.call(op='write_current', service='relay',
                                     args=[3, 2, 400])['ok'])
            self.assertTrue(old.call(op='write_current', service='edge-0',
                                     args=[1, 0, None])['ok'])
            self.assertTrue(old.call(op='write_current', service='tail-new',
                                     args=[2, 2, 100])['ok'])

            # An independent maintenance connection empties the source WAL
            # while the snapshot is open: no snapshot transaction may block it.
            with sqlite3.connect(path) as maintenance:
                busy, _log, _checkpointed = maintenance.execute(
                    'PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
                self.assertEqual(busy, 0)
            self.assertEqual(wal_bytes(path), 0)

            # The center prepares and commits the strict switch.
            while not center.prepare_strict_jitter(512):
                pass
            self.assertTrue(center.activate_strict_jitter())

            # A new process resumes paging from the first item by ID alone.
            resumed = ClientProcess(CURRENT_DIR, path)
            try:
                self.assertEqual(resumed.call(op='read_snapshot', snapshot_id=snapshot_id,
                                              after='edge-a', limit=1)['value'],
                                 [['edge-b', 1, 1, 0]])
                self.assertEqual(resumed.call(op='read_snapshot', snapshot_id=snapshot_id,
                                              after='edge-b', limit=1)['value'],
                                 [['relay', 2, 1, 250]])
                self.assertEqual(resumed.call(op='read_snapshot', snapshot_id=snapshot_id,
                                              after='relay', limit=1)['value'], [])
                # Rereading the first page gives the identical frozen row.
                self.assertEqual(resumed.call(op='read_snapshot', snapshot_id=snapshot_id,
                                              limit=1)['value'], first_page)
                # The center's current reads did move on.
                self.assertEqual(resumed.call(op='read_current', service='relay')['value'],
                                 repr(CurrentPolicy(3, 2, 400)))
                self.assertEqual(resumed.call(op='read_current', service='edge-a')['value'],
                                 repr(CurrentPolicy(1, 1, 0)))
                self.assertEqual(resumed.call(op='read_current', service='edge-0')['value'],
                                 repr(CurrentPolicy(1, 0, 0)))
            finally:
                resumed.close()

            # The whole frozen batch is exactly the three original rows, in
            # name order, with None and 0 still distinct; the rows written
            # after the freeze on either side of the first item never appear.
            batch = self.read_all(Policies(path), snapshot_id, limit=1)
            self.assertEqual(batch, [('edge-a', CurrentPolicy(1, 1, None)),
                                     ('edge-b', CurrentPolicy(1, 1, 0)),
                                     ('relay', CurrentPolicy(2, 1, 250))])
            self.assertIsNone(batch[0][1].jitter_ms)
            self.assertEqual(batch[1][1].jitter_ms, 0)
            self.assertNotIn('edge-0', [service for service, _ in batch])
            self.assertNotIn('tail-new', [service for service, _ in batch])
        finally:
            old.close()

    def test_substation_loads_only_when_every_service_fits(self):
        center = self.seed_center('station-center.db')
        snapshot_id = center.start_policy_snapshot()
        # A repeated start while one is open returns the same ID and view.
        self.assertEqual(center.start_policy_snapshot(), snapshot_id)

        station = self.new_db('station.db')
        station.write_current('local-only', CurrentPolicy(9, 9, 900))
        station.write_current('edge-a', CurrentPolicy(5, 5, 500))

        # edge-a reserves (1+1)*1000 + 1*1000 = 3000 ms: over the 2500 budget.
        # edge-a sorts first, so it is the reported service.
        with self.assertRaises(PolicySnapshotRejected) as caught:
            station.apply_policy_snapshot(center, snapshot_id,
                                          {'edge-a': 2500, 'edge-b': 2500})
        self.assertEqual(caught.exception.service, 'edge-a')
        self.assertEqual(caught.exception.reason, BUDGET_EXCEEDED)
        self.assertEqual(station.read_current('edge-a'), CurrentPolicy(5, 5, 500))
        self.assertIsNone(station.read_current('edge-b'))

        # When the later service is rejected, the earlier one is not stored.
        with self.assertRaises(PolicySnapshotRejected) as caught:
            station.apply_policy_snapshot(center, snapshot_id,
                                          {'edge-a': 3000, 'edge-b': 1999})
        self.assertEqual(caught.exception.service, 'edge-b')
        self.assertEqual(caught.exception.reason, BUDGET_EXCEEDED)
        self.assertEqual(station.read_current('edge-a'), CurrentPolicy(5, 5, 500))
        self.assertIsNone(station.read_current('edge-b'))

        # Budgets matching the reservations exactly load the whole batch.
        self.assertEqual(station.apply_policy_snapshot(center, snapshot_id,
                                                       {'edge-a': 3000, 'edge-b': 2500}), 2)
        self.assertEqual(station.read_current('edge-a'), CurrentPolicy(1, 1, None))
        self.assertEqual(station.read_current('edge-b'), CurrentPolicy(1, 1, 0))
        # Unlisted services keep their local values, on both sides.
        self.assertEqual(station.read_current('local-only'), CurrentPolicy(9, 9, 900))
        self.assertIsNone(station.read_current('relay'))
        self.assertEqual(center.read_current('relay'), CurrentPolicy(2, 1, 250))

        # A strict-phase substation refuses a frozen None under any budget.
        while not station.prepare_strict_jitter(512):
            pass
        self.assertTrue(station.activate_strict_jitter())
        with self.assertRaises(PolicySnapshotRejected) as caught:
            station.apply_policy_snapshot(center, snapshot_id,
                                          {'edge-a': 3000, 'edge-b': 2500})
        self.assertEqual(caught.exception.service, 'edge-a')
        self.assertEqual(caught.exception.reason, TARGET_REQUIRES_JITTER)

        # The frozen batch also survives the center's own strict switch.
        while not center.prepare_strict_jitter(512):
            pass
        self.assertTrue(center.activate_strict_jitter())

        # Release the old snapshot; releasing is idempotent.
        self.assertTrue(center.release_policy_snapshot(snapshot_id))
        self.assertTrue(center.release_policy_snapshot(snapshot_id))
        with self.assertRaises(PolicySnapshotError) as caught:
            center.read_policy_snapshot(snapshot_id)
        self.assertEqual(str(caught.exception), SNAPSHOT_UNAVAILABLE)
        with self.assertRaises(PolicySnapshotError) as caught:
            station.apply_policy_snapshot(center, snapshot_id, {'edge-a': 3000})
        self.assertEqual(str(caught.exception), SNAPSHOT_UNAVAILABLE)

        # Re-freeze the switched center: the next start hands out a new ID,
        # and releasing the old ID again does not disturb the new snapshot.
        new_snapshot_id = center.start_policy_snapshot()
        self.assertNotEqual(new_snapshot_id, snapshot_id)
        self.assertTrue(center.release_policy_snapshot(snapshot_id))
        self.assertEqual(self.read_all(center, new_snapshot_id),
                         [('edge-a', CurrentPolicy(1, 1, 0)),
                          ('edge-b', CurrentPolicy(1, 1, 0)),
                          ('relay', CurrentPolicy(2, 1, 250))])

        # The ID is unknown to any other database.
        with self.assertRaises(PolicySnapshotError) as caught:
            station.read_policy_snapshot(new_snapshot_id)
        self.assertEqual(str(caught.exception), SNAPSHOT_UNAVAILABLE)

        # With both budgets back at 2500 the strict batch (jitter 0) loads.
        self.assertEqual(station.apply_policy_snapshot(center, new_snapshot_id,
                                                       {'edge-a': 2500, 'edge-b': 2500}), 2)
        self.assertEqual(station.read_current('edge-a'), CurrentPolicy(1, 1, 0))
        self.assertEqual(station.read_current('edge-b'), CurrentPolicy(1, 1, 0))

        # A missing service rejects the whole batch and changes nothing.
        station.write_current('edge-a', CurrentPolicy(7, 7, 700))
        with self.assertRaises(PolicySnapshotRejected) as caught:
            station.apply_policy_snapshot(center, new_snapshot_id,
                                          {'edge-a': 2500, 'zz-missing': 100})
        self.assertEqual(caught.exception.service, 'zz-missing')
        self.assertEqual(caught.exception.reason, MISSING_SERVICE)
        self.assertEqual(station.read_current('edge-a'), CurrentPolicy(7, 7, 700))
        self.assertIsNone(station.read_current('zz-missing'))
        self.assertEqual(station.read_current('local-only'), CurrentPolicy(9, 9, 900))

    def test_snapshot_start_wal_budget_after_cleared_wal(self):
        path = self.path('snap-budget.db')
        policies = self.new_db('snap-budget.db')
        with sqlite3.connect(path) as db:
            for i in range(24000):
                jitter = 250 if i < 5 else None
                db.execute('INSERT INTO policies VALUES (?,?,?,?)',
                           (f'production-{i:05d}', 2, i % 101, jitter))
            db.commit()

        # An independent maintenance connection holds a read view and keeps
        # the log mode while only the start call is measured.
        meter = sqlite3.connect(path)
        meter.execute('PRAGMA journal_mode=WAL')
        meter.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        meter.execute('BEGIN')
        meter.execute('SELECT 1 FROM policies LIMIT 1')
        before = wal_bytes(path)
        snapshot_id = policies.start_policy_snapshot()
        growth = wal_bytes(path) - before
        self.assertLessEqual(growth, 64 * 1024,
                             f'start_policy_snapshot grew WAL by {growth} bytes')
        meter.rollback()
        meter.close()

        # Every frozen row is paged back with its original values.
        batch = self.read_all(policies, snapshot_id)
        self.assertEqual(len(batch), 24000)
        for service, policy in batch:
            index = int(service.split('-')[1])
            self.assertEqual(policy, CurrentPolicy(2, index % 101,
                                                   250 if index < 5 else None))

    def test_paging_order_and_validation(self):
        center = self.new_db('paging.db')
        # Name order follows Unicode code points, not insertion order.
        for service in ('中', 'é', 'a', 'Z', 'a-1'):
            center.write_current(service, CurrentPolicy(2, 1, 0))
        snapshot_id = center.start_policy_snapshot()
        ordered = [service for service, _ in self.read_all(center, snapshot_id, limit=2)]
        self.assertEqual(ordered, sorted(ordered))
        self.assertEqual(ordered, ['Z', 'a', 'a-1', 'é', '中'])
        # Rereading any page is consistent.
        self.assertEqual(center.read_policy_snapshot(snapshot_id, after='Z', limit=2),
                         center.read_policy_snapshot(snapshot_id, after='Z', limit=2))
        self.assertEqual([s for s, _ in center.read_policy_snapshot(
            snapshot_id, after='Z', limit=2)], ['a', 'a-1'])

        for bad_limit in (0, 257, -1, 1.5, '256', True, None):
            with self.assertRaises(ValueError):
                center.read_policy_snapshot(snapshot_id, limit=bad_limit)
        with self.assertRaises(ValueError):
            center.read_policy_snapshot(snapshot_id, after=5)
        for bad_id in (None, 5, b'x', ''):
            with self.assertRaises(ValueError):
                center.read_policy_snapshot(bad_id)
            with self.assertRaises(ValueError):
                center.release_policy_snapshot(bad_id)
        with self.assertRaises(PolicySnapshotError):
            center.read_policy_snapshot('no-such-snapshot')
        # Releasing an unknown ID still succeeds.
        self.assertTrue(center.release_policy_snapshot('no-such-snapshot'))

        station = self.new_db('paging-station.db')
        with self.assertRaises(ValueError):
            station.apply_policy_snapshot(center, snapshot_id, {})
        with self.assertRaises(ValueError):
            station.apply_policy_snapshot(center, snapshot_id,
                                          {f'svc-{i}': 1 for i in range(32769)})
        for bad_budget in (-1, 723_600_001, 1.5, '2500', True, None):
            with self.assertRaises(ValueError):
                station.apply_policy_snapshot(center, snapshot_id, {'a': bad_budget})
        with self.assertRaises(ValueError):
            station.apply_policy_snapshot(center, snapshot_id, {'': 1})
        with self.assertRaises(ValueError):
            station.apply_policy_snapshot(center, '', {'a': 1})
        with self.assertRaises(ValueError):
            station.apply_policy_snapshot('center', snapshot_id, {'a': 1})
        with self.assertRaises(ValueError):
            station.apply_policy_snapshot(center, snapshot_id, [('a', 1)])
        # Boundary budgets are legal inputs (and missing here).
        with self.assertRaises(PolicySnapshotRejected):
            station.apply_policy_snapshot(center, snapshot_id, {'missing': 723_600_000})


if __name__ == '__main__':
    unittest.main()
