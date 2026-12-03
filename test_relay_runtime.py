import os
import sqlite3
import threading
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from compat_store import (AttemptPermit, CurrentPolicy, IncompatiblePolicy,
                          Policies, RelayRuntime, RelayRuntimeError)
from relay_runtime_fixtures import (BLOCKING_REPORTER, LOCK_HOLDER, PROJECT,
                                    spawn, stop, wait_for_marker)


class RelayRuntimeValidationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.station_path = self.root / 'station.db'
        self.receipts_path = self.root / 'receipts.db'
        self.station = Policies(self.station_path)
        self.station.write_current('relay', CurrentPolicy(1, 1, None))
        self.station.open_launch_window('w', 1000, 2, pools=['east', 'west'],
                                        planned=[], rollback=[])
        self.station.admit_launches('w', [('job', 'relay', 1000, 9000,
                                           ['east'])])
        self.station.dispatch_bridge('w')
        self.runtime = RelayRuntime(self.station, self.receipts_path)

    def tearDown(self):
        self.tmp.cleanup()

    def test_constructor_validation(self):
        with self.assertRaises(ValueError):
            RelayRuntime('not-a-policies', self.receipts_path)
        with self.assertRaises(ValueError):
            RelayRuntime(self.station, 123)
        # reopening the same pair of files works
        again = RelayRuntime(Policies(self.station_path), self.receipts_path)
        self.assertIsNone(again.poll_attempt('w', 'east', 1000))

    def test_poll_validation(self):
        for bad_id in ('', 5, b'w', True, 'x' * 129):
            with self.assertRaises(ValueError):
                self.runtime.poll_attempt(bad_id, None, 1000)
        for bad_pool in (5, True, '', 'x' * 129, ['east']):
            with self.assertRaises(ValueError):
                self.runtime.poll_attempt('w', bad_pool, 1000)
        for bad_now in (True, -1, 2 ** 53, 1.0, '1000', None):
            with self.assertRaises(ValueError):
                self.runtime.poll_attempt('w', None, bad_now)
        with self.assertRaises(ValueError):
            self.runtime.poll_attempt('w', 'north', 1000)  # unregistered pool
        with self.assertRaises(RelayRuntimeError) as caught:
            self.runtime.poll_attempt('missing', None, 1000)
        self.assertEqual(caught.exception.reason, 'unknown_window')

    def test_delivery_state_validation(self):
        for bad_id in ('', 5, True, 'x' * 129):
            with self.assertRaises(ValueError):
                self.runtime.delivery_state(bad_id, 'job')
            with self.assertRaises(ValueError):
                self.runtime.delivery_state('w', bad_id)
        with self.assertRaises(RelayRuntimeError) as caught:
            self.runtime.delivery_state('missing', 'job')
        self.assertEqual(caught.exception.reason, 'unknown_window')
        with self.assertRaises(RelayRuntimeError) as caught:
            self.runtime.delivery_state('w', 'no-such-job')
        self.assertEqual(caught.exception.reason, 'ticket_unavailable')

    def test_unticketed_commitment_is_not_executable(self):
        self.station.open_launch_window('pending', 1000, 1, pools=['east'],
                                        planned=[], rollback=[])
        self.station.admit_launches('pending', [('held', 'relay', 1000, 9000,
                                                 ['east'])])
        # Admitted but never dispatched: nothing to claim, no state to query.
        self.assertIsNone(self.runtime.poll_attempt('pending', None, 1000))
        self.assertIsNone(self.runtime.poll_attempt('pending', 'east', 1000))
        with self.assertRaises(RelayRuntimeError) as caught:
            self.runtime.delivery_state('pending', 'held')
        self.assertEqual(caught.exception.reason, 'ticket_unavailable')

    def test_finish_validation(self):
        permit = self.runtime.poll_attempt('w', None, 1000)
        self.assertEqual(permit, AttemptPermit('w', 'job', None, 1, 1000, 2000))
        for bad_permit in (None, 'permit', (permit,), 42):
            with self.assertRaises(ValueError):
                self.runtime.finish_attempt(bad_permit, 1100, 'delivered')
        for field, value in (('window_id', ''), ('job_id', True),
                             ('pool', 5), ('attempt_no', 0),
                             ('attempt_no', 102), ('attempt_no', True),
                             ('opened_ms', True), ('expires_ms', 2 ** 53)):
            with self.assertRaises(ValueError):
                self.runtime.finish_attempt(replace(permit, **{field: value}),
                                            1100, 'delivered')
        for bad_now in (True, -1, 2 ** 53, 1.5):
            with self.assertRaises(ValueError):
                self.runtime.finish_attempt(permit, bad_now, 'delivered')
        for bad_result in ('timeout', 'DELIVERED', '', None, 1, True):
            with self.assertRaises(ValueError):
                self.runtime.finish_attempt(permit, 1100, bad_result)
        with self.assertRaises(ValueError):
            self.runtime.finish_attempt(permit, 1100, 'delivered',
                                        after_target_commit='not-callable')

    def test_permit_identity_mismatch(self):
        permit = self.runtime.poll_attempt('w', None, 1000)
        for bad in (replace(permit, opened_ms=1001),
                    replace(permit, expires_ms=2001),
                    replace(permit, attempt_no=2),
                    replace(permit, pool='east'),
                    replace(permit, job_id='other'),
                    replace(permit, window_id='other')):
            with self.assertRaises(RelayRuntimeError) as caught:
                self.runtime.finish_attempt(bad, 1100, 'delivered')
            self.assertEqual(caught.exception.reason, 'invalid_permit')

    def test_report_window_edges(self):
        permit = self.runtime.poll_attempt('w', None, 1000)
        # A new report before the permit opened is a ValueError.
        with self.assertRaises(ValueError):
            self.runtime.finish_attempt(permit, 999, 'delivered')
        # Boundary: opened <= now < expires is accepted.
        self.assertEqual(self.runtime.finish_attempt(permit, 1000, 'retryable'),
                         'retryable')
        # A decided permit cannot be reported again with a different result.
        with self.assertRaises(RelayRuntimeError) as caught:
            self.runtime.finish_attempt(permit, 1000, 'delivered')
        self.assertEqual(caught.exception.reason, 'result_conflict')

    def test_expired_report_never_delivers(self):
        permit = self.runtime.poll_attempt('w', None, 1000)
        with self.assertRaises(RelayRuntimeError) as caught:
            self.runtime.finish_attempt(permit, 2000, 'delivered')
        self.assertEqual(caught.exception.reason, 'attempt_expired')
        with sqlite3.connect(self.receipts_path) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM relay_receipts')
                             .fetchone()[0], 0)


class RelayRuntimeSemanticsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.station_path = self.root / 'station.db'
        self.receipts_path = self.root / 'receipts.db'
        self.station = Policies(self.station_path)
        self.runtime = RelayRuntime(self.station, self.receipts_path)

    def tearDown(self):
        self.tmp.cleanup()

    def bridge_window(self, window_id, offers, policies=()):
        for service, policy in policies:
            self.station.write_current(service, policy)
        self.station.open_launch_window(window_id, 1000, len(offers),
                                        pools=['east'], planned=[], rollback=[])
        self.station.admit_launches(window_id, list(offers))
        self.station.dispatch_bridge(window_id)

    def receipts(self, sql='SELECT * FROM relay_receipts ORDER BY rowid'):
        with sqlite3.connect(self.receipts_path) as db:
            return db.execute(sql).fetchall()

    def test_hook_runs_once_after_commit_and_receipt_is_visible(self):
        self.bridge_window('w', [('job', 'relay', 1000, 9000, ['east'])],
                           [('relay', CurrentPolicy(1, 1, None))])
        permit = self.runtime.poll_attempt('w', None, 1000)
        calls = []

        def hook():
            # The receipt is already committed and readable inside the hook.
            calls.append(self.receipts())

        self.assertEqual(self.runtime.finish_attempt(permit, 1100, 'delivered',
                                                     after_target_commit=hook),
                         'delivered')
        self.assertEqual(calls, [[('w', 'job', 1, 'delivered', 1100)]])
        # Replays and rejections do not call the hook again.
        self.runtime.finish_attempt(permit, 1100, 'delivered',
                                    after_target_commit=hook)
        with self.assertRaises(RelayRuntimeError):
            self.runtime.finish_attempt(permit, 1100, 'retryable',
                                        after_target_commit=hook)
        self.assertEqual(len(calls), 1)

    def test_replay_keeps_first_result_time_and_ignores_clock(self):
        self.bridge_window('w', [('job', 'relay', 1000, 9000, ['east'])],
                           [('relay', CurrentPolicy(1, 1, None))])
        permit = self.runtime.poll_attempt('w', None, 1000)
        self.assertEqual(self.runtime.finish_attempt(permit, 1100, 'retryable'),
                         'retryable')
        # Same permit, same result: original time stands, even far later.
        self.assertEqual(self.runtime.finish_attempt(permit, 5000, 'retryable'),
                         'retryable')
        self.assertEqual(self.receipts(), [('w', 'job', 1, 'retryable', 1100)])
        # The retry schedule still uses the first result time (1100 + 1000).
        self.assertIsNone(self.runtime.poll_attempt('w', None, 2099))
        nxt = self.runtime.poll_attempt('w', None, 2100)
        self.assertEqual(nxt, AttemptPermit('w', 'job', None, 2, 2100, 3100))

    def test_jitter_zero_and_explicit_wait(self):
        self.bridge_window('w', [('zero', 'relay-z', 1000, 9000, ['east']),
                                 ('exp', 'relay-j', 1000, 9000, ['east'])],
                           [('relay-z', CurrentPolicy(1, 1, 0)),
                            ('relay-j', CurrentPolicy(1, 1, 250))])
        # 'exp' sorts before 'zero' at the same claimable time, and its
        # in-flight attempt holds the pool until it is reported.
        first = self.runtime.poll_attempt('w', None, 1000)
        self.assertEqual(first.job_id, 'exp')
        self.assertEqual(self.runtime.poll_attempt('w', None, 1000), first)
        self.runtime.finish_attempt(first, 1100, 'retryable')
        second = self.runtime.poll_attempt('w', None, 1100)
        self.assertEqual((second.job_id, second.attempt_no), ('zero', 1))
        self.runtime.finish_attempt(second, 1100, 'retryable')
        # Explicit zero jitter: immediately claimable again, ahead of 'exp'
        # which is still waiting out its 250 ms pause.
        z = self.runtime.poll_attempt('w', None, 1100)
        self.assertEqual((z.job_id, z.attempt_no), ('zero', 2))
        self.runtime.finish_attempt(z, 1150, 'delivered')
        # Explicit 250 ms jitter: claimable at 1100 + 250, not a moment before.
        self.assertIsNone(self.runtime.poll_attempt('w', None, 1349))
        e = self.runtime.poll_attempt('w', None, 1350)
        self.assertEqual((e.job_id, e.attempt_no), ('exp', 2))

    def test_exhaustion_by_attempt_count_and_structure_and_lateness(self):
        self.bridge_window('w', [('once', 'relay-0', 1000, 9000, ['east']),
                                 ('tight', 'relay-z', 1000, 3000, ['east'])],
                           [('relay-0', CurrentPolicy(1, 0, 0)),
                            ('relay-z', CurrentPolicy(1, 1, 0))])
        # once: no retries, so a retryable report uses the only attempt up.
        permit = self.runtime.poll_attempt('w', None, 1000)
        self.assertEqual(permit.job_id, 'once')
        self.runtime.finish_attempt(permit, 1000, 'retryable')
        self.assertEqual(self.runtime.delivery_state('w', 'once'),
                         ('exhausted', 1))
        # tight: claimed at 1500, retryable at 2400; the retry would expire at
        # 3400, past the 3000 deadline, so the task is structurally exhausted.
        permit = self.runtime.poll_attempt('w', None, 1500)
        self.assertEqual(permit, AttemptPermit('w', 'tight', None, 1, 1500, 2500))
        self.runtime.finish_attempt(permit, 2400, 'retryable')
        self.assertIsNone(self.runtime.poll_attempt('w', None, 2400))
        self.assertEqual(self.runtime.delivery_state('w', 'tight'),
                         ('exhausted', 1))
        # A never-claimed job goes stale when the caller shows up too late to
        # run a full timeout (2000 + 1000 > 2500).
        self.bridge_window('w2', [('stale', 'relay-0', 1000, 2500, ['east'])],
                           [('relay-0', CurrentPolicy(1, 0, 0))])
        self.assertIsNone(self.runtime.poll_attempt('w2', None, 2000))
        self.assertEqual(self.runtime.delivery_state('w2', 'stale'),
                         ('exhausted', 0))

    def test_expiry_boundary_against_deadline(self):
        # expires_ms may equal the deadline; opening one millisecond later is
        # already too late.
        self.bridge_window('w', [('edge', 'relay-0', 1000, 2000, ['east'])],
                           [('relay-0', CurrentPolicy(1, 0, 0))])
        permit = self.runtime.poll_attempt('w', None, 1000)
        self.assertEqual(permit, AttemptPermit('w', 'edge', None, 1, 1000, 2000))
        self.bridge_window('w2', [('late', 'relay-0', 1000, 2000, ['east'])],
                           [('relay-0', CurrentPolicy(1, 0, 0))])
        self.assertIsNone(self.runtime.poll_attempt('w2', None, 1001))
        self.assertEqual(self.runtime.delivery_state('w2', 'late'),
                         ('exhausted', 0))

    def test_delivered_blocks_further_permits(self):
        self.bridge_window('w', [('job', 'relay', 1000, 9000, ['east'])],
                           [('relay', CurrentPolicy(1, 1, None))])
        permit = self.runtime.poll_attempt('w', None, 1000)
        self.runtime.finish_attempt(permit, 1100, 'delivered')
        self.assertIsNone(self.runtime.poll_attempt('w', None, 1200))
        self.assertIsNone(self.runtime.poll_attempt('w', None, 99999))
        self.assertEqual(self.runtime.delivery_state('w', 'job'),
                         ('delivered', 1))

    def test_pools_are_independent_and_named_pools_use_revealed_tickets(self):
        self.station.write_current('relay', CurrentPolicy(1, 1, None))
        self.station.open_launch_window(
            'w', 1000, 1, pools=['east', 'west'],
            planned=[(5000, 'east', 1)], rollback=[(5000, 'west', 1)])
        self.station.admit_launches('w', [
            ('bridged', 'relay', 1000, 10000, ['east', 'west']),
            ('deferred', 'relay', 1000, 10000, ['east', 'west'])])
        bridge = self.station.dispatch_bridge('w')
        self.assertEqual([t[0] for t in bridge], ['bridged'])
        future = self.station.reveal_launch_outcome('w', 'planned')
        self.assertEqual([(t[0], t[2], t[3]) for t in future],
                         [('deferred', 5000, 'east')])
        # The bridge pool and the revealed east pool do not block each other.
        b = self.runtime.poll_attempt('w', None, 1000)
        self.assertEqual(b, AttemptPermit('w', 'bridged', None, 1, 1000, 2000))
        self.assertIsNone(self.runtime.poll_attempt('w', 'east', 4999))
        e = self.runtime.poll_attempt('w', 'east', 5000)
        self.assertEqual(e, AttemptPermit('w', 'deferred', 'east', 1, 5000, 6000))
        self.assertIsNone(self.runtime.poll_attempt('w', 'west', 5000))
        self.runtime.finish_attempt(b, 1100, 'delivered')
        self.runtime.finish_attempt(e, 5100, 'delivered')
        self.assertEqual(self.runtime.delivery_state('w', 'bridged'),
                         ('delivered', 1))
        self.assertEqual(self.runtime.delivery_state('w', 'deferred'),
                         ('delivered', 1))

    def test_frozen_policy_survives_updates_center_load_and_strict_switch(self):
        self.bridge_window('w', [('job', 'relay', 1000, 9000, ['east'])],
                           [('relay', CurrentPolicy(1, 1, None))])
        # Station policy update after issuance.
        self.station.write_current('relay', CurrentPolicy(5, 3, 500))
        # Center snapshot load with yet another policy.
        center = Policies(self.root / 'center.db')
        center.write_current('relay', CurrentPolicy(6, 4, 600))
        snapshot_id = center.start_policy_snapshot()
        self.assertEqual(self.station.apply_policy_snapshot(
            center, snapshot_id, {'relay': 7 * 6000 + 4 * 600}), 1)
        # Strict-jitter switch.
        self.assertTrue(self.station.prepare_strict_jitter(512))
        self.assertTrue(self.station.activate_strict_jitter())
        with self.assertRaises(IncompatiblePolicy):
            self.station.write_current('relay', CurrentPolicy(6, 4, None))
        # The issued task still runs with the frozen (1, 1, None) policy.
        permit = self.runtime.poll_attempt('w', None, 1000)
        self.assertEqual(permit, AttemptPermit('w', 'job', None, 1, 1000, 2000))
        self.runtime.finish_attempt(permit, 1500, 'retryable')
        self.assertIsNone(self.runtime.poll_attempt('w', None, 2499))
        retry = self.runtime.poll_attempt('w', None, 2500)
        self.assertEqual(retry, AttemptPermit('w', 'job', None, 2, 2500, 3500))
        self.runtime.finish_attempt(retry, 2600, 'delivered')
        self.assertEqual(self.runtime.delivery_state('w', 'job'),
                         ('delivered', 2))


class AcceptanceScenarioOneTests(unittest.TestCase):
    """Bridge tickets executed across killed and replaced worker processes."""

    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.station_path = self.root / 'station.db'
        self.receipts_path = self.root / 'receipts.db'
        station = Policies(self.station_path)
        station.write_current('relay', CurrentPolicy(1, 1, None))
        station.write_current('relay-once', CurrentPolicy(1, 0, 0))
        station.open_launch_window('w', 1000, 3, pools=['east'],
                                   planned=[], rollback=[])
        station.admit_launches('w', [
            ('a-deliver', 'relay', 1000, 10000, ['east']),
            ('b-retry', 'relay', 1000, 10000, ['east']),
            ('c-next', 'relay-once', 1000, 10000, ['east'])])
        bridge = station.dispatch_bridge('w')
        self.assertEqual([t[0] for t in bridge],
                         ['a-deliver', 'b-retry', 'c-next'])
        # Policy change after issuance must not affect the issued tasks.
        station.write_current('relay', CurrentPolicy(1, 0, 0))
        self.runtime = RelayRuntime(station, self.receipts_path)

    def tearDown(self):
        self.tmp.cleanup()

    def reopen(self):
        return RelayRuntime(Policies(self.station_path), self.receipts_path)

    def receipts(self):
        with sqlite3.connect(self.receipts_path) as db:
            return db.execute('SELECT job_id, attempt_no, result, decided_at_ms '
                              'FROM relay_receipts ORDER BY rowid').fetchall()

    def blocking_report(self, marker, permit, now_ms, result):
        proc = spawn(BLOCKING_REPORTER, PROJECT, self.station_path,
                     self.receipts_path, marker, permit.window_id,
                     permit.job_id, permit.pool or '', permit.attempt_no,
                     permit.opened_ms, permit.expires_ms, now_ms, result)
        wait_for_marker(marker, proc)
        return proc

    def test_bridge_tickets_across_killed_workers(self):
        # Claim a-deliver; concurrent claims of the same pool get one permit.
        barrier = threading.Barrier(3)
        claimed = [None, None]

        def claim(slot):
            runtime = self.reopen()
            barrier.wait()
            claimed[slot] = runtime.poll_attempt('w', None, 1000)

        threads = [threading.Thread(target=claim, args=(i,)) for i in range(2)]
        for thread in threads:
            thread.start()
        barrier.wait()
        for thread in threads:
            thread.join()
        first = AttemptPermit('w', 'a-deliver', None, 1, 1000, 2000)
        self.assertEqual(claimed, [first, first])
        self.assertEqual(self.runtime.poll_attempt('w', None, 1000), first)
        self.assertEqual(self.runtime.delivery_state('w', 'a-deliver'),
                         ('in_flight', 1))

        # A worker commits delivered at 1100 and stalls inside the commit hook.
        marker = self.root / 'hook-1'
        child = self.blocking_report(marker, first, 1100, 'delivered')
        try:
            # The receipt is committed: an independent connection can read it.
            self.assertEqual(self.receipts(), [('a-deliver', 1, 'delivered', 1100)])
            # Another worker keeps claiming in the same pool.
            second = self.runtime.poll_attempt('w', None, 1100)
            self.assertEqual(second, AttemptPermit('w', 'b-retry', None, 1,
                                                   1100, 2100))
            # Replay of the original permit returns the recorded result; a
            # conflicting result is rejected without changing the receipts.
            self.assertEqual(self.runtime.finish_attempt(first, 1100, 'delivered'),
                             'delivered')
            with self.assertRaises(RelayRuntimeError) as caught:
                self.runtime.finish_attempt(first, 1100, 'retryable')
            self.assertEqual(caught.exception.reason, 'result_conflict')
            self.assertEqual(self.receipts(), [('a-deliver', 1, 'delivered', 1100)])
        finally:
            stop(child)

        # The stalled worker is really gone; reopening still sees one delivery.
        runtime = self.reopen()
        self.assertEqual(runtime.delivery_state('w', 'a-deliver'),
                         ('delivered', 1))

        # b-retry's retryable report commits at 1200 in a process that is then
        # killed before it can return.
        marker2 = self.root / 'hook-2'
        child = self.blocking_report(marker2, second, 1200, 'retryable')
        stop(child)
        runtime = self.reopen()
        self.assertEqual(runtime.delivery_state('w', 'b-retry'),
                         ('retry_wait', 1))

        # The replacement continues with c-next and delivers it at 1300.
        third = runtime.poll_attempt('w', None, 1200)
        self.assertEqual(third, AttemptPermit('w', 'c-next', None, 1, 1200, 2200))
        self.assertEqual(runtime.finish_attempt(third, 1300, 'delivered'),
                         'delivered')

        # b-retry waits out its frozen None jitter (a whole 1000 ms timeout).
        self.assertIsNone(runtime.poll_attempt('w', None, 2199))
        fourth = runtime.poll_attempt('w', None, 2200)
        self.assertEqual(fourth, AttemptPermit('w', 'b-retry', None, 2,
                                               2200, 3200))
        self.assertEqual(runtime.finish_attempt(fourth, 2300, 'delivered'),
                         'delivered')
        # Replaying the original retryable report changes nothing.
        self.assertEqual(runtime.finish_attempt(second, 1200, 'retryable'),
                         'retryable')
        self.assertEqual(self.receipts(), [
            ('a-deliver', 1, 'delivered', 1100),
            ('b-retry', 1, 'retryable', 1200),
            ('c-next', 1, 'delivered', 1300),
            ('b-retry', 2, 'delivered', 2300)])
        # Three successful deliveries in total, each exactly once.
        self.assertEqual(runtime.delivery_state('w', 'a-deliver'),
                         ('delivered', 1))
        self.assertEqual(runtime.delivery_state('w', 'b-retry'),
                         ('delivered', 2))
        self.assertEqual(runtime.delivery_state('w', 'c-next'),
                         ('delivered', 1))


class AcceptanceScenarioTwoTests(unittest.TestCase):
    """A revealed east ticket through receipts-lock and station-WAL-lock."""

    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.station_path = self.root / 'station.db'
        self.receipts_path = self.root / 'receipts.db'

    def tearDown(self):
        self.tmp.cleanup()

    def issue_east_ticket(self, wal=False):
        station = Policies(self.station_path)
        if wal:
            with sqlite3.connect(self.station_path) as db:
                db.execute('PRAGMA journal_mode=WAL')
        station.write_current('relay', CurrentPolicy(1, 0, 0))
        station.open_launch_window(
            'lw', 1000, 0, pools=['east'],
            planned=[(4000, 'east', 1)], rollback=[(4000, 'east', 1)])
        station.admit_launches('lw', [('east-job', 'relay', 1000, 5000,
                                       ['east'])])
        self.assertEqual(station.dispatch_bridge('lw'), ())
        return station

    def reveal(self, station):
        tickets = station.reveal_launch_outcome('lw', 'planned')
        self.assertEqual([(t[0], t[2], t[3]) for t in tickets],
                         [('east-job', 4000, 'east')])
        return RelayRuntime(station, self.receipts_path)

    def hold_lock(self, path):
        ready = self.root / f'lock-ready-{len(os.listdir(self.root))}'
        release = Path(str(ready) + '-release')
        proc = spawn(LOCK_HOLDER, path, ready, release)
        wait_for_marker(ready, proc)
        return proc, release

    def test_receipts_write_lock_then_timeout_decision(self):
        station = self.issue_east_ticket()
        runtime = RelayRuntime(station, self.receipts_path)
        # Before the reveal the east worker cannot claim anything.
        self.assertIsNone(runtime.poll_attempt('lw', 'east', 4000))
        runtime = self.reveal(station)
        # After the reveal, but before the ticket's start time, still nothing.
        self.assertIsNone(runtime.poll_attempt('lw', 'east', 3999))
        permit = runtime.poll_attempt('lw', 'east', 4000)
        self.assertEqual(permit, AttemptPermit('lw', 'east-job', 'east', 1,
                                               4000, 5000))

        # Another process holds the receipts write lock: the report fails with
        # the original SQLite error while the station keeps writing normally.
        holder, release = self.hold_lock(self.receipts_path)
        try:
            with self.assertRaises(sqlite3.OperationalError):
                runtime.finish_attempt(permit, 4500, 'delivered')
            station.write_current('relay', CurrentPolicy(2, 0, 0))
        finally:
            release.touch()
            stop(holder)
        # The failed report left no trace; the same permit is still claimable.
        self.assertEqual(runtime.poll_attempt('lw', 'east', 4500), permit)
        with sqlite3.connect(self.receipts_path) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM relay_receipts')
                             .fetchone()[0], 0)

        # At 5000 the claim decides the expired attempt as timeout.
        self.assertIsNone(runtime.poll_attempt('lw', 'east', 5000))
        with self.assertRaises(RelayRuntimeError) as caught:
            runtime.finish_attempt(permit, 5000, 'delivered')
        self.assertEqual(caught.exception.reason, 'attempt_expired')
        with sqlite3.connect(self.receipts_path) as db:
            self.assertEqual(db.execute('SELECT * FROM relay_receipts').fetchall(),
                             [('lw', 'east-job', 1, 'timeout', 5000)])
        self.assertEqual(runtime.delivery_state('lw', 'east-job'),
                         ('exhausted', 1))

    def test_report_commits_while_station_wal_write_is_held(self):
        station = self.issue_east_ticket(wal=True)
        runtime = self.reveal(station)
        permit = runtime.poll_attempt('lw', 'east', 4000)
        self.assertEqual(permit, AttemptPermit('lw', 'east-job', 'east', 1,
                                               4000, 5000))
        # Another process holds a write transaction on the station WAL
        # database; the claimed permit still lands its result in the receipts.
        holder, release = self.hold_lock(self.station_path)
        try:
            self.assertEqual(runtime.finish_attempt(permit, 4500, 'delivered'),
                             'delivered')
            self.assertEqual(runtime.delivery_state('lw', 'east-job'),
                             ('delivered', 1))
        finally:
            release.touch()
            stop(holder)
        with sqlite3.connect(self.receipts_path) as db:
            self.assertEqual(db.execute('SELECT * FROM relay_receipts').fetchall(),
                             [('lw', 'east-job', 1, 'delivered', 4500)])


if __name__ == '__main__':
    unittest.main()
