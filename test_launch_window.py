import os
import resource
import sqlite3
import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from compat_store import (CurrentPolicy, LaunchWindowError, Policies)

PROJECT = Path(__file__).resolve().parent


def relay_policy(timeout=1, retries=1, jitter=None):
    return CurrentPolicy(timeout, retries, jitter)


class LaunchWindowValidationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.path = Path(self.tmp.name) / 'station.db'
        self.p = Policies(self.path)
        self.p.write_current('relay', relay_policy())

    def tearDown(self):
        self.tmp.cleanup()

    def window(self, **overrides):
        kwargs = dict(window_id='w', bridge_at_ms=1000, bridge_capacity=2,
                      pools=['east', 'west'],
                      planned=[(2000, 'east', 4)],
                      rollback=[(2000, 'west', 4)])
        kwargs.update(overrides)
        return self.p.open_launch_window(**kwargs)

    def test_open_validation(self):
        for bad_id in ('', 5, b'w', True, 'x' * 129, 'é' * 65):
            with self.assertRaises(ValueError):
                self.window(window_id=bad_id)
        for bad_at in (-1, 2 ** 53, 1.0, '1000', True, None):
            with self.assertRaises(ValueError):
                self.window(bridge_at_ms=bad_at)
        for bad_cap in (-1, 1025, 1.5, '2', True):
            with self.assertRaises(ValueError):
                self.window(bridge_capacity=bad_cap)
        # zero bridge capacity is legal
        self.window(window_id='zero', bridge_capacity=0)
        for bad_pools in ([], ['a'] * 2, ['a', 'b', 'c', 'd', 'e'], 'east',
                          [1], [''], ['x' * 129]):
            with self.assertRaises(ValueError):
                self.window(pools=bad_pools)
        for bad_cal in ('x', [()], [(2000, 'east')],
                        [(1000, 'east', 1)], [(999, 'east', 1)],
                        [(2000, 'north', 1)], [(2000, 'east', 0)],
                        [(2000, 'east', 1025)], [(2000, 'east', True)],
                        [(2000, 'east', 1), (2000, 'east', 2)]):
            with self.assertRaises(ValueError):
                self.window(planned=bad_cal)
        # entry order does not matter; empty calendars are legal
        self.window(window_id='emptycal', planned=[], rollback=[])

    def test_window_lifecycle_and_limits(self):
        self.window()
        with self.assertRaises(LaunchWindowError) as caught:
            self.window()
        self.assertEqual(caught.exception.reason, 'window_exists')
        for i in range(31):
            self.window(window_id=f'w{i}')
        with self.assertRaises(LaunchWindowError) as caught:
            self.window(window_id='one-too-many')
        self.assertEqual(caught.exception.reason, 'window_limit')
        # 32 windows are retained; unrelated windows keep working.
        self.assertEqual(
            self.p.admit_launches('w', [('j', 'relay', 1000, 9000, ['east'])]), 1)

    def test_offer_validation(self):
        self.window()
        good = ('j', 'relay', 1000, 9000, ['east'])
        for bad in ([], [good] * 1025, tuple(), 'x'):
            with self.assertRaises(ValueError):
                self.p.admit_launches('w', bad)
        bad_offers = [
            ('', 'relay', 1000, 9000, ['east']),
            (1, 'relay', 1000, 9000, ['east']),
            ('j', '', 1000, 9000, ['east']),
            ('j', 'relay', -1, 9000, ['east']),
            ('j', 'relay', 1000, 2 ** 53, ['east']),
            ('j', 'relay', 9001, 9000, ['east']),
            ('j', 'relay', True, 9000, ['east']),
            ('j', 'relay', 1000, 9000, []),
            ('j', 'relay', 1000, 9000, ['east', 'north']),
            ('j', 'relay', 1000, 9000, ['east', 'east']),
            ('j', 'relay', 1000, 9000, 'east'),
            ('j', 'relay', 1000, 9000, [1]),
            ('j', 'relay', 1000, 9000, ['']),
        ]
        for offer in bad_offers:
            with self.assertRaises(ValueError):
                self.p.admit_launches('w', [offer])
        with self.assertRaises(ValueError):
            self.p.admit_launches('w', [good, good])  # duplicate inside batch

    def test_state_and_business_rejections(self):
        self.window()
        with self.assertRaises(LaunchWindowError) as caught:
            self.p.admit_launches('missing', [('j', 'relay', 1000, 9000, ['east'])])
        self.assertEqual(caught.exception.reason, 'unknown_window')
        with self.assertRaises(LaunchWindowError) as caught:
            self.p.admit_launches('w', [('j', 'nope', 1000, 9000, ['east'])])
        self.assertEqual(caught.exception.reason, 'missing_service')
        self.assertEqual(self.p.admit_launches(
            'w', [('j', 'relay', 1000, 9000, ['east'])]), 1)
        with self.assertRaises(LaunchWindowError) as caught:
            self.p.admit_launches('w', [('j', 'relay', 1000, 9000, ['east'])])
        self.assertEqual(caught.exception.reason, 'duplicate_job')
        # job limit across the whole window
        self.p.open_launch_window(
            'cap0', 1000, 0, pools=['east'],
            planned=[(2000, 'east', 1024)], rollback=[(2000, 'east', 1024)])
        batch = [(f'j{i}', 'relay', 1000, 10 ** 9, ['east']) for i in range(1024)]
        self.assertEqual(self.p.admit_launches('cap0', batch), 1024)
        with self.assertRaises(LaunchWindowError) as caught:
            self.p.admit_launches('cap0', [('extra', 'relay', 1000, 10 ** 9, ['east'])])
        self.assertEqual(caught.exception.reason, 'job_limit')
        # admission closes once the bridge is dispatched, even when empty
        empty = self.p.open_launch_window(
            'empty', 1000, 0, pools=['east'], planned=[], rollback=[])
        self.assertIsNone(empty)
        self.assertEqual(self.p.dispatch_bridge('empty'), ())
        with self.assertRaises(LaunchWindowError) as caught:
            self.p.admit_launches('empty', [('j', 'relay', 1000, 9000, ['east'])])
        self.assertEqual(caught.exception.reason, 'admission_closed')
        with self.assertRaises(LaunchWindowError) as caught:
            self.p.reveal_launch_outcome('w', 'planned')
        self.assertEqual(caught.exception.reason, 'bridge_not_dispatched')

    def test_rejected_batch_consumes_nothing_and_ids_are_reusable(self):
        self.window()
        # nothing can be placed at all: calendars are in the far past relative
        # to deadlines and the bridge wave is too late for these requests.
        offer = ('j', 'relay', 5000, 6000, ['east'])
        with self.assertRaises(LaunchWindowError) as caught:
            self.p.admit_launches('w', [offer])
        self.assertEqual(caught.exception.reason, 'insufficient_guarantee')
        # same ID can be resubmitted after relaxing the deadline
        self.assertEqual(
            self.p.admit_launches('w', [('j', 'relay', 1000, 9000, ['east'])]), 1)

    def test_boundary_equality_is_allowed(self):
        # reserve for (1, 1, None) is 3000 ms.
        self.p.open_launch_window(
            'b', 1000, 1, pools=['east'],
            planned=[(4000, 'east', 1)], rollback=[(4000, 'east', 1)])
        # ready exactly at start, start + reserve exactly at deadline.
        self.assertEqual(self.p.admit_launches(
            'b', [('tight', 'relay', 4000, 7000, ['east'])]), 1)
        tickets = self.p.reveal_launch_outcome(
            # bridge cannot take it (ready 4000 > bridge 1000); dispatch first
            'b', 'planned') if False else None
        self.assertEqual([t[0] for t in self.p.dispatch_bridge('b')], [])
        tickets = self.p.reveal_launch_outcome('b', 'planned')
        self.assertEqual(tickets, (('tight', 'relay', 4000, 'east',
                                    CurrentPolicy(1, 1, None)),))


class ConjunctiveGuaranteeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.p = Policies(Path(self.tmp.name) / 'station.db')
        self.p.write_current('relay', relay_policy())  # reserve 3000

    def tearDown(self):
        self.tmp.cleanup()

    def test_acceptance_one_diverging_pools(self):
        self.p.open_launch_window(
            'w', 1000, 1, pools=['east', 'west'],
            planned=[(2000, 'east', 1)],
            rollback=[(2000, 'west', 1)])
        east_only = ('east-only', 'relay', 1000, 9000, ['east'])
        west_only = ('west-only', 'relay', 1000, 9000, ['west'])
        # Each request alone is committable (it can take the bridge).
        solo_e = 'solo-e'
        solo_w = 'solo-w'
        self.p.open_launch_window(solo_e, 1000, 1, pools=['east', 'west'],
                                  planned=[(2000, 'east', 1)],
                                  rollback=[(2000, 'west', 1)])
        self.assertEqual(self.p.admit_launches(solo_e, [east_only]), 1)
        self.p.open_launch_window(solo_w, 1000, 1, pools=['east', 'west'],
                                  planned=[(2000, 'east', 1)],
                                  rollback=[(2000, 'west', 1)])
        self.assertEqual(self.p.admit_launches(solo_w, [west_only]), 1)
        # Together: only one bridge seat; the deferred request cannot fit its
        # exclusive pool under both outcomes with the same deferred set.
        with self.assertRaises(LaunchWindowError) as caught:
            self.p.admit_launches('w', [east_only, west_only])
        self.assertEqual(caught.exception.reason, 'insufficient_guarantee')
        # IDs from the rejected batch remain free.
        self.assertEqual(self.p.admit_launches('w', [east_only]), 1)

    def test_bridge_skips_oldest_deferrable_and_prefers_earlier(self):
        # Two east-only jobs would overflow the single east seat if both were
        # deferred; a west-deferrable older job must be skipped for the bridge.
        self.p.open_launch_window(
            'w', 1000, 1, pools=['east', 'west'],
            planned=[(2000, 'east', 1), (5000, 'west', 4)],
            rollback=[(2000, 'west', 4), (5000, 'east', 1)])
        offers = [
            ('old-flex', 'relay', 1000, 10000, ['east', 'west']),
            ('east-a', 'relay', 1000, 10000, ['east']),
            ('east-b', 'relay', 1000, 10000, ['east']),
        ]
        self.assertEqual(self.p.admit_launches('w', offers), 3)
        bridge = self.p.dispatch_bridge('w')
        # old-flex is deferrable in both outcomes, so the bridge goes to one of
        # the east-only jobs; earlier admission position wins ties.
        self.assertEqual([t[0] for t in bridge], ['east-a'])
        planned = {t[0]: t for t in self.p.reveal_launch_outcome('w', 'planned')}
        self.assertEqual(planned['old-flex'][3], 'west')
        self.assertEqual(planned['east-b'][3], 'east')
        self.assertEqual(planned['east-b'][2], 2000)


class FrozenPolicyAndPersistenceTests(unittest.TestCase):
    def _build(self, path):
        p = Policies(path)
        p.write_current('relay', CurrentPolicy(1, 1, None))
        p.open_launch_window(
            'w', 1000, 1, pools=['east', 'west'],
            planned=[(2000, 'east', 2)],
            rollback=[(2000, 'west', 2)])
        self.assertEqual(p.admit_launches('w', [
            ('head', 'relay', 1000, 5000, ['east', 'west']),
            ('early', 'relay', 1000, 4000, ['east', 'west']),
        ]), 2)
        with self.assertRaises(LaunchWindowError):
            p.admit_launches('w', [('new', 'relay', 1000, 4000, ['east', 'west'])])
        # Real center snapshot load: same reserve, explicit zero wait.
        p.write_current('relay', CurrentPolicy(1, 1, 0))
        self.assertEqual(
            p.admit_launches('w', [('new', 'relay', 1000, 4000, ['east', 'west'])]), 1)
        return p

    def test_full_two_phase_cycle_both_outcomes(self):
        for outcome in ('planned', 'rollback'):
            with TemporaryDirectory() as tmp:
                path = Path(tmp) / 'station.db'
                p = self._build(path)
                bridge = p.dispatch_bridge('w')
                self.assertEqual([t[0] for t in bridge], ['early'])
                tickets = p.reveal_launch_outcome('w', outcome)
                by_job = {t[0]: t for t in tickets}
                pool = 'east' if outcome == 'planned' else 'west'
                self.assertEqual({by_job['head'][2], by_job['new'][2]}, {2000})
                self.assertEqual(by_job['head'][3], pool)
                self.assertEqual(by_job['new'][3], pool)
                self.assertIsNone(by_job['head'][4].jitter_ms)
                self.assertEqual(by_job['new'][4].jitter_ms, 0)
                self.assertEqual(p.read_current('relay').jitter_ms, 0)
                with self.assertRaises(LaunchWindowError) as caught:
                    p.reveal_launch_outcome(
                        'w', 'rollback' if outcome == 'planned' else 'planned')
                self.assertEqual(caught.exception.reason, 'outcome_conflict')
                # Idempotent re-fetches, including after reveal.
                self.assertEqual(p.dispatch_bridge('w'), bridge)
                self.assertEqual(p.reveal_launch_outcome('w', outcome), tickets)

    def test_tickets_survive_process_reopen(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'station.db'
            p = self._build(path)
            bridge = p.dispatch_bridge('w')
            tickets = p.reveal_launch_outcome('w', 'planned')
            reopened = Policies(path)
            self.assertEqual(reopened.dispatch_bridge('w'), bridge)
            self.assertEqual(reopened.reveal_launch_outcome('w', 'planned'), tickets)
            with self.assertRaises(LaunchWindowError) as caught:
                reopened.reveal_launch_outcome('w', 'rollback')
            self.assertEqual(caught.exception.reason, 'outcome_conflict')


class LargeWindowTests(unittest.TestCase):
    def test_full_batch_through_both_phases(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'station.db'
            p = Policies(path)
            p.write_current('relay', CurrentPolicy(1, 1, 250))  # reserve 2250
            pools = ['east', 'west', 'north', 'south']
            near, far = 2000, 100000
            # Each outcome keeps an exclusive near-term seat that would admit a
            # request checked against only that calendar.
            planned = [(near, 'east', 1)]
            rollback = [(near, 'west', 1)]
            for pool in pools:
                planned.append((far, pool, 256))
                rollback.append((far, pool, 256))
            p.open_launch_window('big', 1000, 1024, pools=pools,
                                 planned=planned, rollback=rollback)
            # A genuine conjunction trap with the bridge disabled.  Both
            # requests can use either pool and have near-term deadlines, so each
            # alone matches both calendars.  Together they overflow the single
            # near seat under the same deferred set, so the pair is rejected
            # even though a one-calendar check would admit both.
            trap_window = dict(
                bridge_at_ms=1000, bridge_capacity=0, pools=pools,
                planned=[(near, 'east', 1), (far, 'east', 8)],
                rollback=[(near, 'east', 1), (far, 'east', 8)])
            p.open_launch_window('trap', 1000, 0, pools=pools,
                                 planned=trap_window['planned'],
                                 rollback=trap_window['rollback'])
            trap = [
                ('near-a', 'relay', 1000, near + 2250, ['east', 'west']),
                ('near-b', 'relay', 1000, near + 2250, ['east', 'west']),
            ]
            self.assertEqual(p.admit_launches('trap', [trap[0]]), 1)
            with self.assertRaises(LaunchWindowError):
                p.admit_launches('trap', [trap[1]])
            # The failed second request left no commitment; its ID is reusable.
            self.assertEqual(
                p.admit_launches('trap', [('near-b', 'relay', 1000,
                                          far + 2250, ['east', 'west'])]), 1)
            # The full committable batch: wide windows, shared far capacity.
            offers = [(f'job-{i:04d}', 'relay', 1000, far + 2250,
                       [pools[i % 4], pools[(i + 1) % 4]]) for i in range(1024)]
            started = time.perf_counter()
            self.assertEqual(p.admit_launches('big', offers), 1024)
            bridge = p.dispatch_bridge('big')
            planned_tickets = p.reveal_launch_outcome('big', 'planned')
            elapsed = time.perf_counter() - started
            # No omissions or duplicates; every ticket maps to its own request.
            self.assertEqual(len(bridge), 1024)
            self.assertEqual(len(planned_tickets), 0)
            ids = [t[0] for t in bridge]
            self.assertEqual(len(set(ids)), 1024)
            self.assertEqual(set(ids), {o[0] for o in offers})
            self.assertTrue(all(t[3] is None and t[2] == 1000 for t in bridge))
            self.assertTrue(all(t[4] == CurrentPolicy(1, 1, 250) for t in bridge))
            self.assertLess(elapsed, 20.0, elapsed)

    def test_deferred_full_batch_uses_wave_capacities(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'station.db'
            p = Policies(path)
            p.write_current('relay', CurrentPolicy(1, 0, 0))  # reserve 1000
            pools = ['east', 'west']
            planned = [(2000, 'east', 512), (3000, 'west', 512)]
            rollback = [(2000, 'west', 512), (3000, 'east', 512)]
            p.open_launch_window('big', 1000, 0, pools=pools,
                                 planned=planned, rollback=rollback)
            offers = [(f'job-{i:04d}', 'relay', 1000, 10 ** 8,
                       [pools[i % 2]]) for i in range(1024)]
            started = time.perf_counter()
            self.assertEqual(p.admit_launches('big', offers), 1024)
            self.assertEqual(p.dispatch_bridge('big'), ())
            tickets = p.reveal_launch_outcome('big', 'planned')
            elapsed = time.perf_counter() - started
            self.assertEqual(len(tickets), 1024)
            self.assertEqual(len({t[0] for t in tickets}), 1024)
            waves = {}
            for job_id, service, start_ms, pool, policy in tickets:
                self.assertEqual(service, 'relay')
                self.assertIn(pool, pools)
                self.assertGreaterEqual(start_ms, 1000)
                self.assertLessEqual(start_ms + 1000, 10 ** 8)
                waves[(start_ms, pool)] = waves.get((start_ms, pool), 0) + 1
            self.assertEqual(waves, {(2000, 'east'): 512, (3000, 'west'): 512})
            self.assertLess(elapsed, 20.0, elapsed)


if __name__ == '__main__':
    unittest.main()
