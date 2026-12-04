"""Tests for RelayIncident diagnosis, isolation state machine and the
RelayRuntime integration (including real cross-process lock handshakes).

Run with:  python3 -B -m unittest test_relay_incident -v
"""
import os
import sqlite3
import threading
import time
import unittest
from contextlib import closing, contextmanager
from itertools import combinations
from pathlib import Path
from tempfile import TemporaryDirectory

from compat_store import (AttemptPermit, CurrentPolicy, Policies,
                          RelayIncident, RelayIncidentError, RelayRuntime)
from relay_incident_fixtures import run_management, wait_proc_exit
from relay_runtime_fixtures import LOCK_HOLDER, spawn, wait_for_marker


# --- acceptance-scenario topology (task item 1 / 2) ----------------------

SEGMENTS = ['a', 'b', 'c', 'd']

LANES = [
    ('north', 'relay', 'ingest', ['a', 'b', 'c']),
    ('south', 'relay', 'ingest', ['a', 'b', 'c']),
    ('north', 'relay', 'critical', ['d']),
    ('south', 'reserve', 'critical', ['a', 'c']),
    ('west', 'reserve', 'critical', ['b', 'c']),
]
MINIMUMS = {'critical': 1, 'ingest': 0}
TARGETS_RS = [('north', 'relay'), ('south', 'relay')]

BATCH_BLOCKED = [
    ('north', 'p-abc', ['a', 'b', 'c'], 'fail'),
    ('north', 'p-d', ['d'], 'pass'),
    ('north', 'p-c', ['c'], 'unknown'),
]
BATCH_ISOLATABLE = [
    ('north', 'p-abc', ['a', 'b', 'c'], 'fail'),
    ('north', 'p-d', ['d'], 'pass'),
    ('north', 'p-c', ['c'], 'pass'),
]

EXPECTED_LABELS_BLOCKED = {
    ('north', 'relay', 'ingest'): 'down',
    ('south', 'relay', 'ingest'): 'down',
    ('north', 'relay', 'critical'): 'up',
    ('south', 'reserve', 'critical'): 'uncertain',
    ('west', 'reserve', 'critical'): 'uncertain',
}


def topology_stations(root):
    return {
        'north': (root / 'north' / 'station.db', root / 'north' / 'receipts.db'),
        'south': (root / 'south' / 'station.db', root / 'south' / 'receipts.db'),
        'west': (root / 'west' / 'station.db', root / 'west' / 'receipts.db'),
    }


def configure_scenario(incident, root, *, max_faults=1):
    incident.configure(topology_stations(root), SEGMENTS, LANES, MINIMUMS, max_faults)


def build_ticket_world(root):
    """Create the three station DBs and real issued/revealed tickets.

    Each targeted/healthy worker pool gets an executable revealed ticket at
    simulated time 4000 with a 1000 ms timeout and no retries.
    """
    stations = topology_stations(root)
    for name, (station_path, _receipts_path) in stations.items():
        station_path.parent.mkdir(parents=True, exist_ok=True)
        station = Policies(station_path)
        station.write_current('relay', CurrentPolicy(1, 0, 0))
        if name == 'north':
            station.open_launch_window(
                'lw', 1000, 0, pools=['relay'],
                planned=[(4000, 'relay', 1)], rollback=[(4000, 'relay', 1)])
            station.admit_launches('lw', [
                ('north-relay-job', 'relay', 1000, 9000, ['relay'])])
        elif name == 'south':
            station.open_launch_window(
                'lw', 1000, 0, pools=['relay', 'reserve'],
                planned=[(4000, 'relay', 2), (4000, 'reserve', 1)],
                rollback=[(4000, 'relay', 2), (4000, 'reserve', 1)])
            station.admit_launches('lw', [
                ('south-relay-first', 'relay', 1000, 9000, ['relay']),
                ('south-relay-next', 'relay', 1000, 9000, ['relay']),
                ('south-reserve-job', 'relay', 1000, 9000, ['reserve'])])
        else:
            station.open_launch_window(
                'lw', 1000, 0, pools=['reserve'],
                planned=[(4000, 'reserve', 1)], rollback=[(4000, 'reserve', 1)])
            station.admit_launches('lw', [
                ('west-reserve-job', 'relay', 1000, 9000, ['reserve'])])
        bridge = station.dispatch_bridge('lw')
        assert bridge == (), bridge
        station.reveal_launch_outcome('lw', 'planned')
    return stations


# The blocked claim waits on the receipts write lock; the production two-second
# busy budget is enough for the deterministic handshake below, but the test
# runtime extends it so a slow CI scheduler cannot turn the wait into an
# OperationalError.  The claim entry point and the isolation gate are inherited
# unchanged.
class PatientRelayRuntime(RelayRuntime):
    @contextmanager
    def _receipts(self, *, write=False):
        with closing(sqlite3.connect(self.receipts_path, timeout=30)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db


class IncidentContractTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_pre_configuration_operations(self):
        incident = RelayIncident(self.root / 'control.db')
        with self.assertRaises(RelayIncidentError) as caught:
            incident.inspect()
        self.assertEqual(caught.exception.reason, 'not_configured')
        with self.assertRaises(RelayIncidentError) as caught:
            incident.record_observations([])
        self.assertEqual(caught.exception.reason, 'not_configured')
        with self.assertRaises(RelayIncidentError) as caught:
            incident.isolate(1, [('north', 'relay')])
        self.assertEqual(caught.exception.reason, 'not_configured')
        with self.assertRaises(RelayIncidentError) as caught:
            incident.advance_isolation()
        self.assertEqual(caught.exception.reason, 'not_configured')

    def test_configure_once_and_already_configured(self):
        incident = RelayIncident(self.root / 'control.db')
        configure_scenario(incident, self.root)
        with self.assertRaises(RelayIncidentError) as caught:
            configure_scenario(incident, self.root)
        self.assertEqual(caught.exception.reason, 'already_configured')
        # Another process reopening the same control file sees the topology,
        # but no probe batch has been committed yet.
        reopened = RelayIncident(self.root / 'control.db')
        with self.assertRaises(RelayIncidentError) as caught:
            reopened.inspect()
        self.assertEqual(caught.exception.reason, 'evidence_unavailable')

    def test_configuration_input_validation(self):
        def configure_with(**overrides):
            stations = topology_stations(self.root)
            kwargs = dict(stations=stations, segments=SEGMENTS, lanes=LANES,
                          minimums=MINIMUMS, max_faults=1)
            kwargs.update(overrides)
            RelayIncident(self.root / f'c-{len(os.listdir(self.root))}.db').configure(**kwargs)

        with self.assertRaises(ValueError):
            configure_with(stations={})
        with self.assertRaises(ValueError):
            configure_with(segments=[])
        with self.assertRaises(ValueError):
            configure_with(segments=['a', 'b', 'c', 'a'])
        with self.assertRaises(ValueError):
            configure_with(lanes=[])
        with self.assertRaises(ValueError):
            configure_with(lanes=LANES + [LANES[0]])  # duplicate triple
        with self.assertRaises(ValueError):
            configure_with(lanes=[('ghost', 'relay', 'g', ['a'])])
        with self.assertRaises(ValueError):
            configure_with(lanes=[('north', 'relay', 'g', ['a', 'a'])])
        with self.assertRaises(ValueError):
            configure_with(lanes=[('north', 'relay', 'g', ['zzz'])])
        with self.assertRaises(ValueError):
            configure_with(lanes=[('north', 'relay', 'g', [])])
        with self.assertRaises(ValueError):
            configure_with(minimums={'critical': 1, 'ingest': 0, 'extra': 1})
        with self.assertRaises(ValueError):
            configure_with(minimums={'critical': 99, 'ingest': 0})
        with self.assertRaises(ValueError):
            configure_with(minimums={'critical': True, 'ingest': 0})
        with self.assertRaises(ValueError):
            configure_with(max_faults=0)
        with self.assertRaises(ValueError):
            configure_with(max_faults=5)
        with self.assertRaises(ValueError):
            configure_with(max_faults=True)
        with self.assertRaises(ValueError):
            configure_with(max_faults=99)  # exceeds segment count (4)
        # All file paths across stations must be distinct.
        stations = topology_stations(self.root)
        stations['east'] = (stations['north'][0], self.root / 'dup-receipts.db')
        stations['north'] = (stations['north'][0], self.root / 'dup-receipts.db')
        with self.assertRaises(ValueError):
            RelayIncident(self.root / 'dup.db').configure(
                stations, SEGMENTS, LANES, MINIMUMS, 1)
        # Control file must be independent of the station files.
        stations = topology_stations(self.root)
        stations['north'][0].parent.mkdir(parents=True, exist_ok=True)
        with self.assertRaises(ValueError):
            RelayIncident(stations['north'][0]).configure(
                stations, SEGMENTS, LANES, MINIMUMS, 1)

    def test_five_named_pools_per_station_rejected(self):
        stations = {'s': (self.root / 's' / 'station.db',
                          self.root / 's' / 'receipts.db')}
        lanes = [('s', f'p{i}', 'g', ['a']) for i in range(5)]
        with self.assertRaises(ValueError):
            RelayIncident(self.root / 'pools.db').configure(
                stations, ['a'], lanes, {'g': 0}, 1)
        lanes = [('s', f'p{i}', 'g', ['a']) for i in range(4)]
        lanes.append(('s', None, 'g2', ['a']))
        RelayIncident(self.root / 'pools-ok.db').configure(
            stations, ['a'], lanes, {'g': 0, 'g2': 0}, 1)

    def test_observation_batch_validation_and_revisions(self):
        incident = RelayIncident(self.root / 'obs.db')
        configure_scenario(incident, self.root)
        with self.assertRaises(ValueError):
            incident.record_observations('not-a-batch')
        with self.assertRaises(ValueError):
            incident.record_observations([
                ('north', 'p1', ['a'], 'pass')] * 257)
        with self.assertRaises(ValueError):
            incident.record_observations([('north', 'p1', ['a'], 'maybe')])
        with self.assertRaises(ValueError):
            incident.record_observations([('ghost', 'p1', ['a'], 'pass')])
        with self.assertRaises(ValueError):
            incident.record_observations([
                ('north', 'p1', ['a'], 'pass'),
                ('north', 'p1', ['b'], 'fail')])
        with self.assertRaises(ValueError):
            incident.record_observations([('north', 'p1', ['a'], 'pass', 'extra')])
        self.assertEqual(incident.record_observations([]), 1)
        self.assertEqual(incident.record_observations(BATCH_BLOCKED), 2)
        # Boolean revision is not an integer.
        with self.assertRaises(ValueError):
            incident.isolate(True, TARGETS_RS)
        with self.assertRaises(ValueError):
            incident.isolate(0, TARGETS_RS)
        with self.assertRaises(ValueError):
            incident.isolate(2 ** 53, TARGETS_RS)
        with self.assertRaises(ValueError):
            incident.isolate(2, [])
        with self.assertRaises(ValueError):
            incident.isolate(2, TARGETS_RS + TARGETS_RS[:1])  # duplicates
        with self.assertRaises(ValueError):
            incident.isolate(2, [('north', 'ghost-pool')])

    def test_evidence_unavailable_before_first_batch(self):
        incident = RelayIncident(self.root / 'ev.db')
        configure_scenario(incident, self.root)
        with self.assertRaises(RelayIncidentError) as caught:
            incident.inspect()
        self.assertEqual(caught.exception.reason, 'evidence_unavailable')
        with self.assertRaises(RelayIncidentError) as caught:
            incident.isolate(1, TARGETS_RS)
        self.assertEqual(caught.exception.reason, 'evidence_unavailable')


class ScenarioOneAcceptanceTests(unittest.TestCase):
    """Task acceptance item 1: labels, protection refusal, stale revision,
    contradiction and target_not_down checks, then successful isolation."""

    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.stations = build_ticket_world(self.root)
        self.incident = RelayIncident(self.root / 'control.db')
        configure_scenario(self.incident, self.root)
        self.runtimes = {}
        for name in ('north', 'south', 'west'):
            station_path, receipts_path = self.stations[name]
            self.runtimes[name] = RelayRuntime(
                Policies(station_path), receipts_path,
                incident=self.incident, station_id=name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_full_diagnosis_and_isolation_flow(self):
        inc = self.incident
        # --- batch 1: incomplete evidence -----------------------------
        rev1 = inc.record_observations(BATCH_BLOCKED)
        self.assertEqual(rev1, 1)
        revision, labels = inc.inspect()
        self.assertEqual(revision, 1)
        self.assertEqual(labels, EXPECTED_LABELS_BLOCKED)

        # Both relay target pools really can claim before isolation.
        north_permit = self.runtimes['north'].poll_attempt('lw', 'relay', 4000)
        self.assertEqual(north_permit, AttemptPermit(
            'lw', 'north-relay-job', 'relay', 1, 4000, 5000))
        south_permit = self.runtimes['south'].poll_attempt('lw', 'relay', 4000)
        self.assertEqual(south_permit, AttemptPermit(
            'lw', 'south-relay-first', 'relay', 1, 4000, 5000))

        # Isolating both relay pools fails the protection margin.
        with self.assertRaises(RelayIncidentError) as caught:
            inc.isolate(rev1, TARGETS_RS)
        self.assertEqual(caught.exception.reason, 'protection_unmet')
        # No action was accepted and the pools keep issuing.
        with sqlite3.connect(self.root / 'control.db') as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM isolation_action').fetchone()[0], 0)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM isolation_targets').fetchone()[0], 0)
        self.assertEqual(
            self.runtimes['north'].poll_attempt('lw', 'relay', 4001), north_permit)
        self.assertEqual(
            self.runtimes['south'].poll_attempt('lw', 'relay', 4001), south_permit)

        # A pool holding only uncertain lanes cannot be a target.
        with self.assertRaises(RelayIncidentError) as caught:
            inc.isolate(rev1, [('south', 'reserve')])
        self.assertEqual(caught.exception.reason, 'target_not_down')
        with self.assertRaises(RelayIncidentError) as caught:
            inc.isolate(rev1, [('west', 'reserve')])
        self.assertEqual(caught.exception.reason, 'target_not_down')
        with sqlite3.connect(self.root / 'control.db') as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM isolation_action').fetchone()[0], 0)

        # Contradictory evidence on a separate control database.
        bad = RelayIncident(self.root / 'bad-control.db')
        configure_scenario(bad, self.root)
        bad.record_observations([
            ('north', 'c-pass', ['a'], 'pass'),
            ('north', 'c-fail', ['a'], 'fail'),
        ])
        with self.assertRaises(RelayIncidentError) as caught:
            bad.inspect()
        self.assertEqual(caught.exception.reason, 'inconsistent_evidence')
        with self.assertRaises(RelayIncidentError) as caught:
            bad.isolate(1, TARGETS_RS)
        self.assertEqual(caught.exception.reason, 'inconsistent_evidence')
        with sqlite3.connect(self.root / 'bad-control.db') as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM isolation_action').fetchone()[0], 0)

        # --- batch 2: [c] now passes; labels stay the same -------------
        rev2 = inc.record_observations(BATCH_ISOLATABLE)
        self.assertEqual(rev2, 2)
        _revision2, labels2 = inc.inspect()
        self.assertEqual(labels2, EXPECTED_LABELS_BLOCKED)

        # The old revision is no longer current.
        with self.assertRaises(RelayIncidentError) as caught:
            inc.isolate(rev1, TARGETS_RS)
        self.assertEqual(caught.exception.reason, 'stale_revision')
        with sqlite3.connect(self.root / 'control.db') as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM isolation_action').fetchone()[0], 0)

        # Accept with reversed input order; identity is order independent.
        state, guarded = inc.isolate(rev2, list(reversed(TARGETS_RS)))
        self.assertEqual((state, guarded),
                         ('active', (('north', 'relay'), ('south', 'relay'))))

        # Re-submit the same revision/set from a freshly reopened process.
        reopened = RelayIncident(self.root / 'control.db')
        state2, guarded2 = reopened.isolate(rev2, list(reversed(TARGETS_RS)))
        self.assertEqual((state2, guarded2),
                         ('active', (('north', 'relay'), ('south', 'relay'))))
        self.assertEqual(reopened.advance_isolation(),
                         ('active', (('north', 'relay'), ('south', 'relay'))))

        # New observations do not lift the fixed action; the stored revision
        # still replays the original action, while other requests conflict.
        inc.record_observations(BATCH_ISOLATABLE)  # revision 3
        state3, guarded3 = inc.isolate(rev2, TARGETS_RS)
        self.assertEqual((state3, guarded3),
                         ('active', (('north', 'relay'), ('south', 'relay'))))
        with self.assertRaises(RelayIncidentError) as caught:
            inc.isolate(3, [('west', 'reserve')])
        self.assertEqual(caught.exception.reason, 'isolation_exists')

        # --- worker entry points honour the confirmed effects ----------
        self.assertIsNone(self.runtimes['north'].poll_attempt('lw', 'relay', 4100))
        self.assertIsNone(self.runtimes['south'].poll_attempt('lw', 'relay', 4100))
        # The already-open south permit still reports under the old rules.
        self.assertEqual(
            self.runtimes['south'].finish_attempt(south_permit, 4500, 'delivered'),
            'delivered')
        # The healthy west reserve pool still claims a real permit.
        west_permit = self.runtimes['west'].poll_attempt('lw', 'reserve', 4000)
        self.assertEqual(west_permit, AttemptPermit(
            'lw', 'west-reserve-job', 'reserve', 1, 4000, 5000))
        self.assertEqual(
            self.runtimes['west'].poll_attempt('lw', 'reserve', 4100), west_permit)

        # A legacy two-argument runtime on the same files keeps the old
        # contract (it has no incident handle and cannot be gated).
        legacy = RelayRuntime(Policies(self.stations['west'][0]),
                              self.stations['west'][1])
        self.assertEqual(legacy.poll_attempt('lw', 'reserve', 4200), west_permit)


class ScenarioTwoLockHandshakeTests(unittest.TestCase):
    """Task acceptance item 2: cross-process management while a receipts
    write lock is held, partial applying, blocked-claim ordering and advance."""

    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.stations = build_ticket_world(self.root)
        self.control = self.root / 'incident-control.db'
        self.incident = RelayIncident(self.control)
        configure_scenario(self.incident, self.root)
        self.rev = self.incident.record_observations(BATCH_ISOLATABLE)
        self.assertEqual(self.rev, 1)
        self.runtimes = {}
        for name in ('north', 'south', 'west'):
            station_path, receipts_path = self.stations[name]
            runtime_cls = PatientRelayRuntime if name == 'north' else RelayRuntime
            self.runtimes[name] = runtime_cls(
                Policies(station_path), receipts_path,
                incident=self.incident, station_id=name)
        # WAL makes the held writer lock the same kind of lock the task uses.
        with sqlite3.connect(self.stations['north'][1]) as db:
            db.execute('PRAGMA journal_mode=WAL')
        self.holder = None
        self.release_marker = None

    def release_holder(self):
        if self.holder is None:
            return
        if self.release_marker is not None:
            self.release_marker.touch()
        wait_proc_exit(self.holder)
        if self.holder.poll() is None:
            self.holder.kill()
            self.holder.wait()
        if self.holder.stderr is not None:
            self.holder.stderr.close()
        self.holder = None

    def tearDown(self):
        self.release_holder()
        self.tmp.cleanup()

    def hold_north_receipts_lock(self):
        ready = self.root / 'north-lock-ready'
        release = self.root / 'north-lock-release'
        self.holder = spawn(LOCK_HOLDER, self.stations['north'][1], ready, release)
        wait_for_marker(ready, self.holder)
        self.release_marker = release

    def test_management_returns_partial_and_advance_completes(self):
        north_rt = self.runtimes['north']
        south_rt = self.runtimes['south']
        west_rt = self.runtimes['west']

        # south/relay opens a still-valid permit before any isolation.
        south_permit = south_rt.poll_attempt('lw', 'relay', 4000)
        self.assertEqual(south_permit.job_id, 'south-relay-first')

        # Hold the north receipts write lock, then start the north claim; it
        # blocks inside the receipts write transaction.
        self.hold_north_receipts_lock()
        claim_outcome = {}

        def blocked_claim():
            try:
                claim_outcome['permit'] = north_rt.poll_attempt('lw', 'relay', 4000)
            except BaseException as exc:  # noqa: BLE001 - captured for assertion
                claim_outcome['exc'] = exc

        claim_thread = threading.Thread(target=blocked_claim, daemon=True)
        claim_thread.start()
        time.sleep(0.3)  # let the claim reach the lock wait

        # A separate management process submits the isolation while the lock
        # is still held.  Its north effect cannot take the receipts lock;
        # south's effect succeeds immediately.
        result = run_management(
            self.control,
            {'op': 'isolate', 'revision': self.rev,
             'targets': [['north', 'relay'], ['south', 'relay']]},
            self.root, 'iso-partial')
        self.assertTrue(result['ok'], result)
        self.assertEqual(result['state'], 'applying')
        self.assertEqual(result['guarded'], [['south', 'relay']])
        # The management child has exited; the external lock is still held.
        self.assertIsNone(self.holder.poll())
        self.assertFalse(self.release_marker.exists())
        self.assertTrue(claim_thread.is_alive())

        # Already-effective south stops issuing even though its old permit is
        # still open; the healthy west reserve pool really claims a permit.
        self.assertIsNone(south_rt.poll_attempt('lw', 'relay', 4100))
        west_permit = west_rt.poll_attempt('lw', 'reserve', 4000)
        self.assertEqual(west_permit, AttemptPermit(
            'lw', 'west-reserve-job', 'reserve', 1, 4000, 5000))

        # Release the receipts lock and let the blocked claim finish before
        # any advance in a new process.  With north still pending this claim
        # follows the original contract and opens its permit (the explicitly
        # allowed partial-effect outcome).
        self.release_holder()
        claim_thread.join(timeout=35)
        self.assertFalse(claim_thread.is_alive())
        self.assertNotIn('exc', claim_outcome, claim_outcome.get('exc'))
        raced_permit = claim_outcome.get('permit')
        self.assertIsInstance(raced_permit, AttemptPermit)
        self.assertEqual((raced_permit.job_id, raced_permit.pool,
                          raced_permit.attempt_no),
                         ('north-relay-job', 'relay', 1))

        north_reader = RelayRuntime(
            Policies(self.stations['north'][0]), self.stations['north'][1],
            incident=self.incident, station_id='north')
        self.assertEqual(north_reader.delivery_state('lw', 'north-relay-job'),
                         ('in_flight', 1))

        # A new management process advances to active.
        advanced = run_management(self.control, {'op': 'advance'},
                                  self.root, 'advance-1')
        self.assertTrue(advanced['ok'], advanced)
        self.assertEqual(advanced['state'], 'active')
        self.assertEqual(advanced['guarded'],
                         [['north', 'relay'], ['south', 'relay']])

        # Both affected pools now return no permit.
        self.assertIsNone(north_rt.poll_attempt('lw', 'relay', 4200))
        self.assertIsNone(south_rt.poll_attempt('lw', 'relay', 4200))
        # The healthy pool keeps returning its live permit.
        self.assertEqual(west_rt.poll_attempt('lw', 'reserve', 4100), west_permit)

        # The original south permit still reports; its later ticket gets none.
        self.assertEqual(
            south_rt.finish_attempt(south_permit, 4500, 'delivered'), 'delivered')
        self.assertIsNone(south_rt.poll_attempt('lw', 'relay', 4600))
        south_reader = RelayRuntime(
            Policies(self.stations['south'][0]), self.stations['south'][1],
            incident=self.incident, station_id='south')
        self.assertEqual(south_reader.delivery_state('lw', 'south-relay-first'),
                         ('delivered', 1))
        self.assertEqual(south_reader.delivery_state('lw', 'south-relay-next'),
                         ('scheduled', 0))
        self.assertEqual(north_reader.delivery_state('lw', 'north-relay-job'),
                         ('in_flight', 1))

        # Same revision, reversed targets, fresh process: same active result.
        replay = run_management(
            self.control,
            {'op': 'isolate', 'revision': self.rev,
             'targets': [['south', 'relay'], ['north', 'relay']]},
            self.root, 'iso-replay')
        self.assertTrue(replay['ok'], replay)
        self.assertEqual(replay['state'], 'active')
        self.assertEqual(replay['guarded'],
                         [['north', 'relay'], ['south', 'relay']])
        # In-process replay through a reopened incident agrees.
        reopened = RelayIncident(self.control)
        self.assertEqual(
            reopened.isolate(self.rev, [('south', 'relay'), ('north', 'relay')]),
            ('active', (('north', 'relay'), ('south', 'relay'))))

    def test_blocked_claim_abstains_when_marker_committed_first(self):
        """If the effective marker is committed while a claim waits on the
        receipts lock, the post-lock gate must prevent any new attempt."""
        north_rt = self.runtimes['north']
        self.hold_north_receipts_lock()
        outcome = {}

        def blocked_claim():
            try:
                outcome['permit'] = north_rt.poll_attempt('lw', 'relay', 4000)
            except BaseException as exc:  # noqa: BLE001
                outcome['exc'] = exc

        thread = threading.Thread(target=blocked_claim, daemon=True)
        thread.start()
        time.sleep(0.3)
        # Emulate a control-first effect commit happening during the wait.
        with sqlite3.connect(self.control) as db:
            db.execute(
                "INSERT INTO isolation_targets (station, pool_key, position, effective) "
                "VALUES ('north', 'relay', 0, 1) "
                "ON CONFLICT(station, pool_key) DO UPDATE SET effective=1")
            db.commit()
        self.release_holder()
        thread.join(timeout=35)
        self.assertFalse(thread.is_alive())
        self.assertNotIn('exc', outcome, outcome.get('exc'))
        self.assertIsNone(outcome['permit'])
        reader = RelayRuntime(
            Policies(self.stations['north'][0]), self.stations['north'][1],
            incident=self.incident, station_id='north')
        self.assertEqual(reader.delivery_state('lw', 'north-relay-job'),
                         ('scheduled', 0))


class ApplyingPersistenceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.stations = build_ticket_world(self.root)

    def tearDown(self):
        self.tmp.cleanup()

    def test_partial_effect_survives_process_and_advances_reopened(self):
        control = self.root / 'partial.db'
        incident = RelayIncident(control)
        configure_scenario(incident, self.root)
        revision = incident.record_observations(BATCH_ISOLATABLE)
        north_path = self.stations['north'][1]
        south_path = self.stations['south'][1]
        # Create the workers (and receipt tables) before locking.
        RelayRuntime(Policies(self.stations['north'][0]), north_path,
                     incident=incident, station_id='north')
        RelayRuntime(Policies(self.stations['south'][0]), south_path,
                     incident=incident, station_id='south')

        ready = threading.Event()
        release = threading.Event()
        holder_errors = []

        def hold():
            conn = None
            try:
                conn = sqlite3.connect(north_path)
                conn.execute('BEGIN IMMEDIATE')
                ready.set()
                release.wait(timeout=15)
                conn.rollback()
                conn.close()
            except BaseException as exc:  # noqa: BLE001
                holder_errors.append(exc)
                ready.set()
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except sqlite3.Error:
                        pass

        lock_thread = threading.Thread(target=hold, daemon=True)
        lock_thread.start()
        self.assertTrue(ready.wait(timeout=5))
        try:
            state, guarded = incident.isolate(
                revision, [('north', 'relay'), ('south', 'relay')])
            self.assertEqual((state, guarded),
                             ('applying', (('south', 'relay'),)))
        finally:
            release.set()
            lock_thread.join(timeout=10)
        self.assertEqual(holder_errors, [])

        # A new process reopening the control file continues the action.
        reopened = RelayIncident(control)
        self.assertEqual(reopened.advance_isolation(),
                         ('active', (('north', 'relay'), ('south', 'relay'))))
        self.assertEqual(reopened.advance_isolation(),
                         ('active', (('north', 'relay'), ('south', 'relay'))))

    def test_advance_without_action_is_no_isolation(self):
        incident = RelayIncident(self.root / 'no-action.db')
        configure_scenario(incident, self.root)
        with self.assertRaises(RelayIncidentError) as caught:
            incident.advance_isolation()
        self.assertEqual(caught.exception.reason, 'no_isolation')


class WorkerWiringTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.stations = build_ticket_world(self.root)
        self.incident = RelayIncident(self.root / 'wiring.db')
        configure_scenario(self.incident, self.root)

    def tearDown(self):
        self.tmp.cleanup()

    def test_worker_parameter_pair_and_path_verification(self):
        sp, rp = self.stations['north']
        station = Policies(sp)
        # Legacy two-argument construction still works.
        legacy = RelayRuntime(station, rp)
        self.assertIsNone(legacy.incident)
        # Exactly one of the new parameters is rejected.
        with self.assertRaises(ValueError):
            RelayRuntime(station, rp, incident=self.incident)
        with self.assertRaises(ValueError):
            RelayRuntime(station, rp, station_id='north')
        # Wrong incident type.
        with self.assertRaises(ValueError):
            RelayRuntime(station, rp, incident=object(), station_id='north')
        # Unregistered station id.
        with self.assertRaises(ValueError):
            RelayRuntime(station, rp, incident=self.incident, station_id='east')
        # Mismatched receipts path.
        with self.assertRaises(ValueError):
            RelayRuntime(station, self.root / 'other-receipts.db',
                         incident=self.incident, station_id='north')
        # Mismatched station path (a different Policies file).
        other_station = self.root / 'other-station.db'
        Policies(other_station)
        with self.assertRaises(ValueError):
            RelayRuntime(Policies(other_station), rp,
                         incident=self.incident, station_id='north')
        # Correct wiring.
        runtime = RelayRuntime(station, rp, incident=self.incident,
                               station_id='north')
        self.assertFalse(runtime._pool_guarded('relay'))
        self.assertFalse(runtime._pool_guarded(None))


# --- independent exhaustive oracle for diagnosis ------------------------

def oracle_compatible_sets(segments, reports, max_faults):
    index = {name: i for i, name in enumerate(segments)}
    compatible = []
    for size in range(max_faults + 1):
        for combo in combinations(range(len(segments)), size):
            fault_set = 0
            for i in combo:
                fault_set |= 1 << i
            ok = True
            for _observer, _probe, path, result in reports:
                mask = 0
                for name in path:
                    mask |= 1 << index[name]
                if result == 'pass' and fault_set & mask:
                    ok = False
                    break
                if result == 'fail' and not (fault_set & mask):
                    ok = False
                    break
            if ok:
                compatible.append(fault_set)
    return compatible


def oracle_labels(lanes, segments, compatible):
    index = {name: i for i, name in enumerate(segments)}
    masks = []
    for _station, _pool, _group, path in lanes:
        mask = 0
        for name in path:
            mask |= 1 << index[name]
        masks.append(mask)
    union = 0
    for fault_set in compatible:
        union |= fault_set
    labels = {}
    for lane, mask in zip(lanes, masks):
        key = (lane[0], lane[1], lane[2])
        if mask & union == 0:
            labels[key] = 'up'
        elif any(fault_set & mask == 0 for fault_set in compatible):
            labels[key] = 'uncertain'
        else:
            labels[key] = 'down'
    return labels


def oracle_protection(lanes, segment_index, minimums, compatible, targets):
    target_set = set(targets)
    remaining = []
    for lane in lanes:
        if (lane[0], lane[1]) not in target_set:
            mask = 0
            for name in lane[3]:
                mask |= 1 << segment_index[name]
            remaining.append((lane[2], mask))
    for fault_set in compatible:
        healthy = {group: 0 for group in minimums}
        for group, mask in remaining:
            if fault_set & mask == 0:
                healthy[group] += 1
        for group, required in minimums.items():
            if healthy[group] < required:
                return False
    return True


class DiagnosisEnumerationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_64_segments_four_disjoint_pair_failures(self):
        # 8 segments form four disjoint two-segment paths; 56 unrelated.
        pair_segments = [f'p{i}{side}' for i in range(4) for side in ('a', 'b')]
        unrelated = [f'u{i:02d}' for i in range(56)]
        segments = pair_segments + unrelated
        self.assertEqual(len(segments), 64)
        pair_paths = [[f'p{i}a', f'p{i}b'] for i in range(4)]
        stations = {f's{i}': (self.root / f's{i}' / 'station.db',
                              self.root / f's{i}' / 'receipts.db')
                    for i in range(4)}
        lanes = []
        # Distinct (station, pool, group) triples while sharing group names:
        # the four pair lanes all belong to group "pair" on four stations.
        for i, path in enumerate(pair_paths):
            lanes.append((f's{i}', 'relay', 'pair', path))
        for i in range(4):
            lanes.append((f's{i}', 'standby', 'health', [f'u{i:02d}']))
        lanes.append(('s0', 'cross', 'mix', ['p0a', 'p1a']))
        lanes.append(('s1', 'cross', 'mix', ['p2a', 'p3a']))
        minimums = {'pair': 0, 'health': 0, 'mix': 0}
        reports = [(f's{i}', f'fp{i}', path, 'fail')
                   for i, path in enumerate(pair_paths)]

        incident = RelayIncident(self.root / 'scale64.db')
        incident.configure(stations, segments, lanes, minimums, 4)
        revision = incident.record_observations(reports)
        self.assertEqual(revision, 1)
        _rev, labels = incident.inspect()

        expected_sets = oracle_compatible_sets(segments, reports, 4)
        # Exactly one faulty segment in each disjoint pair, nowhere else.
        self.assertEqual(len(expected_sets), 2 ** 4)
        expected_labels = oracle_labels(lanes, segments, expected_sets)
        self.assertEqual(labels, expected_labels)
        for i in range(4):
            self.assertEqual(labels[(f's{i}', 'relay', 'pair')], 'down')
            self.assertEqual(labels[(f's{i}', 'standby', 'health')], 'up')
        self.assertEqual(labels[('s0', 'cross', 'mix')], 'uncertain')
        self.assertEqual(labels[('s1', 'cross', 'mix')], 'uncertain')

        # max_faults=3 makes the four disjoint fail paths impossible.
        bad = RelayIncident(self.root / 'scale64-bad.db')
        bad.configure(stations, segments, lanes, minimums, 3)
        bad.record_observations(reports)
        with self.assertRaises(RelayIncidentError) as caught:
            bad.inspect()
        self.assertEqual(caught.exception.reason, 'inconsistent_evidence')

    def test_exhaustive_small_topology_matches_oracle(self):
        segments = ['a', 'b', 'c', 'd']
        stations = {'n': (self.root / 'n' / 'station.db',
                          self.root / 'n' / 'receipts.db'),
                    'm': (self.root / 'm' / 'station.db',
                          self.root / 'm' / 'receipts.db')}
        lanes = [
            ('n', 'relay', 'g1', ['a', 'b']),
            ('n', 'relay', 'g2', ['c']),
            ('n', 'reserve', 'g1', ['b', 'c']),
            ('n', None, 'g3', ['d']),
            ('m', 'relay', 'g2', ['a', 'd']),
        ]
        minimums = {'g1': 0, 'g2': 1, 'g3': 0}
        batches = [
            ([], 2),
            ([('n', 'q1', ['a'], 'pass'), ('n', 'q2', ['b'], 'pass')], 2),
            ([('n', 'q1', ['a', 'b'], 'fail')], 2),
            ([('n', 'q1', ['a'], 'unknown')], 2),
            ([('n', 'q1', ['a'], 'pass'), ('n', 'q2', ['a'], 'fail')], 2),
            ([('n', 'q1', ['a', 'b'], 'fail'),
              ('n', 'q2', ['c', 'd'], 'fail')], 1),
        ]
        target_choices = [
            [('n', 'relay')],
            [('n', 'reserve')],
            [('n', None)],
            [('m', 'relay')],
            [('n', 'relay'), ('n', 'reserve')],
        ]
        case_index = 0
        segment_index = {name: i for i, name in enumerate(segments)}
        for reports, max_faults in batches:
            oracle_sets = oracle_compatible_sets(segments, reports, max_faults)
            control = self.root / f'case-{case_index}.db'
            incident = RelayIncident(control)
            incident.configure(stations, segments, lanes, minimums, max_faults)
            incident.record_observations(reports)
            if not oracle_sets:
                with self.assertRaises(RelayIncidentError) as caught:
                    incident.inspect()
                self.assertEqual(caught.exception.reason, 'inconsistent_evidence')
            else:
                _rev, labels = incident.inspect()
                self.assertEqual(labels, oracle_labels(lanes, segments, oracle_sets))

            # Compare the public isolate decision against the oracle for every
            # target choice, using a fresh control file per accepted action.
            for choice_index, targets in enumerate(target_choices):
                case_control = self.root / f'iso-{case_index}-{choice_index}.db'
                iso = RelayIncident(case_control)
                iso.configure(stations, segments, lanes, minimums, max_faults)
                iso.record_observations(reports)
                expected_reason = None
                if not oracle_sets:
                    expected_reason = 'inconsistent_evidence'
                else:
                    expected_labels = oracle_labels(lanes, segments, oracle_sets)
                    for target in targets:
                        if not any(lab == 'down' for (st, pool, _g), lab
                                   in expected_labels.items()
                                   if (st, pool) == target):
                            expected_reason = 'target_not_down'
                            break
                    if expected_reason is None and not oracle_protection(
                            lanes, segment_index, minimums, oracle_sets, targets):
                        expected_reason = 'protection_unmet'
                if expected_reason is not None:
                    with self.assertRaises(RelayIncidentError) as caught:
                        iso.isolate(1, targets)
                    self.assertEqual(caught.exception.reason, expected_reason,
                                     (reports, targets, caught.exception.reason))
                    with sqlite3.connect(case_control) as db:
                        self.assertEqual(
                            db.execute('SELECT COUNT(*) FROM isolation_action').fetchone()[0], 0)
                else:
                    state, guarded = iso.isolate(1, targets)
                    self.assertEqual(state, 'active')
                    self.assertEqual(list(guarded),
                                     sorted(targets, key=lambda t: (
                                         t[0], 0 if t[1] is None else 1,
                                         t[1] or '')))
            case_index += 1

    def test_empty_batch_labels_all_uncertain_except_none_forced(self):
        # With an empty batch and max_faults>=1 the empty fault set is
        # compatible, so no lane is down; every segment is a possible fault
        # so no lane is up either.
        segments = ['a', 'b']
        stations = {'n': (self.root / 'n' / 's.db', self.root / 'n' / 'r.db')}
        lanes = [('n', 'p', 'g', ['a']), ('n', 'p', 'g2', ['a', 'b'])]
        incident = RelayIncident(self.root / 'empty.db')
        incident.configure(stations, segments, lanes, {'g': 0, 'g2': 0}, 2)
        incident.record_observations([])
        _rev, labels = incident.inspect()
        self.assertEqual(set(labels.values()), {'uncertain'})


if __name__ == '__main__':
    unittest.main()
