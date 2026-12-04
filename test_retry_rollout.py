import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from compat_store import (BUDGET_EXCEEDED, MISSING_SERVICE, CurrentPolicy, Policies,
                          RetryRolloutError, TARGET_REQUIRES_JITTER)


def burst_retries_naive(policy, start_ms, end_ms, arrivals, probe_ms):
    """A literal millisecond-by-millisecond replay used as an independent oracle."""
    step = policy.timeout_seconds * 1000 + (
        policy.timeout_seconds * 1000 if policy.jitter_ms is None
        else policy.jitter_ms)
    total = 0
    for send_ms in range(start_ms, end_ms):
        for attempt in range(1, policy.retries + 1):
            if send_ms + attempt * step == probe_ms:
                total += arrivals
    return total


class RetryPressureTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.station = Policies(Path(self.tmp.name) / 'station.db')
        self.station.write_current('zero-wait', CurrentPolicy(1, 1, 0))
        self.station.write_current('jittered', CurrentPolicy(1, 1, 1000))
        self.station.write_current('unconfigured', CurrentPolicy(2, 1, None))
        self.station.write_current('multi', CurrentPolicy(1, 3, 0))
        self.station.write_current('no-retry', CurrentPolicy(1, 0, 0))

    def tearDown(self):
        self.tmp.cleanup()

    def test_step_and_baseline_acceptance_timeline(self):
        # (timeout, retries, jitter): explicit 0 -> step 1000, explicit wait
        # -> timeout + jitter, None -> two whole timeouts.
        bursts = [('zero-wait', 1000, 1001, 1),
                  ('jittered', 1000, 1001, 1),
                  ('unconfigured', 1000, 1001, 1)]
        probes = [1000, 2000, 3000, 4000]
        # Retries land at 2000, 3000 and 4000 respectively; nothing starts at
        # the first-send millisecond, and the unconfigured policy's step is
        # 4000 so it has nothing at 3000.
        self.assertEqual(self.station.inspect_retry_pressure(bursts, probes),
                         (0, 1, 1, 0))

    def test_arrival_window_boundaries_and_tail(self):
        # Two arrivals per millisecond over [10, 14); step 1000, one retry.
        bursts = [('zero-wait', 10, 14, 2)]
        # The retry of the m=10 send starts at 1010; nothing starts at 1009.
        self.assertEqual(self.station.inspect_retry_pressure(bursts, [1009]), (0,))
        self.assertEqual(self.station.inspect_retry_pressure(bursts, [1010]), (2,))
        # Each probe sees exactly one send's retry because the step dwarfs the
        # window; the last send (m=13) still retries at 1013, after the window.
        self.assertEqual(self.station.inspect_retry_pressure(bursts, [1013]), (2,))
        # end_ms is exclusive: m=14 never sent, so nothing starts at 1014.
        self.assertEqual(self.station.inspect_retry_pressure(bursts, [1014]), (0,))
        self.assertEqual(self.station.inspect_retry_pressure(bursts, [1015]), (0,))

    def test_overlapping_retry_lanes_and_end_boundary(self):
        # Three retries per send on a window longer than the step: different
        # retry lanes of different sends coincide at one probe millisecond.
        bursts = [('multi', 0, 2500, 1)]
        probes = [999, 1000, 3000, 3499, 3500, 4000]
        # 3000: m=2000's 1st, m=1000's 2nd and m=0's 3rd retry all start.
        # 3499: three lanes (m=2499's 1st, m=1499's 2nd, m=499's 3rd);
        # 3500: m=2500 never sent, leaving two lanes.
        self.assertEqual(self.station.inspect_retry_pressure(bursts, probes),
                         (0, 1, 3, 3, 2, 2))

    def test_overlapping_and_duplicate_bursts_sum(self):
        bursts = [('zero-wait', 10, 12, 3),
                  ('zero-wait', 11, 13, 5),   # overlaps the first burst
                  ('zero-wait', 10, 12, 3)]   # identical entry counts on its own
        self.assertEqual(self.station.inspect_retry_pressure(bursts, [1011]),
                         (3 + 5 + 3,))

    def test_multiple_retries_per_send(self):
        # Three retries at 1000, 2000, 3000 after each send in [0, 2).
        bursts = [('multi', 0, 2, 1)]
        self.assertEqual(self.station.inspect_retry_pressure(
            bursts, [999, 1000, 1001, 2000, 3000, 4000]),
            (0, 1, 1, 1, 1, 0))

    def test_retries_zero_and_missing_service(self):
        self.assertEqual(self.station.inspect_retry_pressure(
            [('no-retry', 0, 100, 7)], [50, 1000]), (0, 0))
        with self.assertRaises(RetryRolloutError) as caught:
            self.station.inspect_retry_pressure(
                [('absent-zz', 0, 1, 1), ('absent-aa', 0, 1, 1)], [1000])
        self.assertEqual(caught.exception.reason, 'missing_current_policy')
        self.assertEqual(caught.exception.service, 'absent-aa')

    def test_matches_naive_replay_oracle(self):
        import random
        rng = random.Random(7)
        policies = {name: self.station.read_current(name)
                    for name in ('zero-wait', 'jittered', 'unconfigured', 'multi')}
        bursts = []
        for _ in range(30):
            name = rng.choice(tuple(policies))
            start = rng.randrange(0, 5000)
            end = start + rng.randrange(1, 400)
            bursts.append((name, start, end, rng.randrange(1, 8)))
        probes = [rng.randrange(0, 12000) for _ in range(40)]
        probes = sorted(set(probes))
        actual = self.station.inspect_retry_pressure(bursts, probes)
        for probe, count in zip(probes, actual):
            expected = sum(burst_retries_naive(policies[name], start, end,
                                               arrivals, probe)
                           for name, start, end, arrivals in bursts)
            self.assertEqual(count, expected, f'mismatch at probe {probe}')

    def test_validation(self):
        good_burst = ('zero-wait', 0, 1, 1)
        good_probes = [1000]
        with self.assertRaises(ValueError):
            self.station.inspect_retry_pressure([], good_probes)
        with self.assertRaises(ValueError):
            self.station.inspect_retry_pressure([good_burst] * 8193, good_probes)
        with self.assertRaises(ValueError):
            self.station.inspect_retry_pressure([('zero-wait', 0, 1)], good_probes)
        with self.assertRaises(ValueError):
            self.station.inspect_retry_pressure([('', 0, 1, 1)], good_probes)
        with self.assertRaises(ValueError):
            self.station.inspect_retry_pressure([('zero-wait', True, 1, 1)], good_probes)
        with self.assertRaises(ValueError):
            self.station.inspect_retry_pressure(
                [('zero-wait', 0, 1 + 86_400_000, 1)], good_probes)
        with self.assertRaises(ValueError):
            self.station.inspect_retry_pressure([('zero-wait', 5, 5, 1)], good_probes)
        with self.assertRaises(ValueError):
            self.station.inspect_retry_pressure(
                [('zero-wait', 0, 1, 1025)], good_probes)
        with self.assertRaises(ValueError):
            self.station.inspect_retry_pressure(
                [('zero-wait', 0, 1, True)], good_probes)
        with self.assertRaises(ValueError):
            self.station.inspect_retry_pressure([good_burst], [])
        with self.assertRaises(ValueError):
            self.station.inspect_retry_pressure([good_burst], [1] * 129)
        with self.assertRaises(ValueError):
            self.station.inspect_retry_pressure([good_burst], [1, 1])
        with self.assertRaises(ValueError):
            self.station.inspect_retry_pressure([good_burst], [-1])
        with self.assertRaises(ValueError):
            self.station.inspect_retry_pressure(
                [good_burst], [2 ** 53])
        for bad_container in ('x', {1: 2}, 7):
            with self.assertRaises(ValueError):
                self.station.inspect_retry_pressure(bad_container, good_probes)
            with self.assertRaises(ValueError):
                self.station.inspect_retry_pressure([good_burst], bad_container)


class RetryRolloutTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        root = Path(self.tmp.name)
        self.center = Policies(root / 'center.db')
        self.station = Policies(root / 'station.db')
        self.local = {'edge-a': CurrentPolicy(1, 1, 0),
                      'edge-b': CurrentPolicy(1, 1, 1000),
                      'edge-c': CurrentPolicy(2, 1, 1000)}
        self.remote = {'edge-a': CurrentPolicy(1, 1, 1000),
                       'edge-b': CurrentPolicy(1, 1, 0),
                       'edge-c': CurrentPolicy(1, 1, 0)}
        for service, policy in self.local.items():
            self.station.write_current(service, policy)
        for service, policy in self.remote.items():
            self.center.write_current(service, policy)
        self.snapshot_id = self.center.start_policy_snapshot()
        self.bursts = [('edge-a', 1000, 1001, 1),
                       ('edge-b', 1000, 1001, 1),
                       ('edge-c', 1000, 1001, 1)]
        self.probes = [2000, 3000, 4000, 2001, 4001]
        self.cohorts = [['edge-a'], ['edge-b'], ['edge-c']]
        self.limits = {service: 10_000_000 for service in self.local}

    def tearDown(self):
        self.tmp.cleanup()

    def test_acceptance_scenario_enables_first_two_cohorts(self):
        self.assertEqual(
            self.station.inspect_retry_pressure(self.bursts, self.probes),
            (1, 1, 1, 0, 0))
        # Under the candidate (frozen) policy each of edge-b and edge-c alone
        # fills the unit budget at 2000 ms.
        for service in ('edge-b', 'edge-c'):
            candidate_station = Policies(Path(self.tmp.name) / f'cand-{service}.db')
            for name, policy in self.local.items():
                candidate_station.write_current(name, policy)
            candidate_station.write_current(service, self.remote[service])
            self.assertEqual(
                candidate_station.inspect_retry_pressure(
                    [(service, 1000, 1001, 1)], [2000]), (1,))

        enabled, loads = self.station.apply_retry_rollout(
            self.center, self.snapshot_id, self.limits, self.cohorts,
            [(self.bursts, self.probes, (1, 1, 1, 1, 1))])
        self.assertEqual(enabled, ('edge-a', 'edge-b'))
        self.assertEqual(loads, (((1, 1, 1, 0, 0)),))

        # An independently reopened station confirms the atomic split.
        reader = Policies(Path(self.tmp.name) / 'station.db')
        self.assertEqual(reader.read_current('edge-a'), self.remote['edge-a'])
        self.assertEqual(reader.read_current('edge-b'), self.remote['edge-b'])
        self.assertEqual(reader.read_current('edge-c'), self.local['edge-c'])
        # Recomputing the pressure of the installed view matches the returned
        # loads exactly.
        self.assertEqual(reader.inspect_retry_pressure(self.bursts, self.probes),
                         loads[0])

    def test_shifting_one_first_send_makes_all_three_safe(self):
        bursts = [('edge-a', 1000, 1001, 1),
                  ('edge-b', 1000, 1001, 1),
                  ('edge-c', 1001, 1002, 1)]
        enabled, loads = self.station.apply_retry_rollout(
            self.center, self.snapshot_id, self.limits, self.cohorts,
            [(bursts, self.probes, (1,) * 5)])
        self.assertEqual(enabled, ('edge-a', 'edge-b', 'edge-c'))
        # edge-b (candidate, step 1000) retries at 2000; edge-c (candidate,
        # send 1001, step 1000) retries at 2001: no collision.
        self.assertEqual(loads, (((1, 1, 0, 1, 0)),))
        reader = Policies(Path(self.tmp.name) / 'station.db')
        for service in self.local:
            self.assertEqual(reader.read_current(service), self.remote[service])

    def test_no_safe_prefix_rejects_and_keeps_every_policy(self):
        # Budget 0 at a probe the baseline already fills: every prefix fails.
        with self.assertRaises(RetryRolloutError) as caught:
            self.station.apply_retry_rollout(
                self.center, self.snapshot_id, self.limits, self.cohorts,
                [(self.bursts, self.probes, (0, 1, 1, 1, 1))])
        self.assertEqual(caught.exception.reason, 'no_safe_prefix')
        self.assertIsNone(caught.exception.service)
        reader = Policies(Path(self.tmp.name) / 'station.db')
        for service, policy in self.local.items():
            self.assertEqual(reader.read_current(service), policy)

    def test_non_monotonic_prefixes_are_checked_independently(self):
        # Prefix 1 collides at 3000 (candidate edge-a lands on local edge-b),
        # but prefix 2 swaps edge-b to its candidate and becomes safe: an
        # over-budget short prefix does not rule out a longer one.
        bursts = [('edge-a', 1000, 1001, 1),
                  ('edge-b', 1000, 1001, 1)]
        probes = [2000, 3000]
        enabled, loads = self.station.apply_retry_rollout(
            self.center, self.snapshot_id,
            {service: self.limits[service] for service in ('edge-a', 'edge-b')},
            [['edge-a'], ['edge-b']],
            [(bursts, probes, (1, 1))])
        self.assertEqual(enabled, ('edge-a', 'edge-b'))
        self.assertEqual(loads, (((1, 1)),))

    def test_multiple_drills_keep_independent_budgets(self):
        drill_one = (self.bursts, [2000], [1])
        # Drill two alone would be harmless under the local edge-a policy
        # (its retry lands at 2000), but the candidate edge-a retries at 3000.
        # A zero budget there cannot borrow headroom from drill one, and every
        # non-empty prefix contains edge-a: the whole rollout is refused.
        with self.assertRaises(RetryRolloutError) as caught:
            self.station.apply_retry_rollout(
                self.center, self.snapshot_id, self.limits, self.cohorts,
                [drill_one, ([('edge-a', 1000, 1001, 1)], [3000], [0])])
        self.assertEqual(caught.exception.reason, 'no_safe_prefix')
        reader = Policies(Path(self.tmp.name) / 'station.db')
        self.assertEqual(reader.read_current('edge-a'), self.local['edge-a'])
        # The same drills with room in the second budget install the longest
        # prefix drill one itself permits (its 2000 probe holds one retry, and
        # enabling edge-c would put two candidate retries there).
        enabled, loads = self.station.apply_retry_rollout(
            self.center, self.snapshot_id, self.limits, self.cohorts,
            [drill_one, ([('edge-a', 1000, 1001, 1)], [3000], [10])])
        self.assertEqual(enabled, ('edge-a', 'edge-b'))
        self.assertEqual(loads[0], (1,))
        self.assertEqual(loads[1], (1,))

    def test_drill_service_outside_cohorts_keeps_local_policy(self):
        self.station.write_current('watchdog', CurrentPolicy(1, 1, 0))
        bursts = self.bursts + [('watchdog', 1000, 1001, 1)]
        enabled, loads = self.station.apply_retry_rollout(
            self.center, self.snapshot_id, self.limits, self.cohorts,
            [(bursts, [2000, 3000], [2, 2])])
        self.assertEqual(enabled, ('edge-a', 'edge-b'))
        # At 2000: edge-b candidate retry plus watchdog's local retry = 2;
        # at 3000 only edge-a's candidate retry remains.  Enabling edge-c too
        # would add its candidate retry at 2000 and exceed the budget.
        self.assertEqual(loads, (((2, 1)),))
        reader = Policies(Path(self.tmp.name) / 'station.db')
        self.assertEqual(reader.read_current('watchdog'), CurrentPolicy(1, 1, 0))

    def test_snapshot_rejection_priority_and_unchanged_state(self):
        # Missing frozen service wins over budget and local-policy problems.
        station = Policies(Path(self.tmp.name) / 'fresh.db')
        station.write_current('edge-a', self.local['edge-a'])
        with self.assertRaises(Exception) as caught:
            station.apply_retry_rollout(
                self.center, self.snapshot_id,
                {**self.limits, 'ghost': 1},
                [['edge-a'], ['edge-b'], ['edge-c', 'ghost']],
                [(self.bursts, self.probes, (1,) * 5)])
        self.assertEqual((caught.exception.service, caught.exception.reason),
                         ('ghost', MISSING_SERVICE))
        # Budget exceeded is reported in service-name order.
        tight = dict(self.limits)
        tight['edge-c'] = 1
        with self.assertRaises(Exception) as caught:
            self.station.apply_retry_rollout(
                self.center, self.snapshot_id, tight, self.cohorts,
                [(self.bursts, self.probes, (1,) * 5)])
        self.assertEqual((caught.exception.service, caught.exception.reason),
                         ('edge-c', BUDGET_EXCEEDED))
        reader = Policies(Path(self.tmp.name) / 'station.db')
        for service, policy in self.local.items():
            self.assertEqual(reader.read_current(service), policy)

    def test_strict_phase_rejects_frozen_none(self):
        center = Policies(Path(self.tmp.name) / 'strict-center.db')
        center.write_current('edge-a', CurrentPolicy(1, 1, None))
        snapshot_id = center.start_policy_snapshot()
        while not self.station.prepare_strict_jitter(512):
            pass
        self.assertTrue(self.station.activate_strict_jitter())
        with self.assertRaises(Exception) as caught:
            self.station.apply_retry_rollout(
                center, snapshot_id, {'edge-a': 10_000_000}, [['edge-a']],
                [([('edge-a', 0, 1, 1)], [1000], [10])])
        self.assertEqual((caught.exception.service, caught.exception.reason),
                         ('edge-a', TARGET_REQUIRES_JITTER))

    def test_missing_local_policy_for_candidate_and_drill_service(self):
        station = Policies(Path(self.tmp.name) / 'bare.db')
        station.write_current('edge-a', self.local['edge-a'])
        station.write_current('edge-b', self.local['edge-b'])
        with self.assertRaises(RetryRolloutError) as caught:
            station.apply_retry_rollout(
                self.center, self.snapshot_id, self.limits, self.cohorts,
                [(self.bursts, self.probes, (1,) * 5)])
        self.assertEqual(caught.exception.reason, 'missing_current_policy')
        self.assertEqual(caught.exception.service, 'edge-c')
        # A drill-only missing service is covered by the same rule.
        station.write_current('edge-c', self.local['edge-c'])
        with self.assertRaises(RetryRolloutError) as caught:
            station.apply_retry_rollout(
                self.center, self.snapshot_id, self.limits, self.cohorts,
                [(self.bursts + [('probe-only', 0, 1, 1)], self.probes, (1,) * 5)])
        self.assertEqual(caught.exception.reason, 'missing_current_policy')
        self.assertEqual(caught.exception.service, 'probe-only')

    def test_more_than_900_services_exercise_chunked_policy_loads(self):
        # The chunked IN-loader must cover service sets beyond one SQLite
        # variable-limit chunk, on both the drill path and the rollout path.
        names = [f'svc-{index:04d}' for index in range(1000)]
        station = Policies(Path(self.tmp.name) / 'wide-station.db')
        center = Policies(Path(self.tmp.name) / 'wide-center.db')
        for name in names:
            station.write_current(name, CurrentPolicy(1, 1, 0))
            center.write_current(name, CurrentPolicy(1, 1, 1000))
        snapshot_id = center.start_policy_snapshot()
        bursts = [(name, 0, 1, 1) for name in names]
        # One burst per distinct service, 1000 bursts total: every retry lands
        # at the same millisecond, so the pressure is exactly 1000.
        self.assertEqual(station.inspect_retry_pressure(bursts, [1000]), (1000,))

        cohorts = [names[:250], names[250:500], names[500:750], names[750:]]
        limits = {name: 723_600_000 for name in names}
        enabled, loads = station.apply_retry_rollout(
            center, snapshot_id, limits, cohorts,
            [(bursts, [1000], [2 ** 40])])
        self.assertEqual(enabled, tuple(names))
        # Post-install every service runs the step-2000 candidate, so the
        # 1000 ms probe is empty; the 2000 ms tail now carries all 1000.
        self.assertEqual(loads, (((0,)),))
        self.assertEqual(station.inspect_retry_pressure(bursts, [2000]), (1000,))
        reader = Policies(Path(self.tmp.name) / 'wide-station.db')
        self.assertEqual(reader.read_current(names[-1]), CurrentPolicy(1, 1, 1000))
        # With no room at the candidate retry millisecond, no prefix is safe
        # and every installed policy survives the rejection.
        with self.assertRaises(RetryRolloutError):
            station.apply_retry_rollout(
                center, snapshot_id, limits, cohorts,
                [(bursts, [2000], [0])])
        self.assertEqual(reader.read_current(names[0]), CurrentPolicy(1, 1, 1000))

    def test_input_validation(self):
        rollout = self.station.apply_retry_rollout
        good_drill = (self.bursts, self.probes, (1,) * 5)
        with self.assertRaises(ValueError):
            rollout('center', self.snapshot_id, self.limits, self.cohorts, [good_drill])
        with self.assertRaises(ValueError):
            rollout(self.station, self.snapshot_id, self.limits, self.cohorts, [good_drill])
        with self.assertRaises(ValueError):
            rollout(self.center, '', self.limits, self.cohorts, [good_drill])
        with self.assertRaises(ValueError):
            rollout(self.center, self.snapshot_id, {}, self.cohorts, [good_drill])
        with self.assertRaises(ValueError):
            rollout(self.center, self.snapshot_id,
                    {**self.limits, 'extra': 1}, self.cohorts, [good_drill])
        with self.assertRaises(ValueError):
            rollout(self.center, self.snapshot_id,
                    {'edge-a': self.limits['edge-a']}, self.cohorts, [good_drill])
        with self.assertRaises(ValueError):
            rollout(self.center, self.snapshot_id, self.limits, [], [good_drill])
        with self.assertRaises(ValueError):
            rollout(self.center, self.snapshot_id, self.limits,
                    [['edge-a'], ['edge-a'], ['edge-c']], [good_drill])
        with self.assertRaises(ValueError):
            rollout(self.center, self.snapshot_id, self.limits,
                    [['edge-a'], []], [good_drill])
        with self.assertRaises(ValueError):
            rollout(self.center, self.snapshot_id, self.limits,
                    self.cohorts, [])
        with self.assertRaises(ValueError):
            rollout(self.center, self.snapshot_id, self.limits,
                    self.cohorts, [good_drill] * 5)
        with self.assertRaises(ValueError):
            rollout(self.center, self.snapshot_id, self.limits, self.cohorts,
                    [(self.bursts, self.probes, (1,) * 4)])
        with self.assertRaises(ValueError):
            rollout(self.center, self.snapshot_id, self.limits, self.cohorts,
                    [(self.bursts, self.probes, (True,) * 5)])
        with self.assertRaises(ValueError):
            rollout(self.center, self.snapshot_id, self.limits, self.cohorts,
                    [(self.bursts, self.probes, (2 ** 40 + 1,) * 5)])
        # More than 8192 bursts across the whole drill collection.
        many = [('edge-a', 0, 1, 1)] * 4097
        with self.assertRaises(ValueError):
            rollout(self.center, self.snapshot_id, self.limits, self.cohorts,
                    [(many, self.probes, (1,) * 5),
                     (many[:4096], self.probes, (1,) * 5)])
        # Boundary budget values are accepted as far as validation goes: the
        # maximum budget allows the full rollout, a zero budget at a baseline
        # probe leaves no safe non-empty prefix.
        enabled, _ = rollout(self.center, self.snapshot_id, self.limits,
                             self.cohorts,
                             [(self.bursts, self.probes, (2 ** 40,) * 5)])
        self.assertEqual(enabled, ('edge-a', 'edge-b', 'edge-c'))
        with self.assertRaises(RetryRolloutError):
            rollout(self.center, self.snapshot_id, self.limits, self.cohorts,
                    [(self.bursts, self.probes, (0,) + (2 ** 40,) * 4)])


if __name__ == '__main__':
    unittest.main()
