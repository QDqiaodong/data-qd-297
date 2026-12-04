"""Acceptance drill: 8,192 day-long failing bursts under a 96 MiB address cap.

Run it inside the constrained process space with::

    ulimit -v 98304   # 96 MiB in KiB
    python3 -I retry_rollout_demo.py

The drill builds a real center/station database pair, replays 8,192 bursts of
fully-failing traffic (100 retries each) across two time spans 10**12 ms
apart, exercises both explicit-zero and unconfigured (None) jitter policies,
and checks exact retry counts at 128 probes covering empty probes, arrival
boundaries, overlapping traffic and retry tails.  It then drives
``apply_retry_rollout`` over the same workload, first against impossible
budgets (the whole batch is deferred and nothing changes), then against
budgets matched to the measured pressure (the longest safe prefix installs
atomically and is verified through an independently opened station).
"""
import resource
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))
from compat_store import CurrentPolicy, Policies, RetryRolloutError  # noqa: E402

N_BURSTS = 8192
N_PROBES = 128
DAY_MS = 86_400_000
SPAN_GAP = 10 ** 12
RETRIES = 100

# Explicit 0 (step = timeout*1000) and None (step = 2*timeout*1000) both appear.
POLICY_LIBRARY = (
    CurrentPolicy(1, RETRIES, 0),       # svc-0: explicit zero wait, step 1000
    CurrentPolicy(1, RETRIES, None),    # svc-1: unconfigured wait, step 2000
    CurrentPolicy(2, RETRIES, 0),       # svc-2: step 2000
    CurrentPolicy(2, RETRIES, None),    # svc-3: step 4000
    CurrentPolicy(3, RETRIES, 500),     # svc-4: step 3500
    CurrentPolicy(1, 0, 0),             # svc-5: no retries at all
    CurrentPolicy(4, RETRIES, 1000),    # svc-6: step 5000
    CurrentPolicy(5, RETRIES, None),    # svc-7: step 10000
)
SERVICES = tuple(f'svc-{i}' for i in range(len(POLICY_LIBRARY)))
POLICY_BY_SERVICE = dict(zip(SERVICES, POLICY_LIBRARY))


def retry_step(policy):
    timeout_ms = policy.timeout_seconds * 1000
    wait = timeout_ms if policy.jitter_ms is None else policy.jitter_ms
    return timeout_ms + wait


def expected_at(policy, start_ms, end_ms, arrivals, probe_ms):
    """Independent re-implementation of the per-burst probe count."""
    if policy.retries <= 0:
        return 0
    step = retry_step(policy)
    high = (probe_ms - start_ms) // step
    if high <= 0:
        return 0
    low = max(1, (probe_ms - end_ms) // step + 1)
    high = min(high, policy.retries)
    return arrivals * max(0, high - low + 1)


def build_workload():
    """8,192 bursts split evenly across two spans 10**12 ms apart."""
    bursts = []
    half = N_BURSTS // 2
    for index in range(N_BURSTS):
        service = SERVICES[index % len(SERVICES)]
        span = 0 if index < half else 1
        # Stagger starts inside each span so lanes overlap and tails spread.
        start = span * SPAN_GAP + (index % half) * 7
        end = start + DAY_MS
        arrivals = 1 + (index % 16)
        bursts.append((service, start, end, arrivals))
    return bursts


def build_probes():
    """128 distinct probes: boundaries, overlaps, tails, deep retries, both spans."""
    named = [
        5,                  # before any retry lane starts (globally empty)
        999,                # one ms before svc-0's first retry
        1000,               # first arrival boundary retry
        1001,               # just past it: another send's lane
        10049,              # long-step svc-7's first retry (10000 + 49)
        DAY_MS - 1,         # last arrival's first retry moment
        DAY_MS,             # end_ms boundary: lanes still start here
        DAY_MS + 999,
        DAY_MS + 1000,      # retry tail after the arrival window closes
        50 * 1000,          # deep into the 100-retry territory
        100 * 1000,         # svc-0's 100th (last) retry lane
        100 * 1000 + 1,     # just past svc-0's last lane
    ]
    fillers = [137 * i + 31 for i in range(N_PROBES // 2 - len(named))]
    span_zero = named + fillers
    assert len(span_zero) == N_PROBES // 2
    # The second span mirrors the first, offset by the 10**12 ms gap; every
    # span-one probe is far beyond any span-zero value, so no collisions.
    span_one = [probe + SPAN_GAP for probe in span_zero]
    probes = span_zero + span_one
    assert len(probes) == len(set(probes)) == N_PROBES
    return probes


def main():
    started = time.perf_counter()
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        center = Policies(root / 'center.db')
        station = Policies(root / 'station.db')
        # The center normalizes every wait to an explicit value, so an enabled
        # prefix visibly moves the station while still fitting the budget.
        for service, policy in zip(SERVICES, POLICY_LIBRARY):
            station.write_current(service, policy)
            center.write_current(
                service,
                CurrentPolicy(policy.timeout_seconds, policy.retries,
                              0 if policy.jitter_ms is None
                              else policy.jitter_ms))
        snapshot_id = center.start_policy_snapshot()
        bursts = build_workload()
        probes = build_probes()
        assert len(bursts) == N_BURSTS and len(probes) == N_PROBES

        baseline = station.inspect_retry_pressure(bursts, probes)
        assert len(baseline) == N_PROBES

        # Exact-count checks at every probe, computed independently per burst.
        expected = [0] * N_PROBES
        for service, start, end, arrivals in bursts:
            policy = POLICY_BY_SERVICE[service]
            for i, probe in enumerate(probes):
                expected[i] += expected_at(policy, start, end, arrivals, probe)
        mismatches = [(probes[i], expected[i], baseline[i])
                      for i in range(N_PROBES) if expected[i] != baseline[i]]
        assert not mismatches, mismatches[:3]
        print(f'exact counts verified at {N_PROBES} probes; '
              f'peak pressure {max(baseline)} retries/ms, '
              f'{sum(1 for c in baseline if c == 0)} empty probes')

        named = {
            'globally-empty-5ms': baseline[0],
            'just-before-first-retry': baseline[1],
            'arrival-boundary-1000': baseline[2],
            'just-past-boundary-1001': baseline[3],
            'long-step-first-retry': baseline[4],
            'last-arrival-moment': baseline[5],
            'end-boundary': baseline[6],
            'tail-after-window': baseline[8],
            'deep-retry-50s': baseline[9],
            'last-lane-100s': baseline[10],
            'second-span-empty': baseline[N_PROBES // 2],
            'second-span-boundary': baseline[N_PROBES // 2 + 2],
        }
        print('named probes:', named)
        assert named['globally-empty-5ms'] == 0
        assert named['second-span-empty'] == 0
        assert named['second-span-boundary'] == named['arrival-boundary-1000']

        cohorts = [[service] for service in SERVICES]
        limits = {service: 723_600_000 for service in SERVICES}

        # Impossible budgets: every non-empty prefix must be refused.
        before = {service: station.read_current(service) for service in SERVICES}
        try:
            station.apply_retry_rollout(
                center, snapshot_id, limits, cohorts,
                [(bursts, probes, tuple(0 for _ in probes))])
        except RetryRolloutError as exc:
            assert exc.reason == 'no_safe_prefix' and exc.service is None
        else:  # pragma: no cover - defensive
            raise AssertionError('impossible budget was accepted')
        for service in SERVICES:
            assert station.read_current(service) == before[service]
        print('zero-budget rollout rejected with no_safe_prefix; station unchanged')

        # Unlimited budgets make every prefix safe, so the longest prefix
        # (all eight groups) installs in one atomic call.
        unlimited = tuple(2 ** 40 for _ in probes)
        enabled, loads = station.apply_retry_rollout(
            center, snapshot_id, limits, cohorts,
            [(bursts, probes, unlimited)])
        assert enabled == SERVICES, enabled
        # The returned loads are the exact post-install pressure tuple.
        assert len(loads) == 1 and len(loads[0]) == N_PROBES
        reader = Policies(root / 'station.db')
        for service in SERVICES:
            assert reader.read_current(service) == center.read_current(service)
        assert reader.inspect_retry_pressure(bursts, probes) == loads[0]
        print('safe rollout selected:', enabled)
        print('post-install pressure (first 12):', loads[0][:12])

        # Budgets matched exactly to each probe's pressure also accept the
        # full prefix, proving equality, not slack, is the acceptance rule.
        exact = tuple(loads[0])
        enabled_two, loads_two = station.apply_retry_rollout(
            center, snapshot_id, limits, cohorts,
            [(bursts, probes, exact)])
        assert enabled_two == SERVICES and loads_two == loads

    elapsed = time.perf_counter() - started
    peak_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(f'elapsed {elapsed:.2f}s for build, drills, rollouts and verification')
    print(f'peak resident set {peak_kib} KiB '
          f'({peak_kib / 1024:.1f} MiB; address cap is 96 MiB)')
    assert elapsed < 20.0
    return 0


if __name__ == '__main__':
    sys.exit(main())
