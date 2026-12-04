"""Runnable example for the README accident-isolation section.

A self-contained, temporary-library walkthrough of RelayIncident:
  1. incomplete probes label the reserve lanes uncertain and the first
     isolation request is rejected with protection_unmet (and the affected
     pools still issue real permits);
  2. one more calibrated probe (the [c] path now passes) keeps every label
     but makes protection hold under every compatible fault set, so the
     isolation is accepted;
  3. a receipts write lock makes the first acceptance return ``applying``;
     the example releases the lock and continues the action from a freshly
     reopened RelayIncident via advance_isolation().

Run:  python3 -B relay_incident_example.py
"""
import sqlite3
import threading
import tempfile
import time
from pathlib import Path

from compat_store import (CurrentPolicy, Policies, RelayIncident,
                          RelayIncidentError, RelayRuntime)

SEGMENTS = ['a', 'b', 'c', 'd']
LANES = [
    ('north', 'relay', 'ingest', ['a', 'b', 'c']),
    ('south', 'relay', 'ingest', ['a', 'b', 'c']),
    ('north', 'relay', 'critical', ['d']),
    ('south', 'reserve', 'critical', ['a', 'c']),
    ('west', 'reserve', 'critical', ['b', 'c']),
]
MINIMUMS = {'critical': 1, 'ingest': 0}
TARGETS = [('north', 'relay'), ('south', 'relay')]

BATCH_BLOCKED = [
    ('north', 'p-abc', ['a', 'b', 'c'], 'fail'),
    ('north', 'p-d', ['d'], 'pass'),
    ('north', 'p-c', ['c'], 'unknown'),
]
BATCH_SAFE = [
    ('north', 'p-abc', ['a', 'b', 'c'], 'fail'),
    ('north', 'p-d', ['d'], 'pass'),
    ('north', 'p-c', ['c'], 'pass'),
]


def build_world(root):
    stations = {
        'north': (root / 'north' / 'station.db', root / 'north' / 'receipts.db'),
        'south': (root / 'south' / 'station.db', root / 'south' / 'receipts.db'),
        'west': (root / 'west' / 'station.db', root / 'west' / 'receipts.db'),
    }
    for name, (station_path, _receipts) in stations.items():
        station_path.parent.mkdir(parents=True, exist_ok=True)
        station = Policies(station_path)
        station.write_current('relay', CurrentPolicy(1, 0, 0))
        pools = {'north': ['relay'], 'south': ['relay', 'reserve'],
                 'west': ['reserve']}[name]
        calendar = [(4000, p, 2 if p == 'relay' else 1) for p in pools]
        station.open_launch_window('lw', 1000, 0, pools=pools,
                                  planned=calendar, rollback=calendar)
        jobs = []
        if name == 'north':
            jobs = [('north-job', 'relay', 1000, 9000, ['relay'])]
        elif name == 'south':
            jobs = [('south-relay', 'relay', 1000, 9000, ['relay']),
                    ('south-reserve', 'relay', 1000, 9000, ['reserve'])]
        else:
            jobs = [('west-job', 'relay', 1000, 9000, ['reserve'])]
        station.admit_launches('lw', jobs)
        station.dispatch_bridge('lw')
        station.reveal_launch_outcome('lw', 'planned')
    return stations


def show_labels(labels):
    for key in sorted(labels, key=lambda k: (k[0], k[1] or '', k[2])):
        print(f'    {key[0]:>5}/{str(key[1]):<8} {key[2]:<8} -> {labels[key]}')


def main():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        stations = build_world(root)

        # ---- 1. first incident control library and incomplete evidence ----
        incident = RelayIncident(root / 'control.db')
        incident.configure(stations, SEGMENTS, LANES, MINIMUMS, max_faults=1)
        rev1 = incident.record_observations(BATCH_BLOCKED)
        _rev, labels = incident.inspect()
        print(f'[1] batch revision {rev1} labels (unknown [c] keeps both '
              f'reserve paths uncertain):')
        show_labels(labels)

        north = RelayRuntime(Policies(stations['north'][0]), stations['north'][1],
                              incident=incident, station_id='north')
        south = RelayRuntime(Policies(stations['south'][0]), stations['south'][1],
                             incident=incident, station_id='south')
        west = RelayRuntime(Policies(stations['west'][0]), stations['west'][1],
                            incident=incident, station_id='west')

        try:
            incident.isolate(rev1, TARGETS)
        except RelayIncidentError as exc:
            print(f'[2] isolate both relay pools -> rejected: {exc.reason}')
            print('    why: under fault {c} both remaining critical lanes '
                  '(south/reserve [a,c] and west/reserve [b,c]) are broken, '
                  'so critical could drop below 1.')
        print('    affected pools still claim before acceptance:',
              north.poll_attempt('lw', 'relay', 4000).job_id,
              south.poll_attempt('lw', 'relay', 4000).job_id)
        try:
            incident.isolate(rev1, [('south', 'reserve')])
        except RelayIncidentError as exc:
            print(f'[3] target a pool with only uncertain lanes -> {exc.reason}')

        # ---- 2. calibrated replacement batch: [c] passes -----------------
        rev2 = incident.record_observations(BATCH_SAFE)
        _r2, labels2 = incident.inspect()
        print(f'[4] new batch revision {rev2}; labels unchanged: '
              f'{labels2 == labels}')
        try:
            incident.isolate(rev1, TARGETS)
        except RelayIncidentError as exc:
            print(f'[5] resubmit old revision {rev1} -> {exc.reason}')
        state, guarded = incident.isolate(rev2, list(reversed(TARGETS)))
        print(f'[6] isolate(rev={rev2}, reversed targets) -> {state}, {guarded}')
        print('    after active isolation north/south polls return:',
              north.poll_attempt('lw', 'relay', 4100),
              south.poll_attempt('lw', 'relay', 4100))
        healthy = west.poll_attempt('lw', 'reserve', 4000)
        print('    healthy west/reserve still issues permit:',
              healthy.job_id, healthy.attempt_no)

        # ---- 3. applying: a held receipts lock delays one target --------
        print('[7] second incident library: north receipts lock held while '
              'isolating ...')
        ctrl2 = root / 'control-applying.db'
        inc2 = RelayIncident(ctrl2)
        inc2.configure(stations, SEGMENTS, LANES, MINIMUMS, 1)
        rev = inc2.record_observations(BATCH_SAFE)

        ready = threading.Event()
        release = threading.Event()

        def hold_north_lock():
            conn = sqlite3.connect(stations['north'][1])
            conn.execute('BEGIN IMMEDIATE')
            ready.set()
            release.wait(15)
            conn.rollback()
            conn.close()

        holder = threading.Thread(target=hold_north_lock, daemon=True)
        holder.start()
        ready.wait(5)
        state, guarded = inc2.isolate(rev, TARGETS)
        print(f'    first return: state={state}, guarded={guarded} '
              '(north stays pending behind the lock)')
        release.set()
        holder.join(10)

        # A new process/instance reopens the control file and drives the
        # accepted action to completion; the management loop is simply:
        reopened = RelayIncident(ctrl2)
        while True:
            state, guarded = reopened.advance_isolation()
            print(f'    advance_isolation -> state={state}, guarded={guarded}')
            if state == 'active':
                break
            time.sleep(0.01)  # retry after the blocker clears
        print('[8] done: only the latest batch and the one accepted action '
              'are retained in each control library.')


if __name__ == '__main__':
    main()
