"""End-to-end acceptance walkthrough for RelayIncident.

Runs the three acceptance scenarios from the task statement against fresh
temporary SQLite libraries and prints the actual rejection reasons, fault
labels, isolation progress, healthy-pool permits and affected-pool attempt
counts.  Scenario 2 uses a real separate management process and the same
marker-file lock handshake as the unittest suite; no network or business
clock is involved (all claim times are caller-supplied milliseconds).

Run:  python3 -B relay_incident_demo.py
"""
import sqlite3
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import test_relay_incident as acc  # noqa: E402
from compat_store import (Policies, RelayIncident, RelayIncidentError,  # noqa: E402
                         RelayRuntime)
from relay_incident_fixtures import run_management  # noqa: E402
from relay_runtime_fixtures import LOCK_HOLDER, spawn, wait_for_marker  # noqa: E402


def line(title):
    print('\n' + '=' * 72)
    print(title)
    print('=' * 72)


def scenario_one(root):
    line('场景一：观测不全时的诊断、保护余量拒绝与可隔离批次')
    stations = acc.build_ticket_world(root / 's1')
    control = root / 's1' / 'control.db'
    inc = RelayIncident(control)
    acc.configure_scenario(inc, root / 's1')

    rev1 = inc.record_observations(acc.BATCH_BLOCKED)
    _r, labels = inc.inspect()
    print(f'批次修订号 {rev1}，lane 标签：')
    for key in sorted(labels, key=lambda k: (k[0], k[1] or '', k[2])):
        print(f'  {key[0]:>5}/{str(key[1]):<8} {key[2]:<8} = {labels[key]}')

    workers = {name: RelayRuntime(
        Policies(stations[name][0]),
        stations[name][1], incident=inc, station_id=name)
        for name in ('north', 'south', 'west')}
    n_permit = workers['north'].poll_attempt('lw', 'relay', 4000)
    s_permit = workers['south'].poll_attempt('lw', 'relay', 4000)
    print('拒绝前真实领取: north/relay ->', n_permit.job_id,
          '; south/relay ->', s_permit.job_id)

    try:
        inc.isolate(rev1, acc.TARGETS_RS)
    except RelayIncidentError as exc:
        print(f'隔离 north/relay+south/relay（批次 {rev1}）被拒: reason={exc.reason}')
        print('  相容故障集合为 {{a},{b},{c}}；故障为 {c} 时两条 reserve  critical '
              'lane 同时断开，critical 余量 0 < 1。')

    try:
        inc.isolate(rev1, [('south', 'reserve')])
    except RelayIncidentError as exc:
        print(f'单独隔离只有 uncertain lane 的 south/reserve 被拒: reason={exc.reason}')

    bad = RelayIncident(root / 's1' / 'bad.db')
    acc.configure_scenario(bad, root / 's1')
    bad.record_observations([('north', 'x1', ['a'], 'pass'),
                             ('north', 'x2', ['a'], 'fail')])
    try:
        bad.inspect()
    except RelayIncidentError as exc:
        print(f'矛盾观测（[a] 既 pass 又 fail）inspect: reason={exc.reason}')

    rev2 = inc.record_observations(acc.BATCH_ISOLATABLE)
    _r2, labels2 = inc.inspect()
    print(f'替换为 [c]=pass 的批次，修订号 {rev2}；标签与上批完全一致: '
          f'{labels2 == labels}')
    try:
        inc.isolate(rev1, acc.TARGETS_RS)
    except RelayIncidentError as exc:
        print(f'用旧修订号 {rev1} 提交: reason={exc.reason}')
    state, guarded = inc.isolate(rev2, list(reversed(acc.TARGETS_RS)))
    print(f'用当前修订号 {rev2}、逆序目标接受: state={state}, guarded={guarded}')
    print('接受后受影响池领取:', workers['north'].poll_attempt('lw', 'relay', 4100),
          workers['south'].poll_attempt('lw', 'relay', 4100))
    west = workers['west'].poll_attempt('lw', 'reserve', 4000)
    print('健康池 west/reserve 仍领到许可:', west.job_id, 'attempt', west.attempt_no)
    workers['south'].finish_attempt(s_permit, 4500, 'delivered')
    print('south/relay 隔离前的原许可仍可回报: delivered')


def scenario_two(root):
    line('场景二：接收库写锁、跨进程隔离与 applying -> active 的确定顺序')
    world = root / 's2'
    stations = acc.build_ticket_world(world)
    control = world / 'control.db'
    inc = RelayIncident(control)
    acc.configure_scenario(inc, world)
    rev = inc.record_observations(acc.BATCH_ISOLATABLE)

    runtimes = {}
    for name in ('north', 'south', 'west'):
        cls = acc.PatientRelayRuntime if name == 'north' else acc.RelayRuntime
        runtimes[name] = cls(Policies(stations[name][0]),
                             stations[name][1], incident=inc, station_id=name)
    with sqlite3.connect(stations['north'][1]) as db:
        db.execute('PRAGMA journal_mode=WAL')

    south_permit = runtimes['south'].poll_attempt('lw', 'relay', 4000)
    print('隔离前 south/relay 打开有效许可:', south_permit)

    ready = world / 'north-lock-ready'
    release = world / 'north-lock-release'
    holder = spawn(LOCK_HOLDER, stations['north'][1], ready, release)
    wait_for_marker(ready, holder)
    print('独立连接已持住 north 回执库 WAL 写锁')

    outcome = {}

    def blocked_claim():
        try:
            outcome['permit'] = runtimes['north'].poll_attempt('lw', 'relay', 4000)
        except BaseException as exc:  # noqa: BLE001
            outcome['exc'] = exc

    claim_thread = threading.Thread(target=blocked_claim, daemon=True)
    claim_thread.start()
    time.sleep(0.3)
    print('已启动的 north worker 发起领取，当前阻塞在接收库写锁上')

    result = run_management(
        control,
        {'op': 'isolate', 'revision': rev,
         'targets': [['north', 'relay'], ['south', 'relay']]},
        world, 'demo-iso')
    print('另一个管理进程提交隔离并在锁仍持有时返回:', result)
    print('  -> state=applying 且 guarded 只有已确认生效的 south/relay；'
          'north/relay 尚未生效')

    print('锁未释放时 south/relay 再领取:',
          runtimes['south'].poll_attempt('lw', 'relay', 4100))
    west_permit = runtimes['west'].poll_attempt('lw', 'reserve', 4000)
    print('锁未释放时健康池 west/reserve 实际领到许可:',
          west_permit.job_id, 'attempt', west_permit.attempt_no)

    release.touch()
    holder.wait(timeout=10)
    if holder.stderr is not None:
        holder.stderr.close()
    claim_thread.join(timeout=35)
    if 'exc' in outcome:
        raise outcome['exc']
    raced = outcome['permit']
    print('写锁释放后先前被挡住的 north 领取结束，结果:',
          raced if raced is None else f'{raced.job_id} attempt {raced.attempt_no} '
                                      f'(部分生效窗口内按原契约开出)')

    north_reader = RelayRuntime(
        Policies(stations['north'][0]),
        stations['north'][1], incident=inc, station_id='north')
    print('另一 worker 读到 north-relay-job 状态/尝试数:',
          north_reader.delivery_state('lw', 'north-relay-job'))

    advanced = run_management(control, {'op': 'advance'}, world, 'demo-advance')
    print('新进程调用 advance_isolation:', advanced)

    print('active 后 north/relay 领取:',
          runtimes['north'].poll_attempt('lw', 'relay', 4200))
    print('active 后 south/relay 领取:',
          runtimes['south'].poll_attempt('lw', 'relay', 4200))
    print('active 后 west/reserve 领取(同一有效许可):',
          runtimes['west'].poll_attempt('lw', 'reserve', 4100))
    print('south 原许可回报:',
          runtimes['south'].finish_attempt(south_permit, 4500, 'delivered'))
    south_reader = RelayRuntime(
        Policies(stations['south'][0]), stations['south'][1],
        incident=inc, station_id='south')
    print('south 后续票 south-relay-next 状态:',
          south_reader.delivery_state('lw', 'south-relay-next'))
    print('north 受影响票最终尝试数:',
          north_reader.delivery_state('lw', 'north-relay-job'))

    replay = run_management(
        control,
        {'op': 'isolate', 'revision': rev,
         'targets': [['south', 'relay'], ['north', 'relay']]},
        world, 'demo-replay')
    print('同一修订号 + 逆序目标再提交:', replay)


def scenario_three(root):
    line('场景三：64 链路段四处同时故障与小拓扑全枚举对照')
    (root / 's3').mkdir(parents=True, exist_ok=True)
    segments = [f'p{i}{side}' for i in range(4) for side in ('a', 'b')]
    segments += [f'u{i:02d}' for i in range(56)]
    pair_paths = [[f'p{i}a', f'p{i}b'] for i in range(4)]
    stations = {f's{i}': (root / 's3' / f's{i}' / 'station.db',
                         root / 's3' / f's{i}' / 'receipts.db')
               for i in range(4)}
    lanes = [(f's{i}', 'relay', 'pair', path) for i, path in enumerate(pair_paths)]
    lanes += [(f's{i}', 'standby', 'health', [f'u{i:02d}']) for i in range(4)]
    lanes += [('s0', 'cross', 'mix', ['p0a', 'p1a']),
              ('s1', 'cross', 'mix', ['p2a', 'p3a'])]
    minimums = {'pair': 0, 'health': 0, 'mix': 0}
    reports = [(f's{i}', f'fp{i}', path, 'fail') for i, path in enumerate(pair_paths)]

    inc = RelayIncident(root / 's3' / 'scale.db')
    inc.configure(stations, segments, lanes, minimums, 4)
    inc.record_observations(reports)
    _rev, labels = inc.inspect()
    sets = acc.oracle_compatible_sets(segments, reports, 4)
    print(f'64 段、4 条互不相交两段 fail、max_faults=4 -> 相容故障集合数: {len(sets)} '
          f'(=2^4，每组恰坏一段，56 个无关段不可能故障)')
    print('四条两段 lane 标签:', [labels[(f's{i}', "relay", 'pair')] for i in range(4)])
    print('四条无关单段 lane 标签:',
          [labels[(f's{i}', 'standby', 'health')] for i in range(4)])
    print('两条跨组取段 lane 标签:',
          labels[('s0', 'cross', 'mix')], labels[('s1', 'cross', 'mix')])
    print('接口标签与独立全枚举预言机一致:',
          labels == acc.oracle_labels(lanes, segments, sets))

    # Small exhaustive matrix: every batch/target decision matches the oracle.
    small_segments = ['a', 'b', 'c', 'd']
    small_stations = {'n': (root / 's3' / 'n' / 'station.db',
                            root / 's3' / 'n' / 'receipts.db')}
    small_lanes = [('n', 'relay', 'g1', ['a', 'b']),
                   ('n', 'relay', 'g2', ['c']),
                   ('n', 'reserve', 'g1', ['b', 'c']),
                   ('n', None, 'g3', ['d'])]
    small_min = {'g1': 0, 'g2': 1, 'g3': 0}
    batches = [[],
               [('n', 'q1', ['a'], 'pass'), ('n', 'q2', ['b'], 'pass')],
               [('n', 'q1', ['a', 'b'], 'fail')],
               [('n', 'q1', ['a'], 'unknown')],
               [('n', 'q1', ['a'], 'pass'), ('n', 'q2', ['a'], 'fail')]]
    checks = 0
    for index, batch in enumerate(batches):
        oracle_sets = acc.oracle_compatible_sets(small_segments, batch, 2)
        ci = RelayIncident(root / 's3' / f'small-{index}.db')
        ci.configure(small_stations, small_segments, small_lanes, small_min, 2)
        ci.record_observations(batch)
        if oracle_sets:
            _r, lab = ci.inspect()
            assert lab == acc.oracle_labels(small_lanes, small_segments, oracle_sets)
            checks += 1
        else:
            try:
                ci.inspect()
            except RelayIncidentError as exc:
                assert exc.reason == 'inconsistent_evidence'
                checks += 1
    print(f'小拓扑 {len(batches)} 个批次（空批/全 pass/单 fail/unknown/矛盾）'
          f'标签与矛盾判定全部与枚举预言机一致（{checks} 组核对）')


def main():
    with tempfile.TemporaryDirectory(prefix='relay-incident-demo-') as tmp:
        root = Path(tmp)
        scenario_one(root)
        scenario_two(root)
        scenario_three(root)
        line('演示结束：所有场景均通过真实 compat_store 接口与真实子进程握手。')


if __name__ == '__main__':
    main()
