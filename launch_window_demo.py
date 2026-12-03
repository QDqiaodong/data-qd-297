"""Acceptance demonstration for the maintenance launch-window feature.

Runs the three scenarios from the task statement and prints the actual rejection
reason, the bridge requests selected, and the pool/policy on each revealed
ticket in Chinese.
"""
import resource
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, '/workspace/project')
from compat_store import CurrentPolicy, LaunchWindowError, Policies


def scenario_one():
    print('=== 场景一：分歧池下的联合承诺与桥接选择 ===')
    with tempfile.TemporaryDirectory() as tmp:
        p = Policies(Path(tmp) / 'station.db')
        p.write_current('relay', CurrentPolicy(1, 1, None))
        p.open_launch_window(
            'w', 1000, 1, pools=['east', 'west'],
            planned=[(2000, 'east', 1), (5000, 'west', 4)],
            rollback=[(2000, 'west', 4), (5000, 'east', 1)])
        east_only = ('east-only', 'relay', 1000, 10000, ['east'])
        west_only = ('west-only', 'relay', 1000, 10000, ['west'])
        # 单独提交均可承诺。
        p.open_launch_window('solo', 1000, 1, pools=['east', 'west'],
                             planned=[(2000, 'east', 1)],
                             rollback=[(2000, 'west', 1)])
        print('单独 east-only 承诺数:', p.admit_launches('solo', [east_only]))
        try:
            p.admit_launches('w', [east_only, west_only])
        except LaunchWindowError as exc:
            print('整批被拒原因:', exc.reason)
        # 失败批次的 ID 可重用，再做一个可接收的分配验证桥接择优。
        p2 = Policies(Path(tmp) / 'two.db')
        p2.write_current('relay', CurrentPolicy(1, 1, None))
        p2.open_launch_window(
            'x', 1000, 1, pools=['east', 'west'],
            planned=[(2000, 'east', 1), (5000, 'west', 4)],
            rollback=[(2000, 'west', 4), (5000, 'east', 1)])
        offers = [
            ('old-flex', 'relay', 1000, 10000, ['east', 'west']),
            ('east-a', 'relay', 1000, 10000, ['east']),
            ('east-b', 'relay', 1000, 10000, ['east']),
        ]
        p2.admit_launches('x', offers)
        bridge = p2.dispatch_bridge('x')
        print('桥接请求(跳过可延期的最老请求):', [t[0] for t in bridge])
        tickets = p2.reveal_launch_outcome('x', 'planned')
        for job_id, _service, start, pool, policy in tickets:
            print(f'  延期票 {job_id}: 池={pool} 时间={start} 策略={policy}')


def scenario_two():
    print('=== 场景二：冻结策略、快照装载与两阶段出票 ===')
    with tempfile.TemporaryDirectory() as tmp:
        p = Policies(Path(tmp) / 'station.db')
        p.write_current('relay', CurrentPolicy(1, 1, None))
        p.open_launch_window(
            'w', 1000, 1, pools=['east', 'west'],
            planned=[(2000, 'east', 2)], rollback=[(2000, 'west', 2)])
        p.admit_launches('w', [
            ('head', 'relay', 1000, 5000, ['east', 'west']),
            ('early', 'relay', 1000, 4000, ['east', 'west'])])
        try:
            p.admit_launches('w', [('new', 'relay', 1000, 4000,
                                   ['east', 'west'])])
        except LaunchWindowError as exc:
            print('快照前 new 被拒原因:', exc.reason)
        # 模拟中心快照真实装载 (1,1,0)。
        p.write_current('relay', CurrentPolicy(1, 1, 0))
        p.admit_launches('w', [('new', 'relay', 1000, 4000,
                                ['east', 'west'])])
        bridge = p.dispatch_bridge('w')
        print('桥接票:', [(t[0], t[2], t[3]) for t in bridge])
        tickets = p.reveal_launch_outcome('w', 'planned')
        for job_id, _service, start, pool, policy in tickets:
            print(f'  planned {job_id}: 池={pool} 时间={start} '
                  f'jitter={policy.jitter_ms}')
        # 另一结果在独立窗口上核对；已揭示窗口再揭示相反结果必须冲突。
        other = Policies(Path(tmp) / 'rollback.db')
        other.write_current('relay', CurrentPolicy(1, 1, None))
        other.open_launch_window(
            'w', 1000, 1, pools=['east', 'west'],
            planned=[(2000, 'east', 2)], rollback=[(2000, 'west', 2)])
        other.admit_launches('w', [
            ('head', 'relay', 1000, 5000, ['east', 'west']),
            ('early', 'relay', 1000, 4000, ['east', 'west'])])
        other.write_current('relay', CurrentPolicy(1, 1, 0))
        other.admit_launches('w', [('new', 'relay', 1000, 4000,
                                    ['east', 'west'])])
        other.dispatch_bridge('w')
        rb = other.reveal_launch_outcome('w', 'rollback')
        for job_id, _service, start, pool, policy in rb:
            print(f'  rollback {job_id}: 池={pool} 时间={start} '
                  f'jitter={policy.jitter_ms}')
        try:
            p.reveal_launch_outcome('w', 'rollback')
        except LaunchWindowError as exc:
            print('重复揭示冲突原因:', exc.reason)


def scenario_three():
    print('=== 场景三：1024 项大容量日历的承诺与出票 ===')
    with tempfile.TemporaryDirectory() as tmp:
        p = Policies(Path(tmp) / 'station.db')
        p.write_current('relay', CurrentPolicy(1, 1, 250))
        pools = ['east', 'west', 'north', 'south']
        near, far = 2000, 100000
        planned = [(near, 'east', 1)]
        rollback = [(near, 'west', 1)]
        for pool in pools:
            planned.append((far, pool, 256))
            rollback.append((far, pool, 256))
        # 单结果检查会放行、联合检查必须拒绝的近端排他组合。
        p.open_launch_window('trap', 1000, 0, pools=pools,
                             planned=[(near, 'east', 1), (far, 'east', 8)],
                             rollback=[(near, 'east', 1), (far, 'east', 8)])
        trap = [('near-a', 'relay', 1000, near + 2250, ['east', 'west']),
                ('near-b', 'relay', 1000, near + 2250, ['east', 'west'])]
        p.admit_launches('trap', [trap[0]])
        try:
            p.admit_launches('trap', [trap[1]])
        except LaunchWindowError as exc:
            print('联合拒绝原因:', exc.reason)
        # 可承诺的满批。
        p.open_launch_window('big', 1000, 1024, pools=pools,
                             planned=planned, rollback=rollback)
        offers = [(f'job-{i:04d}', 'relay', 1000, far + 2250,
                   [pools[i % 4], pools[(i + 1) % 4]]) for i in range(1024)]
        start = time.perf_counter()
        assert p.admit_launches('big', offers) == 1024
        bridge = p.dispatch_bridge('big')
        tickets = p.reveal_launch_outcome('big', 'planned')
        elapsed = time.perf_counter() - start
        ids = [t[0] for t in bridge]
        assert len(ids) == 1024 and len(set(ids)) == 1024
        wave_counts = {}
        for _j, _s, start_ms, pool, _policy in tickets:
            wave_counts[(start_ms, pool)] = wave_counts.get(
                (start_ms, pool), 0) + 1
        print('满批发起票数:', len(bridge), '揭示票数:', len(tickets))
        print('各波次容量核对:', dict(sorted(wave_counts.items())))
        print('总耗时(秒):', round(elapsed, 3))
        print('峰值内存(MiB):',
              resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024)


if __name__ == '__main__':
    scenario_one()
    scenario_two()
    scenario_three()
