"""Acceptance demonstration for the relay runtime (worker claims and receipts).

Runs the two scenarios from the task statement on two local SQLite file pairs
and prints the actual claims, receipts, restart continuation, and both lock
outcomes in Chinese.  Time is simulated: every clock is passed in by the
caller, so no real waiting is involved except one genuine lock timeout.
"""
import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from compat_store import (AttemptPermit, CurrentPolicy, Policies,  # noqa: E402
                          RelayRuntime, RelayRuntimeError)
from relay_runtime_fixtures import (BLOCKING_REPORTER, LOCK_HOLDER,  # noqa: E402
                                    spawn, stop, wait_for_marker)


def receipts_of(path):
    with sqlite3.connect(path) as db:
        return db.execute('SELECT job_id, attempt_no, result, decided_at_ms '
                          'FROM relay_receipts ORDER BY rowid').fetchall()


def scenario_one():
    print('=== 场景一：桥接票执行、worker 被杀后的进程接续 ===')
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        station_path = root / 'station.db'
        receipts_path = root / 'receipts.db'
        station = Policies(station_path)
        station.write_current('relay', CurrentPolicy(1, 1, None))
        station.write_current('relay-once', CurrentPolicy(1, 0, 0))
        station.open_launch_window('w', 1000, 3, pools=['east'],
                                   planned=[], rollback=[])
        station.admit_launches('w', [
            ('a-deliver', 'relay', 1000, 10000, ['east']),
            ('b-retry', 'relay', 1000, 10000, ['east']),
            ('c-next', 'relay-once', 1000, 10000, ['east'])])
        station.dispatch_bridge('w')
        # 出票后把本站当前策略改为 (1, 0, 0)；已出票任务仍按冻结策略执行。
        station.write_current('relay', CurrentPolicy(1, 0, 0))
        runtime = RelayRuntime(station, receipts_path)

        first = runtime.poll_attempt('w', None, 1000)
        print('1000ms 领取:', first)
        again = RelayRuntime(Policies(station_path), receipts_path)
        assert again.poll_attempt('w', None, 1000) == first
        print('并发/替补领取同池: 同一许可', first == again.poll_attempt('w', None, 1000))

        # worker 在 1100ms 提交 delivered，并停在回执提交钩子里。
        marker = root / 'hook-1'
        child = spawn(BLOCKING_REPORTER, Path(__file__).parent, station_path,
                      receipts_path, marker, 'w', 'a-deliver', '', 1, 1000,
                      2000, 1100, 'delivered')
        wait_for_marker(marker, child)
        print('1100ms 子进程提交 delivered 后停在钩子; 独立连接读回执:',
              receipts_of(receipts_path))
        second = runtime.poll_attempt('w', None, 1100)
        print('同池另一 worker 领取:', second)
        print('原许可重放:', runtime.finish_attempt(first, 1100, 'delivered'),
              end=' ')
        try:
            runtime.finish_attempt(first, 1100, 'retryable')
        except RelayRuntimeError as exc:
            print('冲突结果被拒:', exc.reason)
        stop(child)
        reopened = RelayRuntime(Policies(station_path), receipts_path)
        print('杀掉停住的进程后重开: a-deliver 状态',
              reopened.delivery_state('w', 'a-deliver'))

        # b-retry 的 retryable 回报在 1200ms 提交后，进程同样被杀。
        marker2 = root / 'hook-2'
        child = spawn(BLOCKING_REPORTER, Path(__file__).parent, station_path,
                      receipts_path, marker2, 'w', 'b-retry', '', 1, 1100,
                      2100, 1200, 'retryable')
        wait_for_marker(marker2, child)
        stop(child)
        reopened = RelayRuntime(Policies(station_path), receipts_path)
        print('1200ms 提交 retryable 后杀进程; 重开看到:',
              reopened.delivery_state('w', 'b-retry'))

        third = reopened.poll_attempt('w', None, 1200)
        print('重开后领取:', third)
        print('1300ms 交付 c-next:', reopened.finish_attempt(third, 1300, 'delivered'))
        print('2199ms 领取结果:', reopened.poll_attempt('w', None, 2199))
        fourth = reopened.poll_attempt('w', None, 2200)
        print('2200ms 领取(冻结 None 等待整个 timeout):', fourth)
        print('2300ms 按原策略交付 b-retry:',
              reopened.finish_attempt(fourth, 2300, 'delivered'))
        print('原回报重复提交:', reopened.finish_attempt(second, 1200, 'retryable'))
        rows = receipts_of(receipts_path)
        print('最终回执:', rows)
        print('成功投递次数:', sum(1 for row in rows if row[2] == 'delivered'))


def issue_east_ticket(root, wal=False):
    station_path = root / 'station.db'
    receipts_path = root / 'receipts.db'
    station = Policies(station_path)
    if wal:
        with sqlite3.connect(station_path) as db:
            db.execute('PRAGMA journal_mode=WAL')
    station.write_current('relay', CurrentPolicy(1, 0, 0))
    station.open_launch_window('lw', 1000, 0, pools=['east'],
                               planned=[(4000, 'east', 1)],
                               rollback=[(4000, 'east', 1)])
    station.admit_launches('lw', [('east-job', 'relay', 1000, 5000, ['east'])])
    station.dispatch_bridge('lw')
    return station, station_path, receipts_path


def scenario_two():
    print('=== 场景二：揭示票、接收库锁与分站 WAL 写事务 ===')
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        station, station_path, receipts_path = issue_east_ticket(root)
        runtime = RelayRuntime(station, receipts_path)
        print('揭示前 4000ms 领取:', runtime.poll_attempt('lw', 'east', 4000))
        station.reveal_launch_outcome('lw', 'planned')
        print('揭示后 3999ms 领取:', runtime.poll_attempt('lw', 'east', 3999))
        permit = runtime.poll_attempt('lw', 'east', 4000)
        print('4000ms 领取:', permit)

        # 锁场景一：另一进程持有接收库写锁，回报失败；分站写入不受影响。
        ready, release = root / 'lock-1', root / 'lock-1-release'
        holder = spawn(LOCK_HOLDER, receipts_path, ready, release)
        wait_for_marker(ready, holder)
        try:
            runtime.finish_attempt(permit, 4500, 'delivered')
        except Exception as exc:  # noqa: BLE001 - 演示原始 SQLite 错误
            print('接收库被锁时回报:', type(exc).__name__, exc)
        station.write_current('relay', CurrentPolicy(2, 0, 0))
        print('接收库被锁期间分站写入: 正常')
        release.touch()
        stop(holder)
        print('释放锁后再次领取:', runtime.poll_attempt('lw', 'east', 4500))
        print('回执行数:', len(receipts_of(receipts_path)))
        print('5000ms 领取(定案 timeout):', runtime.poll_attempt('lw', 'east', 5000))
        try:
            runtime.finish_attempt(permit, 5000, 'delivered')
        except RelayRuntimeError as exc:
            print('旧许可迟到的 delivered 被拒:', exc.reason)
        print('最终回执:', receipts_of(receipts_path))

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        station, station_path, receipts_path = issue_east_ticket(root, wal=True)
        station.reveal_launch_outcome('lw', 'planned')
        runtime = RelayRuntime(station, receipts_path)
        permit = runtime.poll_attempt('lw', 'east', 4000)
        # 锁场景二：分站 WAL 库被另一进程持有写事务，回报照常落接收库。
        ready, release = root / 'lock-2', root / 'lock-2-release'
        holder = spawn(LOCK_HOLDER, station_path, ready, release)
        wait_for_marker(ready, holder)
        print('分站 WAL 写事务被持有时回报:',
              runtime.finish_attempt(permit, 4500, 'delivered'))
        release.touch()
        stop(holder)
        print('最终回执:', receipts_of(receipts_path))


if __name__ == '__main__':
    scenario_one()
    scenario_two()
