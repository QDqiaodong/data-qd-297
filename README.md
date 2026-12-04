# Dual-version retry policy storage

Hosts running an older policy client use `read_legacy` and `write_legacy` for timeout and retry count. Upgraded hosts use `read_current` and `write_current` for the same fields plus optional jitter. Both versions share a SQLite file. The old client can change the original fields while preserving stored jitter. If a proposed timeout is below the current jitter, the write is rejected and the stored policy stays intact. A current client can explicitly clear the jitter, allowing a shorter legacy timeout again.

Timeouts are whole seconds from 1 to 3,600, retry counts range from 0 to 100, and jitter is a nonnegative millisecond value bounded by the timeout. The API assumes a shared local SQLite database on a supported filesystem. Clients use the version-specific API for writes. The baseline supports coexistence between these contracts but has no migration or retirement mechanism for clients. The upgraded client adds an explicit two-phase migration from optional to required jitter; see below.

## Run locally

Python 3.9+ with SQLite 3.24+ and the standard library. The demo uses synthetic relay settings and runs the old client as a separate Python process.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest discover -v
.venv/bin/python -B demo.py
```

Expected demonstration output:

```text
legacy_timeout=4 retries=4 jitter_ms=2200 incompatible_write=rejected
```

## Migrating to required jitter

The upgraded `Policies` class can retire the nullable-jitter contract without
stopping old clients. The table starts compatible, so ordinary reads and writes
need not touch the migration API. When you are ready:

1. Call `prepare_strict_jitter(max_rows)` on any upgraded client. `max_rows`
   is between 1 and 512. Each call copies the next batch of services into the
   strict shadow table and returns `True` once the whole table has been
   scanned. Preparation is resumable: any upgraded client shares the same
   persisted cursor, and repeated preparation after readiness returns `True`.
2. Keep running the old and new clients. Their writes are mirrored into the
   shadow table, so the last write before the switch is included automatically.
3. Call `activate_strict_jitter()`. This is one SQLite write transaction that
   swaps the two tables and installs strict triggers. It fails with
   `MigrationNotReady` if preparation is incomplete, and with a SQLite
   `OperationalError` (`database is locked`) if another process holds the write
   lock past the two-second timeout. The database is unchanged after a failure;
   retry the switch later.

The example below prepares in batches, switches, retries a lock conflict, and
shows what strict-phase rejections mean.

```python
import sqlite3
from compat_store import CurrentPolicy, Policies

policies = Policies('policies.db')
policies.write_current('relay', CurrentPolicy(5, 2, None))  # unconfigured jitter

# Phase 1: prepare incrementally until the whole table has been mirrored.
while not policies.prepare_strict_jitter(max_rows=256):
    pass

# Phase 2: switch. A lock conflict leaves the database unchanged; retry.
try:
    policies.activate_strict_jitter()
except sqlite3.OperationalError as exc:
    if 'locked' not in str(exc).lower():
        raise
    policies.activate_strict_jitter()

# The optional None is now the explicit stored value 0; explicit values survive.
print(policies.read_current('relay'))  # CurrentPolicy(5, 2, 0)
```

After the switch, a still-running original client whose write used to be legal
is rejected by SQLite with `sqlite3.IntegrityError('strict_jitter_required')`.
The upgraded `write_legacy` and any `write_current` carrying `jitter_ms=None`
raise `IncompatiblePolicy('strict_jitter_required')`. A rejected write inserts
no row and leaves the stored row untouched. Legal strict-phase writes supply an
integer jitter, including an explicit `0`; the nullable state no longer exists,
so there is nothing left to clear.

## Freezing a batch for a substation

Reading policies one by one can mix values from different center writes into a
single relay batch. Instead, the center freezes one committed view with
`start_policy_snapshot()` and the substation pages through it with
`read_policy_snapshot(snapshot_id, after=None, limit=256)` — services in
ascending name order, `after` exclusive, an empty list past the end. The
frozen copy lives in `<db>.snapshots.db` next to the source database, so
paging survives process restarts, source writes, WAL checkpoints, and the
strict-jitter switch, and `None` versus `0` jitter stays distinct. One
snapshot is open at a time; `release_policy_snapshot(snapshot_id)` frees it
(releasing is idempotent) and the next start hands out a new ID.

`station.apply_policy_snapshot(source, snapshot_id, limits)` loads the frozen
values for the services named in `limits`, but only if every one of them fits
the station's waiting budget. A service reserves
`(1 + retries) * timeout_seconds * 1000` plus one wait per retry; the wait is
capped by `jitter_ms`, or by a whole timeout when the frozen jitter is `None`.
A reservation equal to the budget may load. A strict-phase station also
rejects any frozen `None`. Failures raise `PolicySnapshotRejected` with
`service` and `reason` attributes (`missing_service`,
`target_requires_jitter`, `budget_exceeded`) and leave the target unchanged,
so the same snapshot can be retried after adjusting budgets.

```python
from compat_store import (CurrentPolicy, Policies, PolicySnapshotError,
                          PolicySnapshotRejected)

center = Policies('center.db')    # central policy library
station = Policies('station.db')  # the substation's own database

center.write_current('relay', CurrentPolicy(2, 1, 250))
snapshot_id = center.start_policy_snapshot()  # freeze one committed view

# Pages are stable: a slow substation can pause between them, and a restarted
# process resumes with the same ID and the same rows.
page = center.read_policy_snapshot(snapshot_id, limit=256)
batch = []
while page:
    batch.extend(page)
    page = center.read_policy_snapshot(snapshot_id, after=page[-1][0], limit=256)

# relay reserves (1 + 1) * 2000 + 1 * 250 = 4250 ms.
try:
    station.apply_policy_snapshot(center, snapshot_id, {'relay': 4000})
except PolicySnapshotRejected as exc:
    assert (exc.service, exc.reason) == ('relay', 'budget_exceeded')
    # Nothing was loaded. Raise the budget (or drop services) and retry the
    # same snapshot; a reservation equal to the budget may load.
    print('loaded:', station.apply_policy_snapshot(center, snapshot_id,
                                                   {'relay': 4250}))  # 1

center.release_policy_snapshot(snapshot_id)
try:
    center.read_policy_snapshot(snapshot_id)
except PolicySnapshotError:
    print('snapshot released')  # released IDs can no longer be read
```

## 维护窗口的承诺与发起票 (`open_launch_window` / `admit_launches` / `dispatch_bridge` / `reveal_launch_outcome`)

分站在更换 relay worker 前登记一个维护窗口，登记两张容量日历：`planned` 与
`rollback` 各最多 128 个 `(start_ms, pool, capacity)`，时刻都必须晚于桥接波次。
另有一个所有桥接请求共用的临时 worker 波次，容量 0–1024。

- `open_launch_window(window_id, bridge_at_ms, bridge_capacity, pools, *, planned, rollback)`
  登记窗口；同一分站最多保留 32 个窗口，重复 ID 抛 `window_exists`。
- `admit_launches(window_id, offers)` 在一个 SQLite 事务里检查并提交整批。
  每个请求按接收时冻结的本站 `CurrentPolicy` 计算预留毫秒：
  `(1 + retries) * timeout_seconds * 1000 + retries * jitter_ms`，其中
  `jitter_ms` 为 `None` 时用 `timeout_seconds * 1000`。只有
  `start_ms >= ready_ms` 且 `start_ms + reserve_ms <= deadline_ms` 的波次可发起。
  一组请求必须存在同一组桥接发起项：剩余请求在 `planned` 和 `rollback` 两张日历
  下都能各占一个符合时间与池资格的名额。两种结果各自拿不同池、不同时刻也允许，
  但延期的请求集合必须相同；做不到就整批回滚并抛
  `LaunchWindowError('insufficient_guarantee')`，原承诺与接收顺序完整保留，失败
  批次里的 ID 可以重新提交。每个窗口最多承诺 1024 项。
- `dispatch_bridge(window_id)` 在保持两结果仍可交付的前提下尽量多发桥接票；
  数量相同的方案里取接收位置字典序最靠前的一组（即跳过可在两结果下延期的较早
  请求，优先保住无法延期的请求）。成功后窗口关闭接收，空结果也算成功。
- `reveal_launch_outcome(window_id, outcome)` 为剩余的每个已承诺请求在实际日历
  上分配一个具体的 `(start_ms, pool)`，票按 `(start_ms, pool, job_id)` 排序返回。
  同一窗口两种结果并发揭示时只有第一个提交点生效，另一个抛 `outcome_conflict`。
  桥接票与两阶段出票结果都落库，另开进程重开数据库后可用同样的调用取回原票。

```python
import tempfile
from pathlib import Path
from compat_store import CurrentPolicy, LaunchWindowError, Policies

# relay 预留 (1 + 1) * 1000 + 1 * 1000 = 3000 ms。
with tempfile.TemporaryDirectory() as tmp:
    station = Policies(Path(tmp) / 'station.db')
    station.write_current('relay', CurrentPolicy(1, 1, None))
    station.open_launch_window(
        'cutover', bridge_at_ms=1000, bridge_capacity=1,
        pools=['east', 'west'],
        planned=[(2000, 'east', 2)],
        rollback=[(2000, 'west', 2)])

    station.admit_launches('cutover', [
        ('head', 'relay', 1000, 5000, ['east', 'west']),
        ('early', 'relay', 1000, 4000, ['east', 'west'])])

    # 截止时间太紧、单独靠未来波次无法同时容纳时，整批会被拒绝。
    try:
        station.admit_launches('cutover', [
            ('new', 'relay', 1000, 4000, ['east', 'west'])])
    except LaunchWindowError as exc:
        assert exc.reason == 'insufficient_guarantee'
        # 放宽条件（例如中心快照把显式等待改成 0）后用同一个 ID 重试即可。
        station.write_current('relay', CurrentPolicy(1, 1, 0))
        station.admit_launches('cutover', [
            ('new', 'relay', 1000, 4000, ['east', 'west'])])

    bridge = station.dispatch_bridge('cutover')
    # 桥接票 pool 为 None，start_ms 等于桥接波次时间，并按接收顺序返回。
    assert [ticket[0] for ticket in bridge] == ['early']

    future = station.reveal_launch_outcome('cutover', 'planned')
    # 剩余请求拿到具体的池与发起时间，且仍携带接收时冻结的策略。
    assert sorted(ticket[0] for ticket in future) == ['head', 'new']
```

完整的中文验收演示（含 1024 项大容量日历的计时与容量核对）见
`python3 launch_window_demo.py`。

## 接续执行已出票的 relay 任务 (`RelayRuntime`)

`RelayRuntime(station, receipts_path)` 把一个已有的 `Policies` 实例与另一个
SQLite 文件（接收库）固定配对；重开同一对文件即可在进程退出后继续。票、承诺
与接收时冻结的策略仍在分站库，尝试领取与结果都在接收库，因此换 worker 时
"没收到返回"不会被当作投递失败：只要回报已在接收库提交，替补进程就能查到。
中心装载、本站策略更新或严格切换都不改变已出票任务的执行规则。两个库的日志
模式都保持不变，所有时钟由调用方传入。

- `poll_attempt(window_id, pool, now_ms)` 领取下一次尝试，返回
  `AttemptPermit(window_id, job_id, pool, attempt_no, opened_ms, expires_ms)`
  或 `None`。`pool=None` 选桥接票，其他池名选该池已揭示的票；未出票的承诺
  不可执行。每个 `(window_id, pool)` 同时只有一张未出结果且未过期的许可，
  替补 worker 在该时段内领到同一张。到期未回报的尝试先在接收库定案为
  `timeout`（结果时刻为 `expires_ms`），随后同一次调用继续领取：在已到可
  领取时间且仍能跑满一次 timeout（`expires_ms <= deadline_ms`）的票中按
  `(可领取时间, job_id)` 取最小。可重试结果（`retryable`/`timeout`）的下次
  可领取时间为结果时刻加冻结的 `jitter_ms`（`None` 加整个 timeout，`0`
  可立即重试）。次数用完、从下次可领取时间起跑不满一次 timeout、或调用方
  来晚，任务都结束为 `exhausted`；等待重试的任务不妨碍同池其他票。
- `finish_attempt(permit, now_ms, result, *, after_target_commit=None)` 记录
  `delivered` 或 `retryable` 并返回实际记录的结果。新回报只在
  `[opened_ms, expires_ms)` 内被接受（早于 `opened_ms` 抛 `ValueError`，
  到期抛 `attempt_expired`）。同一许可同一结果的重放返回原结果、保持首次
  结果时刻；不同结果抛 `result_conflict`；已定案 `timeout` 的一律
  `attempt_expired`。`after_target_commit` 只在实际新提交后、方法返回前
  调用一次，此时其他进程已能读到回执并继续领取。接收库提供
  `relay_receipts(window_id, job_id, attempt_no, result, decided_at_ms)`
  供独立连接读取；`delivered` 行即投递凭据，每个任务最多一张。
- `delivery_state(window_id, job_id)` 返回 `(state, attempts_started)`，
  `state` 为 `scheduled` / `in_flight` / `retry_wait` / `delivered` /
  `exhausted`；查询本身不推进时钟。状态拒绝抛 `RelayRuntimeError`，
  `reason` 为 `unknown_window` / `ticket_unavailable` / `invalid_permit` /
  `attempt_expired` / `result_conflict`。

```python
import sqlite3
import tempfile
from pathlib import Path
from compat_store import (AttemptPermit, CurrentPolicy, Policies,
                          RelayRuntime)

with tempfile.TemporaryDirectory() as tmp:
    station_path = Path(tmp) / 'station.db'
    receipts_path = Path(tmp) / 'receipts.db'
    station = Policies(station_path)
    station.write_current('relay', CurrentPolicy(1, 1, None))
    station.open_launch_window('cutover', 1000, 1, pools=['east'],
                               planned=[], rollback=[])
    station.admit_launches('cutover', [('job-1', 'relay', 1000, 9000, ['east'])])
    station.dispatch_bridge('cutover')

    runtime = RelayRuntime(station, receipts_path)
    permit = runtime.poll_attempt('cutover', None, 1000)
    assert permit == AttemptPermit('cutover', 'job-1', None, 1, 1000, 2000)

    # 回报在接收库提交后才调用钩子，此刻其他进程已能读到回执。
    runtime.finish_attempt(permit, 1500, 'retryable',
                           after_target_commit=lambda: print('receipt committed'))

    # 进程退出后用同一对文件重开，已提交的结果决定后续领取。
    reopened = RelayRuntime(Policies(station_path), receipts_path)
    assert reopened.delivery_state('cutover', 'job-1') == ('retry_wait', 1)
    # 冻结 jitter 为 None，等待一个完整 timeout：2500 才能再次领取。
    assert reopened.poll_attempt('cutover', None, 2499) is None
    retry = reopened.poll_attempt('cutover', None, 2500)
    assert retry.attempt_no == 2
    reopened.finish_attempt(retry, 2600, 'delivered')
    assert reopened.delivery_state('cutover', 'job-1') == ('delivered', 2)

    with sqlite3.connect(receipts_path) as db:
        print(db.execute('SELECT job_id, attempt_no, result, decided_at_ms '
                         'FROM relay_receipts ORDER BY attempt_no').fetchall())
    # [('job-1', 1, 'retryable', 1500), ('job-1', 2, 'delivered', 2600)]
```

接收库被其他进程持有时，`poll_attempt` 与 `finish_attempt` 保留原始的
`sqlite3.OperationalError`（连接等待约两秒后抛出），已领取的许可不受
影响：在 `[opened_ms, expires_ms)` 内用同一张许可重试 `finish_attempt`
即可，失败不会留下回执也不消耗次数。分站库被他人持有写事务并不阻碍
回报——回报只写接收库；同样，等待接收库写锁或执行回报钩子的进程不会
占住分站库的写锁。完整的验收演示（含 worker 进程被杀后的接续与两种锁
场景）见 `python3 relay_runtime_demo.py`。

## 故障演练与按上联预算启用重试策略

中心下发的新策略可以按业务组前缀灰度启用。启用前先做全失败故障演练：
`station.inspect_retry_pressure(bursts, probes_ms)` 读取本站同一个已提交
策略视图，返回与 `probes_ms` 逐项对齐的重试次数元组。每段流量
`(service, start_ms, end_ms, arrivals_per_ms)` 表示区间
`[start_ms, end_ms)` 内每个整数毫秒有 `arrivals_per_ms` 次首次发送；
演练假设每次发送都在跑满 timeout 后失败，第一次重试在
`m + step_ms` 启动、此后每隔 `step_ms` 再启动一次，共 `retries` 次，其中
`step_ms = timeout_seconds * 1000 + 等待上限`，`jitter_ms=None` 的等待
上限再取一个 timeout，显式 `0` 则不等。首次发送不计重试，只统计探针
那一毫秒实际启动的重试，重叠流量和重复输入项各自相加；重试可以落在
到达区间结束之后。本站缺少流量对应服务的已提交策略时抛
`RetryRolloutError('missing_current_policy')`，`service` 为按名排序的
首个缺失服务。

`station.apply_retry_rollout(source, snapshot_id, limits, cohorts, drills)`
只接受另一个中心库 `source` 中冻结的 `snapshot_id`。`cohorts` 是 1–8 个
有序非空服务组，展开后恰好等于 `limits` 的键（合计 1–1024 个互不重复
服务）。候选策略先按 `apply_policy_snapshot` 的既有规则校验存在性、
严格阶段与各自等待预算，沿用 `PolicySnapshotError` 与
`PolicySnapshotRejected` 的含义、属性和优先级；候选服务和演练服务在
本站都必须已有旧策略，否则同样以 `missing_current_policy` 拒绝。
`drills` 含 1–4 项 `(bursts, probes_ms, budgets)`，合计最多 8,192 段
流量，`budgets` 与探针逐项对齐（每项 0 至 `2**40`，整数不接受布尔值），
各场演练独立计量、余量不能互借。

从最长到最短逐个评估非空前缀：前缀内服务用中心快照策略，其余服务
（包括演练里的非候选服务）继续用本站旧策略产生重试；只有所有演练的
所有探针压力都不超过各自预算，该前缀才可启用。短前缀超预算不代表长
前缀也超预算，因此每个前缀都独立评估。选中的前缀在一个事务里原子
安装，返回 `(enabled, loads)`：`enabled` 是按业务组顺序展开的服务名
元组，`loads` 是安装后按演练顺序排列的各探针压力元组。没有任何非空
前缀安全时抛 `RetryRolloutError('no_safe_prefix')`（`service=None`），
本站保持不变。其他类型或范围错误一律是 `ValueError`。

```python
import tempfile
from pathlib import Path
from compat_store import CurrentPolicy, Policies, RetryRolloutError

with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    center = Policies(root / 'center.db')
    station = Policies(root / 'station.db')
    # 本站旧策略与中心快照策略的 step 不同。
    station.write_current('edge-a', CurrentPolicy(1, 1, 0))      # 旧 step 1000
    station.write_current('edge-b', CurrentPolicy(1, 1, 1000))   # 旧 step 2000
    center.write_current('edge-a', CurrentPolicy(1, 1, 1000))    # 新 step 2000
    center.write_current('edge-b', CurrentPolicy(1, 1, 0))       # 新 step 1000
    snapshot_id = center.start_policy_snapshot()

    # edge-a 于 1000、edge-b 于 2000 各首发一次，全失败，观察三个时刻。
    bursts = [('edge-a', 1000, 1001, 1), ('edge-b', 2000, 2001, 1)]
    probes = [2000, 3000, 4000]
    print('baseline pressure:', station.inspect_retry_pressure(bursts, probes))
    # (1, 0, 1): 旧策略下 edge-a 在 2000、edge-b 在 4000 各重试一次。

    cohorts = [['edge-a'], ['edge-b']]
    limits = {'edge-a': 723_600_000, 'edge-b': 723_600_000}
    # 每个探针只接受一次重试。全启用时两次重试都落在 3000 而撞车；
    # 只启用第一组时两服务的重试分别落在 3000 和 4000，安全。
    enabled, loads = station.apply_retry_rollout(
        center, snapshot_id, limits, cohorts,
        [(bursts, probes, (1, 1, 1))])
    print('enabled:', enabled)          # ('edge-a',)
    print('loads:', loads)              # ((0, 1, 1),)
    reader = Policies(root / 'station.db')   # 独立分站连接核对
    print(reader.read_current('edge-a'))     # CurrentPolicy(1, 1, 1000) 已启用
    print(reader.read_current('edge-b'))     # CurrentPolicy(1, 1, 1000) 旧策略保留

    # 预算收紧到任何前缀都放不下时，整批暂缓且本站不变。
    try:
        station.apply_retry_rollout(
            center, snapshot_id, limits, cohorts,
            [(bursts, probes, (0, 0, 0))])
    except RetryRolloutError as exc:
        print('deferred:', exc.reason)       # no_safe_prefix
```

大规模全失败演练（8,192 段各持续一天、每发送 100 次重试、128 个探针，
两个相距 `10**12` 毫秒的时段，覆盖显式 `0` 与 `None`）在 96 MiB 进程
地址空间上限内运行、全程约一秒，并对空探针、到达边界、流量重叠和
重试尾部逐一做精确计数核对：

```sh
ulimit -v 98304   # 96 MiB
python3 -I retry_rollout_demo.py
```
