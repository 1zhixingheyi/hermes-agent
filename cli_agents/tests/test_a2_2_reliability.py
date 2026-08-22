"""[USER-PATCH: cc-reliability-a2-2-20260822] A2-2 测试：Codex 报告 19907-19945
三个修复项的正式回归。

- Major-4（异步 redispatch claim 生命周期）：真实异步 runner（threading.Thread
  + DispatchClaimHandle）完成/失败后 claim 即刻释放；started 时迁移给 DB 守卫；
  token 身份匹配不误删新认领；去重检查查任一活跃 attempt（非只看 latest）。
- Major-5（lease fail-open）：可靠性启用时 start_attempt 真实失败（SQLite 写锁
  / CAS miss）→ 有限重试后落明确失败终态，backend 绝不被调用；独立 CLI 入口
  注入 lease/reconciler。
- Minor-1（可中断 acquire 引用泄漏）：真实 threading.Lock + 真实 SIGINT
  （pthread_kill）→ KeyboardInterrupt 后 refs 归零、entry 回收。

声明：不用 Mock 掩盖核心——backend 用手写 recording 类、guard 用真实 CostGuard
子类、锁竞争用真实 SQLite BEGIN IMMEDIATE、异步用真实 Thread。
"""

import os
import signal
import sqlite3
import tempfile
import threading
import time

import pytest

from cli_agents.base import SpawnOutput
from cli_agents.cost_guard import CostGuard
from cli_agents.executor import Executor
from cli_agents.lease import LeaseManager
from cli_agents.redispatch import (
    SETTLE_COMPLETED,
    SETTLE_FAILED,
    SETTLE_STARTED,
    SOURCE_CRON,
    SOURCE_PROBE,
    DispatchClaimHandle,
    RedispatchGate,
    _InflightClaim,
)
from cli_agents.repository import TaskRepository
from cli_agents.trace import TraceWriter


def _new_repo(busy_timeout_s: float = 5.0):
    d = tempfile.mkdtemp()
    return TaskRepository(
        os.path.join(d, "t.db"), sqlite_busy_timeout_s=busy_timeout_s,
    )


def _running_task(repo, run_id="r1"):
    repo.insert(run_id=run_id, task="x", backend="claude_code")
    repo.update_status(run_id, "running")
    return run_id


class _RecordingBackend:
    """真实 backend 桩（手写类，非 Mock）：只记录 spawn 调用并返回成功。"""

    backend_name = "claude_code"

    def __init__(self):
        self.spawn_calls: list[str] = []

    def spawn(self, task, *, run_id, **kw):
        self.spawn_calls.append(run_id)
        return SpawnOutput(
            run_id=run_id, exit_code=0, stdout="OK",
            artifacts=[
                {"type": "cost", "total_cost_usd": 0.1},
                {"type": "tokens", "input": 10, "output": 2, "cache_read": 0},
            ],
        )


def _make_executor(repo, backend, guard, *, lease, attempts=3, backoff=0.0):
    d = tempfile.mkdtemp()
    return Executor(
        backend=backend, repo=repo, guard=guard,
        trace=TraceWriter(os.path.join(d, "traces")),
        default_timeout=60,
        owner_instance_id="inst-a22",
        lease=lease,
        lease_start_attempts=attempts,
        lease_retry_backoff_s=backoff,
    )


# ── Major-4：异步 claim 生命周期 ────────────────────────────────


def _async_dispatch_factory(repo, *, fail_runner: bool, logical: str):
    """真实异步派发形态：dispatch_fn 起真线程跑 runner、返回 DispatchClaimHandle
    （生产 _redispatch_cc_task 的同构缩影——提交后立即返回，无第二次 gate 调用）。"""
    import itertools
    counter = itertools.count()
    state: dict = {"thread": None, "handle": None}

    def _dispatch(payload):
        handle = DispatchClaimHandle({"submitted": True})
        state["handle"] = handle

        def _runner():
            handle.settle(SETTLE_STARTED)
            ok = False
            try:
                rid = _running_task(repo, run_id=f"r-async-{next(counter)}")
                LeaseManager(repo, lease_seconds=3600).start(
                    rid, logical_task_id=logical, owner_instance_id="inst-a22",
                )
                if fail_runner:
                    # 模拟真实 executor 的失败终态路径（不留 running 假行）
                    repo.update_status(
                        rid, "failed", error="simulated backend failure",
                    )
                    return
                time.sleep(0.02)  # 模拟真实执行时长
                repo.update_status(rid, "done")
                ok = True
            finally:
                handle.settle(SETTLE_COMPLETED if ok else SETTLE_FAILED)

        t = threading.Thread(target=_runner, daemon=True)
        state["thread"] = t
        t.start()
        return handle

    return _dispatch, state


def test_async_claim_released_on_completion_without_second_gate_call():
    """Codex Major-4 复现场景：异步 runner 完成（attempt done）后，期间没有
    第二次 gate 调用——claim 必须已释放，重派不再返回 dispatch_in_progress。"""
    repo = _new_repo()
    dispatch, state = _async_dispatch_factory(repo, fail_runner=False, logical="LA")
    gate = RedispatchGate(repo, dispatch_fn=dispatch)
    out = gate.dispatch(logical_task_id="LA", source=SOURCE_PROBE, payload={})
    assert out["status"] == "dispatched"
    assert out["result"] == {"submitted": True}  # handle 不透出，payload 可序列化
    state["thread"].join(timeout=5)
    assert not state["thread"].is_alive()
    # 核心断言：claim 已随 completed settle 释放（不等 TTL、不等第二次 gate）
    assert gate._inflight == {}
    # attempt 已 done：新重派合法（旧实现此处返回 dispatch_in_progress 阻塞 600s）
    out2 = gate.dispatch(logical_task_id="LA", source=SOURCE_PROBE, payload={})
    assert out2["status"] == "dispatched"


def test_async_claim_released_on_runner_failure():
    """runner 失败（异常路径）→ settle failed → claim 释放，不堵后续重派。"""
    repo = _new_repo()
    dispatch, state = _async_dispatch_factory(repo, fail_runner=True, logical="LB")
    gate = RedispatchGate(repo, dispatch_fn=dispatch)
    out = gate.dispatch(logical_task_id="LB", source=SOURCE_PROBE, payload={})
    assert out["status"] == "dispatched"
    state["thread"].join(timeout=5)
    # runner 抛异常线程终止，但 finally 已 settle failed
    assert gate._inflight == {}
    out2 = gate.dispatch(logical_task_id="LB", source=SOURCE_PROBE, payload={})
    assert out2["status"] == "dispatched"


def test_async_claim_migrates_to_db_guard_on_started():
    """started settle 时 attempt 行已可见 → claim 迁移给 DB 守卫（清认领），
    期间第二次派发被拒的理由是 active_attempt（DB 权威），非 dispatch_in_progress。"""
    repo = _new_repo()
    gate = RedispatchGate(repo, dispatch_fn=lambda p: DispatchClaimHandle())
    gate.dispatch(logical_task_id="LC", source=SOURCE_PROBE, payload={})
    claim = gate._inflight["LC"]
    # runner started 且新 attempt 行已可见（running）
    rid = _running_task(repo, run_id="r-lc")
    LeaseManager(repo, lease_seconds=3600).start(
        rid, logical_task_id="LC", owner_instance_id="inst-a22",
    )
    gate._settle_claim("LC", claim.token, SETTLE_STARTED)
    assert "LC" not in gate._inflight  # 迁移给 DB 守卫
    # 第二次派发：拒绝理由来自 DB 活跃行（权威），而非 in-flight
    out = gate.dispatch(logical_task_id="LC", source=SOURCE_CRON, payload={})
    assert out["status"] == "rejected"
    assert out["reason"] == "active_attempt"


def test_settle_started_keeps_claim_while_attempt_not_visible():
    """started 时行未可见（提交窗口）→ claim 保留（防竞态窗口重新打开）。"""
    repo = _new_repo()
    gate = RedispatchGate(repo, dispatch_fn=lambda p: DispatchClaimHandle())
    gate.dispatch(logical_task_id="LD", source=SOURCE_PROBE, payload={})
    claim = gate._inflight["LD"]
    gate._settle_claim("LD", claim.token, SETTLE_STARTED)
    # DB 里没有任何 attempt 行 → 保留 claim（提交窗口护栏仍生效）
    assert gate._inflight.get("LD") is claim


def test_settle_with_foreign_token_does_not_clobber_new_claim():
    """token 身份匹配：attempt A 的迟到 settle 不得误删 attempt B 的新认领。"""
    repo = _new_repo()
    gate = RedispatchGate(repo, dispatch_fn=lambda p: DispatchClaimHandle())
    gate.dispatch(logical_task_id="LE", source=SOURCE_PROBE, payload={})
    claim_a = gate._inflight["LE"]
    # 模拟 B 已覆盖认领（A 静默失败后 TTL 过期被覆盖的等价形态）
    gate._inflight["LE"] = type(claim_a)("token-b-new", time.monotonic())
    gate._settle_claim("LE", claim_a.token, SETTLE_COMPLETED)
    assert gate._inflight["LE"].token == "token-b-new"  # B 的认领完好


def test_settle_started_delete_checks_claim_identity_mid_check():
    """[USER-PATCH: cc-reliability-a2-2-20260822] 收口删除必须做对象身份匹配：
    A 的 settle 已通过 token 校验后，其 DB 查询窗口内认领被并发方换成 B 的
    新认领 → 删除分支不得越权删掉 B（旧实现 get 校验后无条件 pop，此处误删）。
    guard 正常路径下已序列化该交错；本测试在查询回调内直接注入覆盖，锁定
    _discard_locked 的身份语义作为纵深防御。"""
    repo = _new_repo()
    gate = RedispatchGate(repo, dispatch_fn=lambda p: DispatchClaimHandle())
    gate.dispatch(logical_task_id="LM", source=SOURCE_PROBE, payload={})
    old_claim = gate._inflight["LM"]
    # attempt 行可见（running）→ settle(started) 会走"迁移给 DB 守卫"删除分支
    rid = _running_task(repo, run_id="r-lm")
    LeaseManager(repo, lease_seconds=3600).start(
        rid, logical_task_id="LM", owner_instance_id="inst-a22",
    )
    new_claim = _InflightClaim("token-m-new", time.monotonic())
    orig_find = repo.find_active_by_logical

    def _swap_during_check(lid):
        gate._inflight["LM"] = new_claim  # 校验后、删除前的并发覆盖
        return orig_find(lid)

    repo.find_active_by_logical = _swap_during_check
    try:
        gate._settle_claim("LM", old_claim.token, SETTLE_STARTED)
    finally:
        repo.find_active_by_logical = orig_find
    assert gate._inflight["LM"] is new_claim  # B 的新认领完好（旧实现被误删）


def test_dispatch_rejects_when_older_attempt_still_active():
    """Codex Major-4：活跃检查查"任一活跃 attempt"而非只看最新一行——
    最新 attempt 已 done、更早 attempt 仍 running 时必须拒绝。"""
    repo = _new_repo()
    # 旧 attempt（running，活跃）
    rid_old = _running_task(repo, run_id="r-old")
    LeaseManager(repo, lease_seconds=3600).start(
        rid_old, logical_task_id="LF", owner_instance_id="inst-a22",
    )
    # 新 attempt（done，终态）——created_at/rowid 更新 → find_latest 命中它
    rid_new = _running_task(repo, run_id="r-new")
    LeaseManager(repo, lease_seconds=3600).start(
        rid_new, logical_task_id="LF", owner_instance_id="inst-a22",
    )
    repo.update_status(rid_new, "done")
    assert repo.find_latest_by_logical("LF").run_id == rid_new  # latest 是终态行
    calls: list = []
    gate = RedispatchGate(repo, dispatch_fn=lambda p: calls.append(p) or {"ok": True})
    out = gate.dispatch(logical_task_id="LF", source=SOURCE_CRON, payload={})
    assert out["status"] == "rejected"
    assert out["reason"] == "active_attempt"
    assert out["active_attempt_id"] == repo.get(rid_old).attempt_id  # 旧活跃行
    assert calls == []  # 未派发


def test_lazy_sweep_reclaims_stale_claims_of_other_keys():
    """惰性清扫：只派发一次的 key 的陈旧认领（settle 链丢失）在任一新 dispatch
    时被回收——_inflight 字典不无限增长。"""
    repo = _new_repo()
    gate = RedispatchGate(repo, dispatch_fn=lambda p: {"ok": True})
    gate.dispatch(logical_task_id="LG-only", source=SOURCE_PROBE, payload={})
    # 手工把认龄拨到超过 TTL（模拟 settle 链丢失：runner 被杀、行永远没出现）
    gate._inflight["LG-only"].claimed_at -= 601.0
    out = gate.dispatch(logical_task_id="LH-other", source=SOURCE_PROBE, payload={})
    assert out["status"] == "dispatched"
    assert "LG-only" not in gate._inflight  # 别的 key 的陈旧认领也被清扫
    assert "LH-other" in gate._inflight  # 刚认领的不受影响


# ── Minor-1：可中断 acquire 引用泄漏（真实 SIGINT）──────────────


def test_lock_acquire_interrupted_by_sigint_reclaims_entry():
    """真实 threading.Lock + 真实 SIGINT（pthread_kill 主线程）：waiter 阻塞在
    acquire() 时 KeyboardInterrupt → refs 递减（finally）→ holder 退出后 entry
    回收，不泄漏引用。"""
    repo = _new_repo()
    gate = RedispatchGate(repo, dispatch_fn=lambda p: {"ok": True})
    key = "K-sigint"
    acquired_evt = threading.Event()
    release_evt = threading.Event()
    holder_done = threading.Event()

    def _holder():
        with gate._lock_for(key):
            acquired_evt.set()
            release_evt.wait(timeout=10)
        holder_done.set()

    holder = threading.Thread(target=_holder, daemon=True)
    holder.start()
    assert acquired_evt.wait(timeout=2)

    main_ident = threading.get_ident()
    old_handler = signal.signal(signal.SIGINT, signal.default_int_handler)
    sig_sent = threading.Event()

    def _shoot_when_waiter_registered():
        # 等 waiter 登记（refs=2：holder + 阻塞中的主线程）再发真实 SIGINT
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            entry = gate._locks.get(key)
            if entry is not None and entry.refs >= 2:
                signal.pthread_kill(main_ident, signal.SIGINT)
                sig_sent.set()
                return
            time.sleep(0.005)

    shooter = threading.Thread(target=_shoot_when_waiter_registered, daemon=True)
    shooter.start()
    try:
        with pytest.raises(KeyboardInterrupt):
            with gate._lock_for(key):  # 阻塞在 acquire → 真实 SIGINT 中断
                pass
    finally:
        signal.signal(signal.SIGINT, old_handler)
        release_evt.set()
        holder.join(timeout=5)
        shooter.join(timeout=5)
    assert sig_sent.is_set()
    assert holder_done.is_set()
    # holder 退出后 refs 归零 → entry 回收（旧实现此处 refs=1 永驻）
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and key in gate._locks:
        time.sleep(0.01)
    assert key not in gate._locks
    # 回收后再取锁 → 新 entry 正常工作（语义未破坏）
    with gate._lock_for(key):
        pass
    assert key not in gate._locks


# ── Major-5：lease fail-closed（backend 绝不被无保护调用）────────


class _NoReserveGuard(CostGuard):
    """真实 CostGuard 的 run_id=None 纯检查形态（父类自带语义）：reserve 不把
    行标 running → lease.start_attempt 的 status='running' CAS 真实 miss。"""

    def check_and_reserve(self, run_id=None):
        return CostGuard.check_and_reserve(self, run_id=None)


class _FlakyLease:
    """手写桩（非 Mock）：包装真实 LeaseManager，前 n 次start 抛真实异常。"""

    def __init__(self, inner: LeaseManager, fail_times: int):
        self._inner = inner
        self._fail_times = fail_times
        self.start_calls = 0

    def start(self, run_id, *, logical_task_id, owner_instance_id):
        self.start_calls += 1
        if self.start_calls <= self._fail_times:
            raise sqlite3.OperationalError("database is locked")
        return self._inner.start(
            run_id, logical_task_id=logical_task_id,
            owner_instance_id=owner_instance_id,
        )

    def __getattr__(self, name):  # renew 等透传真实实现
        return getattr(self._inner, name)


def test_lease_cas_miss_fails_closed_backend_not_called():
    """start_attempt CAS miss（真实 RuntimeError：行不在 running）→ 有限重试后
    fail-closed：返回明确失败、任务行落 failed、backend 未被调用。"""
    repo = _new_repo()
    backend = _RecordingBackend()
    guard = _NoReserveGuard(repo, max_calls_per_hour=100, max_calls_per_day=1000)
    lease = LeaseManager(repo, lease_seconds=300)
    ex = _make_executor(repo, backend, guard, lease=lease, attempts=2, backoff=0.0)
    out = ex.execute("hi")
    assert out.exit_code == -1
    assert "lease_claim_failed" in (out.error or "")
    assert backend.spawn_calls == []  # 核心断言：backend 未被无保护调用
    rec = repo.get(out.run_id)
    assert rec.status == "failed"  # 明确失败终态（非留 running 假装在跑）
    assert "lease_claim_failed" in (rec.error or "")
    events = repo.list_events(run_id=out.run_id, event_type="lease_claim_failed")
    assert len(events) == 1


def test_lease_transient_error_retries_then_succeeds():
    """瞬态失败（第 1 次锁、第 2 次恢复）→ 重试内恢复：正常执行 + spawn 恰一次。"""
    repo = _new_repo()
    backend = _RecordingBackend()
    guard = CostGuard(repo, max_calls_per_hour=100, max_calls_per_day=1000)
    flaky = _FlakyLease(LeaseManager(repo, lease_seconds=300), fail_times=1)
    ex = _make_executor(repo, backend, guard, lease=flaky, attempts=3, backoff=0.0)
    out = ex.execute("hi")
    assert out.exit_code == 0  # 恢复后正常完成
    assert flaky.start_calls == 2  # 重试了一次
    assert backend.spawn_calls == [out.run_id]
    rec = repo.get(out.run_id)
    assert rec.status == "done"
    assert rec.owner_instance_id == "inst-a22"  # 租约真实生效


def test_lease_real_sqlite_write_lock_fails_closed():
    """真实 SQLite 写锁：reserve 成功后另一连接 BEGIN IMMEDIATE 持库 →
    lease.start 撞 database is locked → 重试耗尽 → fail-closed，backend 未被
    调用；解锁后再次 execute 正常（失败不是永久性破坏）。"""
    repo = _new_repo(busy_timeout_s=0.05)

    class _LockingGuard(CostGuard):
        """reserve 成功（行已 running）后立即由外部连接持真实写锁——模拟
        '恰在认领时刻另一进程锁库'（Codex 实测的 SQLite lock 路径）。"""

        def __init__(self, repo_):
            super().__init__(repo_, max_calls_per_hour=100, max_calls_per_day=1000)
            self.lock_conn: sqlite3.Connection | None = None

        def check_and_reserve(self, run_id=None):
            ok = super().check_and_reserve(run_id)
            if ok and self.lock_conn is None:
                conn = sqlite3.connect(repo._db_path)
                conn.execute("BEGIN IMMEDIATE")  # 立即持有 reserved 写锁
                self.lock_conn = conn
            return ok

    backend = _RecordingBackend()
    guard = _LockingGuard(repo)
    lease = LeaseManager(repo, lease_seconds=300)
    ex = _make_executor(repo, backend, guard, lease=lease, attempts=2, backoff=0.0)
    try:
        out = ex.execute("hi")
        assert out.exit_code == -1
        assert "lease_claim_failed" in (out.error or "")
        assert "locked" in (out.error or "").lower()  # 真实 SQLite 锁错误
        assert backend.spawn_calls == []  # backend 未被无保护调用
    finally:
        guard.lock_conn.rollback()
        guard.lock_conn.close()
    # 解锁后新任务正常执行（fail-closed 不破坏库状态）
    guard2 = CostGuard(repo, max_calls_per_hour=100, max_calls_per_day=1000)
    ex2 = _make_executor(repo, backend, guard2, lease=lease)
    out2 = ex2.execute("hi again")
    assert out2.exit_code == 0
    assert backend.spawn_calls == [out2.run_id]


def test_lease_manager_start_under_real_sqlite_lock_raises_then_recovers():
    """lease 层：真实 SQLite 写锁下 LeaseManager.start 抛 OperationalError
    （executor fail-closed 判定的真实错误源），解锁后立即恢复。"""
    repo = _new_repo(busy_timeout_s=0.05)
    rid = _running_task(repo)
    lease = LeaseManager(repo, lease_seconds=300)
    conn = sqlite3.connect(repo._db_path)
    conn.execute("BEGIN IMMEDIATE")
    try:
        with pytest.raises(sqlite3.OperationalError):
            lease.start(rid, logical_task_id="L1", owner_instance_id="inst-a22")
    finally:
        conn.rollback()
        conn.close()
    attempt_id, fence = lease.start(
        rid, logical_task_id="L1", owner_instance_id="inst-a22",
    )
    assert fence == 1 and attempt_id.startswith("att-")


# ── Major-5：python -m cli_agents 入口接入 lease/reconciler ──────


def test_cli_entry_builds_executor_with_lease_and_reconciler():
    """独立 CLI 入口不再无保护运行：_build_executor 注入 LeaseManager +
    Reconciler + 唯一 owner 身份（fail-closed 因此对该入口生效）。"""
    import yaml

    from cli_agents.__main__ import _build_executor

    d = tempfile.mkdtemp()
    cfg_path = os.path.join(d, "config.yaml")
    with open(cfg_path, "w", encoding="utf-8") as f:
        yaml.safe_dump(
            {
                "cli_agents": {
                    "repository": {"db_path": os.path.join(d, "cc.db")},
                    "trace": {"dir": os.path.join(d, "traces")},
                    "backends": {"claude_code": {}},
                }
            },
            f,
        )
    ex = _build_executor(cfg_path)
    assert ex._lease is not None
    assert isinstance(ex._lease, LeaseManager)
    assert ex._reconciler is not None
    assert ex._owner_instance_id.startswith("cli-")
