"""[USER-PATCH: cc-reliability-a3-20260822] A3 测试：Codex 二次复审 2 个 Major 的正式回归。

- Major-1（heartbeat 最终化 fence 竞态）：完整 Executor 探针——in-flight renew
  在 stop/barrier 期间成功提交推进 DB fence 后，executor 必须以同步后的当前
  fence 写结果+终态；"调用方拿到成功 ⇔ DB 已存结果且已终态"，绝不仍 running。
  barrier 超限（renew 卡死）时显式失败返回，不假报成功。
- Major-2（redispatch 前置失败假报成功）：生产 _redispatch_cc_task 在 handle
  创建前失败（executor/backend registry 解析异常）必须穿透到 RedispatchGate，
  由 gate 原子清 in-flight claim 并返回 rejected——非 dispatched、claim 不保留、
  可立即重派。

声明：真实 SQLite 文件库 + 真实线程/事件 + 手写 recording backend + 真实
CostGuard/LeaseManager/RedispatchGate；不发真实外部请求。旧版本应失败、
新版本通过。
"""

import os
import tempfile
import threading
import time
from types import SimpleNamespace

from cli_agents.base import SpawnOutput
from cli_agents.cost_guard import CostGuard
from cli_agents.executor import Executor
from cli_agents.lease import LeaseHeartbeat, LeaseManager
from cli_agents.redispatch import SOURCE_PROBE, RedispatchGate
from cli_agents.repository import TaskRepository
from cli_agents.trace import TraceWriter


def _new_repo():
    d = tempfile.mkdtemp()
    return TaskRepository(os.path.join(d, "t.db"))


class _GatedRenewLease:
    """手写桩：每次 renew 先报"已进入"（entered），再阻塞在 gate 上（模拟 DB
    慢调用/锁等待）；放行后透传真实 LeaseManager.renew（fence CAS 真实推进）。"""

    _lease_seconds = 300

    def __init__(self, real: LeaseManager, gate: threading.Event,
                 *, entered: threading.Event | None = None):
        self._real = real
        self._gate = gate
        self.entered = entered if entered is not None else threading.Event()
        self.done = threading.Event()
        self.calls: list[int] = []

    def renew(self, run_id, *, owner_instance_id, expected_fence):
        self.calls.append(expected_fence)
        self.entered.set()
        self._gate.wait(timeout=30)  # 只卡被闸住的那次；放行后透传
        try:
            return self._real.renew(
                run_id, owner_instance_id=owner_instance_id,
                expected_fence=expected_fence,
            )
        finally:
            self.done.set()

    def start(self, *a, **kw):
        return self._real.start(*a, **kw)


def _wait_renew_entered(gated: _GatedRenewLease, timeout: float = 10.0) -> None:
    """等心跳第一次 renew 已进入阻塞（确定性时序锚点）。"""
    assert gated.entered.wait(timeout=timeout), "心跳未进入 renew"


class _OkBackend:
    """手写 recording backend：spawn 等"renew 已在途（阻塞中）"才返回成功——
    此后 executor 才会进 finally 的 drain barrier，精确复现 Codex 竞态窗口
    （stop 与 in-flight renew 交错）。"""

    backend_name = "claude_code"

    def __init__(self, gated: _GatedRenewLease):
        self._gated = gated

    def spawn(self, task, *, run_id, **kw):
        _wait_renew_entered(self._gated)
        return SpawnOutput(run_id=run_id, exit_code=0, stdout="OK")


def _make_executor(repo, *, finalize_timeout_s: float,
                   release_gate: threading.Event) -> tuple[Executor, _GatedRenewLease]:
    d = tempfile.mkdtemp()
    guard = CostGuard(repo, max_calls_per_hour=1000, max_calls_per_day=10000)
    real_lease = LeaseManager(repo, lease_seconds=300)
    gated = _GatedRenewLease(real_lease, release_gate)
    ex = Executor(
        backend=_OkBackend(gated), repo=repo, guard=guard,
        trace=TraceWriter(os.path.join(d, "traces")), default_timeout=60,
        owner_instance_id="inst-a3", lease=gated,
        heartbeat_interval_s=0.01,
        heartbeat_finalize_timeout_s=finalize_timeout_s,
    )
    return ex, gated


# ═══════════════════════════════════════════════════════════════════
# Major-1：heartbeat 最终化 fence 竞态（完整 Executor 探针）
# ═══════════════════════════════════════════════════════════════════

def test_executor_finalize_uses_current_fence_after_inflight_renew():
    """Codex 完整 Executor 探针转正式：stop 时 renew 已在途 → renew 于 barrier
    期间提交（DB fence 1→2）→ 新协议先把 fence 同步进 holder 再响应 stop →
    executor 以当前 fence 写结果+终态成功。

    旧版本：放弃写回 → executor 持旧 fence=1 写入全被 CAS 拒 → 调用方拿到
    exit_code=0 而 DB 行无结果、长期 running（result_conflict_fenced）。
    """
    repo = _new_repo()
    gate = threading.Event()

    def _releaser():
        # 放行点落在 drain barrier 期间（单段 join 0.25s ≪ 此延时）
        time.sleep(0.4)
        gate.set()

    watcher = threading.Thread(target=_releaser, daemon=True)
    watcher.start()
    ex, gated = _make_executor(repo, finalize_timeout_s=30.0, release_gate=gate)
    out = ex.execute("hi")
    watcher.join(timeout=5)

    # 核心断言：调用方成功 ⇔ DB 已存结果且已终态
    rec = repo.get(out.run_id)
    assert out.exit_code == 0
    assert rec.status == "done"
    assert rec.exit_code == 0  # 结果写入生效（非 conflict 后的 NULL）
    assert repo.list_events(run_id=out.run_id,
                            event_type="result_conflict_fenced") == []
    # fence 推进链：start_attempt=1 → in-flight renew 提交=2 → 终态转换失效旧
    # fence 再 +1=3。若 holder 未同步，写入用 1 全被拒（旧版本在此前已挂）。
    assert len(gated.calls) == 1  # 放行后绝无第二轮续租
    assert rec.fencing_token == 3


def test_heartbeat_syncs_holder_before_responding_to_stop():
    """lease 层协议锁定：renew 于 stop 之后才完成时，新 fence 必须先落 holder。

    旧版本直接 return 不写回——holder 与 DB fence 脱钩，下游终态写入必被拒。"""
    repo = _new_repo()
    rid = "r-sync"
    repo.insert(run_id=rid, task="x", backend="claude_code")
    repo.update_status(rid, "running")
    real_lease = LeaseManager(repo, lease_seconds=300)
    _, f1 = real_lease.start(rid, logical_task_id="L", owner_instance_id="inst-a3")
    gate = threading.Event()
    gated = _GatedRenewLease(real_lease, gate)
    hb = LeaseHeartbeat(
        gated, rid, "inst-a3", fence_holder=[f1], interval_s=0.01,
    )
    hb.start()
    t = hb._thread
    _wait_renew_entered(gated)
    # stop 先行、renew 尚阻塞 → join 超时 False（引用保留）
    assert hb.stop(timeout=0.2) is False
    assert t.is_alive()
    gate.set()  # renew 此刻才提交成功（DB fence 1→2）
    t.join(timeout=5)
    assert not t.is_alive()
    # 核心断言：holder 已同步为最后一次成功 renew 的 fence（旧版本停留 f1）
    assert hb._fence_holder[0] == f1 + 1


def test_executor_barrier_timeout_fails_closed_not_fake_success():
    """Codex 探针对偶路径：renew 永久阻塞 → drain 超限 → executor 不得以可能
    过期的 fence 写终态，更不得假报成功——显式失败返回 + 事件落库，行保持
    running 由 reconciler 按租约过期收口。

    旧版本忽略 stop 返回值直接写终态：与未来 renew 提交交错（赌时间窗），
    且调用方永远拿到成功。"""
    repo = _new_repo()
    gate = threading.Event()  # 永不放行（模拟 renew 卡死在 DB 层）
    ex, gated = _make_executor(repo, finalize_timeout_s=0.6, release_gate=gate)
    out = ex.execute("hi")

    # 显式失败，绝不假报成功
    assert out.exit_code == -1
    assert "heartbeat_finalization_timeout" in (out.error or "")
    events = repo.list_events(run_id=out.run_id,
                              event_type="heartbeat_finalization_timeout")
    assert len(events) == 1
    # 未被错误终态化：无结果、仍 running（等 reconciler 过期处置）
    rec = repo.get(out.run_id)
    assert rec.status == "running"
    assert rec.exit_code is None

    # 清理：放行让卡住的那次 renew 完成、心跳线程收尾退出（不跨测试泄漏）
    gate.set()
    assert gated.done.wait(timeout=10)


# ═══════════════════════════════════════════════════════════════════
# Major-2：redispatch 前置失败假报成功
# ═══════════════════════════════════════════════════════════════════

def test_redispatch_prehandle_failure_rejects_and_releases_claim(monkeypatch):
    """Codex 复现转正式：真实 RedispatchGate 接生产 _redispatch_cc_task，注入
    executor registry 解析失败。

    旧版本：吞异常返回 None → gate 报 dispatched + claim 滞留至 TTL（后续重派
    被 dispatch_in_progress 堵死）。新版本：异常穿透 → gate except 原子清 claim
    并返回 rejected → 可立即重派。"""
    import tools.cc_agent_tool as t

    repo = _new_repo()
    monkeypatch.setattr(t, "_repo", repo)
    monkeypatch.setattr(t, "_config",
                        SimpleNamespace(default_backend="claude_code"))
    monkeypatch.setattr(
        t, "_get_executor",
        lambda *a, **kw: (_ for _ in ()).throw(
            RuntimeError("backend registry 解析失败")),
    )
    record = SimpleNamespace(
        run_id="r-orig", backend="claude_code", workdir="/tmp/p",
        task="redo it", logical_task_id="L-rdisp",
    )
    gate = RedispatchGate(repo, dispatch_fn=t._redispatch_cc_task)

    out = gate.dispatch(logical_task_id="L-rdisp", source=SOURCE_PROBE,
                        payload=record)
    # 断言一：非 dispatched（真实未派发语义）
    assert out["status"] == "rejected"
    assert "dispatch error" in out["reason"]
    # 失败可见：redispatch_error 事件已落原任务行
    assert repo.list_events(run_id="r-orig", event_type="redispatch_error")
    # 断言二：claim 不保留（gate except 路径原子释放，不等 TTL）
    assert "L-rdisp" not in gate._inflight

    # 断言三：可立即重派——恢复解析后同一 logical key 立即 dispatched，
    # 不被残留 claim 的 dispatch_in_progress 拒绝
    fake_ex = SimpleNamespace(execute=lambda *a, **kw: SpawnOutput(run_id="r2"))
    monkeypatch.setattr(t, "_get_executor", lambda *a, **kw: fake_ex)
    fake_lock = threading.Lock()
    fake_registry = SimpleNamespace(get_lock=lambda *a, **kw: fake_lock)
    monkeypatch.setattr(t, "_backend_registry", fake_registry)

    def _fake_dispatch(**kw):  # 异步 daemon 桩：提交成功即返回（不跑 runner）
        return {"status": "submitted"}

    monkeypatch.setattr("tools.async_delegation.dispatch_async_delegation",
                        _fake_dispatch)
    out2 = gate.dispatch(logical_task_id="L-rdisp", source=SOURCE_PROBE,
                         payload=record)
    assert out2["status"] == "dispatched"
