"""[USER-PATCH: cc-backend-followup-20260830] 需求B 回归：后台 SDK 静默安全自愈。

施工单 cc-backend-reliability-followup-20260830 需求 B：
- 两阶段：首次超 stall_threshold 只标 stalled_suspected + 告警；经独立 grace
  window 仍无任何 event/progress 才允许恢复动作。
- 严格豁免：backoff 且 next_retry_at 未到 / 任务已终态 / 期间有新 event/
  progress / owner/fencing/attempt 已变化 / 非后台任务。
- 恢复动作精确 interrupt 当前 run 绑定的 backend；每 run 至多一次；终态由
  executor/lease/fencing/terminal CAS 收口；run→backend 绑定执行结束解除。

Fake 声明（无真实 API/SDK 调用）：
- 单元部分：临时 sqlite TaskRepository + 注水时间戳 + 注入 cancel_fn 记录调用。
- E2E 部分：真实 TaskRepository / BackendRegistry / Executor / LeaseManager /
  CostGuard / TraceWriter 全链；backend 用 FakeStuckBackend（模拟"后台 SDK 流
  死锁：spawn 永久阻塞在 Event 上直到 interrupt_current_run 释放"）——只 fake
  backend 行为，其余（租约/fence/终态 CAS/绑定表/StallMonitor/恢复闭包）全是
  生产代码。恢复闭包直接驱动 tools/cc_agent_tool._stall_recover（monkeypatch
  模块级 _repo/_run_bindings）。
"""

import os
import tempfile
import threading
from datetime import timedelta

import pytest

from cli_agents.base import SpawnOutput
from cli_agents.config import CliAgentsConfig
from cli_agents.progress import (
    PHASE_BACKOFF,
    PHASE_STALLED_RECOVERING,
    PHASE_STALLED_SUSPECTED,
    StallMonitor,
    fmt_ts,
    utc_now,
)
from cli_agents.repository import TaskRepository
from cli_agents.run_binding import RunBackendRegistry


@pytest.fixture()
def repo():
    d = tempfile.mkdtemp()
    return TaskRepository(os.path.join(d, "t.db"))


def _insert_running(repo, run_id="cc-y-1", **cols):
    repo.insert(run_id=run_id, task="t", backend="claude_sdk", workdir="/w")
    repo.update_status(run_id, "running")
    if cols:
        repo.update_progress(run_id, **cols)
    return repo.get(run_id)


def _monitor(repo, cancels, **kw):
    return StallMonitor(
        repo, stall_threshold_s=600, scan_interval_s=0.05,
        notify_fn=lambda text: None, cancel_fn=cancels.append, **kw,
    )


# ═══════════════════════════════════════════════════════════
# A. StallMonitor 两阶段负向测试（施工单必测清单）
# ═══════════════════════════════════════════════════════════

def test_backoff_window_blocks_recovery(repo):
    """负向①：rate_limited/backoff 且 next_retry_at 未到期 → 即使静默远超
    threshold+grace 也不触发恢复（已知退避不是卡死）。"""
    cancels = []
    _insert_running(
        repo, run_id="cc-y-b1",
        last_event_at=fmt_ts(utc_now() - timedelta(seconds=5000)),
        next_retry_at=fmt_ts(utc_now() + timedelta(seconds=600)),
    )
    m = _monitor(repo, cancels, auto_cancel=True)
    m.scan_once()
    assert cancels == []
    assert repo.get("cc-y-b1").phase == PHASE_BACKOFF
    # 再扫（仍是 backoff 窗口内）依旧不触发
    m.scan_once()
    assert cancels == []


def test_first_stall_does_not_cancel(repo):
    """负向②：首次超过 stall_threshold 只标 stalled_suspected + 告警，不触发
    恢复动作（旧版 600s 直接 cancel 会误杀长工具任务——施工单明令禁止照搬）。
    Red/Green 核心用例：撤掉两阶段判定本测试必须失败。"""
    cancels = []
    _insert_running(repo, run_id="cc-y-b2",
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=700)))
    m = _monitor(repo, cancels, auto_cancel=True)
    stalled, _ = m.scan_once()
    assert stalled == 1
    assert repo.get("cc-y-b2").phase == PHASE_STALLED_SUSPECTED
    assert cancels == []  # 阶段一：绝不恢复
    assert repo.get("cc-y-b2").status == "running"  # 任务未被杀


def test_grace_window_recovery_blocks_cancel(repo):
    """负向③：grace 内任务恢复（新 event 刷新 last_event_at/phase）→ 不触发
    恢复——豁免"期间有新 event/progress"。"""
    cancels = []
    rid = "cc-y-b3"
    _insert_running(repo, run_id=rid,
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=700)))
    m = _monitor(repo, cancels, auto_cancel=True)
    m.scan_once()  # 标 stalled_suspected
    assert repo.get(rid).phase == PHASE_STALLED_SUSPECTED
    # grace 内任务说话了（phase 覆盖为实际阶段 + last_event_at 刷新）
    repo.update_progress(rid, phase="tool_running",
                         last_event_at=fmt_ts(utc_now() - timedelta(seconds=10)))
    m.scan_once()  # 静默仅 10s → 不恢复
    assert cancels == []
    assert repo.get(rid).phase == "tool_running"


def test_recovery_triggered_only_once(repo):
    """负向⑤：恢复动作每 run 至多一次——触发后再扫描（静默更久/phase 仍
    stalled 类）不重复调用。"""
    cancels = []
    rid = "cc-y-b5"
    _insert_running(repo, run_id=rid,
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=1000)))
    m = _monitor(repo, cancels, auto_cancel=True)
    m.scan_once()  # 1000s ≥ 600 → 首次标记
    m.scan_once()  # 仍 1000s ≥ 600+300 → 触发恢复
    assert cancels == [rid]
    assert repo.get(rid).phase == PHASE_STALLED_RECOVERING
    repo.update_progress(rid, last_event_at=fmt_ts(utc_now() - timedelta(seconds=3000)))
    m.scan_once()
    m.scan_once()
    assert cancels == [rid]  # 不重复


def test_recovery_disabled_by_default(repo):
    """默认安全：auto_cancel=False（生产默认）时即使静默超 threshold+grace
    也永不触发恢复——只标记 + 告警（观测模式不变）。"""
    cancels = []
    _insert_running(repo, run_id="cc-y-b6",
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=2000)))
    m = _monitor(repo, cancels)  # auto_cancel 缺省 False
    m.scan_once()
    m.scan_once()
    assert cancels == []
    assert repo.get("cc-y-b6").phase == PHASE_STALLED_SUSPECTED


def test_custom_grace_window_respected(repo):
    """recovery_grace_s 可配：grace=60 时静默 700s（>600+60? 否，660 才够）
    不触发；≥660 触发。"""
    cancels = []
    rid = "cc-y-b7"
    _insert_running(repo, run_id=rid,
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=630)))
    m = _monitor(repo, cancels, auto_cancel=True, recovery_grace_s=60)
    m.scan_once()  # 630 ≥ 600 → 标记
    m.scan_once()  # 630 < 660 → 未到宽限，不触发
    assert cancels == []
    repo.update_progress(rid, last_event_at=fmt_ts(utc_now() - timedelta(seconds=665)))
    m.scan_once()  # 665 ≥ 660 → 触发
    assert cancels == [rid]


# ═══════════════════════════════════════════════════════════
# B. RunBackendRegistry 绑定生命周期
# ═══════════════════════════════════════════════════════════

class _FakeBackend:
    """最小 fake backend（单元级，仅承载绑定表测试）。"""

    backend_name = "claude_sdk"

    def interrupt_current_run(self, timeout_s: float = 3.0) -> bool:
        return True


def test_bind_resolve_unbind_lifecycle():
    reg = RunBackendRegistry()
    b = _FakeBackend()
    reg.bind("run-1", b, backend_name="claude_sdk", workdir="/w",
             owner_instance_id="inst-1", fencing_token=7, attempt_id="att-1")
    entry = reg.resolve("run-1")
    assert entry is not None
    assert entry.backend is b
    assert entry.owner_instance_id == "inst-1"
    assert entry.fencing_token == 7 and entry.attempt_id == "att-1"
    reg.unbind("run-1")
    assert reg.resolve("run-1") is None
    reg.unbind("run-1")  # 幂等


def test_try_mark_recovery_atomic_once_only():
    """try_mark_recovery：同一 run 第一次拿到绑定，之后（含并发）返回 None
    ——每 run 恢复动作至多一次的权威闸门。"""
    reg = RunBackendRegistry()
    b = _FakeBackend()
    reg.bind("run-2", b, owner_instance_id="inst-1")
    got = []

    def _grab():
        entry = reg.try_mark_recovery("run-2")
        if entry is not None:
            got.append(entry)

    threads = [threading.Thread(target=_grab) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(got) == 1  # 8 路并发只 1 个拿到
    assert reg.try_mark_recovery("run-2") is None  # 主线程再试也 None


# ═══════════════════════════════════════════════════════════
# C. 生产恢复闭包豁免链（直接驱动 tools/cc_agent_tool._stall_recover）
# ═══════════════════════════════════════════════════════════

class _CountingBackend:
    """计数 fake：记录 interrupt 次数。"""

    def __init__(self, name="claude_sdk"):
        self.backend_name = name
        self.interrupt_calls = 0

    def interrupt_current_run(self, timeout_s: float = 3.0) -> bool:
        self.interrupt_calls += 1
        return True


def _drive_recover(repo, reg, run_id):
    import tools.cc_agent_tool as tool_mod
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(tool_mod, "_repo", repo)
        mp.setattr(tool_mod, "_run_bindings", reg)
        tool_mod._stall_recover(run_id)


def test_recover_skips_when_owner_fence_changed(repo):
    """负向④（闭包级）：DB 当前 owner/fence 与绑定时不一致（任务已被接管/
    重派）→ 不 interrupt。"""
    reg = RunBackendRegistry()
    b = _CountingBackend()
    rid = "cc-y-c1"
    _insert_running(repo, run_id=rid)
    # DB 侧 fence 被接管方推进到 99（绑定时是 7）
    repo.start_attempt(rid, logical_task_id=rid, attempt_id="att-new",
                       owner_instance_id="inst-other",
                       lease_expires_at=fmt_ts(utc_now() + timedelta(seconds=300)))
    reg.bind(rid, b, owner_instance_id="inst-me", fencing_token=7,
             attempt_id="att-1")
    _drive_recover(repo, reg, rid)
    assert b.interrupt_calls == 0


def test_recover_skips_when_attempt_changed(repo):
    """attempt_id 已变（F7 重派新 attempt）→ 不 interrupt。"""
    reg = RunBackendRegistry()
    b = _CountingBackend()
    rid = "cc-y-c2"
    _insert_running(repo, run_id=rid)
    fence = repo.start_attempt(
        rid, logical_task_id=rid, attempt_id="att-new",
        owner_instance_id="inst-me",
        lease_expires_at=fmt_ts(utc_now() + timedelta(seconds=300)),
    )
    reg.bind(rid, b, owner_instance_id="inst-me", fencing_token=fence,
             attempt_id="att-old")  # 绑定的是旧 attempt
    _drive_recover(repo, reg, rid)
    assert b.interrupt_calls == 0


def test_recover_skips_when_task_terminal(repo):
    """任务已终态（failed）→ 不 interrupt。"""
    reg = RunBackendRegistry()
    b = _CountingBackend()
    rid = "cc-y-c3"
    _insert_running(repo, run_id=rid)
    repo.update_status(rid, "failed", error="done elsewhere")
    reg.bind(rid, b, owner_instance_id=None, fencing_token=None)
    _drive_recover(repo, reg, rid)
    assert b.interrupt_calls == 0


def test_recover_skips_when_not_bound(repo):
    """绑定缺失（前台任务 / 进程重启后的旧 run）→ 不动作（fail-safe）。"""
    reg = RunBackendRegistry()
    rid = "cc-y-c4"
    _insert_running(repo, run_id=rid)
    _drive_recover(repo, reg, rid)  # 无绑定，不抛不动作


def test_recover_skips_backend_without_interrupt(repo):
    """backend 无 interrupt_current_run（如 claude_code subprocess）→ 不动作
    （不 kill 进程、不写终态）。"""
    reg = RunBackendRegistry()

    class _NoInterruptBackend:  # 模拟不支持温和中断的后端（如 subprocess 型）
        backend_name = "claude_code"

    b = _NoInterruptBackend()
    rid = "cc-y-c5"
    _insert_running(repo, run_id=rid)
    repo.start_attempt(rid, logical_task_id=rid, attempt_id="att-1",
                       owner_instance_id="inst-me",
                       lease_expires_at=fmt_ts(utc_now() + timedelta(seconds=300)))
    reg.bind(rid, b, owner_instance_id="inst-me", fencing_token=1,
             attempt_id="att-1")
    _drive_recover(repo, reg, rid)
    # 未中断（唯一断言：不抛异常且无副作用）
    assert repo.get(rid).status == "running"


def test_recover_interrupts_when_consistent(repo):
    """owner/fence/attempt 一致 + running → 精确 interrupt 该 backend。"""
    reg = RunBackendRegistry()
    b = _CountingBackend()
    rid = "cc-y-c6"
    _insert_running(repo, run_id=rid)
    fence = repo.start_attempt(
        rid, logical_task_id=rid, attempt_id="att-1",
        owner_instance_id="inst-me",
        lease_expires_at=fmt_ts(utc_now() + timedelta(seconds=300)),
    )
    reg.bind(rid, b, owner_instance_id="inst-me", fencing_token=fence,
             attempt_id="att-1")
    _drive_recover(repo, reg, rid)
    assert b.interrupt_calls == 1
    # 每 run 一次：闭包级再驱动也拿不到绑定
    _drive_recover(repo, reg, rid)
    assert b.interrupt_calls == 1


def test_recover_still_works_after_lease_renewal(repo):
    """复核修复（followup-20260830）：LeaseHeartbeat 续租会递增 DB fence——
    900s 静默场景必已续租多次。恢复核对用 owner+attempt（身份）而非 fence
    精确相等（序数），续租后仍必须能恢复。修复前此测试失败（误豁免）。"""
    reg = RunBackendRegistry()
    b = _CountingBackend()
    rid = "cc-y-c7"
    _insert_running(repo, run_id=rid)
    fence0 = repo.start_attempt(
        rid, logical_task_id=rid, attempt_id="att-1",
        owner_instance_id="inst-me",
        lease_expires_at=fmt_ts(utc_now() + timedelta(seconds=300)),
    )
    reg.bind(rid, b, owner_instance_id="inst-me", fencing_token=fence0,
             attempt_id="att-1")
    # 模拟心跳续租 3 次：DB fence 递增（owner/attempt 不变）
    from cli_agents.lease import LeaseManager
    lease = LeaseManager(repo, lease_seconds=300)
    fence = fence0
    for _ in range(3):
        new_fence = lease.renew(rid, owner_instance_id="inst-me",
                                expected_fence=fence)
        assert new_fence is not None
        fence = new_fence
    _drive_recover(repo, reg, rid)
    assert b.interrupt_calls == 1  # 续租后仍恢复（不是误豁免）


# ═══════════════════════════════════════════════════════════
# D. E2E：真实 TaskRepository/BackendRegistry/Executor + fake 卡死 backend
# ═══════════════════════════════════════════════════════════

class FakeStuckBackend:
    """E2E fake（声明）：模拟后台 SDK 流死锁——spawn() 阻塞在 threading.Event
    上（timeout=None 无限等待语义），interrupt_current_run() 置位事件让 spawn
    返回 exit_code=-1，与生产 ClaudeSDKBackend.interrupt_current_run 行为对齐
    （interrupt 后阻塞方醒来、走 executor 正常收口）。close 记录调用以断言
    "registry 不全关"。"""

    def __init__(self, name="claude_sdk"):
        self.backend_name = name
        self._release = threading.Event()
        self.interrupt_calls = 0
        self.close_calls = 0

    def spawn(self, task, *, run_id=None, timeout=None, **kw):
        # 模拟真实 backend 的超时语义：timeout=None（后台）永久等待（测试
        # 兜底 30s 防挂死）；timeout=N（前台）到点返回超时错误。
        wait_s = timeout if timeout is not None else 30
        released = self._release.wait(timeout=wait_s)
        err = ("stall recovery: interrupted" if released
               else f"fake stuck timeout after {wait_s}s")
        return SpawnOutput(run_id=run_id or "fake", exit_code=-1, error=err)

    def interrupt_current_run(self, timeout_s: float = 3.0) -> bool:
        self.interrupt_calls += 1
        self._release.set()
        return True

    def close(self):
        self.close_calls += 1


def _e2e_stack(tmpdir):
    """构造真实组件栈：repo/registry(预填 fake)/lease/guard/trace/executor。"""
    from cli_agents.backend_factory import BackendRegistry
    from cli_agents.cost_guard import CostGuard
    from cli_agents.executor import Executor
    from cli_agents.lease import LeaseManager
    from cli_agents.trace import TraceWriter

    repo = TaskRepository(os.path.join(tmpdir, "e2e.db"))
    config = CliAgentsConfig()
    registry = BackendRegistry(config)  # 真实 registry（无 runtime 检测）
    bindings = RunBackendRegistry()
    guard = CostGuard(repo)
    trace = TraceWriter(os.path.join(tmpdir, "traces"))

    def make_executor(backend):
        return Executor(
            backend=backend, repo=repo, guard=guard, trace=trace,
            owner_instance_id="inst-e2e",
            lease=LeaseManager(repo, lease_seconds=300),
            run_bindings=bindings,
        )

    return repo, registry, bindings, make_executor


def test_e2e_stalled_background_task_recovers_and_executor_finalizes():
    """E2E 主链：后台任务卡死（spawn 永久阻塞）→ 阶段一标记 → 阶段二经
    生产恢复闭包精确 interrupt → spawn 醒来 → executor 以 lease/fencing/terminal
    CAS 收口 failed 终态 → 绑定解除。StallMonitor 全程不写终态、不重派。"""
    tmpdir = tempfile.mkdtemp()
    repo, registry, bindings, make_executor = _e2e_stack(tmpdir)
    fake_a = FakeStuckBackend()
    # 真实 registry：预填 fake backend（唯一 fake 点，声明见类 docstring）
    key = ("claude_sdk", "/w", "conv-a")
    registry._backends[key] = fake_a

    import tools.cc_agent_tool as tool_mod
    out_box = {}

    def _run():
        out_box["out"] = make_executor(fake_a).execute(
            "stuck task", workdir="/w", conversation_id="conv-a",
            use_default_timeout=False,  # 后台：timeout=None → bind
        )

    t = threading.Thread(target=_run)
    t.start()

    # 等 executor 完成租约认领并进入 spawn（绑定出现）
    deadline_iterations = 0
    while not bindings.bound_run_ids() and deadline_iterations < 200:
        threading.Event().wait(0.02)
        deadline_iterations += 1
    run_id = bindings.bound_run_ids()[0]
    assert repo.get(run_id).status == "running"
    binding = bindings.resolve(run_id)
    assert binding is not None and binding.backend is fake_a

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(tool_mod, "_repo", repo)
        mp.setattr(tool_mod, "_run_bindings", bindings)
        monitor = StallMonitor(
            repo, stall_threshold_s=600, scan_interval_s=0.05,
            auto_cancel=True, recovery_grace_s=300,
            notify_fn=lambda text: None,
            cancel_fn=tool_mod._stall_recover,  # 生产恢复闭包
        )
        # 阶段一：注水静默 700s → 只标记
        repo.update_progress(run_id, last_event_at=fmt_ts(
            utc_now() - timedelta(seconds=700)))
        stalled, _ = monitor.scan_once()
        assert stalled == 1
        assert repo.get(run_id).phase == PHASE_STALLED_SUSPECTED
        assert fake_a.interrupt_calls == 0  # 阶段一不恢复

        # 阶段二：注水静默 1000s（≥600+300）→ 恢复触发
        repo.update_progress(run_id, last_event_at=fmt_ts(
            utc_now() - timedelta(seconds=1000)))
        monitor.scan_once()
        assert fake_a.interrupt_calls == 1

    t.join(timeout=15)
    assert not t.is_alive(), "interrupt 后 execute 线程必须醒来收口"

    # 终态由 executor 收口（StallMonitor 未写终态）：failed + exit_code=-1
    rec = repo.get(run_id)
    assert rec.status == "failed"
    assert out_box["out"].exit_code == -1
    assert "interrupted" in (out_box["out"].error or "")
    # 恢复事件落库（审计）
    evts = repo.list_events(run_id=run_id, event_type="stall_recovery_triggered")
    assert len(evts) == 1
    # 绑定解除（执行结束防泄漏）
    assert bindings.resolve(run_id) is None
    # registry 未全关、backend 未被 close（精确 interrupt 不是 registry 级清理）
    assert fake_a.close_calls == 0
    assert key in registry._backends


def test_e2e_recovery_scopes_to_target_conversation_only():
    """E2E 隔离：同 workdir 两个 conversation 各自 backend 实例；只有停滞
    超阈值+grace 的 conv-a 被恢复——conv-b 的 backend 未被 interrupt、任务
    仍 running（不受牵连）。"""
    tmpdir = tempfile.mkdtemp()
    repo, registry, bindings, make_executor = _e2e_stack(tmpdir)
    fake_a = FakeStuckBackend()
    fake_b = FakeStuckBackend()
    registry._backends[("claude_sdk", "/w", "conv-a")] = fake_a
    registry._backends[("claude_sdk", "/w", "conv-b")] = fake_b

    def _run(backend, conv):
        make_executor(backend).execute(
            "stuck", workdir="/w", conversation_id=conv,
            use_default_timeout=False,
        )

    ta = threading.Thread(target=_run, args=(fake_a, "conv-a"))
    ta.start()
    while not bindings.bound_run_ids():
        threading.Event().wait(0.02)
    rid_a = bindings.bound_run_ids()[0]  # 先启动的是 conv-a
    tb = threading.Thread(target=_run, args=(fake_b, "conv-b"))
    tb.start()
    while len(bindings.bound_run_ids()) < 2:
        threading.Event().wait(0.02)
    rid_b = [r for r in bindings.bound_run_ids() if r != rid_a][0]
    # conv-b 保持新鲜（静默 10s），conv-a 注水停滞
    repo.update_progress(rid_a, last_event_at=fmt_ts(
        utc_now() - timedelta(seconds=700)))
    repo.update_progress(rid_b, last_event_at=fmt_ts(
        utc_now() - timedelta(seconds=10)))

    import tools.cc_agent_tool as tool_mod
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(tool_mod, "_repo", repo)
        mp.setattr(tool_mod, "_run_bindings", bindings)
        monitor = StallMonitor(
            repo, stall_threshold_s=600, scan_interval_s=0.05,
            auto_cancel=True, recovery_grace_s=300,
            notify_fn=lambda text: None, cancel_fn=tool_mod._stall_recover,
        )
        monitor.scan_once()  # a 标记（b 静默 10s 不标记）
        assert repo.get(rid_a).phase == PHASE_STALLED_SUSPECTED
        assert repo.get(rid_b).phase != PHASE_STALLED_SUSPECTED
        repo.update_progress(rid_a, last_event_at=fmt_ts(
            utc_now() - timedelta(seconds=1000)))
        monitor.scan_once()  # a 恢复触发

    assert fake_a.interrupt_calls == 1
    assert fake_b.interrupt_calls == 0        # 只回收目标 conversation
    ta.join(timeout=15)
    assert repo.get(rid_a).status == "failed"  # a 收口
    assert repo.get(rid_b).status == "running"  # b 不受牵连

    # 清理 b（释放线程）
    fake_b.interrupt_current_run()
    tb.join(timeout=15)


def test_e2e_foreground_task_not_bound():
    """E2E 非后台豁免：前台任务（use_default_timeout=True → timeout=1200）
    不绑定 run→backend——恢复动作天然豁免（wait_for 超时兜底）。"""
    tmpdir = tempfile.mkdtemp()
    repo, registry, bindings, make_executor = _e2e_stack(tmpdir)
    fake = FakeStuckBackend()
    out_box = {}

    def _run():
        out_box["out"] = make_executor(fake).execute(
            "fg task", workdir="/w", conversation_id="conv-fg",
            use_default_timeout=True, timeout=1,  # 前台 1s 超时快速返回
        )

    t = threading.Thread(target=_run)
    t.start()
    t.join(timeout=15)
    assert not t.is_alive()
    assert bindings.bound_run_ids() == []  # 前台从未绑定
    assert out_box["out"].exit_code == -1  # 前台超时兜底返回
    assert fake.interrupt_calls == 0
