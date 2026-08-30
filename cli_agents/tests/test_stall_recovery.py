"""[USER-PATCH: cc-backend-followup-20260830] 需求B 回归：后台 SDK 静默安全自愈。

施工单 cc-backend-reliability-followup-20260830 需求 B：
- 两阶段：首次超 stall_threshold 只标 stalled_suspected + 告警；经独立 grace
  window 仍无任何 event/progress 才允许恢复动作。
- 严格豁免：backoff 且 next_retry_at 未到 / 任务已终态 / 期间有新 event/
  progress / owner/fencing/attempt 已变化 / 非后台任务。
- 恢复动作精确 interrupt 当前 run 绑定的 backend；每 run 至多一次；终态由
  executor/lease/fencing/terminal CAS 收口；run→backend 绑定执行结束解除。

[USER-PATCH: ccsdk-a1fix-20260830] G2/G3 增补（Codex 复审 followup round2）：
- G3 防抖：恢复条件须连续 2 个扫描周期、实际间隔 ≥ recovery_grace_s/2 都
  满足才真正 interrupt（长工具误杀防护最小实现）——测试需注水时钟推进。
- G2 事件四态：requested → sent → confirmed/failed。豁免（无绑定/身份不
  匹配/不支持 interrupt）必须落 failed 事件而非成功假象；confirmed 只在
  run 真正进入终态后写。cancel_fn 返回 {"status": ...} 协议被消费。
  旧 stall_recovery_triggered 事件已移除。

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


class _Clock:
    """[ccsdk-a1fix-20260830] G3 可注水时钟：防抖要求两次判定间真实时间差
    ≥ recovery_grace_s/2，真实时钟跨毫秒——必须显式 advance。"""

    def __init__(self):
        self.t = utc_now()

    def __call__(self):
        return self.t

    def advance(self, seconds: float):
        self.t += timedelta(seconds=seconds)


def _events(repo, rid, event_type):
    return repo.list_events(run_id=rid, event_type=event_type)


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
    """负向⑤ + [ccsdk-a1fix-20260830] G3：恢复动作每 run 至多一次——触发后
    再扫描（静默更久/phase 仍 stalled 类）不重复调用。触发本身需防抖通过
    （连续 2 个扫描周期、间隔 ≥ grace/2=150s；旧版单周期即触发已废弃）。"""
    cancels = []
    rid = "cc-y-b5"
    _insert_running(repo, run_id=rid,
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=1000)))
    clock = _Clock()
    m = _monitor(repo, cancels, now_fn=clock, auto_cancel=True)
    m.scan_once()  # 1000s ≥ 600 → 首次标记
    m.scan_once()  # ≥ 600+300 → G3 防抖第 1 周期（仅 arm，不调用）
    assert cancels == []
    clock.advance(150)
    m.scan_once()  # 防抖通过 → 触发恢复
    assert cancels == [rid]
    assert repo.get(rid).phase == PHASE_STALLED_RECOVERING
    repo.update_progress(rid, last_event_at=fmt_ts(utc_now() - timedelta(seconds=3000)))
    clock.advance(150)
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
    """recovery_grace_s 可配 + [ccsdk-a1fix-20260830] G3：grace=60 时静默
    630s（<660）不触发；≥660 后还需防抖（间隔 ≥ 60/2=30s 的第 2 周期）才触发。"""
    cancels = []
    rid = "cc-y-b7"
    _insert_running(repo, run_id=rid,
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=630)))
    clock = _Clock()
    m = _monitor(repo, cancels, now_fn=clock, auto_cancel=True, recovery_grace_s=60)
    m.scan_once()  # 630 ≥ 600 → 标记
    m.scan_once()  # 630 < 660 → 未到宽限，不触发（防抖也未 arm）
    assert cancels == []
    repo.update_progress(rid, last_event_at=fmt_ts(utc_now() - timedelta(seconds=665)))
    m.scan_once()  # 665 ≥ 660 → 恢复条件满足 → 防抖第 1 周期（arm）
    assert cancels == []
    clock.advance(30)  # ≥ 60/2 = 30
    m.scan_once()  # 防抖通过 → 触发
    assert cancels == [rid]


# ═══════════════════════════════════════════════════════════
# A2. [ccsdk-a1fix-20260830] G3 防抖专测（长工具误杀防护最小实现）
# ═══════════════════════════════════════════════════════════

def test_debounce_requires_two_scans_with_real_gap(repo):
    """G3 核心：恢复条件单周期满足只 arm；同刻第 2 次扫描（间隔 0 <
    grace/2）不触发；间隔 ≥ grace/2 的第 2 次扫描才真正 interrupt。"""
    cancels = []
    rid = "cc-y-d1"
    _insert_running(repo, run_id=rid,
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=1000)))
    clock = _Clock()
    m = _monitor(repo, cancels, now_fn=clock, auto_cancel=True)
    m.scan_once()  # 标记 stalled_suspected
    m.scan_once()  # 满足恢复条件 → arm（第 1 周期）
    assert cancels == []
    m.scan_once()  # 仍同刻（间隔 0 < 150）→ 不触发
    assert cancels == []
    clock.advance(150)
    m.scan_once()  # 间隔 150 ≥ 150 → 触发
    assert cancels == [rid]


def test_debounce_gap_boundary_half_grace(repo):
    """G3 边界：间隔 149s（< grace/2=150）不触发；再过 1s（=150）触发。"""
    cancels = []
    rid = "cc-y-d2"
    _insert_running(repo, run_id=rid,
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=1000)))
    clock = _Clock()
    m = _monitor(repo, cancels, now_fn=clock, auto_cancel=True)
    m.scan_once()  # 标记
    m.scan_once()  # arm
    clock.advance(149)
    m.scan_once()  # 149 < 150 → 不触发
    assert cancels == []
    clock.advance(1)
    m.scan_once()  # 与 arm 时刻差 150 → 触发
    assert cancels == [rid]


def test_debounce_resets_when_task_speaks_again(repo):
    """G3 "连续"语义：arm 后任务说话（silent 归零）→ 防抖重置——再次停滞
    需从 arm 重新走满 2 周期 + 间隔，不能沿用旧 armed 时刻提前触发。"""
    cancels = []
    rid = "cc-y-d3"
    _insert_running(repo, run_id=rid,
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=1000)))
    clock = _Clock()
    m = _monitor(repo, cancels, now_fn=clock, auto_cancel=True)
    m.scan_once()  # 标记
    m.scan_once()  # arm
    # 任务说话（tracker 会写 phase + 刷新 last_event_at）
    repo.update_progress(rid, phase="tool_running",
                         last_event_at=fmt_ts(utc_now() - timedelta(seconds=10)))
    m.scan_once()  # silent=10 < 600 → 防抖重置
    assert rid not in m._recover_armed
    assert cancels == []
    # 再次停滞满 threshold+grace：须重新"标记 → arm → 间隔 → 触发"
    repo.update_progress(rid, last_event_at=fmt_ts(utc_now() - timedelta(seconds=1000)))
    m.scan_once()  # phase=tool_running → 重新标 stalled_suspected
    m.scan_once()  # 重新 arm（第 1 周期）
    assert cancels == []
    m.scan_once()  # 间隔 0 → 仍不触发（若 armed 未重置则可能提前触发）
    assert cancels == []
    clock.advance(150)
    m.scan_once()  # 触发
    assert cancels == [rid]


# ═══════════════════════════════════════════════════════════
# A3. [ccsdk-a1fix-20260830] G2 恢复事件四态（防假成功）专测
# ═══════════════════════════════════════════════════════════

def _armed_monitor(repo, cancel_fn, rid, clock, **kw):
    """构造 auto_cancel=True 的 monitor 并把 run 推到"防抖已过、即将触发"处
    （stalled_suspected 已标记 + 恢复条件已 arm），返回 monitor。"""
    kw.setdefault("notify_fn", lambda text: None)
    repo.update_progress(rid, last_event_at=fmt_ts(utc_now() - timedelta(seconds=1000)))
    m = StallMonitor(
        repo, stall_threshold_s=600, scan_interval_s=0.05,
        auto_cancel=True, cancel_fn=cancel_fn, now_fn=clock, **kw,
    )
    m.scan_once()  # 标记 stalled_suspected
    m.scan_once()  # arm
    clock.advance(150)
    return m


def test_recovery_failed_events_when_cancel_fn_reports_failure(repo):
    """G2 核心：cancel_fn 返回 failed（生产闭包的豁免分支——无绑定/身份
    不匹配/不支持 interrupt 都长这样）→ 事件链必须出现 requested + failed，
    不得出现 sent/triggered 成功假象。"""
    rid = "cc-y-e1"
    _insert_running(repo, run_id=rid)
    alerts = []

    def _cancel(run_id):
        return {"status": "failed", "reason": "无 run→backend 绑定（前台任务/已解绑）"}

    clock = _Clock()
    m = _armed_monitor(repo, _cancel, rid, clock, notify_fn=alerts.append)
    m.scan_once()  # 防抖通过 → 触发
    assert len(_events(repo, rid, "stall_recovery_requested")) == 1
    failed = _events(repo, rid, "stall_recovery_failed")
    assert len(failed) == 1
    assert "无 run→backend 绑定" in failed[0]["payload"]["reason"]
    assert _events(repo, rid, "stall_recovery_sent") == []
    assert _events(repo, rid, "stall_recovery_triggered") == []  # 旧假成功事件
    assert any("未动作" in a or "失败" in a for a in alerts)
    assert repo.get(rid).phase == PHASE_STALLED_RECOVERING  # 流程已启动（防重入）


def test_recovery_failed_event_when_cancel_fn_raises(repo):
    """G2：cancel_fn 抛异常 → requested + failed（reason 含异常），monitor 不死。"""
    rid = "cc-y-e2"
    _insert_running(repo, run_id=rid)

    def _cancel(run_id):
        raise RuntimeError("boom in recovery")

    clock = _Clock()
    m = _armed_monitor(repo, _cancel, rid, clock)
    m.scan_once()  # 触发（cancel_fn 抛异常被捕获）
    assert len(_events(repo, rid, "stall_recovery_requested")) == 1
    failed = _events(repo, rid, "stall_recovery_failed")
    assert len(failed) == 1
    assert "boom in recovery" in failed[0]["payload"]["reason"]
    assert _events(repo, rid, "stall_recovery_sent") == []
    # monitor 存活：再扫描不炸
    clock.advance(150)
    m.scan_once()


def test_recovery_sent_then_confirmed_event_chain(repo):
    """G2：cancel_fn 报 sent → requested + sent；run 进入终态后的下一轮扫描
    才落 confirmed（confirmed 只在终态确认后写）。"""
    rid = "cc-y-e3"
    _insert_running(repo, run_id=rid)

    def _cancel(run_id):
        return {"status": "sent", "interrupt_delivered": True}

    clock = _Clock()
    m = _armed_monitor(repo, _cancel, rid, clock)
    m.scan_once()  # 触发
    assert len(_events(repo, rid, "stall_recovery_requested")) == 1
    sent = _events(repo, rid, "stall_recovery_sent")
    assert len(sent) == 1
    assert sent[0]["payload"].get("interrupt_delivered") is True
    assert _events(repo, rid, "stall_recovery_confirmed") == []  # 未终态不写

    repo.update_status(rid, "failed", error="executor 收口")
    clock.advance(10)  # confirm 窗口内
    m.scan_once()
    confirmed = _events(repo, rid, "stall_recovery_confirmed")
    assert len(confirmed) == 1
    assert confirmed[0]["payload"]["final_status"] == "failed"
    # 确认后不再重复确认
    clock.advance(10)
    m.scan_once()
    assert len(_events(repo, rid, "stall_recovery_confirmed")) == 1


def test_recovery_sent_timeout_unconfirmed_failed_event(repo):
    """G2：sent 后 confirm 窗口（max(grace,60)=300s）超时仍 running →
    failed(unconfirmed) 事件 + 告警（interrupt 没让阻塞流退出，需人工）。"""
    rid = "cc-y-e4"
    _insert_running(repo, run_id=rid)
    alerts = []

    def _cancel(run_id):
        return {"status": "sent", "interrupt_delivered": True}

    clock = _Clock()
    m = _armed_monitor(repo, _cancel, rid, clock, notify_fn=alerts.append)
    m.scan_once()  # 触发 sent
    assert _events(repo, rid, "stall_recovery_failed") == []
    clock.advance(301)  # 超过 confirm 窗 300s，run 仍 running
    m.scan_once()
    failed = _events(repo, rid, "stall_recovery_failed")
    assert len(failed) == 1
    assert "confirm 窗口" in failed[0]["payload"]["reason"]
    assert any("仍未确认终态" in a for a in alerts)
    # 超时判定一次性：不再重复落
    clock.advance(10)
    m.scan_once()
    assert len(_events(repo, rid, "stall_recovery_failed")) == 1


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
    """[ccsdk-a1fix-20260830] G2：返回 _stall_recover 的结果 dict——豁免/
    sent 状态由调用方断言（修复"豁免静默 return、调用方不知情"）。"""
    import tools.cc_agent_tool as tool_mod
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(tool_mod, "_repo", repo)
        mp.setattr(tool_mod, "_run_bindings", reg)
        return tool_mod._stall_recover(run_id)


def test_recover_skips_when_owner_fence_changed(repo):
    """负向④（闭包级）：DB 当前 owner/fence 与绑定时不一致（任务已被接管/
    重派）→ 不 interrupt，且 [G2] 返回 failed + 原因（不再静默）。"""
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
    ret = _drive_recover(repo, reg, rid)
    assert b.interrupt_calls == 0
    assert ret["status"] == "failed"
    assert "身份已变" in ret["reason"]


def test_recover_skips_when_attempt_changed(repo):
    """attempt_id 已变（F7 重派新 attempt）→ 不 interrupt，[G2] 返回 failed。"""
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
    ret = _drive_recover(repo, reg, rid)
    assert b.interrupt_calls == 0
    assert ret["status"] == "failed"
    assert "身份已变" in ret["reason"]


def test_recover_skips_when_task_terminal(repo):
    """任务已终态（failed）→ 不 interrupt，[G2] 返回 failed。"""
    reg = RunBackendRegistry()
    b = _CountingBackend()
    rid = "cc-y-c3"
    _insert_running(repo, run_id=rid)
    repo.update_status(rid, "failed", error="done elsewhere")
    reg.bind(rid, b, owner_instance_id=None, fencing_token=None)
    ret = _drive_recover(repo, reg, rid)
    assert b.interrupt_calls == 0
    assert ret["status"] == "failed"
    assert "非 running" in ret["reason"]


def test_recover_skips_when_not_bound(repo):
    """绑定缺失（前台任务 / 进程重启后的旧 run）→ 不动作（fail-safe），
    [G2] 返回 failed + "无绑定"（Codex 复审：无绑定不得伪装成功）。"""
    reg = RunBackendRegistry()
    rid = "cc-y-c4"
    _insert_running(repo, run_id=rid)
    ret = _drive_recover(repo, reg, rid)  # 无绑定，不抛不动作
    assert ret["status"] == "failed"
    assert "无 run→backend 绑定" in ret["reason"]


def test_recover_skips_backend_without_interrupt(repo):
    """backend 无 interrupt_current_run（如 claude_code subprocess）→ 不动作
    （不 kill 进程、不写终态），[G2] 返回 failed + 不支持原因。"""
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
    ret = _drive_recover(repo, reg, rid)
    # 未中断（唯一行为断言：不抛异常且无副作用）
    assert repo.get(rid).status == "running"
    assert ret["status"] == "failed"
    assert "不支持 interrupt_current_run" in ret["reason"]


def test_recover_interrupts_when_consistent(repo):
    """owner/fence/attempt 一致 + running → 精确 interrupt 该 backend，
    [G2] 返回 sent + interrupt_delivered。"""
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
    ret = _drive_recover(repo, reg, rid)
    assert b.interrupt_calls == 1
    assert ret["status"] == "sent" and ret["interrupt_delivered"] is True
    # 每 run 一次：闭包级再驱动也拿不到绑定（且报告 failed 已尝试过）
    ret2 = _drive_recover(repo, reg, rid)
    assert b.interrupt_calls == 1
    assert ret2["status"] == "failed"
    assert "已尝试过" in ret2["reason"]


def test_recover_failed_result_when_interrupt_raises(repo):
    """[ccsdk-a1fix-20260830] G2：interrupt_current_run 抛异常 → 返回 failed
    + 异常细节（不抛出、不杀调用方），backend 保持绑定语义。"""
    reg = RunBackendRegistry()

    class _BrokenBackend:
        backend_name = "claude_sdk"

        def interrupt_current_run(self, timeout_s: float = 3.0) -> bool:
            raise RuntimeError("interrupt transport broken")

    b = _BrokenBackend()
    rid = "cc-y-c8"
    _insert_running(repo, run_id=rid)
    fence = repo.start_attempt(
        rid, logical_task_id=rid, attempt_id="att-1",
        owner_instance_id="inst-me",
        lease_expires_at=fmt_ts(utc_now() + timedelta(seconds=300)),
    )
    reg.bind(rid, b, owner_instance_id="inst-me", fencing_token=fence,
             attempt_id="att-1")
    ret = _drive_recover(repo, reg, rid)
    assert ret["status"] == "failed"
    assert "interrupt transport broken" in ret["reason"]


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
    """E2E 主链：后台任务卡死（spawn 永久阻塞）→ 阶段一标记 → 阶段二（G3
    防抖：连续 2 周期 + 间隔 ≥150s）经生产恢复闭包精确 interrupt → spawn
    醒来 → executor 以 lease/fencing/terminal CAS 收口 failed 终态 → 绑定
    解除。StallMonitor 全程不写终态、不重派。[G2] 事件四态全链断言：
    requested → sent → confirmed（终态后的下一轮扫描）。"""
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

    clock = _Clock()
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(tool_mod, "_repo", repo)
        mp.setattr(tool_mod, "_run_bindings", bindings)
        monitor = StallMonitor(
            repo, stall_threshold_s=600, scan_interval_s=0.05,
            auto_cancel=True, recovery_grace_s=300,
            notify_fn=lambda text: None, now_fn=clock,
            cancel_fn=tool_mod._stall_recover,  # 生产恢复闭包
        )
        # 阶段一：注水静默 700s → 只标记
        repo.update_progress(run_id, last_event_at=fmt_ts(
            utc_now() - timedelta(seconds=700)))
        stalled, _ = monitor.scan_once()
        assert stalled == 1
        assert repo.get(run_id).phase == PHASE_STALLED_SUSPECTED
        assert fake_a.interrupt_calls == 0  # 阶段一不恢复

        # 阶段二：注水静默 1000s（≥600+300）→ G3 防抖第 1 周期（arm）
        repo.update_progress(run_id, last_event_at=fmt_ts(
            utc_now() - timedelta(seconds=1000)))
        monitor.scan_once()
        assert fake_a.interrupt_calls == 0  # 防抖未过，不 interrupt
        clock.advance(150)  # 间隔 ≥ grace/2 = 150s
        monitor.scan_once()  # 防抖通过 → 恢复触发（sent）
        assert fake_a.interrupt_calls == 1

    t.join(timeout=15)
    assert not t.is_alive(), "interrupt 后 execute 线程必须醒来收口"

    # 终态由 executor 收口（StallMonitor 未写终态）：failed + exit_code=-1
    rec = repo.get(run_id)
    assert rec.status == "failed"
    assert out_box["out"].exit_code == -1
    assert "interrupted" in (out_box["out"].error or "")
    # [G2] 恢复事件四态落库（审计）：requested → sent → confirmed
    clock.advance(10)  # confirm 窗口内；run 已终态
    monitor.scan_once()  # pending_confirm 轮询 → confirmed
    assert len(_events(repo, run_id, "stall_recovery_requested")) == 1
    sent = _events(repo, run_id, "stall_recovery_sent")
    assert len(sent) == 1
    assert sent[0]["payload"].get("interrupt_delivered") is True
    confirmed = _events(repo, run_id, "stall_recovery_confirmed")
    assert len(confirmed) == 1
    assert confirmed[0]["payload"]["final_status"] == "failed"
    assert _events(repo, run_id, "stall_recovery_failed") == []
    assert _events(repo, run_id, "stall_recovery_triggered") == []  # 旧假成功事件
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
    clock = _Clock()
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(tool_mod, "_repo", repo)
        mp.setattr(tool_mod, "_run_bindings", bindings)
        monitor = StallMonitor(
            repo, stall_threshold_s=600, scan_interval_s=0.05,
            auto_cancel=True, recovery_grace_s=300, now_fn=clock,
            notify_fn=lambda text: None, cancel_fn=tool_mod._stall_recover,
        )
        monitor.scan_once()  # a 标记（b 静默 10s 不标记）
        assert repo.get(rid_a).phase == PHASE_STALLED_SUSPECTED
        assert repo.get(rid_b).phase != PHASE_STALLED_SUSPECTED
        repo.update_progress(rid_a, last_event_at=fmt_ts(
            utc_now() - timedelta(seconds=1000)))
        monitor.scan_once()  # a 满足恢复条件 → G3 防抖 arm
        assert fake_a.interrupt_calls == 0
        clock.advance(150)
        monitor.scan_once()  # 防抖通过 → a 恢复触发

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
