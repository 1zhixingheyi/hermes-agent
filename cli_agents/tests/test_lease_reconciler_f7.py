"""[USER-PATCH: cc-reliability-v2-20260821] 批次3 测试：§4 租约 + §5.1 reconciler
+ §5.2 F7 重派去重。

声明（Mock/桩）：
- 全部用内存态 SQLite（tmpdir 真文件）+ MagicMock backend/guard——不发任何
  真实外部请求，无 HTTP 桩需求（本批不触网络路径）。
- 时间注入：LeaseManager/Reconciler 经 now_fn 拨表（不 sleep）。
- F7 并发用线程 + barrier 压锁竞争（真线程，非 mock 线程）。
"""

import os
import sqlite3
import tempfile
import threading
import time
from datetime import timedelta
from unittest.mock import MagicMock

from cli_agents.base import SpawnOutput
from cli_agents.executor import Executor
from cli_agents.lease import LeaseHeartbeat, LeaseManager
from cli_agents.progress import utc_now
from cli_agents.reconciler import Reconciler
from cli_agents.redispatch import (
    SOURCE_CRON,
    SOURCE_MANUAL,
    SOURCE_PROBE,
    RedispatchGate,
)
from cli_agents.repository import TaskRepository
from cli_agents.trace import TraceWriter


def _new_repo():
    d = tempfile.mkdtemp()
    return TaskRepository(os.path.join(d, "t.db"))


def _running_task(repo, run_id="r1", pid=None):
    """建一个 running 任务并返回 run_id（reconciler/租约测试基准形态）。"""
    repo.insert(run_id=run_id, task="x", backend="claude_code")
    repo.update_status(run_id, "running", pid=pid)
    return run_id


# ── §4 租约（LeaseManager + repo CAS）──────────────────────────


def test_lease_start_sets_attempt_fence_and_logical():
    repo = _new_repo()
    rid = _running_task(repo)
    lease = LeaseManager(repo, lease_seconds=300)
    attempt_id, fence = lease.start(
        rid, logical_task_id="L1", owner_instance_id="inst-a",
    )
    assert fence == 1
    assert attempt_id.startswith("att-")
    rec = repo.get(rid)
    assert rec.attempt_id == attempt_id
    assert rec.logical_task_id == "L1"
    assert rec.owner_instance_id == "inst-a"
    assert rec.lease_expires_at  # 初始租约已写
    assert lease.is_expired(rec) is False  # 刚起租未过期


def test_lease_renew_cas_success_increments_fence():
    repo = _new_repo()
    rid = _running_task(repo)
    lease = LeaseManager(repo, lease_seconds=300)
    _, fence = lease.start(rid, logical_task_id="L1", owner_instance_id="inst-a")
    new_fence = lease.renew(
        rid, owner_instance_id="inst-a", expected_fence=fence,
    )
    assert new_fence == 2
    # 最新 fence 可再次续租（连续续租链）
    assert lease.renew(
        rid, owner_instance_id="inst-a", expected_fence=new_fence,
    ) == 3


def test_lease_renew_stale_fence_rejected():
    """fencing 语义：旧 worker 持过期 fence 续租被拒（租约已被接管方递增）。"""
    repo = _new_repo()
    rid = _running_task(repo)
    lease = LeaseManager(repo, lease_seconds=300)
    _, f1 = lease.start(rid, logical_task_id="L1", owner_instance_id="inst-a")
    lease.renew(rid, owner_instance_id="inst-a", expected_fence=f1)  # fence→2
    # 旧 worker 仍持 f1=1 续租 → 拒绝
    assert lease.renew(
        rid, owner_instance_id="inst-a", expected_fence=f1,
    ) is None


def test_lease_renew_wrong_owner_rejected():
    repo = _new_repo()
    rid = _running_task(repo)
    lease = LeaseManager(repo, lease_seconds=300)
    _, fence = lease.start(rid, logical_task_id="L1", owner_instance_id="inst-a")
    assert lease.renew(
        rid, owner_instance_id="inst-b", expected_fence=fence,
    ) is None


def test_heartbeat_keeps_lease_valid_during_silence():
    """[cc-reliability-final] R2：无消息静默超 2×TTL 时，后台心跳仍保持租约有效。"""
    repo = _new_repo()
    rid = _running_task(repo, pid=123)
    t0 = utc_now()
    now_holder = [t0]
    lease = LeaseManager(repo, lease_seconds=10, now_fn=lambda: now_holder[0])
    _, fence = lease.start(rid, logical_task_id="L", owner_instance_id="inst-a")
    holder = [fence]
    hb = LeaseHeartbeat(lease, rid, "inst-a", fence_holder=holder, interval_s=0.02)
    hb.start()
    # 拨快逻辑时钟 25s（> 2×TTL=20s 静默），真实小睡让心跳线程跑起来续租
    for _ in range(25):
        now_holder[0] = now_holder[0] + timedelta(seconds=1)
        time.sleep(0.02)
    hb.stop()
    rec = repo.get(rid)
    assert lease.is_expired(rec) is False  # 静默超 2×TTL 仍有效
    assert rec.fencing_token > fence  # 心跳确实续租过


def test_heartbeat_stops_cleanly_no_thread_leak():
    """[cc-reliability-final] R2：stop() 后线程退出（无线程泄漏）；renew 失配停跳。"""
    repo = _new_repo()
    rid = _running_task(repo, pid=123)
    lease = LeaseManager(repo, lease_seconds=3600)
    _, fence = lease.start(rid, logical_task_id="L", owner_instance_id="inst-a")
    holder = [fence]
    hb = LeaseHeartbeat(lease, rid, "inst-a", fence_holder=holder, interval_s=0.02)
    hb.start()
    assert hb._thread is not None and hb._thread.is_alive()
    hb.stop()
    assert hb._thread is None  # 已 join 回收


def test_heartbeat_stops_when_lease_taken_over():
    """[cc-reliability-final] R2：任务被接管（fence 失配）→ 心跳自动停跳。"""
    repo = _new_repo()
    rid = _running_task(repo, pid=123)
    lease = LeaseManager(repo, lease_seconds=3600)
    _, fence = lease.start(rid, logical_task_id="L", owner_instance_id="inst-a")
    holder = [fence]
    # 模拟接管：外部续租把 fence 推走，心跳持有的旧 fence 失配
    lease.renew(rid, owner_instance_id="inst-a", expected_fence=fence)  # fence→2
    hb = LeaseHeartbeat(lease, rid, "inst-a", fence_holder=holder, interval_s=0.02)
    hb.start()
    deadline = time.time() + 2.0
    while hb._thread is not None and hb._thread.is_alive() and time.time() < deadline:
        time.sleep(0.02)
    hb.stop()
    assert not (hb._thread is not None and hb._thread.is_alive())  # 心跳已退出


def test_lease_is_expired_with_injected_clock():
    repo = _new_repo()
    rid = _running_task(repo)
    t0 = utc_now()
    now_holder = [t0]
    lease = LeaseManager(
        repo, lease_seconds=300, now_fn=lambda: now_holder[0],
    )
    lease.start(rid, logical_task_id="L1", owner_instance_id="inst-a")
    rec = repo.get(rid)
    assert lease.is_expired(rec) is False  # t0+300 截止，此刻未过期
    now_holder[0] = t0 + timedelta(seconds=301)
    assert lease.is_expired(rec) is True
    assert lease.remaining_s(rec) < 0


def test_fence_monotonic_across_redispatch_attempts():
    """[cc-reliability-final] R1 ABA 负向：同一逻辑任务 attempt N+1 的 fencing
    token 严格大于 attempt N；旧 worker 复活持旧 fence 写新 attempt 被拒。"""
    repo = _new_repo()
    lease = LeaseManager(repo, lease_seconds=300)
    # attempt 1
    rid1 = _running_task(repo, run_id="r-1")
    _, f1 = lease.start(rid1, logical_task_id="L", owner_instance_id="inst-a")
    # attempt 1 生命周期内续租一次（fence 递增）
    f1b = lease.renew(rid1, owner_instance_id="inst-a", expected_fence=f1)
    assert f1b is not None and f1b > f1
    repo.update_status(rid1, "done", expected_fence=f1b)  # attempt 1 落终态
    # attempt 2（重派同 logical L，新 run_id）
    rid2 = _running_task(repo, run_id="r-2")
    _, f2 = lease.start(rid2, logical_task_id="L", owner_instance_id="inst-a")
    assert f2 > f1b  # 严格大于 attempt 1 的最终 fence（不再重置为 1）
    # 旧 worker（attempt 1，持 f1 / f1b）复活写新 attempt → 全被 CAS 拒
    assert repo.update_result(rid2, exit_code=1, expected_fence=f1) is False
    assert repo.update_result(rid2, exit_code=1, expected_fence=f1b) is False
    assert repo.update_status(rid2, "failed", error="old", expected_fence=f1) is False
    # 新 worker（attempt 2，持 f2）写结果 → 生效
    assert repo.update_result(rid2, exit_code=0, expected_fence=f2) is True
    assert repo.get(rid2).exit_code == 0


def test_fenced_write_rejects_stale_worker():
    """AC-F7-4 幂等产出：旧 worker（fence=1）不得覆盖新 fence（=2）的正文。"""
    repo = _new_repo()
    rid = _running_task(repo)
    lease = LeaseManager(repo, lease_seconds=300)
    _, f1 = lease.start(rid, logical_task_id="L1", owner_instance_id="inst-a")
    # 接管方续租 → fence=2（新 attempt 语义）
    f2 = lease.renew(rid, owner_instance_id="inst-a", expected_fence=f1)
    assert f2 == 2
    # 新 fence 写入生效
    ok = repo.update_result(rid, exit_code=0, num_turns=9, expected_fence=f2)
    assert ok is True
    # 旧 worker 复活用 f1 写 → 被拒，正文不被覆盖
    ok_old = repo.update_result(rid, exit_code=1, num_turns=1, expected_fence=f1)
    assert ok_old is False
    rec = repo.get(rid)
    assert rec.exit_code == 0 and rec.num_turns == 9  # 新值保住
    # 状态写入同样受 fence 守卫
    assert repo.update_status(rid, "done", expected_fence=f1) is False
    assert repo.update_status(rid, "done", expected_fence=f2) is True


# ── §5.1 运行期 reconciler ─────────────────────────────────────


def _reconciler(repo, lease, alive_map, notes):
    return Reconciler(
        repo, lease,
        confirm_count=2,
        pid_identity_fn=lambda pid: alive_map.get(pid, True),
        notify_fn=notes.append,
    )


def test_reconciler_first_dead_scan_only_suspects():
    """连续确认第 1 次：只记 suspect 事件，不落终态（防探活抖动误杀）。"""
    repo = _new_repo()
    rid = _running_task(repo, pid=123)
    lease = LeaseManager(repo, lease_seconds=300)
    notes: list[str] = []
    rec0 = Reconciler(
        repo, lease, pid_identity_fn=lambda pid: False, notify_fn=notes.append,
    )
    stats = rec0.scan_once()
    assert stats["dead_suspects"] == 1 and stats["stale_aborted"] == 0
    rec = repo.get(rid)
    assert rec.status == "running"  # 未被误杀
    events = repo.list_events(run_id=rid, event_type="pid_dead_suspect")
    assert len(events) == 1 and events[0]["payload"]["streak"] == 1


def test_reconciler_two_consecutive_dead_aborts():
    """连续 2 次确认 dead → 落终态 aborted + stale_aborted 事件 + 通知。"""
    repo = _new_repo()
    rid = _running_task(repo, pid=123)
    lease = LeaseManager(repo, lease_seconds=3600)  # 租约不干扰本用例
    notes: list[str] = []
    rc = Reconciler(
        repo, lease, confirm_count=2,
        pid_identity_fn=lambda pid: False, notify_fn=notes.append,
    )
    rc.scan_once()  # streak=1 suspect
    stats = rc.scan_once()  # streak=2 → abort
    assert stats["stale_aborted"] == 1
    rec = repo.get(rid)
    assert rec.status == "aborted"
    assert "stale worker" in (rec.error or "")
    assert any("stale_aborted" in n for n in notes)
    events = repo.list_events(run_id=rid, event_type="stale_aborted")
    assert len(events) == 1 and events[0]["payload"]["streak"] == 2


def test_reconciler_dead_streak_resets_on_recovery():
    """dead→alive→dead：恢复清零计数，重新数连续（不累计跨恢复的 dead）。"""
    repo = _new_repo()
    rid = _running_task(repo, pid=123)
    lease = LeaseManager(repo, lease_seconds=3600)
    alive = {"now": False}
    rc = Reconciler(
        repo, lease, confirm_count=2,
        pid_identity_fn=lambda pid: alive["now"], notify_fn=lambda t: None,
    )
    rc.scan_once()  # dead streak 1
    alive["now"] = True
    rc.scan_once()  # 恢复 → streak 清零
    alive["now"] = False
    stats = rc.scan_once()  # 重新从 1 数起 → 仍只是 suspect
    assert stats["dead_suspects"] == 1 and stats["stale_aborted"] == 0
    assert repo.get(rid).status == "running"


def test_reconciler_lease_expired_pid_alive_not_marked_terminal():
    """[cc-reliability-final] R3：租约过期 + pid 确认存活 → 不落终态，只观察+通知（去重）。"""
    repo = _new_repo()
    rid = _running_task(repo, pid=123)
    t0 = utc_now()
    now_holder = [t0]
    lease = LeaseManager(
        repo, lease_seconds=100, now_fn=lambda: now_holder[0],
    )
    lease.start(rid, logical_task_id="L1", owner_instance_id="inst-a")
    now_holder[0] = t0 + timedelta(seconds=101)
    notes: list[str] = []
    rc = Reconciler(
        repo, lease, pid_identity_fn=lambda pid: True, notify_fn=notes.append,
    )
    stats = rc.scan_once()
    assert stats["lease_expired_alive"] == 1
    assert stats["lease_expired"] == 0
    rec = repo.get(rid)
    assert rec.status == "running"  # 确认存活 → 不标终态
    events = repo.list_events(run_id=rid, event_type="lease_expired_alive")
    assert len(events) == 1
    assert any("存活" in n for n in notes)
    # 去重：再扫不重复通知（任务仍 running，会被反复扫描）
    notes.clear()
    stats2 = rc.scan_once()
    assert stats2["lease_expired_alive"] == 1
    assert len(repo.list_events(run_id=rid, event_type="lease_expired_alive")) == 1
    assert notes == []


def test_reconciler_lease_expired_no_pid_marks_expired_cas():
    """R3：无 pid（SDK 常驻）无法确认存活 → 租约过期标 expired（终态，CAS 生效）。"""
    repo = _new_repo()
    rid = _running_task(repo)  # 无 pid
    t0 = utc_now()
    now_holder = [t0]
    lease = LeaseManager(
        repo, lease_seconds=100, now_fn=lambda: now_holder[0],
    )
    _, fence = lease.start(rid, logical_task_id="L1", owner_instance_id="inst-a")
    now_holder[0] = t0 + timedelta(seconds=101)
    notes: list[str] = []
    rc = Reconciler(
        repo, lease, pid_identity_fn=lambda pid: False, notify_fn=notes.append,
    )
    stats = rc.scan_once()
    assert stats["lease_expired"] == 1
    rec = repo.get(rid)
    assert rec.status == "expired"  # 无 pid 无法确认存活 → 允许标终态
    assert "expired" in (rec.error or "")
    assert len(repo.list_events(run_id=rid, event_type="lease_expired")) == 1
    # expired 是终态：再扫不重复标记
    stats2 = rc.scan_once()
    assert stats2["lease_expired"] == 0 and stats2["checked"] == 0


def test_reconciler_terminal_write_cas_rejects_stale_fence():
    """R3 竞争负向：扫描后 fence 已被续租递增 → expired/aborted 写入被 CAS 拒。"""
    repo = _new_repo()
    rid = _running_task(repo, pid=123)
    lease = LeaseManager(repo, lease_seconds=3600)
    _, f1 = lease.start(rid, logical_task_id="L", owner_instance_id="inst-a")
    f2 = lease.renew(rid, owner_instance_id="inst-a", expected_fence=f1)
    assert f2 == 2
    # 旧 owner/fence（扫描时刻值 f1）写 expired → 被拒
    assert repo.mark_expired(rid, detail="x", expected_owner="inst-a", expected_fence=f1) is False
    assert repo.get(rid).status == "running"


def test_reconciler_terminal_write_cas_rejects_stale_owner():
    """R3 竞争负向：owner 不匹配 → 终态写入被 CAS 拒。"""
    repo = _new_repo()
    rid = _running_task(repo, pid=123)
    lease = LeaseManager(repo, lease_seconds=3600)
    _, f = lease.start(rid, logical_task_id="L", owner_instance_id="inst-a")
    assert repo.mark_expired(rid, detail="x", expected_owner="inst-b", expected_fence=f) is False
    assert repo.get(rid).status == "running"


def test_reconciler_stale_abort_cas_rejects_when_fence_advanced():
    """R3 竞争负向（reconciler 层）：PID 探活期间 worker 续租（fence 递增）→ abort 被 CAS 拒。"""
    repo = _new_repo()
    rid = _running_task(repo, pid=123)
    lease = LeaseManager(repo, lease_seconds=3600)
    _, f1 = lease.start(rid, logical_task_id="L", owner_instance_id="inst-a")

    def _pid_alive_with_renew(pid):
        # 模拟 worker 实为存活并续租（fence 从 f1 递增），但探活报 dead 诱导 abort
        lease.renew(rid, owner_instance_id="inst-a", expected_fence=f1)
        return False

    notes: list[str] = []
    rc = Reconciler(
        repo, lease, confirm_count=1,
        pid_identity_fn=_pid_alive_with_renew, notify_fn=notes.append,
    )
    stats = rc.scan_once()
    assert stats["stale_aborted"] == 0  # abort 被 CAS 拒
    assert repo.get(rid).status == "running"
    assert len(repo.list_events(run_id=rid, event_type="stale_abort_skipped")) == 1


def test_reconciler_no_pid_sdk_task_healthy_while_lease_valid():
    """SDK 常驻后端无 pid：只看租约；租约有效 → 健康，不动。"""
    repo = _new_repo()
    rid = _running_task(repo)  # 无 pid
    lease = LeaseManager(repo, lease_seconds=300)
    lease.start(rid, logical_task_id="L1", owner_instance_id="inst-a")
    rc = Reconciler(
        repo, lease, pid_identity_fn=lambda pid: False,  # pid 探活即使假死也无关
        notify_fn=lambda t: None,
    )
    stats = rc.scan_once()
    assert stats["still_healthy"] == 1
    assert repo.get(rid).status == "running"


def test_reconcile_restart_marks_foreign_skips_own():
    """重启对账：非本实例 running → interrupted_by_restart；本实例跳过。"""
    repo = _new_repo()
    lease = LeaseManager(repo, lease_seconds=3600)
    for rid, owner in (("ra", "inst-old"), ("rb", "inst-new"), ("rc", None)):
        repo.insert(run_id=rid, task="x", backend="claude_code")
        repo.update_status(rid, "running")
        if owner:
            lease.start(rid, logical_task_id=f"L-{rid}", owner_instance_id=owner)
    rc = Reconciler(repo, lease, notify_fn=lambda t: None)
    n = rc.reconcile_restart(exclude_owner="inst-new")
    assert n == 2  # ra（旧实例）+ rc（无 owner 的旧行）
    assert repo.get("ra").status == "interrupted_by_restart"
    assert repo.get("rc").status == "interrupted_by_restart"
    assert repo.get("rb").status == "running"  # 本实例在跑不误伤
    assert len(repo.list_events(run_id="ra", event_type="interrupted_by_restart")) == 1


# ── §5.2 F7 统一重派门 ─────────────────────────────────────────


def _gate(repo, calls, notes):
    def _dispatch(payload):
        calls.append(payload)
        return {"ok": True}
    return RedispatchGate(repo, dispatch_fn=_dispatch, notify_fn=notes.append)


def _active_logical(repo, status="running", run_id="r1"):
    """建一个带活跃 attempt 的逻辑任务，返回 (run_id, logical)。"""
    rid = _running_task(repo, run_id=run_id)
    lease = LeaseManager(repo, lease_seconds=3600)
    lease.start(rid, logical_task_id="L1", owner_instance_id="inst-a")
    if status != "running":
        repo.update_status(rid, status)
    return rid, "L1"


def test_f7_dispatches_when_no_active_attempt():
    repo = _new_repo()
    calls: list = []
    notes: list[str] = []
    gate = _gate(repo, calls, notes)
    # 历史终态行（同 logical，已 done）不阻塞
    rid = _running_task(repo)
    lease = LeaseManager(repo, lease_seconds=3600)
    lease.start(rid, logical_task_id="L1", owner_instance_id="inst-a")
    repo.update_status(rid, "done")
    out = gate.dispatch(
        logical_task_id="L1", source=SOURCE_MANUAL, payload=repo.get(rid),
    )
    assert out["status"] == "dispatched"
    assert len(calls) == 1
    assert len(repo.list_events(run_id=rid, event_type="redispatched_requested")) == 1


def test_f7_manual_rejected_with_attempt_info_and_notify():
    repo = _new_repo()
    calls: list = []
    notes: list[str] = []
    gate = _gate(repo, calls, notes)
    rid, logical = _active_logical(repo)
    out = gate.dispatch(logical_task_id=logical, source=SOURCE_MANUAL, payload={})
    assert out["status"] == "rejected"
    assert out["active_attempt_id"] == repo.get(rid).attempt_id
    assert out["active_attempt_status"] == "running"
    assert out["active_attempt_started_at"]
    assert len(calls) == 0  # 未真正派发
    assert any("重派请求被拒" in n for n in notes)  # 手动路径通知 Hermes
    events = repo.list_events(run_id=rid, event_type="retry_rejected")
    assert len(events) == 1
    assert events[0]["payload"]["trigger"] == SOURCE_MANUAL


def test_f7_probe_and_cron_reject_silent():
    """R-F7-5：cron/probe 到点发现已有 attempt → 静默跳过（不通知不打扰）。"""
    repo = _new_repo()
    for i, source in enumerate((SOURCE_PROBE, SOURCE_CRON)):
        calls: list = []
        notes: list[str] = []
        gate = _gate(repo, calls, notes)
        rid, _ = _active_logical(repo, run_id=f"rp{i}")
        out = gate.dispatch(logical_task_id="L1", source=source, payload={})
        assert out["status"] == "rejected"
        assert len(calls) == 0
        assert notes == []  # 静默
        assert len(repo.list_events(run_id=rid, event_type="retry_rejected")) == 1


def test_f7_retry_pending_does_not_block_redispatch():
    """retry_pending 是"待重派"而非执行中——不阻塞派发（ACTIVE 只含 queued/running）。"""
    repo = _new_repo()
    calls: list = []
    notes: list[str] = []
    gate = _gate(repo, calls, notes)
    _active_logical(repo, status="retry_pending")
    out = gate.dispatch(logical_task_id="L1", source=SOURCE_PROBE, payload={})
    assert out["status"] == "dispatched"
    assert len(calls) == 1


def test_f7_concurrent_manual_and_probe_single_dispatch():
    """AC-F7-1：手动与 cron/probe 并发到达同一逻辑任务 → 恰一次派发。

    真线程 + barrier 压 per-key 锁竞争；dispatch_fn 内 barrier 不用（gate 锁已
    串行化"检查+认领"），加小 sleep 放大竞争窗口。
    """
    repo = _new_repo()
    rid, logical = _active_logical(repo)
    # 先把活跃 attempt 置终态——模拟"恰好此刻旧 attempt 结束，两路同时来派"
    repo.update_status(rid, "done")
    calls: list = []
    calls_lock = threading.Lock()

    def _dispatch(payload):
        with calls_lock:
            calls.append(payload)
        return {"ok": True}

    notes: list[str] = []
    gate = RedispatchGate(repo, dispatch_fn=_dispatch, notify_fn=notes.append)
    results: list[dict] = []
    start = threading.Barrier(3)

    def _worker(source):
        start.wait()
        results.append(
            gate.dispatch(logical_task_id=logical, source=source, payload={"s": source})
        )

    t1 = threading.Thread(target=_worker, args=(SOURCE_MANUAL,))
    t2 = threading.Thread(target=_worker, args=(SOURCE_CRON,))
    t1.start()
    t2.start()
    start.wait()
    t1.join(timeout=10)
    t2.join(timeout=10)

    statuses = sorted(r["status"] for r in results)
    assert statuses == ["dispatched", "rejected"], results
    assert len(calls) == 1  # 恰一次真正派发（AC-F7-1 核心断言）


def test_f7_dispatch_error_returns_rejected():
    """派发动作本身抛异常 → rejected（可见），不静默。"""
    repo = _new_repo()
    notes: list[str] = []

    def _boom(payload):
        raise RuntimeError("daemon down")

    gate = RedispatchGate(repo, dispatch_fn=_boom, notify_fn=notes.append)
    out = gate.dispatch(logical_task_id="L9", source=SOURCE_MANUAL, payload={})
    assert out["status"] == "rejected"
    assert "dispatch error" in out["reason"]


def test_f7_second_dispatch_within_window_rejected():
    """in-flight 语义：异步提交窗口内（行未可见）二次派发被拒。"""
    repo = _new_repo()
    calls: list = []
    notes: list[str] = []
    gate = _gate(repo, calls, notes)
    first = gate.dispatch(logical_task_id="L2", source=SOURCE_MANUAL, payload={})
    second = gate.dispatch(logical_task_id="L2", source=SOURCE_CRON, payload={})
    assert first["status"] == "dispatched"
    assert second["status"] == "rejected"
    assert second["reason"] == "dispatch_in_progress"
    assert len(calls) == 1  # 恰一次派发


def test_f7_inflight_cleared_when_attempt_becomes_visible():
    """同步派发形态：新 attempt 行可见后 DB 守卫接管，拒绝理由切换。"""
    repo = _new_repo()
    lease = LeaseManager(repo, lease_seconds=3600)
    notes: list[str] = []

    def _sync_spawn(payload):
        # 模拟同步 executor：派发动作本身建出活跃 attempt 行
        rid = _running_task(repo, run_id="r-sync")
        lease.start(rid, logical_task_id="L3", owner_instance_id="inst-a")
        return {"run_id": rid}

    gate = RedispatchGate(repo, dispatch_fn=_sync_spawn, notify_fn=notes.append)
    first = gate.dispatch(logical_task_id="L3", source=SOURCE_MANUAL, payload={})
    assert first["status"] == "dispatched"
    # 行已可见：in-flight 已清，后续拒绝走 DB 活跃守卫（理由不同）
    second = gate.dispatch(logical_task_id="L3", source=SOURCE_CRON, payload={})
    assert second["status"] == "rejected"
    assert second["reason"] == "active_attempt"


def test_f7_lock_reclaimed_after_dispatch():
    """[cc-reliability-final] R5：请求完成后 per-key 锁被安全回收（_locks 不无限增长）。"""
    repo = _new_repo()
    calls: list = []
    notes: list[str] = []
    gate = _gate(repo, calls, notes)
    gate.dispatch(logical_task_id="L-lock", source=SOURCE_MANUAL, payload={})
    assert "L-lock" not in gate._locks  # 完成后锁已移除
    # 再次派发仍能正常创建锁并派发（回收后重建不破坏语义）
    out = gate.dispatch(logical_task_id="L-lock", source=SOURCE_MANUAL, payload={})
    assert out["status"] == "rejected"  # 上一条仍在 in-flight 窗口 → 拒绝
    assert "L-lock" not in gate._locks


def test_f7_stale_inflight_claim_overridden():
    """陈旧认领（超 TTL，派发链静默失败）不永久堵死——覆盖重试成功。"""
    repo = _new_repo()
    calls: list = []
    notes: list[str] = []
    gate = _gate(repo, calls, notes)
    gate.dispatch(logical_task_id="L4", source=SOURCE_MANUAL, payload={})
    # 手工把认龄拨到超过 TTL（模拟提交链丢失、行永远没出现）
    # [USER-PATCH: cc-reliability-a2-2-20260822] A2-2：claim 从 float 时刻改为
    # _InflightClaim(token, claimed_at)——拨表改走属性。
    gate._inflight["L4"].claimed_at -= 601.0
    out = gate.dispatch(logical_task_id="L4", source=SOURCE_MANUAL, payload={})
    assert out["status"] == "dispatched"
    assert len(calls) == 2  # 陈旧认领被覆盖（惰性清扫），允许重派


# ── Executor 集成（租约自动记账 + logical_task_id 流转）────────


def _exec_with_lease():
    d = tempfile.mkdtemp()
    repo = TaskRepository(os.path.join(d, "t.db"))
    guard = MagicMock()
    # 对齐生产 CostGuard.check_and_reserve：reserve 成功即刻标 running
    # （租约 start_attempt 依赖 status='running'，纯 MagicMock 不落库会 miss）。
    guard.check_and_reserve.side_effect = (
        lambda run_id: (repo.update_status(run_id, "running") or True)
    )
    trace = TraceWriter(os.path.join(d, "traces"))
    backend = MagicMock()
    backend.backend_name = "claude_code"

    def _spawn(task, *, run_id, **kw):
        return SpawnOutput(
            run_id=run_id, exit_code=0, stdout="OK",
            artifacts=[
                {"type": "cost", "total_cost_usd": 0.2},
                {"type": "tokens", "input": 100, "output": 5, "cache_read": 10},
                {"type": "trace", "num_turns": 2},
            ],
        )

    backend.spawn.side_effect = _spawn
    lease = LeaseManager(repo, lease_seconds=300)
    ex = Executor(
        backend=backend, repo=repo, guard=guard, trace=trace,
        default_timeout=60,
        owner_instance_id="inst-test",
        lease=lease,
    )
    return ex, repo, lease, backend


def test_executor_records_attempt_lease_and_owner():
    ex, repo, lease, _ = _exec_with_lease()
    out = ex.execute("hi")
    rec = repo.get(out.run_id)
    assert rec.status == "done"
    assert rec.attempt_id and rec.attempt_id.startswith("att-")
    assert rec.owner_instance_id == "inst-test"
    assert rec.logical_task_id == out.run_id  # 未显式传 → 默认 run_id
    assert rec.fencing_token >= 1
    assert rec.lease_expires_at


def test_executor_redispatch_keeps_logical_id():
    ex, repo, _, _ = _exec_with_lease()
    out = ex.execute("hi", logical_task_id="L-42")
    rec = repo.get(out.run_id)
    assert rec.logical_task_id == "L-42"
    # F7 去重基准：该逻辑任务已有活跃 attempt 行可查
    latest = repo.find_latest_by_logical("L-42")
    assert latest is not None and latest.run_id == out.run_id
    assert repo.has_active_attempt("L-42") is False  # 已 done（终态不阻塞）


# ── 旧库幂等迁移（批次3 列 + 索引后置）─────────────────────────


def test_old_db_without_batch3_columns_migrates():
    """批次2 时代旧库（无 attempt/lease/fence 列）→ 重开自动补列 + 建索引。

    回归点：idx_tasks_logical 引用 logical_task_id，必须在补列之后创建
    （曾因 executescript 内先建索引炸掉旧库打开——见 repository._init_schema）。
    """
    d = tempfile.mkdtemp()
    db = os.path.join(d, "old.db")
    batch2_cols = (
        "run_id TEXT PRIMARY KEY, backend TEXT NOT NULL, task TEXT NOT NULL, "
        "workdir TEXT, status TEXT NOT NULL, pid INTEGER, exit_code INTEGER, "
        "cost_usd REAL, input_tokens INTEGER DEFAULT 0, output_tokens INTEGER DEFAULT 0, "
        "cache_read_tokens INTEGER DEFAULT 0, num_turns INTEGER, error TEXT, "
        "cc_debug_log_path TEXT, created_at TEXT NOT NULL, started_at TEXT, "
        "finished_at TEXT, requirement_refs TEXT, project_canonical TEXT, "
        "trace_context TEXT, outcome TEXT, outcome_reason TEXT, "
        "precheck_result TEXT, last_event_at TEXT, last_progress_at TEXT, "
        "phase TEXT, next_retry_at TEXT, retry_provider TEXT, next_probe_at TEXT"
    )
    con = sqlite3.connect(db)
    con.execute(f"CREATE TABLE tasks ({batch2_cols})")
    con.execute(
        "INSERT INTO tasks (run_id, backend, task, status, created_at) "
        "VALUES ('old1', 'claude_code', 'legacy', 'done', '2026-08-01T00:00:00Z')"
    )
    con.commit()
    con.close()

    repo = TaskRepository(db)  # 打开即迁移
    rec = repo.get("old1")
    assert rec is not None and rec.status == "done"
    assert rec.attempt_id is None and rec.fencing_token == 0  # 新列默认值
    # 索引已建（在补列之后）
    con = sqlite3.connect(db)
    idx = con.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND name='idx_tasks_logical'"
    ).fetchone()
    con.close()
    assert idx is not None
    # 迁移后的库可正常走租约全流程
    lease = LeaseManager(repo, lease_seconds=300)
    rid = _running_task(repo, run_id="post-mig")
    attempt_id, fence = lease.start(
        rid, logical_task_id="L-post", owner_instance_id="inst-x",
    )
    assert attempt_id and fence == 1
    assert repo.get(rid).fencing_token == 1
