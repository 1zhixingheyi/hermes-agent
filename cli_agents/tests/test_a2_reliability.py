"""[USER-PATCH: cc-reliability-a2-20260822] A2-1 Codex 阻断项回归测试。

把 Codex 报告的探针转成正式回归测试，覆盖四个必修缺陷：
1. Critical 跨 attempt fence 无效（终态转换不失效旧 fence / 旧 worker 写自己 rid1）；
2. 线程 stop 假成功（LeaseHeartbeat/Reconciler join 超时强清引用、clear stop event）；
3. 热重载破坏活任务与锁（配置变化关闭在用 backend / 替换 execution lock / TOCTOU）；
4. PID 复用（/proc starttime 身份 / 租约恢复清告警去重 / 存活无心跳有界处置）。

声明：内存态 SQLite 真文件 + 真线程 + barrier；不发真实外部请求。时间注入
now_fn（不 sleep）。旧版本应失败、新版本通过。
"""

import os
import tempfile
import threading
import time
from datetime import timedelta
from unittest.mock import MagicMock, patch

from cli_agents.backend_factory import BackendRegistry
from cli_agents.base import SpawnOutput
from cli_agents.config import CliAgentsConfig
from cli_agents.executor import Executor
from cli_agents.lease import LeaseHeartbeat, LeaseManager
from cli_agents.process_guard import (
    _parse_stat_starttime,
    pid_identity_matches,
)
from cli_agents.progress import utc_now
from cli_agents.reconciler import Reconciler
from cli_agents.repository import TaskRepository
from cli_agents.trace import TraceWriter


def _new_repo():
    d = tempfile.mkdtemp()
    return TaskRepository(os.path.join(d, "t.db"))


def _running_task(repo, run_id="r1", pid=None):
    repo.insert(run_id=run_id, task="x", backend="claude_code")
    repo.update_status(run_id, "running", pid=pid)
    return run_id


# ═══════════════════════════════════════════════════════════════════
# 1. Critical：跨 attempt fence 无效
# ═══════════════════════════════════════════════════════════════════

def test_terminal_transition_atomically_invalidates_old_fence():
    """Codex 探针：终态转换必须原子失效旧 fence——旧 worker 复活写自己 rid1 被拒。

    旧版本：mark_interrupted_by_restart 不改 fencing_token，rid1 仍持 fence=f1，
    旧 worker 用 f1 写结果/状态 → stale_result_accepted=True / stale_status_accepted=True，
    记录由 interrupted_by_restart 翻回 done。新版本：终态转换 fencing_token+1，
    旧 fence 立即失效。
    """
    repo = _new_repo()
    lease = LeaseManager(repo, lease_seconds=3600)
    rid1 = _running_task(repo, run_id="r-1", pid=111)
    _, f1 = lease.start(rid1, logical_task_id="L", owner_instance_id="inst-a")
    # attempt 1 被 reconciler 标 interrupted_by_restart（终态）
    assert repo.mark_interrupted_by_restart(
        rid1, detail="gateway restart", expected_owner="inst-a", expected_fence=f1,
    ) is True
    # attempt 2（新 attempt，fence 严格更大）
    rid2 = _running_task(repo, run_id="r-2")
    _, f2 = lease.start(rid2, logical_task_id="L", owner_instance_id="inst-a")
    assert f2 > f1

    # 旧 worker 用自己真实持有的 rid1/fence=f1 写结果 → 被拒（fence 已失效）
    assert repo.update_result(rid1, exit_code=0, num_turns=99, expected_fence=f1) is False
    # 旧 worker 写状态 done → 被拒（不再翻回 done）
    assert repo.update_status(rid1, "done", expected_fence=f1) is False
    # 终态行续租也返回 None（不得给旧 worker 发新 fence）
    assert lease.renew(rid1, owner_instance_id="inst-a", expected_fence=f1) is None

    rec = repo.get(rid1)
    assert rec.status == "interrupted_by_restart"  # 终态保住
    assert rec.num_turns is None  # 旧结果未写入


def test_stale_worker_cannot_revive_own_terminal_rid_full_guard():
    """Codex 探针（executor 真实写路径）：结果/状态写入校验 status=running+owner+fence。

    旧版本 update_result/update_status 不要求 status='running'，旧 worker 复活写
    自己已终态的 rid1 → 记录翻回 done 并写 num_turns=99。新版本三者全守卫。
    """
    repo = _new_repo()
    lease = LeaseManager(repo, lease_seconds=3600)
    rid1 = _running_task(repo, run_id="r-1", pid=111)
    _, f1 = lease.start(rid1, logical_task_id="L", owner_instance_id="inst-a")
    repo.mark_interrupted_by_restart(
        rid1, detail="gateway restart", expected_owner="inst-a", expected_fence=f1,
    )
    # 旧 worker 复活写自己的 rid1（executor 终写路径，带 owner+status+fence 守卫）
    assert repo.update_result(
        rid1, exit_code=0, num_turns=99, expected_fence=f1,
        expected_status="running", expected_owner="inst-a",
    ) is False
    assert repo.update_status(
        rid1, "done", expected_fence=f1,
        expected_status="running", expected_owner="inst-a",
    ) is False
    rec = repo.get(rid1)
    assert rec.status == "interrupted_by_restart"
    assert rec.num_turns is None


def test_renew_lease_rejected_on_terminal_row():
    """Codex 探针：终态行上的 renew_lease 不再返回新 fence（旧 worker 不续租）。"""
    repo = _new_repo()
    lease = LeaseManager(repo, lease_seconds=3600)
    rid = _running_task(repo, run_id="r1", pid=111)
    _, f1 = lease.start(rid, logical_task_id="L", owner_instance_id="inst-a")
    repo.mark_interrupted_by_restart(
        rid, detail="restart", expected_owner="inst-a", expected_fence=f1,
    )
    assert lease.renew(rid, owner_instance_id="inst-a", expected_fence=f1) is None


# ═══════════════════════════════════════════════════════════════════
# 2. 线程 stop 假成功
# ═══════════════════════════════════════════════════════════════════

def test_heartbeat_stop_returns_false_when_blocked_and_rejoinable():
    """Codex 探针：renew 阻塞超过 join timeout → stop() 返回 False、不丢引用、
    线程仍存活、可再次 join；释放后绝不再续租。"""
    repo = _new_repo()
    rid = _running_task(repo, pid=123)
    lease = LeaseManager(repo, lease_seconds=3600)
    _, fence = lease.start(rid, logical_task_id="L", owner_instance_id="inst-a")
    holder = [fence]
    block = threading.Event()
    renew_calls: list[int] = []

    class _BlockingLease:
        _lease_seconds = 3600

        def __init__(self, real):
            self._real = real

        def renew(self, run_id, *, owner_instance_id, expected_fence):
            renew_calls.append(expected_fence)
            block.wait(timeout=5)  # 真实阻塞：模拟 DB 锁/慢调用
            return self._real.renew(
                run_id, owner_instance_id=owner_instance_id, expected_fence=expected_fence,
            )

    hb = LeaseHeartbeat(_BlockingLease(lease), rid, "inst-a",
                        fence_holder=holder, interval_s=0.01)
    hb.start()
    t = hb._thread
    deadline = time.time() + 2
    while not renew_calls and time.time() < deadline:
        time.sleep(0.01)
    assert renew_calls  # 已进入 renew 且阻塞

    # stop() 超时 → 返回 False，引用保留（不假成功）
    assert hb.stop(timeout=0.2) is False
    assert hb._thread is t
    assert t.is_alive() is True  # 真实 Thread 仍存活

    # 释放阻塞 → 线程看到 stop（已 set）→ 退出，绝不再续租
    block.set()
    t.join(timeout=5)
    assert not t.is_alive()
    assert len(renew_calls) == 1  # 阻塞的那一次续租之后，绝无第二次
    # 再次 stop 收口
    assert hb.stop(timeout=1.0) is True
    assert hb._thread is None


def test_reconciler_stop_returns_false_no_second_scan():
    """Codex 探针：scan_once 阻塞超 join timeout → stop() 返回 False、不 clear
    stop event——释放后线程退出，绝不再扫第二轮。"""
    repo = _new_repo()
    rid = _running_task(repo, pid=123)
    lease = LeaseManager(repo, lease_seconds=3600)
    block = threading.Event()
    scans: list[int] = []

    class _BlockingReconciler(Reconciler):
        def scan_once(self):
            scans.append(1)
            block.wait(timeout=5)  # 真实阻塞：模拟慢扫描
            return super().scan_once()

    rc = _BlockingReconciler(
        repo, lease, scan_interval_s=0.01,
        pid_identity_fn=lambda pid: True, notify_fn=lambda t: None,
    )
    rc.start()
    deadline = time.time() + 2
    while not scans and time.time() < deadline:
        time.sleep(0.01)
    assert scans  # 已进入扫描并阻塞
    t = rc._thread

    assert rc.stop(timeout=0.2) is False  # 超时未退出
    assert rc._thread is t  # 引用保留
    assert rc._stop.is_set() is True  # stop event 未 clear（关键：不释放第二轮）

    block.set()
    t.join(timeout=5)
    assert not t.is_alive()
    assert len(scans) == 1  # 绝无第二轮扫描
    assert rc.stop(timeout=1.0) is True


# ═══════════════════════════════════════════════════════════════════
# 3. 热重载破坏活任务与锁
# ═══════════════════════════════════════════════════════════════════

def _fake_backend_factory(monkeypatch):
    import cli_agents.backend_factory as bf

    class _FakeBackend:
        backend_name = "claude_sdk"

        def __init__(self, model):
            self.model = model
            self.closed = False

        def close(self):
            self.closed = True

    monkeypatch.setattr(
        bf, "create_backend",
        lambda config, name=None, runtime_config=None: _FakeBackend(
            (runtime_config or {}).get("model") or config.sdk_model
        ),
    )
    return _FakeBackend


def test_registry_config_change_does_not_close_in_use_backend(monkeypatch):
    """Codex 探针：旧锁被持有 + 配置变化 → 旧 backend 不得 close、锁 identity 不变、
    旧任务完成后才 close。"""
    _fake_backend_factory(monkeypatch)
    state = {"base_url": "https://openrouter", "api_key": "k", "model": "openrouter-model"}
    reg = BackendRegistry(
        CliAgentsConfig(default_backend="claude_sdk"),
        runtime_config_fn=lambda: dict(state),
    )
    b1 = reg.get("claude_sdk", "/p")
    lock = reg.get_lock("claude_sdk", "/p")
    assert b1.model == "openrouter-model"

    acquired = threading.Event()
    release = threading.Event()

    def _holder():
        with lock:
            acquired.set()
            release.wait(timeout=5)

    t = threading.Thread(target=_holder)
    t.start()
    assert acquired.wait(timeout=5)  # 旧锁已被持有（任务 A 在跑）

    # 配置变化：旧 backend 仍被引用 → 不得 close；锁 identity 不变
    state.update({"base_url": "https://deepseek", "api_key": "k2", "model": "deepseek-model"})
    b2 = reg.get("claude_sdk", "/p")
    assert b2 is not b1
    assert b2.model == "deepseek-model"
    assert b1.closed is False  # 仍被引用的旧 backend 未被关闭
    assert reg.get_lock("claude_sdk", "/p") is lock  # 锁 identity 不变

    # 旧任务完成 → draining 旧 backend 才 close
    release.set()
    t.join(timeout=5)
    assert b1.closed is True


def test_registry_same_conversation_serialized_across_config_change(monkeypatch):
    """Codex 探针（barrier 真实并发）：配置变化前后同 conversation 始终串行，
    最大并发 1。"""
    _fake_backend_factory(monkeypatch)
    state = {"model": "m0"}
    reg = BackendRegistry(
        CliAgentsConfig(default_backend="claude_sdk"),
        runtime_config_fn=lambda: dict(state),
    )
    b1 = reg.get("claude_sdk", "/p")
    lock = reg.get_lock("claude_sdk", "/p")

    acquired = threading.Event()
    release = threading.Event()
    active = [0]
    peak = [0]
    guard = threading.Lock()

    def _inc():
        with guard:
            active[0] += 1
            peak[0] = max(peak[0], active[0])

    def _dec():
        with guard:
            active[0] -= 1

    def _task_a():
        with lock:
            _inc()
            acquired.set()
            release.wait(timeout=5)
            _dec()

    a = threading.Thread(target=_task_a)
    a.start()
    assert acquired.wait(timeout=5)

    # A 持锁期间配置变化 → B 走 registry.get（重建 backend，但锁不变）
    state.update({"model": "m1"})
    b2 = reg.get("claude_sdk", "/p")
    assert b2 is not b1
    assert reg.get_lock("claude_sdk", "/p") is lock

    b_entered = threading.Event()

    def _task_b():
        with lock:
            b_entered.set()
            _inc()
            _dec()

    b = threading.Thread(target=_task_b)
    b.start()
    time.sleep(0.15)
    assert not b_entered.is_set()  # A 未释放，B 被同一把锁挡在门外

    release.set()
    a.join(timeout=5)
    b.join(timeout=5)
    assert b_entered.is_set()  # B 最终进入
    assert peak[0] == 1  # 全程串行


def test_registry_resolves_runtime_under_lock():
    """Codex 探针 TOCTOU：配置解析必须在 registry 全局锁内——消除"慢线程读旧配置
    回滚新 generation"的窗口。"""
    reg = BackendRegistry(CliAgentsConfig(default_backend="claude_sdk"))
    observed: list[bool] = []

    def fn():
        observed.append(reg._lock.locked())
        return {"model": "x"}

    reg._runtime_config_fn = fn
    reg.get("claude_sdk", "/p")
    assert observed == [True]  # 解析发生在锁内


# ═══════════════════════════════════════════════════════════════════
# 4. PID 复用
# ═══════════════════════════════════════════════════════════════════

def test_parse_proc_stat_starttime_with_space_in_comm():
    """/proc/<pid>/stat 解析：comm 含空格/括号仍取对第 22 字段 starttime。"""
    data = b"4242 (my comm (x) here) R 0 1 2 0 -1 0 0 0 0 0 1 2 0 0 20 0 3 0 99999"
    assert _parse_stat_starttime(data) == 99999


def test_parse_proc_stat_starttime_too_short_returns_none():
    assert _parse_stat_starttime(b"1 (x) R 0 1") is None
    assert _parse_stat_starttime(b"garbage") is None


def test_pid_identity_matches_same_starttime_alive():
    with patch("cli_agents.process_guard.read_pid_starttime", return_value=99999):
        assert pid_identity_matches(4242, 99999) is True


def test_pid_identity_matches_diff_starttime_dead():
    """PID 复用：同 pid、starttime 不同 → 判死（无关进程）。"""
    with patch("cli_agents.process_guard.read_pid_starttime", return_value=1000):
        assert pid_identity_matches(4242, 99999) is False


def test_pid_identity_matches_none_falls_back_to_alive():
    with patch("cli_agents.process_guard.is_pid_alive", return_value=True):
        assert pid_identity_matches(4242, None) is True


def test_reconciler_pid_reuse_detected_by_starttime():
    """Codex 探针：PID 被无关进程复用（同 pid、starttime 不同）→ 连续确认后落 aborted。"""
    repo = _new_repo()
    rid = _running_task(repo, run_id="r1", pid=123)
    lease = LeaseManager(repo, lease_seconds=3600)
    repo.update_status(rid, "running", pid=123, pid_starttime=1000)
    current_starttime = [2000]  # 复用后的无关进程 starttime

    rc = Reconciler(
        repo, lease, confirm_count=2,
        pid_starttime_identity_fn=lambda pid, st: current_starttime[0] == st,
        notify_fn=lambda t: None,
    )
    rc.scan_once()
    stats = rc.scan_once()
    assert stats["stale_aborted"] == 1
    assert repo.get(rid).status == "aborted"


def test_reconciler_same_pid_same_starttime_stays_alive():
    """PID 身份匹配（同 pid + 同 starttime）→ 不误判，任务保持 running。"""
    repo = _new_repo()
    rid = _running_task(repo, run_id="r1", pid=123)
    lease = LeaseManager(repo, lease_seconds=3600)
    repo.update_status(rid, "running", pid=123, pid_starttime=1000)
    rc = Reconciler(
        repo, lease, confirm_count=2,
        pid_starttime_identity_fn=lambda pid, st: st == 1000,
        notify_fn=lambda t: None,
    )
    stats = rc.scan_once()
    assert stats["still_healthy"] == 1
    assert repo.get(rid).status == "running"


def test_reconciler_re_arms_alert_after_lease_recovers():
    """Codex 探针：租约过期告警一次 → 心跳恢复（续租）→ 再次过期 → 仍要告警。"""
    repo = _new_repo()
    rid = _running_task(repo, run_id="r1", pid=123)
    t0 = utc_now()
    now = [t0]
    lease = LeaseManager(repo, lease_seconds=100, now_fn=lambda: now[0])
    lease.start(rid, logical_task_id="L", owner_instance_id="inst-a")
    notes: list[str] = []
    rc = Reconciler(repo, lease, pid_identity_fn=lambda pid: True, notify_fn=notes.append)

    # 第一次过期 → 告警
    now[0] = t0 + timedelta(seconds=101)
    assert rc.scan_once()["lease_expired_alive"] == 1
    assert len(notes) == 1

    # 心跳恢复：续租刷新租约
    rec = repo.get(rid)
    lease.renew(rid, owner_instance_id="inst-a", expected_fence=rec.fencing_token)
    # 恢复后扫描（租约未过期）→ 清告警去重
    rc.scan_once()

    # 再次过期 → 仍告警（去重被清）
    now[0] = now[0] + timedelta(seconds=101)
    notes.clear()
    assert rc.scan_once()["lease_expired_alive"] == 1
    assert len(notes) == 1  # 二次失效仍告警


def test_reconciler_pid_alive_lease_expired_bounded_terminal():
    """Codex 探针：PID 存活但租约连续过期 N 次（无有效心跳）→ 有界处置落 expired。"""
    repo = _new_repo()
    rid = _running_task(repo, run_id="r1", pid=123)
    t0 = utc_now()
    now = [t0]
    lease = LeaseManager(repo, lease_seconds=100, now_fn=lambda: now[0])
    lease.start(rid, logical_task_id="L", owner_instance_id="inst-a")
    notes: list[str] = []
    rc = Reconciler(
        repo, lease, lease_alive_expired_limit=2,
        pid_identity_fn=lambda pid: True, notify_fn=notes.append,
    )
    now[0] = t0 + timedelta(seconds=101)
    assert rc.scan_once()["lease_expired_alive"] == 1  # 第 1 次：只告警
    stats = rc.scan_once()  # 第 2 次：达上限 → 落 expired
    assert stats["lease_expired"] == 1
    assert repo.get(rid).status == "expired"


# ═══════════════════════════════════════════════════════════════════
# Executor 集成：on_pid 记录 PID starttime（身份）
# ═══════════════════════════════════════════════════════════════════

def test_executor_records_pid_starttime(monkeypatch):
    """A2-1：on_pid 记录 pid + starttime，reconciler 据此校验进程身份。"""
    monkeypatch.setattr(
        "cli_agents.executor.process_guard.read_pid_starttime", lambda pid: 424242,
    )
    d = tempfile.mkdtemp()
    repo = TaskRepository(os.path.join(d, "t.db"))
    guard = MagicMock()
    guard.check_and_reserve.side_effect = (
        lambda run_id: (repo.update_status(run_id, "running") or True)
    )
    trace = TraceWriter(os.path.join(d, "traces"))
    backend = MagicMock()
    backend.backend_name = "claude_code"

    def _spawn(task, *, run_id, on_pid=None, **kw):
        on_pid(7777)
        return SpawnOutput(run_id=run_id, exit_code=0, stdout="OK",
                           artifacts=[{"type": "pid", "pid": 7777}])

    backend.spawn.side_effect = _spawn
    lease = LeaseManager(repo, lease_seconds=300)
    ex = Executor(
        backend=backend, repo=repo, guard=guard, trace=trace, default_timeout=60,
        owner_instance_id="inst-test", lease=lease,
    )
    out = ex.execute("hi")
    rec = repo.get(out.run_id)
    assert rec.pid == 7777
    assert rec.pid_starttime == 424242
