"""Task 8 测试：Executor（mock backend，验证全流程 + 状态映射）。"""

import os
import tempfile
from unittest.mock import MagicMock

from cli_agents.base import SpawnOutput
from cli_agents.executor import Executor
from cli_agents.repository import TaskRepository
from cli_agents.trace import TraceWriter


def _make(*, allow=True, out=None):
    d = tempfile.mkdtemp()
    repo = TaskRepository(os.path.join(d, "t.db"))
    guard = MagicMock()
    guard.check_and_reserve.return_value = allow
    trace = TraceWriter(os.path.join(d, "traces"))

    backend = MagicMock()
    backend.backend_name = "claude_code"

    def _spawn(task, *, run_id, **kw):
        if out is not None:
            return SpawnOutput(
                run_id=run_id, exit_code=out.exit_code, stdout=out.stdout,
                stderr=out.stderr, error=out.error, artifacts=out.artifacts,
            )
        return SpawnOutput(
            run_id=run_id, exit_code=0, stdout="OK",
            artifacts=[
                {"type": "cost", "total_cost_usd": 0.2},
                {"type": "tokens", "input": 100, "output": 5, "cache_read": 10},
                {"type": "trace", "num_turns": 2},
            ],
        )

    backend.spawn.side_effect = _spawn
    ex = Executor(backend=backend, repo=repo, guard=guard, trace=trace, default_timeout=60)
    return ex, repo, trace, backend


def test_execute_happy_path_done():
    ex, repo, trace, _ = _make()
    out = ex.execute("hi")
    assert out.exit_code == 0
    rec = repo.list(limit=1)[0]
    assert rec.status == "done" and rec.cost_usd == 0.2
    assert rec.input_tokens == 100 and rec.cache_read_tokens == 10 and rec.num_turns == 2
    assert len(trace.read_all()) == 1


def test_execute_timeout_status():
    out = SpawnOutput(run_id="x", exit_code=-1, error="timeout after 5s")
    ex, repo, _, _ = _make(out=out)
    ex.execute("hi")
    assert repo.list(limit=1)[0].status == "timeout"


def test_execute_failed_status():
    out = SpawnOutput(run_id="x", exit_code=1, error="boom")
    ex, repo, _, _ = _make(out=out)
    ex.execute("hi")
    assert repo.list(limit=1)[0].status == "failed"


def test_execute_guard_rejects_no_spawn():
    ex, repo, _, backend = _make(allow=False)
    out = ex.execute("hi")
    assert out.exit_code == -1 and "rate limit" in (out.error or "")
    backend.spawn.assert_not_called()
    assert repo.list(limit=1)[0].status == "budget_exceeded"


def test_status_returns_record():
    ex, _, _, _ = _make()
    out = ex.execute("hi")
    rec = ex.status(out.run_id)
    assert rec is not None and rec.task == "hi"


def test_reap_on_start_noop_when_empty():
    ex, _, _, _ = _make()
    assert ex.reap_on_start() == 0


def test_execute_passes_timeout_to_backend():
    ex, _, _, backend = _make()
    ex.execute("hi", timeout=42)
    kw = backend.spawn.call_args.kwargs
    assert kw["timeout"] == 42


def test_execute_uses_default_timeout_by_default():
    """默认同步路径继续使用 executor default_timeout，避免行为漂移。"""
    ex, _, _, backend = _make()
    ex.execute("hi")
    kw = backend.spawn.call_args.kwargs
    assert kw["timeout"] == 60


def test_execute_can_disable_default_timeout_for_background():
    """[N012] 后台路径可关闭默认超时：未显式传 timeout 时把 None 透给 backend。"""
    ex, _, _, backend = _make()
    ex.execute("hi", use_default_timeout=False)
    kw = backend.spawn.call_args.kwargs
    assert kw["timeout"] is None


def test_execute_disable_default_timeout_keeps_explicit_timeout():
    """[N012] 即使关闭默认超时，显式 timeout 仍然优先生效。"""
    ex, _, _, backend = _make()
    ex.execute("hi", timeout=42, use_default_timeout=False)
    kw = backend.spawn.call_args.kwargs
    assert kw["timeout"] == 42


# ── P0-2: pid 经 on_pid 入库 + running 状态 ────────────────
def test_execute_records_pid_via_on_pid():
    """backend Popen 后经 on_pid 回调，executor 即刻把 pid 存 repo（供 reaper 扫孤儿）。"""
    ex, repo, _, backend = _make()

    def _spawn_with_pid(task, *, run_id, on_pid=None, **kw):
        if on_pid is not None:
            on_pid(7777)
        return SpawnOutput(run_id=run_id, exit_code=0, stdout="OK",
                           artifacts=[{"type": "pid", "pid": 7777}])

    backend.spawn.side_effect = _spawn_with_pid
    ex.execute("hi")
    rec = repo.list(limit=1)[0]
    assert rec.status == "done"
    assert rec.pid == 7777
    assert rec.started_at is not None


def test_execute_passes_on_pid_to_backend():
    """executor 把 on_pid 回调传给 backend（subprocess 后端 Popen 后会调）。"""
    ex, _, _, backend = _make()
    ex.execute("hi")
    assert "on_pid" in backend.spawn.call_args.kwargs


# ── P1-1: session 双键恢复 ───────────────────────────────
def test_execute_resumes_session_by_conversation_id():
    """同 conversation_id 第二次 execute，把上次 session_id 传给 spawn（resume）。"""
    ex, repo, _, backend = _make()

    def _spawn1(task, *, run_id, **kw):
        return SpawnOutput(run_id=run_id, exit_code=0, stdout="ok",
                           artifacts=[{"type": "cc_raw_json", "session_id": "s1"}])
    backend.spawn.side_effect = _spawn1
    ex.execute("t1", conversation_id="conv-1")
    assert repo.find_session(backend="claude_code", conversation_id="conv-1") == "s1"

    captured = {}

    def _spawn2(task, *, run_id, **kw):
        captured["session_id"] = kw.get("session_id")
        return SpawnOutput(run_id=run_id, exit_code=0, stdout="ok2",
                           artifacts=[{"type": "cc_raw_json", "session_id": "s1"}])
    backend.spawn.side_effect = _spawn2
    ex.execute("t2", conversation_id="conv-1")
    assert captured["session_id"] == "s1"  # 续上了


def test_execute_explicit_conversation_miss_does_not_resume_workdir_session():
    """显式 conversation_id 不存在时，不得用 workdir 旧 session 兜底串话。"""
    ex, repo, _, backend = _make()
    repo.save_session(backend="claude_code", session_id="old-wd", workdir="/p")
    captured = {}

    def _spawn(task, *, run_id, **kw):
        captured["session_id"] = kw.get("session_id")
        return SpawnOutput(run_id=run_id, exit_code=0, stdout="ok",
                           artifacts=[{"type": "cc_raw_json", "session_id": "fresh"}])
    backend.spawn.side_effect = _spawn
    ex.execute("t", conversation_id="logical-new", workdir="/p")
    assert captured["session_id"] is None


def test_execute_can_resume_direct_uuid_session_id_without_repo_mapping():
    """tool 回传的 CC session_id 可直接作为 conversation_id 续会话。"""
    ex, _, _, backend = _make()
    direct_sid = "3ff9da67-d1b0-440e-96ef-94a815369f9a"
    captured = {}

    def _spawn(task, *, run_id, **kw):
        captured["session_id"] = kw.get("session_id")
        return SpawnOutput(run_id=run_id, exit_code=0, stdout="ok",
                           artifacts=[{"type": "cc_raw_json", "session_id": direct_sid}])
    backend.spawn.side_effect = _spawn
    ex.execute("t", conversation_id=direct_sid, workdir="/p")
    assert captured["session_id"] == direct_sid



def test_execute_new_marker_skips_resume_and_save():
    """conversation_id='__new__' 不查不写，spawn 传 session_id=None。"""
    ex, repo, _, backend = _make()
    repo.save_session(backend="claude_code", session_id="old", conversation_id="c")
    captured = {}

    def _spawn(task, *, run_id, **kw):
        captured["session_id"] = kw.get("session_id")
        return SpawnOutput(run_id=run_id, exit_code=0, stdout="ok",
                           artifacts=[{"type": "cc_raw_json", "session_id": "fresh"}])
    backend.spawn.side_effect = _spawn
    ex.execute("t", conversation_id="__new__", workdir="/p")
    assert captured["session_id"] is None
    assert repo.find_session(backend="claude_code", workdir="/p") is None  # 不写回


def test_execute_workdir_implicit_resume():
    """不传 conversation_id 时按 workdir 隐式续上次 session。"""
    ex, repo, _, backend = _make()
    repo.save_session(backend="claude_code", session_id="wd-sid", workdir="/proj")
    captured = {}

    def _spawn(task, *, run_id, **kw):
        captured["session_id"] = kw.get("session_id")
        return SpawnOutput(run_id=run_id, exit_code=0, stdout="ok",
                           artifacts=[{"type": "cc_raw_json", "session_id": "wd-sid"}])
    backend.spawn.side_effect = _spawn
    ex.execute("t", workdir="/proj")
    assert captured["session_id"] == "wd-sid"


# ── N009: __new__ → force_new 透传 ────────────────────────
def test_execute_new_marker_passes_force_new():
    """[N009] conversation_id='__new__' 时 force_new=True 传给 backend spawn。"""
    ex, _, _, backend = _make()
    captured = {}

    def _spawn(task, *, run_id, **kw):
        captured["force_new"] = kw.get("force_new")
        captured["session_id"] = kw.get("session_id")
        return SpawnOutput(run_id=run_id, exit_code=0, stdout="ok",
                           artifacts=[{"type": "cc_raw_json", "session_id": "fresh"}])
    backend.spawn.side_effect = _spawn
    ex.execute("t", conversation_id="__new__", workdir="/p")
    assert captured["force_new"] is True
    assert captured["session_id"] is None  # __new__ 不 resume


def test_execute_normal_does_not_force_new():
    """[N009] 普通对话（含 resume）force_new=False，不影响续对话路径。"""
    ex, _, _, backend = _make()
    captured = {}

    def _spawn(task, *, run_id, **kw):
        captured["force_new"] = kw.get("force_new")
        return SpawnOutput(run_id=run_id, exit_code=0, stdout="ok",
                           artifacts=[{"type": "cc_raw_json", "session_id": "s"}])
    backend.spawn.side_effect = _spawn
    ex.execute("t", conversation_id="conv-1")
    assert captured["force_new"] is False


# ── P1-2: 并发预扣 ───────────────────────────────────────
def test_concurrent_execute_respects_rate_limit():
    """并发 execute 不突破频率上限（reserve 锁内原子标 running）。"""
    import threading
    from cli_agents.cost_guard import CostGuard

    d = tempfile.mkdtemp()
    repo = TaskRepository(os.path.join(d, "t.db"))
    guard = CostGuard(repo, max_calls_per_hour=1, max_calls_per_day=10)
    trace = TraceWriter(os.path.join(d, "traces"))
    backend = MagicMock()
    backend.backend_name = "cc"
    backend.spawn.side_effect = lambda task, *, run_id, **kw: SpawnOutput(
        run_id=run_id, exit_code=0, stdout="ok")
    ex = Executor(backend=backend, repo=repo, guard=guard, trace=trace, default_timeout=60)

    exit_codes: list[int] = []
    out_lock = threading.Lock()

    def run():
        out = ex.execute("t")
        with out_lock:
            exit_codes.append(out.exit_code)

    threads = [threading.Thread(target=run) for _ in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert exit_codes.count(0) == 1    # 仅 1 个突破限额成功
    assert exit_codes.count(-1) == 4   # 其余被护栏拒


# ── P2-5: trace 密度 ─────────────────────────────────────
def test_execute_trace_includes_session_pid_workdir():
    """trace 写入含 session_id/pid/workdir/conversation_id（可观测密度）。"""
    ex, _, trace, backend = _make()

    def _spawn(task, *, run_id, **kw):
        return SpawnOutput(run_id=run_id, exit_code=0, stdout="ok",
                           artifacts=[{"type": "pid", "pid": 123},
                                      {"type": "cc_raw_json", "session_id": "s9"}])
    backend.spawn.side_effect = _spawn
    ex.execute("t", workdir="/w", conversation_id="c1")
    entries = trace.read_all()
    assert entries
    e = entries[-1]
    assert e["workdir"] == "/w"
    assert e["conversation_id"] == "c1"
    assert e["session_id"] == "s9"
    assert e["pid"] == 123


# ── [USER-PATCH: cc-reliability-v2-20260821] B2 §1 分类持久化 ──

def test_execute_persists_outcome_artifact_to_repo():
    """B2: backend 附带的 type=outcome artifact → tasks.outcome/outcome_reason。"""
    out = SpawnOutput(
        run_id="x", exit_code=0, stdout="部分成果",
        artifacts=[
            {"type": "trace", "num_turns": 11},
            {
                "type": "outcome", "outcome": "done_max_turns", "exit_code": 0,
                "error_category": "max_turns_reached",
                "reason": "error_max_turns 且有实质产出(num_turns=11) → done_max_turns（警告级，输出保留）",
            },
        ],
    )
    ex, repo, _, _ = _make(out=out)
    ex.execute("hi")
    rec = repo.list(limit=1)[0]
    assert rec.status == "done"  # exit_code=0 → done；警告级不落 failed
    assert rec.outcome == "done_max_turns"
    assert "max_turns" in rec.outcome_reason


def test_execute_without_outcome_artifact_keeps_null():
    """B2 向后兼容：无 outcome artifact 的旧后端路径 → 两列 NULL 不报错。"""
    ex, repo, _, _ = _make()
    ex.execute("hi")
    rec = repo.list(limit=1)[0]
    assert rec.outcome is None and rec.outcome_reason is None
