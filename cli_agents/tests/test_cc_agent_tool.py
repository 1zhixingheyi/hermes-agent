"""[P0-4] cc_agent_tool 测试：注册 + handler + 多后端 executor 缓存。"""

import json
import threading
from unittest.mock import MagicMock, patch

import pytest

from cli_agents.base import SpawnOutput


@pytest.fixture(autouse=True)
def _reset_module_state():
    """每个测试前重置 cc_agent_tool 的模块级 infra 缓存，避免互相污染。"""
    import tools.cc_agent_tool as t
    saved = (t._config, t._repo, t._guard, t._trace, t._backend_registry, dict(t._executors))
    t._config = t._repo = t._guard = t._trace = t._backend_registry = None
    t._executors.clear()
    yield
    (t._config, t._repo, t._guard, t._trace, t._backend_registry, t._executors) = (
        saved[0], saved[1], saved[2], saved[3], saved[4], dict(saved[5])
    )


def test_cc_agent_task_registered():
    """import 后 tool 注册到 registry。"""
    import tools.cc_agent_tool  # noqa: F401  触发顶层 register
    from tools.registry import registry
    entry = registry.get_entry("cc_agent_task")
    assert entry is not None
    assert entry.toolset == "delegation"
    assert entry.handler is not None


def test_handler_returns_result(monkeypatch):
    """handler 调 Executor.execute，返回 JSON 含 stdout/exit_code。"""
    import tools.cc_agent_tool as t

    fake_ex = MagicMock()
    fake_ex.execute.return_value = SpawnOutput(
        run_id="r1", exit_code=0, stdout="done", artifacts=[{"type": "cost"}],
    )
    monkeypatch.setattr(t, "_get_executor", lambda backend=None, workdir=None, conversation_id=None: fake_ex)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_code"))
    monkeypatch.setattr(t, "_backend_registry", MagicMock())

    raw = t._handle_cc_agent_task({"task": "hi", "background": False})
    data = json.loads(raw)
    assert data["exit_code"] == 0
    assert data["stdout"] == "done"
    assert data["run_id"] == "r1"
    fake_ex.execute.assert_called_once()


def test_handler_missing_task_returns_error(monkeypatch):
    """task 缺失返回 error（不调 executor）。"""
    import tools.cc_agent_tool as t
    raw = t._handle_cc_agent_task({})
    data = json.loads(raw)
    assert "error" in data
    assert "task" in data["error"]


def test_handler_executor_init_failure_returns_error(monkeypatch):
    """executor 初始化失败返回 error（不抛）。"""
    import tools.cc_agent_tool as t
    monkeypatch.setattr(t, "_get_executor",
                        lambda backend=None, workdir=None, conversation_id=None: (_ for _ in ()).throw(RuntimeError("boom")))
    raw = t._handle_cc_agent_task({"task": "hi", "background": False})
    data = json.loads(raw)
    assert "error" in data


def test_handler_passes_backend_arg_to_get_executor(monkeypatch):
    """指定 backend 时传给 _get_executor（多后端调度）。"""
    import tools.cc_agent_tool as t
    seen = {}
    fake_ex = MagicMock()
    fake_ex.execute.return_value = SpawnOutput(run_id="r", exit_code=0, stdout="ok")
    monkeypatch.setattr(t, "_get_executor",
                        lambda backend=None, workdir=None, conversation_id=None: seen.setdefault("backend", backend) or fake_ex)
    monkeypatch.setattr(t, "_backend_registry", MagicMock())
    t._handle_cc_agent_task({"task": "hi", "backend": "claude_sdk", "background": False})
    assert seen["backend"] == "claude_sdk"


def test_handler_workdir_routes_to_isolated_executor(monkeypatch):
    """[T11] 不同 workdir 路由到不同 executor（多项目并发隔离）。"""
    import tools.cc_agent_tool as t
    seen: list = []
    fake_ex = MagicMock()
    fake_ex.execute.return_value = SpawnOutput(run_id="r", exit_code=0, stdout="ok")

    def fake_get(backend=None, workdir=None, conversation_id=None):
        seen.append((backend, workdir, conversation_id))
        return fake_ex

    monkeypatch.setattr(t, "_get_executor", fake_get)
    monkeypatch.setattr(t, "_backend_registry", MagicMock())
    t._handle_cc_agent_task({"task": "a", "backend": "claude_sdk", "workdir": "/p1", "background": False})
    t._handle_cc_agent_task({"task": "b", "backend": "claude_sdk", "workdir": "/p2", "background": False})
    assert ("claude_sdk", "/p1", None) in seen
    assert ("claude_sdk", "/p2", None) in seen


def test_handler_conversation_id_routes_to_isolated_executor_and_lock(monkeypatch):
    """[USER-PATCH] conversation_id 同时传给 executor 缓存和 registry 锁。"""
    import tools.cc_agent_tool as t
    seen_get: list = []
    fake_ex = MagicMock()
    fake_ex.execute.return_value = SpawnOutput(run_id="r", exit_code=0, stdout="ok")

    def fake_get(backend=None, workdir=None, conversation_id=None):
        seen_get.append((backend, workdir, conversation_id))
        return fake_ex

    fake_registry = MagicMock()
    fake_registry.get_lock.return_value = threading.Lock()
    monkeypatch.setattr(t, "_get_executor", fake_get)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_sdk"))
    monkeypatch.setattr(t, "_backend_registry", fake_registry)

    t._handle_cc_agent_task({
        "task": "a", "backend": "claude_sdk", "workdir": "/p", "conversation_id": "conv-a",
        "background": False,
    })

    assert seen_get == [("claude_sdk", "/p", "conv-a")]
    fake_registry.get_lock.assert_called_once_with("claude_sdk", "/p", "conv-a")


def test_conversation_id_passthrough_to_executor(monkeypatch):
    """[N005: multi-turn-20260705] conversation_id 透传到 executor.execute。"""
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    fake_ex.execute.return_value = SpawnOutput(
        run_id="r1", exit_code=0, stdout="ok",
        artifacts=[{"type": "cc_raw_json", "session_id": "sid-xyz"}],
    )
    monkeypatch.setattr(t, "_get_executor", lambda backend=None, workdir=None, conversation_id=None: fake_ex)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_code"))
    monkeypatch.setattr(t, "_backend_registry", MagicMock())

    raw = t._handle_cc_agent_task({"task": "hi", "conversation_id": "conv-9", "background": False})
    data = json.loads(raw)
    assert fake_ex.execute.call_args.kwargs["conversation_id"] == "conv-9"
    # 回传 conversation_id + 本次 session_id（供下次续对话）
    assert data["conversation_id"] == "conv-9"
    assert data["session_id"] == "sid-xyz"


def test_handler_returns_session_id_none_when_absent(monkeypatch):
    """[N005] artifacts 无 session_id 时回传 None；未传 conversation_id 时回传 None。"""
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    fake_ex.execute.return_value = SpawnOutput(
        run_id="r", exit_code=0, stdout="ok", artifacts=[{"type": "cost"}],
    )
    monkeypatch.setattr(t, "_get_executor", lambda backend=None, workdir=None, conversation_id=None: fake_ex)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_code"))
    monkeypatch.setattr(t, "_backend_registry", MagicMock())

    raw = t._handle_cc_agent_task({"task": "hi", "background": False})
    data = json.loads(raw)
    assert data["session_id"] is None
    assert data["conversation_id"] is None


def test_handler_returns_actions_at_top_level(monkeypatch):
    """[N006: actions-summary-20260705] 从 actions artifact 提取，返回值顶层有 actions。"""
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    fake_ex.execute.return_value = SpawnOutput(
        run_id="r", exit_code=0, stdout="ok",
        artifacts=[
            {"type": "cc_raw_json", "session_id": "s1"},
            {"type": "actions", "actions": ["读 /a", "跑: pytest"]},
        ],
    )
    monkeypatch.setattr(t, "_get_executor", lambda backend=None, workdir=None, conversation_id=None: fake_ex)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_code"))
    monkeypatch.setattr(t, "_backend_registry", MagicMock())

    raw = t._handle_cc_agent_task({"task": "hi", "background": False})
    data = json.loads(raw)
    assert data["actions"] == ["读 /a", "跑: pytest"]
    assert data["session_id"] == "s1"  # 同时提取 session_id 不受影响


def test_handler_actions_empty_when_no_artifact(monkeypatch):
    """[N006] 无 actions artifact 时返回空列表（不是 None）。"""
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    fake_ex.execute.return_value = SpawnOutput(
        run_id="r", exit_code=0, stdout="ok",
        artifacts=[{"type": "cost"}],
    )
    monkeypatch.setattr(t, "_get_executor", lambda backend=None, workdir=None, conversation_id=None: fake_ex)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_code"))
    monkeypatch.setattr(t, "_backend_registry", MagicMock())

    raw = t._handle_cc_agent_task({"task": "hi", "background": False})
    data = json.loads(raw)
    assert data["actions"] == []


def test_check_available_uses_which(monkeypatch):
    """check_fn 用 shutil.which 判断 claude 是否可用。"""
    import tools.cc_agent_tool as t
    monkeypatch.setattr("shutil.which", lambda x: "/usr/bin/claude" if x == "claude" else None)
    assert t._check_cc_agent_available() is True
    monkeypatch.setattr("shutil.which", lambda x: None)
    assert t._check_cc_agent_available() is False


# ── N011: 空闲进程自动清理 ───────────────────────────────
def test_idle_reap_once_calls_close_idle(monkeypatch):
    """[N011] _idle_reap_once 调 BackendRegistry.close_idle 并返回关闭数。"""
    import tools.cc_agent_tool as t
    mock_reg = MagicMock()
    mock_reg.close_idle.return_value = 2
    monkeypatch.setattr(t, "_backend_registry", mock_reg)

    n = t._idle_reap_once(idle_seconds=600)

    mock_reg.close_idle.assert_called_once_with(idle_seconds=600)
    assert n == 2


def test_idle_reap_once_default_is_3600(monkeypatch):
    """[USER-PATCH: cc-idle-reaper-extend-20260709] O1: 默认 idle 阈值 600→3600s，扫描间隔 300→600s。"""
    import inspect
    import tools.cc_agent_tool as t
    assert t._REAPER_INTERVAL_SECONDS == 600.0
    sig = inspect.signature(t._idle_reap_once)
    assert sig.parameters["idle_seconds"].default == 3600.0

    mock_reg = MagicMock()
    mock_reg.close_idle.return_value = 0
    monkeypatch.setattr(t, "_backend_registry", mock_reg)
    t._idle_reap_once()  # 不传 → 用默认 3600
    mock_reg.close_idle.assert_called_once_with(idle_seconds=3600.0)


def test_idle_reap_once_handles_exception(monkeypatch):
    """[N011] close_idle 抛异常时不冒泡（daemon 线程绝不能崩）。"""
    import tools.cc_agent_tool as t
    mock_reg = MagicMock()
    mock_reg.close_idle.side_effect = RuntimeError("boom")
    monkeypatch.setattr(t, "_backend_registry", mock_reg)

    n = t._idle_reap_once()  # 不抛

    assert n == 0


def test_idle_reap_once_noop_when_no_registry(monkeypatch):
    """[N011] _backend_registry 为 None 时安全返回 0（infra 未就绪）。"""
    import tools.cc_agent_tool as t
    monkeypatch.setattr(t, "_backend_registry", None)
    assert t._idle_reap_once() == 0


def test_start_idle_reaper_idempotent(monkeypatch):
    """[N011] _start_idle_reaper 幂等：重复调用只构造一个 daemon 线程。"""
    import threading as _th
    import tools.cc_agent_tool as t

    # 重置 _started 标记，防跨测试残留（_ensure_infra 可能已启动过）
    monkeypatch.setattr(t._start_idle_reaper, "_started", False, raising=False)

    constructed = []

    class SpyThread(_th.Thread):
        def __init__(self, *a, **kw):
            constructed.append(self)
            super().__init__(*a, **kw)

        def start(self):  # 不真启动 daemon，避免 _loop busy-loop
            pass

    monkeypatch.setattr(t.threading, "Thread", SpyThread)

    t._start_idle_reaper()
    t._start_idle_reaper()  # 第二次应 no-op

    assert len(constructed) == 1


# ── N008: 任务可中断 ─────────────────────────────────────
def test_interrupt_missing_workdir_returns_error():
    """[N008] workdir 缺失返回 error（不调 infra）。"""
    import tools.cc_agent_tool as t
    raw = t._handle_cc_agent_interrupt({})
    data = json.loads(raw)
    assert "error" in data
    assert "workdir" in data["error"]


def test_interrupt_calls_client_interrupt(monkeypatch):
    """[N008] 有活跃 SDK client 时调 client.interrupt()，返回 interrupted。"""
    import tools.cc_agent_tool as t
    monkeypatch.setattr(t, "_ensure_infra", lambda: None)
    mock_backend = MagicMock()
    mock_backend._client = MagicMock()  # 活跃 client
    mock_backend._run_async = MagicMock(return_value=None)
    mock_reg = MagicMock()
    mock_reg.get.return_value = mock_backend
    monkeypatch.setattr(t, "_backend_registry", mock_reg)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_sdk"))

    raw = t._handle_cc_agent_interrupt({"workdir": "/p"})
    data = json.loads(raw)

    assert data["status"] == "interrupted"
    assert data["workdir"] == "/p"
    mock_backend._client.interrupt.assert_called_once()
    mock_backend._run_async.assert_called_once()


def test_interrupt_returns_error_when_no_active_client(monkeypatch):
    """[N008] 无活跃 client（subprocess 后端 / 未启动 / 已结束）时返回 error。"""
    import tools.cc_agent_tool as t
    monkeypatch.setattr(t, "_ensure_infra", lambda: None)
    mock_backend = MagicMock()
    mock_backend._client = None  # 无活跃 client
    mock_reg = MagicMock()
    mock_reg.get.return_value = mock_backend
    monkeypatch.setattr(t, "_backend_registry", mock_reg)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_code"))

    raw = t._handle_cc_agent_interrupt({"workdir": "/p"})
    data = json.loads(raw)

    assert "error" in data
    assert "活跃" in data["error"] or "client" in data["error"]


# ── N007: 后台执行 ───────────────────────────────────────
def test_background_true_dispatches_async(monkeypatch):
    """[N007] background=true 走 dispatch_async_delegation，立即返回 running。"""
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    monkeypatch.setattr(t, "_get_executor", lambda backend=None, workdir=None, conversation_id=None: fake_ex)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_sdk"))
    monkeypatch.setattr(t, "_backend_registry", MagicMock())

    dispatched = {}

    def fake_dispatch(**kw):
        dispatched.update(kw)
        return {"status": "dispatched", "delegation_id": "d1"}

    monkeypatch.setattr("tools.async_delegation.dispatch_async_delegation", fake_dispatch)
    monkeypatch.setattr("tools.approval.get_current_session_key",
                        lambda default="default": "sess-key")

    raw = t._handle_cc_agent_task({"task": "hi", "background": True, "workdir": "/p"})
    data = json.loads(raw)

    assert data["background"] is True
    assert data["status"] == "running"
    assert data["run_id"].startswith("cc-bg-")
    # dispatch 参数正确透传
    assert dispatched["role"] == "leaf"
    assert dispatched["session_key"] == "sess-key"
    assert dispatched["context"] == "/p"
    assert dispatched["interrupt_fn"] is None
    assert callable(dispatched["runner"])
    fake_ex.execute.assert_not_called()  # 同步 execute 未被调（在 runner 里，daemon 才跑）



def test_background_default_dispatches_async(monkeypatch):
    """[N012] 不传 background 时默认后台执行。"""
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    monkeypatch.setattr(t, "_get_executor", lambda backend=None, workdir=None, conversation_id=None: fake_ex)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_sdk"))
    monkeypatch.setattr(t, "_backend_registry", MagicMock())

    dispatched = {}

    def fake_dispatch(**kw):
        dispatched.update(kw)
        return {"status": "dispatched", "delegation_id": "d1"}

    monkeypatch.setattr("tools.async_delegation.dispatch_async_delegation", fake_dispatch)
    monkeypatch.setattr("tools.approval.get_current_session_key",
                        lambda default="default": "sess-key")

    raw = t._handle_cc_agent_task({"task": "hi", "workdir": "/p"})
    data = json.loads(raw)

    assert data["background"] is True
    assert data["status"] == "running"
    assert data["run_id"].startswith("cc-bg-")
    assert dispatched["role"] == "leaf"
    assert dispatched["session_key"] == "sess-key"
    assert dispatched["context"] == "/p"
    assert callable(dispatched["runner"])
    fake_ex.execute.assert_not_called()



def test_background_runner_disables_default_timeout(monkeypatch):
    """[N012] 后台 runner 未显式 timeout 时 use_default_timeout=False，不走 1200s 默认硬杀。"""
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    fake_ex.execute.return_value = SpawnOutput(run_id="r", exit_code=0, stdout="ok")
    monkeypatch.setattr(t, "_get_executor", lambda backend=None, workdir=None, conversation_id=None: fake_ex)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_sdk"))
    monkeypatch.setattr(t, "_backend_registry", MagicMock())

    dispatched = {}

    def fake_dispatch(**kw):
        dispatched.update(kw)
        return {"status": "dispatched", "delegation_id": "d1"}

    monkeypatch.setattr("tools.async_delegation.dispatch_async_delegation", fake_dispatch)
    monkeypatch.setattr("tools.approval.get_current_session_key",
                        lambda default="default": "sess-key")

    t._handle_cc_agent_task({"task": "hi", "workdir": "/p"})
    result = dispatched["runner"]()

    assert result["stdout"] == "ok"
    kw = fake_ex.execute.call_args.kwargs
    assert kw["timeout"] is None
    assert kw["use_default_timeout"] is False


def test_background_false_sync_path(monkeypatch):
    """[N007] background=false 走同步路径，不调 dispatch。"""
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    fake_ex.execute.return_value = SpawnOutput(run_id="r", exit_code=0, stdout="ok")
    monkeypatch.setattr(t, "_get_executor", lambda backend=None, workdir=None, conversation_id=None: fake_ex)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_code"))
    monkeypatch.setattr(t, "_backend_registry", MagicMock())

    called = []
    monkeypatch.setattr("tools.async_delegation.dispatch_async_delegation",
                        lambda **kw: called.append(kw) or {"status": "dispatched"})

    raw = t._handle_cc_agent_task({"task": "hi", "background": False})
    data = json.loads(raw)

    assert called == []  # 没走后台
    assert data["stdout"] == "ok"  # 同步结果
    fake_ex.execute.assert_called_once()


def test_background_rejected_returns_error(monkeypatch):
    """[N007] dispatch 返回 rejected（并发上限）时转 error，不让调用方误以为已派发。"""
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    monkeypatch.setattr(t, "_get_executor", lambda backend=None, workdir=None, conversation_id=None: fake_ex)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_sdk"))
    monkeypatch.setattr(t, "_backend_registry", MagicMock())

    monkeypatch.setattr("tools.async_delegation.dispatch_async_delegation",
                        lambda **kw: {"status": "rejected", "error": "capacity reached"})
    monkeypatch.setattr("tools.approval.get_current_session_key",
                        lambda default="default": "s")

    raw = t._handle_cc_agent_task({"task": "hi", "background": True})
    data = json.loads(raw)

    assert "error" in data
    assert "capacity" in data["error"]
