"""ClaudeSDKBackend 测试。

测试策略（参考 test_claude_code.py 模式）：
- 工具过滤逻辑用真实测试（不需要 SDK 连接）
- SDK 连接和 query 用 mock
- 一次真实 E2E 测试（test_spawn_real_ok，需要网络和 API）
"""

import asyncio

import pytest
from unittest.mock import MagicMock, patch, AsyncMock

from cli_agents.backends.claude_sdk import ClaudeSDKBackend, _FORBIDDEN_TOOLS, _DEFAULT_ALLOWED_TOOLS


# ── 工具过滤 ──────────────────────────────────────────────

def test_normalize_tools_none_returns_default():
    b = ClaudeSDKBackend()
    assert b._normalize_tools(None) == _DEFAULT_ALLOWED_TOOLS


def test_normalize_tools_strips_empties():
    b = ClaudeSDKBackend()
    result = b._normalize_tools(["Read", "", "  ", "Grep"])
    assert result == ("Read", "Grep")


def test_normalize_tools_rejects_bash_star():
    b = ClaudeSDKBackend()
    with pytest.raises(ValueError, match="Bash"):
        b._normalize_tools(["Read", "Bash(*)"])


def test_normalize_tools_custom_set():
    b = ClaudeSDKBackend()
    result = b._normalize_tools(["Read", "Edit", "Write"])
    assert result == ("Read", "Edit", "Write")


# ── backend_name ─────────────────────────────────────────

def test_backend_name():
    b = ClaudeSDKBackend()
    assert b.backend_name == "claude_sdk"


# ── spawn 错误处理 ───────────────────────────────────────

def test_spawn_forbidden_tool_raises():
    b = ClaudeSDKBackend()
    with pytest.raises(ValueError):
        b.spawn("test", allowed_tools=["Bash(*)"])


def test_spawn_connect_failure_returns_error():
    """SDK 连接失败时返回 error（不抛异常）。"""
    b = ClaudeSDKBackend()
    with patch.object(b, "_ensure_client", side_effect=ConnectionError("no network")):
        result = b.spawn("test")
    assert result.exit_code == -1
    assert "connect 失败" in (result.error or "")


def test_spawn_timeout():
    """超时返回 error。"""
    b = ClaudeSDKBackend()
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_run_async", side_effect=TimeoutError()):
        result = b.spawn("test", timeout=1)
    assert result.exit_code == -1
    assert "timeout" in (result.error or "").lower()


def test_spawn_timeout_invalidates_client():
    """[P0-3] 超时后 client 被置失效，下次 spawn 重建（不复用死 client）。"""
    b = ClaudeSDKBackend()
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_run_async", side_effect=asyncio.TimeoutError()), \
         patch.object(b, "_invalidate_client") as mock_inv:
        result = b.spawn("test", timeout=1)
    assert result.exit_code == -1
    mock_inv.assert_called_once()


def test_spawn_invalid_workdir_returns_error(tmp_path):
    """[USER-PATCH: cc-sdk-workdir-cwd-20260706] workdir 不存在时早失败，避免 SDK 连接到错误目录。"""
    b = ClaudeSDKBackend()
    missing = tmp_path / "missing-dir"
    result = b.spawn("test", workdir=str(missing), timeout=1)
    assert result.exit_code == -1
    assert "workdir 不存在或不是目录" in (result.error or "")


def test_invalidate_client_resets_state():
    """[P0-3] _invalidate_client 把 _connected/_client 清空。"""
    b = ClaudeSDKBackend()
    b._client = MagicMock()
    b._connected = True
    with patch.object(b, "_run_async"):  # disconnect 不真跑
        b._invalidate_client()
    assert b._connected is False
    assert b._client is None


# ── N010: 优雅 interrupt ─────────────────────────────────
def test_invalidate_client_interrupts_before_disconnect():
    """[N010] _invalidate_client 先调 client.interrupt() 再调 client.disconnect()。"""
    b = ClaudeSDKBackend()
    client = MagicMock()
    order: list = []

    def _record(tag):
        order.append(tag)
        return MagicMock(name="coro")  # 充当 interrupt()/disconnect() 返回的 coroutine

    client.interrupt = MagicMock(side_effect=lambda: _record("interrupt"))
    client.disconnect = MagicMock(side_effect=lambda: _record("disconnect"))
    b._client = client
    b._connected = True

    with patch.object(b, "_run_async", return_value=None):
        b._invalidate_client()

    assert order == ["interrupt", "disconnect"]  # 顺序正确
    client.interrupt.assert_called_once()
    client.disconnect.assert_called_once()
    assert b._client is None and b._connected is False


def test_invalidate_client_disconnects_even_if_interrupt_fails():
    """[N010] interrupt 失败仍走 disconnect（interrupt 是 best-effort 优雅中断）。"""
    b = ClaudeSDKBackend()
    client = MagicMock()
    client.interrupt = MagicMock(side_effect=RuntimeError("interrupt failed"))
    client.disconnect = MagicMock(return_value=MagicMock(name="coro"))
    b._client = client
    b._connected = True

    with patch.object(b, "_run_async", return_value=None):
        b._invalidate_client()

    client.disconnect.assert_called_once()  # interrupt 挂了仍 disconnect
    assert b._client is None and b._connected is False


# ── P1-3: 断线重连 ───────────────────────────────────────
def test_spawn_reconnects_on_connection_error():
    """[P1-3] 连接类错误时自动 invalidate + 重建 client + 重试一次，成功返回。"""
    from claude_agent_sdk import CLIConnectionError
    b = ClaudeSDKBackend()
    good = {"result_text": "ok", "session_id": "s1", "usage": {},
            "cost": 0.0, "num_turns": 0}
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client"), \
         patch.object(b, "_run_async",
                      side_effect=[CLIConnectionError("disconnected"), good]), \
         patch.object(b, "_is_reconnectable", return_value=True):
        result = b.spawn("test")
    assert result.exit_code == 0
    assert result.stdout == "ok"


def test_spawn_no_retry_on_non_reconnectable_error():
    """[P1-3] 非连接类错误（如 ValueError）不重试，直接返回 error。"""
    b = ClaudeSDKBackend()
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client"), \
         patch.object(b, "_run_async", side_effect=ValueError("bad")), \
         patch.object(b, "_is_reconnectable", return_value=False):
        result = b.spawn("test")
    assert result.exit_code == -1
    assert "query 失败" in (result.error or "")


def test_spawn_reconnect_failure_returns_error():
    """[P1-3] 重连本身失败时返回 reconnect 失败 error。"""
    from claude_agent_sdk import CLIConnectionError
    b = ClaudeSDKBackend()
    with patch.object(b, "_invalidate_client"), \
         patch.object(b, "_run_async", side_effect=CLIConnectionError("down")), \
         patch.object(b, "_is_reconnectable", return_value=True), \
         patch.object(b, "_ensure_client",
                      side_effect=[None, ConnectionError("cannot reconnect")]):
        # 首次 _ensure_client 成功（spawn 开头），重连时 _ensure_client 抛
        result = b.spawn("test")
    assert result.exit_code == -1
    assert "reconnect 失败" in (result.error or "")


# ── spawn 正常流程（mock SDK）────────────────────────────

def test_spawn_success_mock():
    """用 mock 测试 spawn 正常返回格式。"""
    b = ClaudeSDKBackend()

    mock_msg = MagicMock()
    mock_msg.result = "任务完成"
    mock_msg.session_id = "test-sid-123"
    mock_msg.usage = {"input_tokens": 100, "output_tokens": 50, "cache_read_input_tokens": 20}
    mock_msg.total_cost_usd = 0.01
    mock_msg.num_turns = 3

    async def mock_receive():
        yield mock_msg

    mock_client = AsyncMock()
    mock_client.query = AsyncMock()
    mock_client.receive_response = mock_receive

    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_client", mock_client):
        # asyncio.run 需要 _async_query 返回 coroutine
        async def mock_async_query(task, sid):
            return {
                "result_text": "任务完成",
                "session_id": "test-sid-123",
                "usage": {"input_tokens": 100, "output_tokens": 50, "cache_read_input_tokens": 20},
                "cost": 0.01,
                "num_turns": 3,
            }
        with patch.object(b, "_async_query", side_effect=mock_async_query):
            result = b.spawn("做点什么")

    assert result.exit_code == 0
    assert result.stdout == "任务完成"
    assert result.artifacts[0]["session_id"] == "test-sid-123"
    assert result.artifacts[0]["backend"] == "claude_sdk"


def test_async_query_passes_session_key_and_falls_back_to_assistant_text():
    """[USER-PATCH] query 显式传 session key；ResultMessage.result 为空时读 AssistantMessage text。"""
    b = ClaudeSDKBackend()
    b._query_session_key = "client-scope-key"

    class AssistantMsg:
        content = [{"type": "text", "text": "助手正文"}]

    class ResultMsg:
        result = ""
        session_id = "sid-1"
        usage = {}
        total_cost_usd = 0.0
        num_turns = 1
        is_error = False
        subtype = "success"
        errors = []
        api_error_status = None
        stop_reason = None

    class FakeClient:
        def __init__(self):
            self.query_calls = []

        async def query(self, task, session_id=None):
            self.query_calls.append((task, session_id))

        async def receive_response(self):
            yield AssistantMsg()
            yield ResultMsg()

    fake_client = FakeClient()
    b._client = fake_client

    result = asyncio.run(b._async_query("任务", session_id=None))

    assert fake_client.query_calls == [("任务", "client-scope-key")]
    assert result["result_text"] == "助手正文"
    assert result["session_id"] == "sid-1"


# ── T10: session 持久化（跨进程恢复）─────────────────────
def test_ensure_client_sets_resume_from_session_id(monkeypatch):
    """[T10] 首次 connect 带 session_id → options.resume 恢复跨进程对话。"""
    captured = {}

    def fake_options(**kw):
        captured["kw"] = kw
        return MagicMock(name="options")

    class FakeClient:
        def __init__(self, options):
            self.options = options

        async def connect(self):
            return None

        async def query(self, task, session_id=None):
            return None

        async def receive_response(self):
            if False:  # 使方法成为空 async generator（不 yield 任何消息）
                yield None

        async def disconnect(self):
            return None

    monkeypatch.setattr("claude_agent_sdk.ClaudeAgentOptions", fake_options)
    monkeypatch.setattr("claude_agent_sdk.ClaudeSDKClient", FakeClient)

    b = ClaudeSDKBackend()
    b.spawn("task", session_id="old-session-uuid", timeout=5)
    assert captured["kw"].get("resume") == "old-session-uuid"


def test_ensure_client_no_resume_without_session_id(monkeypatch):
    """[T10] 无 session_id → options.resume 不设（新对话）。"""
    captured = {}

    def fake_options(**kw):
        captured["kw"] = kw
        return MagicMock(name="options")

    class FakeClient:
        def __init__(self, options):
            self.options = options

        async def connect(self):
            return None

        async def query(self, task, session_id=None):
            return None

        async def receive_response(self):
            if False:
                yield None

        async def disconnect(self):
            return None

    monkeypatch.setattr("claude_agent_sdk.ClaudeAgentOptions", fake_options)
    monkeypatch.setattr("claude_agent_sdk.ClaudeSDKClient", FakeClient)

    b = ClaudeSDKBackend()
    b.spawn("task", timeout=5)  # 无 session_id
    assert captured["kw"].get("resume") is None


# ── N009: force_new 重建 client ──────────────────────────
def test_no_force_new_reuses_connected_client():
    """[N009] force_new=False 且 client 已连 → 直接 return，不 invalidate 不重建。"""
    b = ClaudeSDKBackend()
    old = b._client = MagicMock(name="old")
    b._connected = True
    with patch.object(b, "_invalidate_client") as mock_inv:
        b._ensure_client(None, force_new=False)
    mock_inv.assert_not_called()
    assert b._client is old  # 复用，没替换


def _isolate_sdk(monkeypatch, b):
    """隔离 SDK 实例化 + connect（不真跑事件循环/网络），返回新 fake_client。"""
    monkeypatch.setattr("claude_agent_sdk.ClaudeAgentOptions",
                        lambda **kw: MagicMock(name="opts"))
    fake_client = MagicMock(name="new")
    fake_client.connect = AsyncMock()
    monkeypatch.setattr("claude_agent_sdk.ClaudeSDKClient",
                        lambda options: fake_client)

    def swallow(coro, timeout=300):
        # 显式关闭未 await 的 coroutine，避免 "never awaited" RuntimeWarning
        close = getattr(coro, "close", None)
        if callable(close):
            try:
                close()
            except Exception:  # noqa: BLE001
                pass
        return None

    monkeypatch.setattr(b, "_run_async", swallow)
    return fake_client


def test_force_new_invalidates_existing_client(monkeypatch):
    """[N009] force_new=True 且已有 client → 先 invalidate 旧 client 再重建。"""
    b = ClaudeSDKBackend()
    b._client = MagicMock(name="old")
    b._connected = True

    invalidate_calls = {"n": 0}

    def spy_invalidate():
        invalidate_calls["n"] += 1
        # 模拟真实 invalidate 的副作用：清空 client（让后续创建分支执行）
        b._client = None
        b._connected = False

    monkeypatch.setattr(b, "_invalidate_client", spy_invalidate)
    fake_client = _isolate_sdk(monkeypatch, b)

    b._ensure_client(None, force_new=True)
    assert invalidate_calls["n"] == 1
    assert b._client is fake_client  # 重建了新 client
    assert b._connected is True


def test_force_new_skips_invalidate_when_no_client(monkeypatch):
    """[N009] force_new=True 但无 client（首次调用）→ 不 invalidate，直接建。"""
    b = ClaudeSDKBackend()
    assert b._client is None
    spy = MagicMock()
    monkeypatch.setattr(b, "_invalidate_client", spy)
    fake_client = _isolate_sdk(monkeypatch, b)

    b._ensure_client(None, force_new=True)
    spy.assert_not_called()
    assert b._client is fake_client
    assert b._connected is True


def test_ensure_client_passes_workdir_as_cwd(monkeypatch, tmp_path):
    """[USER-PATCH: cc-sdk-workdir-cwd-20260706] _ensure_client 把 workdir 传给 ClaudeAgentOptions(cwd=...)。"""
    captured = {}

    def fake_options(**kw):
        captured["kw"] = kw
        return MagicMock(name="options")

    class FakeClient:
        def __init__(self, options):
            self.options = options

        async def connect(self):
            return None

    b = ClaudeSDKBackend()
    monkeypatch.setattr("claude_agent_sdk.ClaudeAgentOptions", fake_options)
    monkeypatch.setattr("claude_agent_sdk.ClaudeSDKClient", FakeClient)

    def swallow(coro, timeout=300):
        close = getattr(coro, "close", None)
        if callable(close):
            close()
        return None

    monkeypatch.setattr(b, "_run_async", swallow)
    getattr(b, "_ensure_client")(None, False, str(tmp_path))
    assert captured["kw"]["cwd"] == str(tmp_path)
    assert b._workdir == str(tmp_path)


def test_ensure_client_rebuilds_when_workdir_changes(monkeypatch, tmp_path):
    """[USER-PATCH: cc-sdk-workdir-cwd-20260706] 常驻 client 绑定旧 cwd 时，换 workdir 必须重建。"""
    old_dir = tmp_path / "old"
    new_dir = tmp_path / "new"
    old_dir.mkdir()
    new_dir.mkdir()

    captured = {}

    def fake_options(**kw):
        captured["kw"] = kw
        return MagicMock(name="options")

    class FakeClient:
        def __init__(self, options):
            self.options = options

        async def connect(self):
            return None

    b = ClaudeSDKBackend()
    b._client = MagicMock(name="old-client")
    b._connected = True
    b._workdir = str(old_dir)
    invalidate_calls = {"n": 0}

    def spy_invalidate():
        invalidate_calls["n"] += 1
        b._client = None
        b._connected = False

    monkeypatch.setattr(b, "_invalidate_client", spy_invalidate)
    monkeypatch.setattr("claude_agent_sdk.ClaudeAgentOptions", fake_options)
    monkeypatch.setattr("claude_agent_sdk.ClaudeSDKClient", FakeClient)

    def swallow(coro, timeout=300):
        close = getattr(coro, "close", None)
        if callable(close):
            close()
        return None

    monkeypatch.setattr(b, "_run_async", swallow)
    getattr(b, "_ensure_client")(None, False, str(new_dir))
    assert invalidate_calls["n"] == 1
    assert captured["kw"]["cwd"] == str(new_dir)
    assert b._workdir == str(new_dir)
    assert b._connected is True


# ── N006: actions 汇总 ───────────────────────────────────
def test_extract_actions_from_dict_blocks():
    """[N006] _extract_actions 把 tool_use dict block 转人类可读动作。"""
    msg = MagicMock()
    msg.content = [
        {"type": "tool_use", "name": "Read", "input": {"file_path": "/a/b.py"}},
        {"type": "tool_use", "name": "Write", "input": {"file_path": "/a/c.py"}},
        {"type": "tool_use", "name": "Edit", "input": {"file_path": "/a/d.py"}},
        {"type": "tool_use", "name": "Bash", "input": {"command": "pytest -x" * 5}},
        {"type": "tool_use", "name": "Grep", "input": {"pattern": "foo"}},
        {"type": "tool_use", "name": "Glob", "input": {"glob": "*.md"}},
        {"type": "tool_use", "name": "WebSearch", "input": {}},
        {"type": "text", "text": "忽略非 tool_use"},
    ]
    actions = ClaudeSDKBackend._extract_actions(msg)
    assert actions[0] == "读 /a/b.py"
    assert actions[1] == "写 /a/c.py"
    assert actions[2] == "改 /a/d.py"
    assert actions[3].startswith("跑: pytest") and len(actions[3]) <= 80 + len("跑: ")
    assert actions[4] == '搜 "foo"'
    assert actions[5] == '搜 "*.md"'
    assert actions[6] == "WebSearch"  # 未知工具兜底为工具名
    assert len(actions) == 7  # text block 被忽略


def test_extract_actions_from_object_blocks():
    """[N006] block 是 SDK 对象（带 .type/.name/.input 属性）也能提取。"""
    from collections import namedtuple
    Block = namedtuple("Block", ["type", "name", "input"])
    msg = MagicMock()
    msg.content = [
        Block("tool_use", "Write", {"file_path": "/x"}),
        Block("tool_use", "Glob", {"glob": "*.md"}),
        Block("text", "thinking", {}),
    ]
    actions = ClaudeSDKBackend._extract_actions(msg)
    assert actions == ["写 /x", '搜 "*.md"']


def test_extract_actions_empty_when_no_content():
    """[N006] 无 content / content=None / content 非 list → 空列表。"""
    msg_none = MagicMock()
    msg_none.content = None
    assert ClaudeSDKBackend._extract_actions(msg_none) == []

    class NoContent:
        pass

    assert ClaudeSDKBackend._extract_actions(NoContent()) == []


def test_spawn_artifacts_include_actions():
    """[N006] _async_query 返回 actions 时，spawn artifacts 含 {"type": "actions"}。"""
    b = ClaudeSDKBackend()

    async def fake_query(task, sid):
        return {
            "result_text": "done", "session_id": "s1", "usage": {},
            "cost": 0.0, "num_turns": 1,
            "actions": ["读 /a", "改 /b"],
        }

    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_async_query", side_effect=fake_query):
        result = b.spawn("做点事", timeout=10)
    assert result.exit_code == 0
    actions_art = [a for a in result.artifacts
                   if isinstance(a, dict) and a.get("type") == "actions"]
    assert len(actions_art) == 1
    assert actions_art[0]["actions"] == ["读 /a", "改 /b"]


def test_spawn_no_actions_artifact_when_empty():
    """[N006] actions 为空时不加 artifact（不污染 artifacts）。"""
    b = ClaudeSDKBackend()

    async def fake_query(task, sid):
        return {
            "result_text": "done", "session_id": "s1", "usage": {},
            "cost": 0.0, "num_turns": 0, "actions": [],
        }

    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_async_query", side_effect=fake_query):
        result = b.spawn("做点事", timeout=10)
    assert not any(isinstance(a, dict) and a.get("type") == "actions"
                   for a in result.artifacts)


@pytest.mark.parametrize("stop_reason", ["max_tokens", "error"])
def test_spawn_treats_non_success_stop_reason_as_failure(stop_reason):
    """[USER-PATCH] max_tokens/error 代表响应没正常完成，不能返回 exit_code=0。"""
    b = ClaudeSDKBackend()

    async def fake_query(task, sid):
        return {
            "result_text": "partial", "session_id": "s1", "usage": {},
            "cost": 0.0, "num_turns": 1, "actions": [],
            "is_error": False, "subtype": "success", "errors": [],
            "api_error_status": None, "stop_reason": stop_reason,
        }

    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_async_query", side_effect=fake_query):
        result = b.spawn("做点事", timeout=10)

    assert result.exit_code == 1
    assert f"stop_reason={stop_reason}" in result.stderr


# ── Bug B: 秒级空返回重试 + query lock 串行 ────────────────


def _empty_success_result():
    """构造典型 Bug B 秒级空返回 result dict（subtype=success 但无正文无动作 num_turns=1）。"""
    return {
        "result_text": "", "session_id": "s1", "usage": {}, "cost": 0.0,
        "num_turns": 1, "actions": [],
        "is_error": False, "subtype": "success", "errors": [],
        "api_error_status": None, "stop_reason": None,
    }


def test_is_empty_success_detection():
    """[USER-PATCH: cc-sdk-empty-success-retry-20260707] _is_empty_success 边界判定。"""
    f = ClaudeSDKBackend._is_empty_success
    base = {"result_text": "", "actions": [], "num_turns": 1,
            "is_error": False, "subtype": "success"}
    # 典型 Bug B 空成功
    assert f(dict(base)) is True
    # subtype 空（CC 偶发不填）也算；num_turns=0 也算
    assert f({"result_text": "", "actions": [], "num_turns": 0,
              "is_error": False, "subtype": ""}) is True
    # 有正文 → False
    b = dict(base); b["result_text"] = "x"
    assert f(b) is False
    # 有 actions → False（归 Bug A）
    b = dict(base); b["actions"] = ["读 /a"]
    assert f(b) is False
    # num_turns>1 → False
    b = dict(base); b["num_turns"] = 2
    assert f(b) is False
    # is_error → False（归错误态检测）
    b = dict(base); b["is_error"] = True
    assert f(b) is False
    # subtype=error → False
    b = dict(base); b["subtype"] = "error"
    assert f(b) is False


def test_spawn_retries_on_empty_success_then_succeeds():
    """[USER-PATCH] Bug B: 第一次秒级空返回 → invalidate client + 重试一次，第二次成功返回 exit_code=0。"""
    b = ClaudeSDKBackend()
    good = {
        "result_text": "完成了", "session_id": "s2", "usage": {}, "cost": 0.0,
        "num_turns": 2, "actions": ["读 /a"],
        "is_error": False, "subtype": "success", "errors": [],
        "api_error_status": None, "stop_reason": None,
    }
    with patch.object(b, "_ensure_client") as mock_ensure, \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_run_async", side_effect=[_empty_success_result(), good]):
        result = b.spawn("做点事", timeout=10)
    assert result.exit_code == 0
    assert result.stdout == "完成了"
    mock_inv.assert_called_once()  # 空返回后 invalidate 一次
    # spawn 开头 connect 一次 + 空返回重连一次 = 两次 _ensure_client
    assert mock_ensure.call_count == 2


def test_spawn_empty_success_after_retry_still_fails():
    """[USER-PATCH] Bug B: 3 次重试后仍空成功 → exit_code=-1 + 明确 error，不静默成功。

    [USER-PATCH: cc-bg-empty-retry-20260709] 更新：重试从 1 次增加到 3 次。
    需要模拟 4 次空返回（初始 + 3 次重试），每次都触发 invalidate+重连。
    """
    b = ClaudeSDKBackend()
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_run_async",
                      side_effect=[_empty_success_result()] * 4):  # 初始 + 3 次重试
        result = b.spawn("做点事", timeout=10)
    assert result.exit_code == -1
    assert "3 次重试后仍空返回" in (result.error or "")
    # [USER-PATCH: cc-sdk-selfheal-20260830] R3: 3→4——3 次重试各 invalidate
    # + 耗尽出口补的 1 次（空壳响应说明 client 状态不可信，返回 failed 前失效）。
    assert mock_inv.call_count == 4


def test_spawn_empty_success_retry_reconnect_failure_returns_error():
    """[USER-PATCH] Bug B: 空返回后重连本身失败 → 返回 '空返回重连失败' error，不吞异常。"""
    b = ClaudeSDKBackend()
    # _ensure_client: spawn 开头成功(None)，空返回重连时抛
    with patch.object(b, "_ensure_client",
                      side_effect=[None, ConnectionError("cannot reconnect")]), \
         patch.object(b, "_invalidate_client"), \
         patch.object(b, "_run_async", side_effect=[_empty_success_result()]):
        result = b.spawn("做点事", timeout=10)
    assert result.exit_code == -1
    assert "空返回重连失败" in (result.error or "")


def test_empty_success_not_triggered_when_has_text():
    """有正文（即使 num_turns=1）不是 Bug B 空返回——不重试、不 invalidate、exit_code=0。"""
    b = ClaudeSDKBackend()
    ok = {
        "result_text": "直接回答", "session_id": "s1", "usage": {}, "cost": 0.0,
        "num_turns": 1, "actions": [],
        "is_error": False, "subtype": "success", "errors": [],
        "api_error_status": None, "stop_reason": None,
    }
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_run_async", side_effect=[ok]):
        result = b.spawn("问个问题", timeout=10)
    assert result.exit_code == 0
    assert result.stdout == "直接回答"
    mock_inv.assert_not_called()


def test_empty_success_not_triggered_when_has_actions():
    """有 actions 但正文空 → 走 Bug A 'actions 有正文空' 失败逻辑，不触发 Bug B 重试。"""
    b = ClaudeSDKBackend()
    actions_no_text = {
        "result_text": "", "session_id": "s1", "usage": {}, "cost": 0.0,
        "num_turns": 3, "actions": ["读 /a", "改 /b"],
        "is_error": False, "subtype": "success", "errors": [],
        "api_error_status": None, "stop_reason": None,
    }
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_run_async", side_effect=[actions_no_text]):
        result = b.spawn("做点事", timeout=10)
    assert result.exit_code == 1
    assert "正文回传失败" in (result.stderr or "")  # Bug A 逻辑
    mock_inv.assert_not_called()  # 不触发 Bug B 重试


def test_query_lock_serializes_concurrent_receive_response():
    """[USER-PATCH: cc-sdk-query-lock-20260707] 同一 client 并发 query 被 _query_lock 串行化，
    receive_response 不重叠（防串流/秒级空返回）。用对象形态 FakeClient，非 dict mock。"""
    b = ClaudeSDKBackend()
    state = {"in_flight": 0, "max_concurrent": 0}

    class ResultMsg:
        def __init__(self, text):
            self.result = text
            self.session_id = "s1"
            self.usage = {}
            self.total_cost_usd = 0.0
            self.num_turns = 2
            self.is_error = False
            self.subtype = "success"
            self.errors = []
            self.api_error_status = None
            self.stop_reason = None

    class FakeClient:
        async def query(self, task, session_id=None):
            return None

        async def receive_response(self):
            state["in_flight"] += 1
            state["max_concurrent"] = max(state["max_concurrent"], state["in_flight"])
            # 让出事件循环给另一个并发 query——若无锁，此处会观测到并发=2
            await asyncio.sleep(0.02)
            state["in_flight"] -= 1
            yield ResultMsg("ok")

    b._client = FakeClient()

    async def run_two():
        return await asyncio.gather(
            b._async_query("t1", None),
            b._async_query("t2", None),
        )

    r1, r2 = asyncio.run(run_two())
    assert r1["result_text"] == "ok"
    assert r2["result_text"] == "ok"
    # 关键断言：receive_response 从未并发（锁生效）；无锁时会是 2
    assert state["max_concurrent"] == 1, (
        f"query lock 未串行化 receive_response，观测到最大并发={state['max_concurrent']}"
    )


# ── E2E 真实测试（需要网络 + API）─────────────────────────

def test_spawn_real_ok():
    """真实调用 CC SDK，验证端到端连通性。

    跑此测试前确认：
    - ~/.claude/settings.json 存在且配了智谱 BYOK
    - 网络能到达 open.bigmodel.cn
    - claude-agent-sdk 已装在 venv
    """
    try:
        b = ClaudeSDKBackend()
        result = b.spawn("回复'收到'两个字", max_turns=1, timeout=60)
    except Exception:
        pytest.skip("SDK 不可用或网络不通")

    if result.exit_code != 0:
        pytest.skip(f"SDK 调用失败（可能网络/API 问题）: {result.error}")

    assert result.exit_code == 0
    assert len(result.stdout) > 0
    assert result.artifacts[0]["session_id"]  # 有 session_id


# ── [USER-PATCH: cc-reliability-v2-20260821] 批次2 §3：on_event 观测回调 ──

def test_phase_of_message_mapping():
    """B1: SDK 消息 → phase 词汇表映射。"""
    from collections import namedtuple
    Block = namedtuple("Block", ["type", "name", "input"])

    tool_msg = MagicMock()
    tool_msg.content = [Block("text", None, {}), Block("tool_use", "Write", {"file_path": "/x"})]
    assert ClaudeSDKBackend._phase_of_message(tool_msg) == "tool_running"

    text_msg = MagicMock()
    text_msg.content = [Block("text", None, {})]
    assert ClaudeSDKBackend._phase_of_message(text_msg) == "thinking"

    class NoContent:
        pass

    assert ClaudeSDKBackend._phase_of_message(NoContent()) == "waiting_provider"


def test_async_query_emits_phase_events():
    """B1: 消息流每条消息回调一次 phase 事件（executor ProgressTracker 入口）。"""
    from collections import namedtuple
    Block = namedtuple("Block", ["type", "name", "input"])

    class AssistantText:
        content = [Block("text", None, {})]

    class AssistantTool:
        content = [Block("tool_use", "Bash", {"command": "ls"})]

    class ResultMsg:
        result = "done"
        session_id = "sid-ev"
        usage = {}
        total_cost_usd = 0.0
        num_turns = 2
        is_error = False
        subtype = "success"
        errors = []
        api_error_status = None
        stop_reason = None

    class FakeClient:
        async def query(self, task, session_id=None):
            pass

        async def receive_response(self):
            yield AssistantText()
            yield AssistantTool()
            yield ResultMsg()

    b = ClaudeSDKBackend()
    b._client = FakeClient()
    events: list = []

    result = asyncio.run(b._async_query("任务", session_id=None, on_event=events.append))
    assert result["result_text"] == "done"
    assert [e["phase"] for e in events] == ["thinking", "tool_running", "waiting_provider"]


def test_spawn_429_backoff_emits_next_retry_at(monkeypatch):
    """B2: 429 退避路径经 on_event 记 next_retry_at（线性退避 30/60/90s）。"""
    from cli_agents.progress import parse_ts

    b = ClaudeSDKBackend()
    events: list = []

    async def boom(task, sid, **kw):
        raise RuntimeError("HTTP 429 too many requests")

    monkeypatch.setattr(b, "_rate_limit_sleep", lambda attempt: None)  # 不真睡
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_async_query", side_effect=boom):
        out = b.spawn("t", timeout=5, on_event=events.append)

    assert out.exit_code == -1 and "429" in out.error
    rl = [e for e in events if e.get("phase") == "rate_limited"]
    assert len(rl) == 3  # 3 次重试各发一次退避事件
    stamps = [parse_ts(e["next_retry_at"]) for e in rl]
    assert all(stamps) and stamps == sorted(stamps)  # 退避截止单调递增


def test_spawn_without_on_event_forwards_no_kwarg():
    """兼容：无 on_event 时不向 _async_query 转发该 kwarg（旧桩签名可用）。"""
    b = ClaudeSDKBackend()
    seen: dict = {}

    async def fake_query(task, sid):  # 故意不含 **kw / on_event
        seen["args"] = (task, sid)
        return {
            "result_text": "done", "session_id": "s1", "usage": {},
            "cost": 0.0, "num_turns": 1, "actions": [],
        }

    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_async_query", side_effect=fake_query):
        result = b.spawn("兼容检查", timeout=10)
    assert result.exit_code == 0
    assert seen["args"] == ("兼容检查", None)


# ── [USER-PATCH: cc-sdk-selfheal-20260830] R1/R2/R3：进程内自愈（假异常注入，无真实 API）──

_GOOD_RESULT = {
    "result_text": "ok", "session_id": "s1", "usage": {},
    "cost": 0.0, "num_turns": 2, "actions": ["读 /tmp/x"],
    "is_error": False, "subtype": "success", "errors": [],
    "api_error_status": None, "stop_reason": None,
}


def _fake_success(api_error_status=None):
    """构造一次 query 的假返回（假 success 形态可带 api_error_status）。"""
    return {
        "result_text": "", "session_id": "s1", "usage": {},
        "cost": 0.0, "num_turns": 1, "actions": [],
        "is_error": False, "subtype": "success", "errors": [],
        "api_error_status": api_error_status, "stop_reason": None,
    }


def _seq_query(values):
    """按序列驱动 _async_query：BaseException → 抛出，dict → 返回。"""
    it = iter(values)

    async def _call(task, sid, **kw):
        v = next(it)
        if isinstance(v, BaseException):
            raise v
        return v

    return _call


# ── R1: 429 重试耗尽后 invalidate ──

def test_spawn_429_exhausted_invalidates_client(monkeypatch):
    """[USER-PATCH: cc-sdk-selfheal-20260830] R1: 429 ×3 耗尽 → 先 invalidate 再返回 failed。

    单 key 时代旧注释「429 不需要 invalidate」；双 key 时代常驻 client 持旧凭证，
    耗尽返回前必须失效，RetryProbeScheduler 延迟重派的新 spawn 才会重建 client
    读轮换后的新 key。退避参数不变（30/60/90s，此处 monkeypatch 假睡）。"""
    b = ClaudeSDKBackend()
    monkeypatch.setattr(b, "_rate_limit_sleep", lambda attempt: None)  # 不真睡

    boom = _seq_query([RuntimeError("HTTP 429 too many requests")] * 4)
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=boom) as mock_q:
        out = b.spawn("t", timeout=5)

    assert out.exit_code == -1
    assert "429" in (out.error or "")
    assert mock_q.call_count == 4  # 首次 + 3 次退避重试（阈值未改）
    mock_inv.assert_called_once()  # 耗尽出口 invalidate（退避重试期间不 invalidate）
    assert b._429_retry_count == 0  # 耗尽后计数归零（既有行为保持）


def test_spawn_429_retry_in_progress_does_not_invalidate(monkeypatch):
    """[USER-PATCH: cc-sdk-selfheal-20260830] R1 边界：429 未耗尽期间仍不 invalidate
    （连接活着，同 key 退避重试语义不变——只有耗尽出口新增 invalidate）。"""
    b = ClaudeSDKBackend()
    monkeypatch.setattr(b, "_rate_limit_sleep", lambda attempt: None)

    seq = _seq_query([
        RuntimeError("HTTP 429 too many requests"),  # attempt 0: 429 退避
        RuntimeError("HTTP 429 too many requests"),  # attempt 1: 429 退避
        RuntimeError("HTTP 429 too many requests"),  # attempt 2: 429 退避
        RuntimeError("HTTP 429 too many requests"),  # attempt 3: 耗尽
    ])
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=seq):
        out = b.spawn("t", timeout=5)

    assert out.exit_code == -1
    mock_inv.assert_called_once()  # 只有耗尽那一次；3 次退避期间零 invalidate


# ── R2: 401/auth 类错误（异常形态）──

def test_spawn_auth_error_exception_retries_once_then_success():
    """[USER-PATCH: cc-sdk-selfheal-20260830] R2: query 抛 401 → invalidate +
    进程内立即重试一次（新 client 读新 key）→ 成功返回。

    断言 _ensure_client 被调 2 次（spawn 头部 + auth 重连），证明重试走了
    invalidate→重建→新 attempt 的完整链路。"""
    b = ClaudeSDKBackend()
    seq = _seq_query([
        RuntimeError("HTTP 401 Unauthorized"),  # 旧 key 凭证失效
        dict(_GOOD_RESULT),                    # 新 key 成功
    ])
    with patch.object(b, "_ensure_client") as mock_ensure, \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=seq) as mock_q:
        out = b.spawn("t", timeout=5)

    assert out.exit_code == 0
    assert out.stdout == "ok"
    assert mock_q.call_count == 2       # 恰好重试一次
    assert mock_ensure.call_count == 2  # spawn 头部 + auth 重连重建
    mock_inv.assert_called_once()


def test_spawn_auth_error_exception_exhausted_returns_failed():
    """[USER-PATCH: cc-sdk-selfheal-20260830] R2: 恒 401 → 重试恰一次后返回
    failed（failoverd 层处理），不退避不无限重试。error 文本含 401 供上层
    归类（executor RetryPolicy 对非限流标记保持 failed 终态，不翻 retry_pending）。"""
    b = ClaudeSDKBackend()
    seq = _seq_query([RuntimeError("HTTP 401 Unauthorized")] * 5)
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=seq) as mock_q:
        out = b.spawn("t", timeout=5)

    assert out.exit_code == -1
    assert "401" in (out.error or "") and "auth" in (out.error or "")
    assert mock_q.call_count == 2   # 首次 + 立即重试 1 次，封顶
    assert mock_inv.call_count == 2  # 每次 401 都 invalidate（含最终失败出口）


def test_spawn_auth_403_exception_same_path():
    """[USER-PATCH: cc-sdk-selfheal-20260830] R2 口径: 403/forbidden 与 401 同路径
    （与 outcome.py _AUTH_FAILURE_STATUSES={401,403} 一致）。"""
    b = ClaudeSDKBackend()
    seq = _seq_query([RuntimeError("HTTP 403 Forbidden"), dict(_GOOD_RESULT)])
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=seq):
        out = b.spawn("t", timeout=5)

    assert out.exit_code == 0
    mock_inv.assert_called_once()


def test_spawn_auth_error_beats_reconnect_branch():
    """[USER-PATCH: cc-sdk-selfheal-20260830] R2 顺序保障：401 以 RuntimeError
    形态抛出时必须走 auth 分支而非 _is_reconnectable（RuntimeError 也匹配
    reconnectable，若被截走会受 attempt==0 限制且语义错位）。

    两次 401 都被 auth 分支消费（第 2 次返回 failed），证明没有掉进
    reconnect/兜底分支（它们的 error 文案不同）。"""
    b = ClaudeSDKBackend()
    seq = _seq_query([RuntimeError("HTTP 401 Unauthorized")] * 3)
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client"), \
         patch.object(b, "_async_query", side_effect=seq) as mock_q:
        out = b.spawn("t", timeout=5)

    assert out.exit_code == -1
    assert "auth 错误" in (out.error or "")  # auth 分支的文案，非 reconnect/兜底
    assert mock_q.call_count == 2


# ── R2: 401/auth 类错误（result 形态：api_error_status 假 success）──

@pytest.mark.parametrize("status", [401, 403])
def test_spawn_auth_status_in_result_retries_once_then_success(status):
    """[USER-PATCH: cc-sdk-selfheal-20260830] R2: ResultMessage 带
    api_error_status=401/403 的假 success → invalidate + 立即重试一次 → 成功。"""
    b = ClaudeSDKBackend()
    seq = _seq_query([
        _fake_success(api_error_status=status),
        dict(_GOOD_RESULT),
    ])
    with patch.object(b, "_ensure_client") as mock_ensure, \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=seq) as mock_q:
        out = b.spawn("t", timeout=5)

    assert out.exit_code == 0
    assert mock_q.call_count == 2
    assert mock_ensure.call_count == 2
    mock_inv.assert_called_once()


@pytest.mark.parametrize("status", [401, 403])
def test_spawn_auth_status_in_result_exhausted_returns_failed(status):
    """[USER-PATCH: cc-sdk-selfheal-20260830] R2: 恒 api_error_status=401/403 →
    重试一次后返回 failed，error 含状态码；不再落进空返回 3 次重试
    （此前 401 假 success 会被 _is_empty_success 误吞）。"""
    b = ClaudeSDKBackend()
    seq = _seq_query([_fake_success(api_error_status=status)] * 5)
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=seq) as mock_q:
        out = b.spawn("t", timeout=5)

    assert out.exit_code == -1
    assert str(status) in (out.error or "")
    assert mock_q.call_count == 2  # 恰一次重试（不是空返回路径的 4 次）
    assert mock_inv.call_count == 2


# ── R2: 识别函数单元口径 ──

def test_is_auth_error_markers():
    """[USER-PATCH: cc-sdk-selfheal-20260830] R2 单元口径：auth 标记命中/不误伤。"""
    f = ClaudeSDKBackend._is_auth_error
    assert f(RuntimeError("HTTP 401 Unauthorized"))
    assert f(RuntimeError("HTTP 403 Forbidden"))
    assert f(RuntimeError("invalid api key provided"))
    assert f(RuntimeError("authentication failed"))
    assert not f(RuntimeError("HTTP 429 too many requests"))  # 限流不是 auth
    assert not f(ValueError("bad argument"))
    assert not f(RuntimeError("connection reset by peer"))


def test_auth_error_status_only_401_403():
    """[USER-PATCH: cc-sdk-selfheal-20260830] R2 单元口径：result 形态只认
    api_error_status ∈ {401,403}（与 classify_outcome 规则1同源）。"""
    f = ClaudeSDKBackend._auth_error_status
    assert f(_fake_success(api_error_status=401)) == 401
    assert f(_fake_success(api_error_status=403)) == 403
    assert f(_fake_success(api_error_status=400)) is None   # 400=模型不兼容，非 auth
    assert f(_fake_success(api_error_status=None)) is None
    assert f(_fake_success(api_error_status=200)) is None


# ── R3: 失败出口统一 invalidate 审查 ──

def test_spawn_empty_success_exhausted_invalidates_client():
    """[USER-PATCH: cc-sdk-selfheal-20260830] R3: 空返回 3 次耗尽的假成功出口
    必须 invalidate（此前是 attempt 循环唯一漏 invalidate 的失败出口——空壳响应
    说明 client 状态不可信）。

    attempt 0/1/2 各 invalidate+重连，attempt 3 空返回 → 耗尽出口再 invalidate
    后返回 failed：共 4 次。"""
    b = ClaudeSDKBackend()
    seq = _seq_query([_fake_success()] * 4)
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=seq) as mock_q:
        out = b.spawn("t", timeout=5)

    assert out.exit_code == -1
    assert "空返回" in (out.error or "")
    assert mock_q.call_count == 4
    assert mock_inv.call_count == 4  # 3 次重试各 1 次 + 耗尽出口 1 次


def test_spawn_non_reconnectable_error_invalidates_client():
    """[USER-PATCH: cc-sdk-selfheal-20260830] R3 审查: 兜底异常出口 invalidate
    （既有行为，此处显式断言封住回归）。"""
    b = ClaudeSDKBackend()
    seq = _seq_query([ValueError("bad")])
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=seq):
        out = b.spawn("t", timeout=5)

    assert out.exit_code == -1
    assert "query 失败" in (out.error or "")
    mock_inv.assert_called_once()


def test_spawn_auth_reconnect_failure_returns_error():
    """[USER-PATCH: cc-sdk-selfheal-20260830] R3 审查: auth 分支重建 client 失败
    的出口——client 已在分支头 invalidate，返回明确错误，不抛异常。"""
    b = ClaudeSDKBackend()
    seq = _seq_query([RuntimeError("HTTP 401 Unauthorized")])
    with patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=seq), \
         patch.object(b, "_ensure_client",
                      side_effect=[None, ConnectionError("cannot reconnect")]):
        out = b.spawn("t", timeout=5)

    assert out.exit_code == -1
    assert "auth 重连失败" in (out.error or "")
    mock_inv.assert_called_once()  # 失败出口前已 invalidate
