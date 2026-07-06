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

        async def query(self, task):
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

        async def query(self, task):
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
