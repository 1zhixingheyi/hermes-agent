"""[USER-PATCH: cc-code-query-backend-20260707] ClaudeCodeBackend 测试（query() 无状态模式）。

测试策略（参考 test_claude_sdk.py）：
- 工具校验 / options 构建 / 消息收集 用真实测试 + mock（不需要真实 CC 连接）
- _async_query 用 mock query() async generator
- spawn 错误处理（timeout / forbidden tool / bad workdir / query 失败）
- 一次真实 E2E（test_spawn_real_ok，需要网络 + API，默认不跑）
"""

import asyncio

import pytest
from unittest.mock import MagicMock, patch, AsyncMock

from cli_agents.backends import claude_code as cc
from cli_agents.backends.claude_code import ClaudeCodeBackend


# ── backend_name / 构造 ──────────────────────────────────

def test_backend_name():
    assert ClaudeCodeBackend().backend_name == "claude_code"


def test_construct_accepts_legacy_kwargs():
    """backend_factory 仍传 default_allowed_tools / default_max_turns，构造不能炸。"""
    b = ClaudeCodeBackend(
        default_allowed_tools=["Read"], default_max_turns=20, default_max_budget_usd=1.0,
    )
    assert b.backend_name == "claude_code"


# ── _normalize_tools（新语义：None→None，不再回退默认）───

def test_normalize_tools_none_returns_none():
    """[USER-PATCH] None → None（让 settings.json 控制，不再回退硬编码白名单）。"""
    assert ClaudeCodeBackend()._normalize_tools(None) is None


def test_normalize_tools_strips_empties():
    assert ClaudeCodeBackend()._normalize_tools(["Read", " Grep ", ""]) == ["Read", "Grep"]


def test_normalize_tools_rejects_bash_star():
    with pytest.raises(ValueError, match="Bash"):
        ClaudeCodeBackend()._normalize_tools(["Read", "Bash(*)"])


def test_normalize_tools_explicit_list_kept():
    assert ClaudeCodeBackend()._normalize_tools(["Read", "Edit"]) == ["Read", "Edit"]


def test_normalize_tools_empty_list_returns_empty():
    """显式空列表 → 空 list（合法的"不允许任何工具"显式选择）。"""
    assert ClaudeCodeBackend()._normalize_tools([]) == []


# ── _build_options：settings.json 控制语义 ───────────────

def test_build_options_minimal_only_cwd_and_debug(monkeypatch):
    """默认（全 None）→ 只设 cwd + extra_args(debug-file)，不设 allowed_tools/permission/限额。"""
    captured = {}

    def fake_options(**kw):
        captured["kw"] = kw
        return MagicMock(name="opts")

    monkeypatch.setattr("claude_agent_sdk.ClaudeAgentOptions", fake_options)
    # MCP 注入 fail-open：patch 掉避免依赖
    monkeypatch.setattr(
        "cli_agents.backends.sdk_mcp_tools.create_hermes_mcp_server",
        lambda: MagicMock(name="mcp"),
    )

    ClaudeCodeBackend()._build_options(
        cwd="/tmp/x", debug_path="/tmp/x/cc.log", session_id=None,
        allowed_tools=None, max_turns=None, max_budget_usd=None, model=None,
    )
    kw = captured["kw"]
    assert kw["cwd"] == "/tmp/x"
    assert kw["extra_args"] == {"debug-file": "/tmp/x/cc.log"}
    # 默认不设这些
    assert "allowed_tools" not in kw
    assert "permission_mode" not in kw
    assert "max_turns" not in kw
    assert "max_budget_usd" not in kw
    assert "model" not in kw
    assert "resume" not in kw
    # MCP 注入了
    assert "mcp_servers" in kw


def test_build_options_explicit_overrides(monkeypatch):
    """显式传参才覆盖 options。"""
    captured = {}

    def fake_options(**kw):
        captured["kw"] = kw
        return MagicMock(name="opts")

    monkeypatch.setattr("claude_agent_sdk.ClaudeAgentOptions", fake_options)
    monkeypatch.setattr(
        "cli_agents.backends.sdk_mcp_tools.create_hermes_mcp_server",
        lambda: MagicMock(name="mcp"),
    )

    ClaudeCodeBackend()._build_options(
        cwd="/tmp/y", debug_path="/tmp/y/cc.log", session_id="sid-1",
        allowed_tools=["Read", "Grep"], max_turns=5, max_budget_usd=0.5, model="glm-5.2",
    )
    kw = captured["kw"]
    assert kw["allowed_tools"] == ["Read", "Grep"]
    assert kw["max_turns"] == 5
    assert kw["max_budget_usd"] == 0.5
    assert kw["model"] == "glm-5.2"
    assert kw["resume"] == "sid-1"
    # permission_mode 始终不硬编码
    assert "permission_mode" not in kw


def test_build_options_mcp_injection_fail_open(monkeypatch, caplog):
    """MCP 注入失败 → fail-open，只 warning，options 仍构建（无 mcp_servers）。"""
    captured = {}

    def fake_options(**kw):
        captured["kw"] = kw
        return MagicMock(name="opts")

    monkeypatch.setattr("claude_agent_sdk.ClaudeAgentOptions", fake_options)

    def boom():
        raise RuntimeError("mcp down")

    monkeypatch.setattr(
        "cli_agents.backends.sdk_mcp_tools.create_hermes_mcp_server", boom,
    )

    with caplog.at_level("WARNING"):
        opts = ClaudeCodeBackend()._build_options(
            cwd="/tmp/z", debug_path="/tmp/z/cc.log", session_id=None,
            allowed_tools=None, max_turns=None, max_budget_usd=None, model=None,
        )
    assert opts is not None  # 没炸
    assert "mcp_servers" not in captured["kw"]  # 注入失败没设
    assert any("MCP" in r.message for r in caplog.records)


# ── _async_query：消息收集 ───────────────────────────────

def _make_msg(**kw):
    """构造一个带指定属性的假消息对象。"""
    m = MagicMock()
    for k, v in kw.items():
        if v is None:
            # MagicMock 默认 hasattr 都 True；用 spec 风格剔除 None 字段
            del_attr(m, k)
        else:
            setattr(m, k, v)
    return m


def del_attr(mock, name):
    try:
        del mock.name
    except Exception:  # noqa: BLE001
        pass


def test_async_query_collects_result_and_usage(monkeypatch):
    """ResultMessage 字段被正确收集。"""
    b = ClaudeCodeBackend()

    result_msg = MagicMock()
    result_msg.result = "DONE"
    result_msg.session_id = "sid-9"
    result_msg.usage = {"input_tokens": 100, "output_tokens": 5, "cache_read_input_tokens": 10}
    result_msg.total_cost_usd = 0.2
    result_msg.num_turns = 3
    result_msg.is_error = False
    result_msg.subtype = "success"
    result_msg.errors = []
    result_msg.api_error_status = None
    result_msg.stop_reason = "end_turn"
    result_msg.content = None  # ResultMessage 无 content

    async def fake_query(*, prompt, options):
        yield result_msg

    monkeypatch.setattr("claude_agent_sdk.query", fake_query)

    out = asyncio.run(b._async_query("task", options=MagicMock()))
    assert out["result_text"] == "DONE"
    assert out["session_id"] == "sid-9"
    assert out["cost"] == 0.2
    assert out["num_turns"] == 3
    assert out["usage"]["input_tokens"] == 100
    assert out["subtype"] == "success"
    assert out["is_error"] is False


def test_async_query_falls_back_to_assistant_text(monkeypatch):
    """ResultMessage.result 为空时，用 AssistantMessage 的 TextBlock 兜底。"""
    b = ClaudeCodeBackend()

    assistant_msg = MagicMock()
    assistant_msg.content = [{"type": "text", "text": "助手正文"}]
    assistant_msg.result = ""
    assistant_msg.session_id = ""
    assistant_msg.usage = None
    assistant_msg.total_cost_usd = None
    assistant_msg.num_turns = None
    assistant_msg.is_error = None
    assistant_msg.subtype = None
    assistant_msg.errors = None
    assistant_msg.api_error_status = None
    assistant_msg.stop_reason = None

    result_msg = MagicMock()
    result_msg.result = ""
    result_msg.session_id = "sid-1"
    result_msg.usage = {}
    result_msg.total_cost_usd = 0.0
    result_msg.num_turns = 1
    result_msg.is_error = False
    result_msg.subtype = "success"
    result_msg.errors = []
    result_msg.api_error_status = None
    result_msg.stop_reason = None
    result_msg.content = None

    async def fake_query(*, prompt, options):
        yield assistant_msg
        yield result_msg

    monkeypatch.setattr("claude_agent_sdk.query", fake_query)
    out = asyncio.run(b._async_query("task", options=MagicMock()))
    assert out["result_text"] == "助手正文"
    assert out["session_id"] == "sid-1"


# ── _extract_actions / _extract_text_blocks ──────────────

def test_extract_actions_from_dict_blocks():
    msg = MagicMock()
    msg.content = [
        {"type": "tool_use", "name": "Read", "input": {"file_path": "/a/b.py"}},
        {"type": "tool_use", "name": "Write", "input": {"file_path": "/a/c.py"}},
        {"type": "tool_use", "name": "Edit", "input": {"file_path": "/a/d.py"}},
        {"type": "tool_use", "name": "Bash", "input": {"command": "pytest -x"}},
        {"type": "tool_use", "name": "Grep", "input": {"pattern": "foo"}},
        {"type": "tool_use", "name": "WebSearch", "input": {}},
        {"type": "text", "text": "忽略非 tool_use"},
    ]
    actions = ClaudeCodeBackend._extract_actions(msg)
    assert actions[0] == "读 /a/b.py"
    assert actions[1] == "写 /a/c.py"
    assert actions[2] == "改 /a/d.py"
    assert actions[3].startswith("跑: pytest")
    assert actions[4] == '搜 "foo"'
    assert actions[5] == "WebSearch"
    assert len(actions) == 6


def test_extract_actions_object_blocks():
    from collections import namedtuple
    Block = namedtuple("Block", ["type", "name", "input"])
    msg = MagicMock()
    msg.content = [
        Block("tool_use", "Write", {"file_path": "/x"}),
        Block("tool_use", "Glob", {"glob": "*.md"}),
        Block("text", "thinking", {}),
    ]
    assert ClaudeCodeBackend._extract_actions(msg) == ["写 /x", '搜 "*.md"']


def test_extract_actions_empty_when_no_content():
    msg = MagicMock()
    msg.content = None
    assert ClaudeCodeBackend._extract_actions(msg) == []


def test_extract_text_blocks():
    msg = MagicMock()
    msg.content = [
        {"type": "text", "text": "hello"},
        {"type": "text", "text": "   "},  # 空白被过滤
        {"type": "tool_use", "name": "Read"},
    ]
    assert ClaudeCodeBackend._extract_text_blocks(msg) == ["hello"]


# ── spawn 错误处理 ───────────────────────────────────────

def test_spawn_forbidden_tool_returns_error():
    """显式传 Bash(*) → 返回 error（不抛）。"""
    out = ClaudeCodeBackend().spawn("hi", allowed_tools=["Bash(*)"], timeout=5)
    assert out.exit_code == -1
    assert "Bash" in (out.error or "")


def test_spawn_invalid_workdir_returns_error(tmp_path):
    """workdir 不存在 → 早失败，避免 query() 连到错误目录。"""
    missing = tmp_path / "missing-dir"
    out = ClaudeCodeBackend().spawn("hi", workdir=str(missing), timeout=5)
    assert out.exit_code == -1
    assert "workdir 不存在" in (out.error or "")


def _swallow_run_async(exc):
    """返回一个 _run_async 替身：关闭未 await 的 coroutine 后抛 exc（避免 never-awaited 警告）。"""

    def _fake(coro, timeout=None):
        close = getattr(coro, "close", None)
        if callable(close):
            try:
                close()
            except Exception:  # noqa: BLE001
                pass
        raise exc

    return _fake


def test_spawn_timeout():
    """query 超时 → 返回 timeout error。"""
    b = ClaudeCodeBackend()
    with patch.object(b, "_run_async", side_effect=_swallow_run_async(asyncio.TimeoutError())):
        out = b.spawn("hi", timeout=1)
    assert out.exit_code == -1
    assert "timeout" in (out.error or "").lower()


def test_spawn_query_failure_returns_error():
    """query 抛异常 → 返回 query 失败 error（不抛）。"""
    b = ClaudeCodeBackend()
    with patch.object(b, "_run_async", side_effect=_swallow_run_async(RuntimeError("cc boom"))):
        out = b.spawn("hi", timeout=5)
    assert out.exit_code == -1
    assert "query 失败" in (out.error or "")


# ── spawn 正常流程（mock query）──────────────────────────

def test_spawn_success_builds_artifacts(monkeypatch, tmp_path):
    """query 成功 → SpawnOutput 带 session_id/cost/tokens/actions/cc_debug_log artifacts。"""
    b = ClaudeCodeBackend()

    async def fake_async_query(prompt, options):
        return {
            "result_text": "OK", "session_id": "sid-77", "usage": {},
            "cost": 0.1, "num_turns": 2, "actions": ["读 /a"],
            "is_error": False, "subtype": "success", "errors": [],
            "api_error_status": None, "stop_reason": "end_turn",
        }

    monkeypatch.setattr(b, "_async_query", fake_async_query)
    monkeypatch.setattr(
        "cli_agents.backends.sdk_mcp_tools.create_hermes_mcp_server",
        lambda: MagicMock(name="mcp"),
    )

    out = b.spawn("做点什么", workdir=str(tmp_path), timeout=10)
    assert out.exit_code == 0
    assert out.stdout == "OK"
    types = [a.get("type") for a in out.artifacts if isinstance(a, dict)]
    assert "cc_query_result" in types
    assert "pid" in types  # backend 标识（pid=None）
    assert "cost" in types
    assert "trace" in types
    assert "actions" in types
    assert "cc_debug_log" in types
    # session_id 可被 executor 提取
    assert any(a.get("session_id") == "sid-77" for a in out.artifacts)
    # [USER-PATCH: cc-debug-unified-dir-20260812] 安全路径策略：debug 日志统一存
    # HERMES_HOME/backups/cc_debug/，不散落 workdir（防敏感日志被误提交进项目仓库）。
    # 测试对齐该策略：断言 path 指向统一目录 + 文件名符合 claude_code 前缀。
    debug = [a for a in out.artifacts if a.get("type") == "cc_debug_log"][0]
    from hermes_constants import get_hermes_home
    cc_debug_dir = get_hermes_home() / "backups" / "cc_debug"
    assert str(cc_debug_dir) in debug["path"]
    assert "cc_debug_claude_code_" in debug["path"]


@pytest.mark.parametrize("stop_reason", ["max_tokens", "error"])
def test_spawn_treats_non_success_stop_reason_as_failure(monkeypatch, tmp_path, stop_reason):
    b = ClaudeCodeBackend()

    async def fake_async_query(prompt, options):
        return {
            "result_text": "partial", "session_id": "s1", "usage": {},
            "cost": 0.0, "num_turns": 1, "actions": [],
            "is_error": False, "subtype": "success", "errors": [],
            "api_error_status": None, "stop_reason": stop_reason,
        }

    monkeypatch.setattr(b, "_async_query", fake_async_query)
    monkeypatch.setattr(
        "cli_agents.backends.sdk_mcp_tools.create_hermes_mcp_server",
        lambda: MagicMock(name="mcp"),
    )
    out = b.spawn("做点什么", workdir=str(tmp_path), timeout=10)
    assert out.exit_code == 1
    assert f"stop_reason={stop_reason}" in out.stderr


def test_spawn_actions_but_empty_text_marks_failure(monkeypatch, tmp_path):
    """防御兜底：跑了工具但正文为空 → 判失败。"""
    b = ClaudeCodeBackend()

    async def fake_async_query(prompt, options):
        return {
            "result_text": "", "session_id": "s1", "usage": {},
            "cost": 0.0, "num_turns": 1, "actions": ["读 /a", "改 /b"],
            "is_error": False, "subtype": "success", "errors": [],
            "api_error_status": None, "stop_reason": None,
        }

    monkeypatch.setattr(b, "_async_query", fake_async_query)
    monkeypatch.setattr(
        "cli_agents.backends.sdk_mcp_tools.create_hermes_mcp_server",
        lambda: MagicMock(name="mcp"),
    )
    out = b.spawn("做点什么", workdir=str(tmp_path), timeout=10)
    assert out.exit_code == 1
    assert "正文回传失败" in (out.error or "")


# ── close ────────────────────────────────────────────────

def test_close_stops_loop():
    b = ClaudeCodeBackend()
    _ = b._get_loop()  # 触发创建
    loop = b._loop
    assert loop is not None and not loop.is_closed()
    b.close()
    assert b._loop is None


# ── 真实 E2E（需要网络 + API，默认不跑）─────────────────

@pytest.mark.requires_claude_code
def test_spawn_real_ok():
    """真实调用 CC query()，验证端到端连通性 + settings.json 配置继承。"""
    out = ClaudeCodeBackend().spawn(
        "reply with exactly: OK",
        max_turns=1, timeout=120,
    )
    assert out.exit_code == 0
    assert "OK" in out.stdout
    assert any(a.get("type") == "cc_query_result" for a in out.artifacts)
