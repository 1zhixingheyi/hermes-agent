"""Task 3 测试：ClaudeCodeBackend（搬 + 加固 4 处 + token artifact）。"""

import json
from unittest.mock import patch

import pytest

from cli_agents.backends import claude_code as cc
from cli_agents.backends.claude_code import ClaudeCodeBackend


# ── 加固1：binary 查找带 .exe ──────────────────────────────
def test_find_binary_prefers_exe_suffix():
    with patch("shutil.which", side_effect=lambda x: f"/usr/bin/{x}" if x else None):
        path = cc._find_claude_binary()
    assert path == "/usr/bin/claude.exe"


def test_find_binary_fallback_to_local_programs():
    with patch("shutil.which", return_value=None), patch("os.access", return_value=True):
        path = cc._find_claude_binary()
    assert "Local/Programs/ClaudeCode/claude.exe" in path


def test_find_binary_final_fallback_literal():
    with patch("shutil.which", return_value=None), patch("os.access", return_value=False):
        assert cc._find_claude_binary() == "claude.exe"


# ── 加固3：_build_command 不传 --model ─────────────────────
def test_build_command_no_model_flag():
    b = ClaudeCodeBackend()
    cmd = b._build_command(task="hi", allowed_tools=("Read", "Grep"), max_turns=5, max_budget_usd=1.0)
    assert "--model" not in cmd
    assert "-p" in cmd and "hi" in cmd
    assert "--output-format" in cmd and "json" in cmd
    assert "--allowedTools" in cmd
    assert "--permission-mode" in cmd and "default" in cmd
    assert "--max-turns" in cmd and "5" in cmd
    assert "--max-budget-usd" in cmd


def test_build_command_verbose_and_debug_file():
    b = ClaudeCodeBackend()
    cmd = b._build_command(
        task="x", allowed_tools=("Read",), max_turns=1, max_budget_usd=0.5,
        verbose=True, debug_file="/tmp/cc.log",
    )
    assert "--verbose" in cmd
    assert "--debug-file" in cmd and "/tmp/cc.log" in cmd


# ── 安全护栏：_normalize_tools ─────────────────────────────
def test_normalize_tools_rejects_bash_star():
    b = ClaudeCodeBackend()
    with pytest.raises(ValueError):
        b._normalize_tools(["Bash(*)"])


def test_normalize_tools_strips_empties():
    b = ClaudeCodeBackend()
    out = b._normalize_tools(["Read", " Grep ", ""])
    assert out == ("Read", "Grep")


def test_normalize_tools_none_returns_default():
    b = ClaudeCodeBackend()
    assert b._normalize_tools(None) == cc._DEFAULT_ALLOWED_TOOLS


# ── _parse_output 黄金样本 ────────────────────────────────
def test_parse_output_success_with_tokens():
    b = ClaudeCodeBackend()
    raw = json.dumps({
        "type": "result", "subtype": "success", "result": "OK",
        "session_id": "s1", "total_cost_usd": 0.2, "num_turns": 2,
        "usage": {"input_tokens": 100, "output_tokens": 5, "cache_read_input_tokens": 10},
    })
    out = b._parse_output("r1", raw, "", 0)
    assert out.exit_code == 0
    assert out.stdout == "OK"
    assert any(a.get("type") == "cost" for a in out.artifacts)
    tokens = [a for a in out.artifacts if a.get("type") == "tokens"]
    assert tokens and tokens[0]["input"] == 100 and tokens[0]["cache_read"] == 10


def test_parse_output_list_takes_last_result():
    b = ClaudeCodeBackend()
    raw = json.dumps([
        {"type": "assistant", "subtype": "success", "result": "intermediate"},
        {"type": "result", "subtype": "success", "result": "final", "session_id": "s2"},
    ])
    out = b._parse_output("r2", raw, "", 0)
    assert out.stdout == "final"


def test_parse_output_budget_exceeded_sets_error():
    b = ClaudeCodeBackend()
    raw = json.dumps({
        "type": "result", "subtype": "budget_exceeded",
        "result": "x", "total_cost_usd": 2.0,
    })
    out = b._parse_output("r3", raw, "", 1)
    assert out.exit_code == 1
    assert out.error is not None and "budget" in out.error


def test_parse_output_invalid_json():
    b = ClaudeCodeBackend()
    out = b._parse_output("r4", "not json {{{", "stderr", 1)
    assert out.exit_code == -1
    assert out.error is not None


def test_parse_output_nonzero_no_stdout():
    b = ClaudeCodeBackend()
    out = b._parse_output("r5", "", "boom", 2)
    assert out.exit_code == 2
    assert "code 2" in (out.error or "")


def test_parse_output_modelusage_aggregation():
    """实测 trace 格式：modelUsage.glm-5.2.inputTokens。"""
    b = ClaudeCodeBackend()
    raw = json.dumps({
        "type": "result", "subtype": "success", "result": "ok",
        "usage": {"input_tokens": 0},
        "modelUsage": {"glm-5.2": {"inputTokens": 43157, "outputTokens": 3, "cacheReadInputTokens": 128}},
    })
    out = b._parse_output("r6", raw, "", 0)
    tokens = [a for a in out.artifacts if a.get("type") == "tokens"][0]
    assert tokens["input"] == 43157
    assert tokens["cache_read"] == 128


# ── 真实 spawn（默认不跑，需 -m requires_claude_code）─────
@pytest.mark.requires_claude_code
def test_spawn_real_ok():
    out = ClaudeCodeBackend().spawn(
        "reply with exactly: OK",
        allowed_tools=["Read"], max_turns=1, max_budget_usd=1.0, timeout=120,
    )
    assert out.exit_code == 0
    assert "OK" in out.stdout
    assert any(a.get("type") == "cost" for a in out.artifacts)
