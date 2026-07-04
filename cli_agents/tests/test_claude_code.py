"""Task 3+6 测试：ClaudeCodeBackend（搬+加固 + Popen pid artifact + timeout kill）。"""

import json
import subprocess
from unittest.mock import MagicMock, patch

import pytest

from cli_agents.backends import claude_code as cc
from cli_agents.backends.claude_code import ClaudeCodeBackend


# ── 加固1：binary 查找带 .exe ──────────────────────────────
def test_find_binary_prefers_claude_over_exe():
    with patch("shutil.which", side_effect=lambda x: f"/usr/bin/{x}" if x else None):
        assert cc._find_claude_binary() == "/usr/bin/claude.exe"


def test_find_binary_fallback_to_local_programs():
    with patch("shutil.which", return_value=None), patch("os.access", return_value=True):
        assert "Local/Programs/ClaudeCode/claude.exe" in cc._find_claude_binary()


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


def test_build_command_verbose_and_debug_file():
    b = ClaudeCodeBackend()
    cmd = b._build_command(
        task="x", allowed_tools=("Read",), max_turns=1, max_budget_usd=0.5,
        verbose=True, debug_file="/tmp/cc.log",
    )
    assert "--verbose" in cmd
    assert "--debug-file" in cmd


# ── 安全护栏 ──────────────────────────────────────────────
def test_normalize_tools_rejects_bash_star():
    with pytest.raises(ValueError):
        ClaudeCodeBackend()._normalize_tools(["Bash(*)"])


def test_normalize_tools_strips_empties():
    assert ClaudeCodeBackend()._normalize_tools(["Read", " Grep ", ""]) == ("Read", "Grep")


def test_normalize_tools_none_returns_default():
    assert ClaudeCodeBackend()._normalize_tools(None) == cc._DEFAULT_ALLOWED_TOOLS


# ── _parse_output 黄金样本 ────────────────────────────────
def test_parse_output_success_with_tokens():
    raw = json.dumps({
        "type": "result", "subtype": "success", "result": "OK",
        "session_id": "s1", "total_cost_usd": 0.2, "num_turns": 2,
        "usage": {"input_tokens": 100, "output_tokens": 5, "cache_read_input_tokens": 10},
    })
    out = ClaudeCodeBackend()._parse_output("r1", raw, "", 0)
    assert out.exit_code == 0 and out.stdout == "OK"
    assert any(a.get("type") == "cost" for a in out.artifacts)
    tokens = [a for a in out.artifacts if a.get("type") == "tokens"]
    assert tokens and tokens[0]["input"] == 100


def test_parse_output_list_takes_last_result():
    raw = json.dumps([
        {"type": "assistant", "subtype": "success", "result": "mid"},
        {"type": "result", "subtype": "success", "result": "final", "session_id": "s2"},
    ])
    assert ClaudeCodeBackend()._parse_output("r2", raw, "", 0).stdout == "final"


def test_parse_output_budget_exceeded_sets_error():
    raw = json.dumps({"type": "result", "subtype": "budget_exceeded", "result": "x", "total_cost_usd": 2.0})
    out = ClaudeCodeBackend()._parse_output("r3", raw, "", 1)
    assert out.exit_code == 1 and out.error and "budget" in out.error


def test_parse_output_invalid_json():
    out = ClaudeCodeBackend()._parse_output("r4", "not json {{{", "stderr", 1)
    assert out.exit_code == -1 and out.error


def test_parse_output_nonzero_no_stdout():
    out = ClaudeCodeBackend()._parse_output("r5", "", "boom", 2)
    assert out.exit_code == 2 and "code 2" in (out.error or "")


def test_parse_output_modelusage_aggregation():
    raw = json.dumps({
        "type": "result", "subtype": "success", "result": "ok",
        "usage": {"input_tokens": 0},
        "modelUsage": {"glm-5.2": {"inputTokens": 43157, "outputTokens": 3, "cacheReadInputTokens": 128}},
    })
    out = ClaudeCodeBackend()._parse_output("r6", raw, "", 0)
    tokens = [a for a in out.artifacts if a.get("type") == "tokens"][0]
    assert tokens["input"] == 43157 and tokens["cache_read"] == 128


# ── 加固5：Popen pid artifact + timeout kill ──────────────
def test_spawn_returns_pid_artifact(monkeypatch):
    """spawn 把 Popen 的 pid 写入 artifacts[0]（供 executor 存 repo + reaper）。"""
    fake_proc = MagicMock()
    fake_proc.pid = 4242
    fake_proc.communicate.return_value = (
        '{"type":"result","subtype":"success","result":"OK"}', "",
    )
    fake_proc.returncode = 0
    monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: fake_proc)
    out = ClaudeCodeBackend().spawn("hi", allowed_tools=["Read"], timeout=10)
    assert out.exit_code == 0
    pids = [a for a in out.artifacts if a.get("type") == "pid"]
    assert pids and pids[0]["pid"] == 4242


def test_spawn_timeout_kills_tree_and_marks_error(monkeypatch):
    """超时→kill_process_tree 被调→error 含 timeout。"""
    fake_proc = MagicMock()
    fake_proc.pid = 9999
    fake_proc.communicate.side_effect = [
        subprocess.TimeoutExpired(cmd="claude", timeout=1),
        ("", ""),
    ]
    fake_proc.returncode = -1
    monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: fake_proc)
    killed = []
    monkeypatch.setattr(cc, "kill_process_tree", lambda pid: killed.append(pid))
    out = ClaudeCodeBackend().spawn("hi", allowed_tools=["Read"], timeout=1)
    assert out.exit_code == -1
    assert out.error and "timeout" in out.error
    assert killed == [9999]


def test_spawn_file_not_found(monkeypatch):
    """claude.exe 不存在→FileNotFoundError→友好错误（不抛）。"""
    def _boom(*a, **kw):
        raise FileNotFoundError("no claude")
    monkeypatch.setattr(subprocess, "Popen", _boom)
    out = ClaudeCodeBackend(claude_path="/no/such/claude").spawn("hi", timeout=5)
    assert out.exit_code == -1 and "not found" in (out.error or "")


# ── 真实 spawn（默认不跑）─────────────────────────────────
@pytest.mark.requires_claude_code
def test_spawn_real_ok():
    out = ClaudeCodeBackend().spawn(
        "reply with exactly: OK",
        allowed_tools=["Read"], max_turns=1, max_budget_usd=1.0, timeout=120,
    )
    assert out.exit_code == 0
    assert "OK" in out.stdout
    assert any(a.get("type") == "cost" for a in out.artifacts)
    assert any(a.get("type") == "pid" for a in out.artifacts)
