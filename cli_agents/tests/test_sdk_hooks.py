"""[USER-PATCH: sdk-hooks-20260709] SDK Hooks 测试（O2/O3/O4）。

测试策略：
- 语法检查（O2）：写正确/错误文件 → 校验 _run_syntax_check + hook 返回
- Bash 拦截（O3）：危险命令 → deny；安全命令 → {}；/tmp/ 放宽
- Stop（O4）：首次 → block+reason；stop_hook_active → {}
- build_sdk_hooks 返回 3 个事件类型
- 所有 hook 回调非阻塞（异常 → {}）
"""

import asyncio

import pytest

from cli_agents.backends.sdk_hooks import (
    build_sdk_hooks,
    post_tool_use_syntax_check,
    pre_tool_use_bash_guard,
    stop_delivery_check,
    _is_dangerous_command,
    _run_syntax_check,
)


# ── build_sdk_hooks ──────────────────────────────────────

def test_build_sdk_hooks_returns_three_events():
    hooks = build_sdk_hooks()
    assert set(hooks.keys()) == {"PreToolUse", "PostToolUse", "Stop"}
    assert len(hooks["PreToolUse"]) == 1
    assert len(hooks["PostToolUse"]) == 1
    assert len(hooks["Stop"]) == 1


def test_build_sdk_hooks_matchers():
    hooks = build_sdk_hooks()
    assert hooks["PreToolUse"][0].matcher == "Bash"
    assert hooks["PostToolUse"][0].matcher == "Write|Edit"
    assert hooks["Stop"][0].matcher is None  # Stop 匹配全部


# ── O2: 语法检查 ─────────────────────────────────────────

def test_run_syntax_check_valid_python(tmp_path):
    f = tmp_path / "ok.py"
    f.write_text("x = 1\n", encoding="utf-8")
    ok, err = _run_syntax_check(str(f))
    assert ok is True
    assert err == ""


def test_run_syntax_check_invalid_python(tmp_path):
    f = tmp_path / "bad.py"
    f.write_text("def (\n", encoding="utf-8")
    ok, err = _run_syntax_check(str(f))
    assert ok is False
    assert "SyntaxError" in err or "Error" in err


def test_run_syntax_check_valid_json(tmp_path):
    f = tmp_path / "ok.json"
    f.write_text('{"a": 1}', encoding="utf-8")
    assert _run_syntax_check(str(f)) == (True, "")


def test_run_syntax_check_invalid_json(tmp_path):
    f = tmp_path / "bad.json"
    f.write_text('{not valid', encoding="utf-8")
    ok, _ = _run_syntax_check(str(f))
    assert ok is False


def test_run_syntax_check_unknown_ext_passes(tmp_path):
    f = tmp_path / "readme.md"
    f.write_text("# hi", encoding="utf-8")
    assert _run_syntax_check(str(f)) == (True, "")


@pytest.mark.skipif(
    True,  # yaml 依赖 PyYAML；没装时检查器 FileNotFoundError → 放行。此处不强制。
    reason="仅在装了 PyYAML 时才有意义；_run_syntax_check 对缺失检查器 fail-open",
)
def test_run_syntax_check_yaml_placeholder():
    pass


# ── O2: post_tool_use hook ───────────────────────────────

def test_post_tool_use_valid_file_returns_empty(tmp_path):
    f = tmp_path / "ok.py"
    f.write_text("x = 1\n", encoding="utf-8")
    out = asyncio.run(post_tool_use_syntax_check(
        {"tool_name": "Write", "tool_input": {"file_path": str(f)}, "cwd": str(tmp_path)},
        None, None,
    ))
    assert out == {}


def test_post_tool_use_invalid_file_injects_context(tmp_path):
    f = tmp_path / "bad.py"
    f.write_text("def (\n", encoding="utf-8")
    out = asyncio.run(post_tool_use_syntax_check(
        {"tool_name": "Edit", "tool_input": {"file_path": str(f)}, "cwd": str(tmp_path)},
        None, None,
    ))
    assert "hookSpecificOutput" in out
    hso = out["hookSpecificOutput"]
    assert hso["hookEventName"] == "PostToolUse"
    assert "additionalContext" in hso
    assert "语法检查失败" in hso["additionalContext"]


def test_post_tool_use_ignores_non_write_edit(tmp_path):
    out = asyncio.run(post_tool_use_syntax_check(
        {"tool_name": "Read", "tool_input": {"file_path": "/a/b"}, "cwd": "/tmp"},
        None, None,
    ))
    assert out == {}


def test_post_tool_use_nonexistent_file_skipped():
    out = asyncio.run(post_tool_use_syntax_check(
        {"tool_name": "Write", "tool_input": {"file_path": "/no/such/file.py"}, "cwd": "/tmp"},
        None, None,
    ))
    assert out == {}


def test_post_tool_use_non_blocking_on_exception():
    """hook 内部异常 → 返回 {}，不抛（非阻塞）。"""
    out = asyncio.run(post_tool_use_syntax_check(None, None, None))
    assert out == {}


# ── O3: 危险命令拦截 ─────────────────────────────────────

@pytest.mark.parametrize("cmd,reason_kw", [
    ("rm -rf /", "根目录"),
    ("sudo rm -rf --no-preserve-root /", "根目录保护"),
    ("git push --force origin main", "强制推送"),
    ("docker system prune -af", "Docker"),
    ("mkfs.ext4 /dev/sda1", "格式化"),
])
def test_is_dangerous_command_flags(cmd, reason_kw):
    is_danger, reason = _is_dangerous_command(cmd, "/home/user/proj")
    assert is_danger is True
    assert reason_kw in reason


@pytest.mark.parametrize("cmd", [
    "ls -la",
    "git status",
    "pytest -x",
    "echo hello",
    "python3 script.py",
])
def test_is_dangerous_command_safe(cmd):
    assert _is_dangerous_command(cmd, "/home/user/proj") == (False, "")


def test_is_dangerous_command_safe_in_tmp():
    """/tmp/ 目录放宽：即使含危险模式也不拦（沙箱目录）。"""
    is_danger, _ = _is_dangerous_command("rm -rf /tmp/test", "/tmp/work")
    assert is_danger is False


def test_pre_tool_use_bash_guard_blocks_dangerous():
    out = asyncio.run(pre_tool_use_bash_guard(
        {"tool_name": "Bash", "tool_input": {"command": "rm -rf /"}, "cwd": "/home/p"},
        None, None,
    ))
    hso = out["hookSpecificOutput"]
    assert hso["hookEventName"] == "PreToolUse"
    assert hso["permissionDecision"] == "deny"
    assert "reason" not in hso  # 字段名是 permissionDecisionReason
    assert "permissionDecisionReason" in hso


def test_pre_tool_use_bash_guard_allows_safe():
    out = asyncio.run(pre_tool_use_bash_guard(
        {"tool_name": "Bash", "tool_input": {"command": "git status"}, "cwd": "/home/p"},
        None, None,
    ))
    assert out == {}


def test_pre_tool_use_bash_guard_ignores_non_bash():
    out = asyncio.run(pre_tool_use_bash_guard(
        {"tool_name": "Write", "tool_input": {"command": "rm -rf /"}, "cwd": "/home/p"},
        None, None,
    ))
    assert out == {}


def test_pre_tool_use_bash_guard_non_blocking_on_exception():
    assert asyncio.run(pre_tool_use_bash_guard(None, None, None)) == {}


# ── O4: Stop 交付提醒 ────────────────────────────────────

def test_stop_delivery_check_blocks_on_first_stop():
    out = asyncio.run(stop_delivery_check({}, None, None))
    # [USER-PATCH: sdk-hooks-20260709] Stop 用顶层 decision=block（非 hookSpecificOutput）
    assert out.get("decision") == "block"
    assert "交付前自检" in out.get("reason", "")


def test_stop_delivery_check_passes_when_hook_active():
    """stop_hook_active=True → 放行（防递归）。"""
    out = asyncio.run(stop_delivery_check({"stop_hook_active": True}, None, None))
    assert out == {}


def test_stop_delivery_check_non_blocking_on_exception():
    assert asyncio.run(stop_delivery_check(None, None, None)) == {}
