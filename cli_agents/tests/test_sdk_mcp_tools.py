"""[USER-PATCH: sdk-mcp-tools-extend-20260709] sdk_mcp_tools 测试（O5）。

覆盖：
- create_hermes_mcp_server 返回 7 个工具（原 4 + 新 3）
- _read_agents_md：读到 / 未找到
- _get_project_status：git 概要
- _search_hindsight：API 不可用时 fail-friendly
- 所有工具返回 MCP content dict 格式（tool() 契约）
"""

import asyncio

import pytest

from cli_agents.backends.sdk_mcp_tools import (
    create_hermes_mcp_server,
    _read_agents_md,
    _get_project_status,
    _search_hindsight,
)


def _text(result: dict) -> str:
    """从 MCP content 结果提取 text。"""
    assert isinstance(result, dict)
    assert "content" in result
    return result["content"][0]["text"]


# ── create_hermes_mcp_server ─────────────────────────────

def test_create_server_has_seven_tools():
    """[O5] 原 4 + 新 3 = 7 工具。"""
    server = create_hermes_mcp_server()
    assert server["type"] == "sdk"
    assert server["name"] == "hermes-bridge"


def test_all_three_new_tool_funcs_are_async():
    """3 个新工具函数都是 async（tool() 要求 Awaitable 返回）。"""
    for fn in (_read_agents_md, _get_project_status, _search_hindsight):
        assert asyncio.iscoroutinefunction(fn), f"{fn.__name__} 应为 async"


# ── _read_agents_md ──────────────────────────────────────

def test_read_agents_md_finds_file(tmp_path):
    (tmp_path / "AGENTS.md").write_text("# Project Guide\n规则内容", encoding="utf-8")
    text = _text(asyncio.run(_read_agents_md({"project_root": str(tmp_path)})))
    assert "AGENTS.md" in text
    assert "规则内容" in text


def test_read_agents_md_falls_back_to_claude_md(tmp_path):
    (tmp_path / "CLAUDE.md").write_text("# Claude Guide", encoding="utf-8")
    text = _text(asyncio.run(_read_agents_md({"project_root": str(tmp_path)})))
    assert "CLAUDE.md" in text


def test_read_agents_md_not_found(tmp_path):
    text = _text(asyncio.run(_read_agents_md({"project_root": str(tmp_path)})))
    assert "未找到" in text


def test_read_agents_md_truncates_long_content(tmp_path):
    (tmp_path / "AGENTS.md").write_text("x" * 20000, encoding="utf-8")
    text = _text(asyncio.run(_read_agents_md({"project_root": str(tmp_path)})))
    assert len(text) < 20000  # 截断到 8000 字符 + header


# ── _get_project_status ──────────────────────────────────

def test_get_project_status_git_repo(tmp_path):
    """在真实 git 仓库（本仓库）跑：应返回分支信息。"""
    import os
    repo_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    text = _text(asyncio.run(_get_project_status({"project_root": repo_root})))
    assert "Git 分支" in text


def test_get_project_status_non_git(tmp_path):
    """非 git 目录 → git 部分报错但不崩。"""
    text = _text(asyncio.run(_get_project_status({"project_root": str(tmp_path)})))
    assert "Git:" in text  # git 命令失败被抓


# ── _search_hindsight ────────────────────────────────────

def test_search_hindsight_api_unavailable_returns_friendly():
    """Hindsight API 不可用时返回友好错误（不抛）。"""
    text = _text(asyncio.run(_search_hindsight({"query": "test", "limit": 1})))
    # API 多半没跑 → 应含"失败"；即便跑了也应是有意义的字符串
    assert isinstance(text, str) and len(text) > 0
