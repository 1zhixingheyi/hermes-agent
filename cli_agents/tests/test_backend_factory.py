"""[P2-1] backend_factory 测试：create_backend + BackendRegistry。"""

from unittest.mock import MagicMock

import pytest

from cli_agents.backend_factory import (
    create_backend, BackendRegistry, SUPPORTED_BACKENDS,
)
from cli_agents.backends.claude_code import ClaudeCodeBackend
from cli_agents.backends.claude_sdk import ClaudeSDKBackend
from cli_agents.config import CliAgentsConfig


# ── create_backend ───────────────────────────────────────
def test_create_backend_claude_code():
    b = create_backend(CliAgentsConfig(), "claude_code")
    assert isinstance(b, ClaudeCodeBackend)
    assert b.backend_name == "claude_code"


def test_create_backend_claude_sdk():
    b = create_backend(CliAgentsConfig(), "claude_sdk")
    assert isinstance(b, ClaudeSDKBackend)
    assert b.backend_name == "claude_sdk"


def test_create_backend_uses_default_when_name_none():
    cfg = CliAgentsConfig(default_backend="claude_sdk")
    b = create_backend(cfg, None)
    assert isinstance(b, ClaudeSDKBackend)


def test_create_backend_unknown_raises():
    with pytest.raises(ValueError, match="未知 backend"):
        create_backend(CliAgentsConfig(), "nope")


def test_supported_backends_constant():
    assert "claude_code" in SUPPORTED_BACKENDS
    assert "claude_sdk" in SUPPORTED_BACKENDS


# ── BackendRegistry ──────────────────────────────────────
def test_registry_caches_instances_by_name():
    reg = BackendRegistry(CliAgentsConfig())
    b1 = reg.get("claude_code")
    b2 = reg.get("claude_code")
    assert b1 is b2  # 同名返回同一缓存实例


def test_registry_creates_distinct_backends_per_name():
    reg = BackendRegistry(CliAgentsConfig())
    cc = reg.get("claude_code")
    sdk = reg.get("claude_sdk")
    assert cc is not sdk
    assert cc.backend_name == "claude_code"
    assert sdk.backend_name == "claude_sdk"


def test_registry_get_uses_default():
    reg = BackendRegistry(CliAgentsConfig(default_backend="claude_code"))
    assert reg.get().backend_name == "claude_code"


def test_registry_close_calls_backend_close():
    reg = BackendRegistry(CliAgentsConfig())
    mock_b = MagicMock()
    reg._backends[("claude_code", None, "__implicit__")] = mock_b
    reg.close()
    mock_b.close.assert_called_once()
    assert reg._backends == {}


def test_registry_close_swallows_errors():
    reg = BackendRegistry(CliAgentsConfig())
    mock_b = MagicMock()
    mock_b.close.side_effect = RuntimeError("boom")
    reg._backends[("claude_code", None, "__implicit__")] = mock_b
    reg.close()  # 不抛
    assert reg._backends == {}


# ── T11: 按 workdir 池化 + close_idle ────────────────────
def test_registry_caches_by_workdir():
    """同 workdir 复用实例，不同 workdir 不同实例（多项目并发隔离）。"""
    reg = BackendRegistry(CliAgentsConfig())
    b1 = reg.get("claude_sdk", "/proj1")
    b2 = reg.get("claude_sdk", "/proj1")
    b3 = reg.get("claude_sdk", "/proj2")
    assert b1 is b2          # 同 workdir 同实例（续对话）
    assert b1 is not b3      # 不同 workdir 不同实例（并发）


def test_registry_isolates_by_conversation_id():
    """[USER-PATCH] 同 workdir 不同 conversation_id 必须不同实例，防 SDK client 串话。"""
    reg = BackendRegistry(CliAgentsConfig())
    b1 = reg.get("claude_sdk", "/proj", "conv-a")
    b1b = reg.get("claude_sdk", "/proj", "conv-a")
    b2 = reg.get("claude_sdk", "/proj", "conv-b")
    implicit1 = reg.get("claude_sdk", "/proj")
    implicit2 = reg.get("claude_sdk", "/proj")
    assert b1 is b1b
    assert b1 is not b2
    assert implicit1 is implicit2
    assert implicit1 is not b1


def test_registry_get_lock_per_workdir():
    """每 (backend, workdir) 一把锁：同 workdir 同锁，跨 workdir 不同锁。"""
    reg = BackendRegistry(CliAgentsConfig())
    reg.get("claude_sdk", "/p1")
    l1 = reg.get_lock("claude_sdk", "/p1")
    l1b = reg.get_lock("claude_sdk", "/p1")
    l2 = reg.get_lock("claude_sdk", "/p2")
    assert l1 is l1b
    assert l1 is not l2


def test_registry_get_lock_per_conversation_id():
    """[USER-PATCH] 同 workdir 不同 conversation_id 用不同锁，避免并发串话。"""
    reg = BackendRegistry(CliAgentsConfig())
    l1 = reg.get_lock("claude_sdk", "/p", "conv-a")
    l1b = reg.get_lock("claude_sdk", "/p", "conv-a")
    l2 = reg.get_lock("claude_sdk", "/p", "conv-b")
    assert l1 is l1b
    assert l1 is not l2


def test_registry_close_idle_releases_idle_backend():
    """close_idle 关闭空闲超时的 backend（释放 CC 子进程）。"""
    reg = BackendRegistry(CliAgentsConfig())
    mock_b = MagicMock()
    reg._backends[("claude_sdk", "/old", "__implicit__")] = mock_b
    reg._last_used[("claude_sdk", "/old", "__implicit__")] = 0.0  # 很久没用
    n = reg.close_idle(idle_seconds=1.0)
    assert n == 1
    mock_b.close.assert_called_once()
    assert ("claude_sdk", "/old", "__implicit__") not in reg._backends


def test_registry_close_idle_keeps_recent():
    """close_idle 不关正在用的（最近使用）backend。"""
    import time as _time
    reg = BackendRegistry(CliAgentsConfig())
    mock_b = MagicMock()
    reg._backends[("claude_sdk", "/active", "__implicit__")] = mock_b
    reg._last_used[("claude_sdk", "/active", "__implicit__")] = _time.monotonic()  # 刚用
    n = reg.close_idle(idle_seconds=600.0)
    assert n == 0
    assert ("claude_sdk", "/active", "__implicit__") in reg._backends
