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


# ── [USER-PATCH: cc-reliability-final-20260822] R6 ────────
def test_create_backend_sdk_uses_runtime_model():
    """R6: runtime_config.model 优先于 config.sdk_model。"""
    cfg = CliAgentsConfig(default_backend="claude_sdk")
    b = create_backend(cfg, "claude_sdk", runtime_config={"model": "deepseek-v4-pro[1m]"})
    assert b._model == "deepseek-v4-pro[1m]"


def test_create_backend_sdk_falls_back_to_config_model():
    """R6: runtime_config 缺 model → 回退 config.sdk_model（向后兼容）。"""
    cfg = CliAgentsConfig(default_backend="claude_sdk")
    b = create_backend(cfg, "claude_sdk", runtime_config={"base_url": "https://x", "api_key": "k"})
    assert b._model == cfg.sdk_model
    b2 = create_backend(cfg, "claude_sdk", runtime_config=None)
    assert b2._model == cfg.sdk_model


def test_registry_rebuilds_sdk_backend_on_provider_change():
    """R6/A6: openrouter→deepseek——下一次 get() 关闭旧实例并以新配置重建。"""
    state = {
        "base_url": "https://openrouter.ai/api/v1",
        "api_key": "sk-openrouter",
        "model": "openrouter-model",
    }
    reg = BackendRegistry(
        CliAgentsConfig(default_backend="claude_sdk"),
        runtime_config_fn=lambda: dict(state),
    )
    b1 = reg.get("claude_sdk", "/proj")
    assert b1._model == "openrouter-model"
    # 配置未变时不重建（指纹稳定 → 复用同一实例）
    assert reg.get("claude_sdk", "/proj") is b1
    # 模拟 failoverctl use deepseek
    state.update({
        "base_url": "https://api.deepseek.com/anthropic",
        "api_key": "sk-deepseek",
        "model": "deepseek-v4-pro[1m]",
    })
    b2 = reg.get("claude_sdk", "/proj")
    assert b2 is not b1  # 旧实例被替换
    assert b2._model == "deepseek-v4-pro[1m]"  # 新模型来源 = runtime config


def test_registry_rebuild_scoped_to_affected_backend(monkeypatch):
    """R6/A6: Provider 变化只关本次 get 的实例，其他 workdir 实例不被动。"""
    import cli_agents.backend_factory as bf
    state = {"base_url": "https://openrouter", "api_key": "k", "model": "openrouter-model"}

    class _FakeBackend:
        backend_name = "claude_sdk"

        def __init__(self, model):
            self.model = model
            self.closed = False

        def close(self):
            self.closed = True

    def fake_create(config, name=None, runtime_config=None):
        return _FakeBackend((runtime_config or {}).get("model") or config.sdk_model)

    monkeypatch.setattr(bf, "create_backend", fake_create)
    reg = BackendRegistry(
        CliAgentsConfig(default_backend="claude_sdk"),
        runtime_config_fn=lambda: dict(state),
    )
    a1 = reg.get("claude_sdk", "/A")
    b1 = reg.get("claude_sdk", "/B")
    assert a1.model == "openrouter-model" and b1.model == "openrouter-model"

    state.update({"base_url": "https://deepseek", "api_key": "k2", "model": "deepseek-model"})
    a2 = reg.get("claude_sdk", "/A")  # 只有 A 触发重建
    assert a2 is not a1 and a2.model == "deepseek-model"
    assert a1.closed is True
    # B 未被 A 的重建波及：仍是旧实例且未关闭
    assert b1.closed is False
    assert reg._backends[("claude_sdk", "/B", "__implicit__")] is b1


def test_registry_runtime_fn_error_does_not_block_get():
    """R6: 运行配置读取失败 → 跳过变化检测，正常返回缓存的 backend（不抛）。"""
    reg = BackendRegistry(
        CliAgentsConfig(default_backend="claude_sdk"),
        runtime_config_fn=lambda: (_ for _ in ()).throw(RuntimeError("settings unreadable")),
    )
    b1 = reg.get("claude_sdk", "/proj")
    b2 = reg.get("claude_sdk", "/proj")
    assert b1 is b2  # 读失败两次都回退到缓存/旧路径，不抛、不无限重建
