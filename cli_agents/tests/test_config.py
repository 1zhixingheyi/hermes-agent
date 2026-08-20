"""Task 9 测试：config 加载。"""

import os
import tempfile

from cli_agents.config import CliAgentsConfig, load_cli_agents_config, _COMMON_DEFAULT_TOOLS


def _write(d, content):
    p = os.path.join(d, "config.yaml")
    with open(p, "w", encoding="utf-8") as f:
        f.write(content)
    return p


def test_defaults_when_file_missing():
    with tempfile.TemporaryDirectory() as d:
        cfg = load_cli_agents_config(os.path.join(d, "nope.yaml"))
        assert cfg.default_timeout_seconds == 1200
        assert cfg.max_calls_per_hour == 60
        assert cfg.claude_default_allowed_tools == _COMMON_DEFAULT_TOOLS
        assert cfg.max_tokens_per_day is None


def test_loads_full_yaml():
    yaml_content = """
cli_agents:
  backends:
    claude_code:
      default_allowed_tools: [Read, Grep, Glob, "Bash(git:*)"]
      default_max_turns: 30
  executor:
    default_timeout_seconds: 600
    reaper_on_startup: false
  guard:
    max_calls_per_hour: 100
    max_tokens_per_day: 5000000
  repository:
    db_path: /tmp/x.db
"""
    with tempfile.TemporaryDirectory() as d:
        cfg = load_cli_agents_config(_write(d, yaml_content))
        assert cfg.default_timeout_seconds == 600
        assert cfg.reaper_on_startup is False
        assert cfg.max_calls_per_hour == 100
        assert cfg.max_tokens_per_day == 5000000
        assert cfg.db_path == "/tmp/x.db"
        assert "Bash(git:*)" in cfg.claude_default_allowed_tools
        assert cfg.claude_default_max_turns == 30


def test_missing_cli_agents_section_defaults():
    with tempfile.TemporaryDirectory() as d:
        cfg = load_cli_agents_config(_write(d, "other_section:\\n  foo: bar\\n"))
        assert cfg.default_timeout_seconds == 1200


def test_invalid_yaml_falls_back_to_defaults():
    with tempfile.TemporaryDirectory() as d:
        cfg = load_cli_agents_config(_write(d, ": : : not valid yaml : :"))
        assert isinstance(cfg, CliAgentsConfig)
        assert cfg.max_calls_per_hour == 60


# ── P2-1: 多后端 config ──────────────────────────────────
def test_default_backend_and_sdk_defaults():
    with tempfile.TemporaryDirectory() as d:
        cfg = load_cli_agents_config(os.path.join(d, "nope.yaml"))
        assert cfg.default_backend == "claude_code"
        assert cfg.sdk_model == "glm-5.2"
        assert cfg.sdk_default_allowed_tools == _COMMON_DEFAULT_TOOLS
        assert cfg.sdk_default_max_budget_usd == 1.0


def test_loads_default_backend_and_sdk_section():
    yaml_content = """
cli_agents:
  default_backend: claude_sdk
  backends:
    claude_sdk:
      model: glm-5.2
      default_allowed_tools: [Read, Edit]
      default_max_turns: 10
      default_max_budget_usd: 0.5
"""
    with tempfile.TemporaryDirectory() as d:
        cfg = load_cli_agents_config(_write(d, yaml_content))
        assert cfg.default_backend == "claude_sdk"
        assert cfg.sdk_default_allowed_tools == ["Read", "Edit"]
        assert cfg.sdk_default_max_turns == 10
        assert cfg.sdk_default_max_budget_usd == 0.5


# ── P2-3: 日志接入 ───────────────────────────────────────
def test_configure_logging_sets_level():
    """configure_logging 可调 cli_agents logger 树级别（默认 propagate 进 agent.log）。"""
    import logging
    from cli_agents import configure_logging
    original = logging.getLogger("cli_agents").level
    try:
        log = configure_logging(level=logging.DEBUG)
        assert log.level == logging.DEBUG
    finally:
        configure_logging(level=original)  # 恢复，避免污染其他测试
