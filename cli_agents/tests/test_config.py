"""Task 9 测试：config 加载。"""

import os
import tempfile

from cli_agents.config import CliAgentsConfig, load_cli_agents_config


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
        assert cfg.claude_default_allowed_tools == ["Read", "Grep", "Glob"]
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
        cfg = load_cli_agents_config(_write(d, "other_section:\n  foo: bar\n"))
        assert cfg.default_timeout_seconds == 1200


def test_invalid_yaml_falls_back_to_defaults():
    with tempfile.TemporaryDirectory() as d:
        cfg = load_cli_agents_config(_write(d, ": : : not valid yaml : :"))
        assert isinstance(cfg, CliAgentsConfig)
        assert cfg.max_calls_per_hour == 60
