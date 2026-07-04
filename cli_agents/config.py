"""cli_agents 配置加载（从 ~/.hermes/config.yaml 的 cli_agents 段）。

缺失段则全默认。参考 hermes_cli/config.py 的 yaml.safe_load + 容错模式。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

DEFAULT_DB_PATH = "~/.hermes/cli_agents/tasks.db"
DEFAULT_TRACE_DIR = "~/.hermes/cli_agents/traces"


@dataclass
class CliAgentsConfig:
    db_path: str = DEFAULT_DB_PATH
    trace_dir: str = DEFAULT_TRACE_DIR
    default_timeout_seconds: int = 1200
    max_calls_per_hour: int = 60
    max_calls_per_day: int = 300
    max_tokens_per_task: int | None = None
    max_tokens_per_day: int | None = None
    claude_binary: str = "auto"
    claude_default_allowed_tools: list[str] = field(
        default_factory=lambda: ["Read", "Grep", "Glob"]
    )
    claude_default_max_turns: int = 20
    reaper_on_startup: bool = True
    abort_inflight_on_restart: bool = True


def load_cli_agents_config(config_path: str | Path = "~/.hermes/config.yaml") -> CliAgentsConfig:
    """从 config.yaml 读 cli_agents 段。文件或段缺失 → 全默认。"""
    p = Path(config_path).expanduser()
    data: dict[str, Any] = {}
    if p.exists():
        try:
            with p.open(encoding="utf-8") as f:
                full = yaml.safe_load(f) or {}
        except yaml.YAMLError:
            full = {}
        data = full.get("cli_agents") or {}
    return _from_dict(data)


def _from_dict(d: dict[str, Any]) -> CliAgentsConfig:
    backends = d.get("backends") or {}
    cc = backends.get("claude_code") or {}
    executor = d.get("executor") or {}
    guard = d.get("guard") or {}
    repo = d.get("repository") or {}
    trace = d.get("trace") or {}
    return CliAgentsConfig(
        db_path=repo.get("db_path", DEFAULT_DB_PATH),
        trace_dir=trace.get("dir", DEFAULT_TRACE_DIR),
        default_timeout_seconds=int(executor.get("default_timeout_seconds", 1200)),
        max_calls_per_hour=int(guard.get("max_calls_per_hour", 60)),
        max_calls_per_day=int(guard.get("max_calls_per_day", 300)),
        max_tokens_per_task=guard.get("max_tokens_per_task"),
        max_tokens_per_day=guard.get("max_tokens_per_day"),
        claude_binary=cc.get("binary", "auto"),
        claude_default_allowed_tools=cc.get("default_allowed_tools", ["Read", "Grep", "Glob"]),
        claude_default_max_turns=int(cc.get("default_max_turns", 20)),
        reaper_on_startup=bool(executor.get("reaper_on_startup", True)),
        abort_inflight_on_restart=bool(executor.get("abort_inflight_on_restart", True)),
    )
