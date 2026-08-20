"""cli_agents 配置加载（从 ~/.hermes/config.yaml 的 cli_agents 段）。

[P2-1: multi-backend-20260704] 支持多后端：default_backend 选择 + 各 backend 参数段。
缺失段则全默认。参考 hermes_cli/config.py 的 yaml.safe_load + 容错模式。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

DEFAULT_DB_PATH = "~/.hermes/cli_agents/tasks.db"
DEFAULT_TRACE_DIR = "~/.hermes/cli_agents/traces"

# 各 backend 的默认工具白名单
# [USER-PATCH: cc-agent-background-default-20260706]
# 安全扩容：给常用读写/Notebook/WebFetch/TodoWrite/受限 Bash，不给 Bash(*) 任意 Shell。
_COMMON_DEFAULT_TOOLS = [
    "Read",
    "Grep",
    "Glob",
    "Edit",
    "MultiEdit",
    "Write",
    "NotebookRead",
    "NotebookEdit",
    "WebFetch",
    "TodoWrite",
    "Bash(git:*)",
    "Bash(uv:*)",
    "Bash(python:*)",
    "Bash(python3:*)",
    "Bash(pytest:*)",
    "Bash(npm:*)",
    "Bash(node:*)",
]
_CC_DEFAULT_TOOLS = list(_COMMON_DEFAULT_TOOLS)
_SDK_DEFAULT_TOOLS = list(_COMMON_DEFAULT_TOOLS)


@dataclass
class CliAgentsConfig:
    db_path: str = DEFAULT_DB_PATH
    trace_dir: str = DEFAULT_TRACE_DIR
    default_timeout_seconds: int = 1200  # 前台默认 1200s（原值，不改）
    max_calls_per_hour: int = 60
    max_calls_per_day: int = 300
    max_tokens_per_task: int | None = None
    max_tokens_per_day: int | None = None
    # [P2-1] 多后端选择
    default_backend: str = "claude_code"
    # claude_code 段
    claude_binary: str = "auto"
    claude_default_allowed_tools: list[str] = field(default_factory=lambda: list(_CC_DEFAULT_TOOLS))
    claude_default_max_turns: int = 200  # [USER-PATCH: cc-no-timeout-20260708] 20→200
    # claude_sdk 段
    sdk_model: str = "glm-5.2"
    sdk_default_allowed_tools: list[str] = field(default_factory=lambda: list(_SDK_DEFAULT_TOOLS))
    sdk_default_max_turns: int = 200  # [USER-PATCH: cc-no-timeout-20260708] 20→200
    sdk_default_max_budget_usd: float = 1.0
    # executor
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
    ccsdk = backends.get("claude_sdk") or {}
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
        default_backend=d.get("default_backend", "claude_code"),
        claude_binary=cc.get("binary", "auto"),
        claude_default_allowed_tools=cc.get("default_allowed_tools", list(_CC_DEFAULT_TOOLS)),
        claude_default_max_turns=int(cc.get("default_max_turns", 200)),  # [USER-PATCH: cc-no-timeout-20260708] 20→200
        sdk_model=ccsdk.get("model", "glm-5.2"),
        sdk_default_allowed_tools=ccsdk.get("default_allowed_tools", list(_SDK_DEFAULT_TOOLS)),
        sdk_default_max_turns=int(ccsdk.get("default_max_turns", 200)),  # [USER-PATCH: cc-no-timeout-20260708] 20→200
        sdk_default_max_budget_usd=float(ccsdk.get("default_max_budget_usd", 1.0)),
        reaper_on_startup=bool(executor.get("reaper_on_startup", True)),
        abort_inflight_on_restart=bool(executor.get("abort_inflight_on_restart", True)),
    )
