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
    # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §2 启动前真实预检（A）：
    # precheck.enabled=false 时回退旧行为（不预检直接 spawn）。
    precheck_enabled: bool = True
    precheck_timeout_s: float = 30.0  # A3: 独立超时预算 ≤30s
    precheck_cache_ttl_s: float = 60.0  # A4: 60s 内同 Provider 成功则跳过
    # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §3 无进展观测（B）：
    # stalled_suspected 只标记+告警不杀；auto_cancel 默认 OFF（P3 灰度再评估）。
    cc_progress_stall_threshold_s: float = 600.0
    cc_progress_scan_interval_s: float = 60.0
    cc_progress_auto_cancel: bool = False
    # [USER-PATCH: cc-backend-followup-20260830] 需求B：两阶段静默自愈的独立
    # 宽限窗——stalled_suspected 标记后再静默 recovery_grace_s 才允许恢复动作
    # （精确 interrupt 当前 run 绑定的 backend）。auto_cancel 默认 False：
    # 恢复链默认关闭（生产安全默认），开启条件见 CONFIG_TEMPLATE_COMMENTS。
    cc_progress_recovery_grace_s: float = 300.0
    # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §4.3 限流探测重派（C）：
    # R-2-2 probe_interval_s 默认 240s（3-5 分钟窗）；R-2-3 恢复后立即重派；
    # R-2-4 连续 10 次失败 ≈40 分钟 → 升级告警；R-2-5 探测 120 分钟 → 放弃。
    retry_enabled: bool = True
    retry_probe_interval_s: float = 240.0
    retry_success_required: int = 1
    retry_max_consecutive_failures: int = 10
    retry_max_probe_duration_s: float = 7200.0


# [USER-PATCH: cc-reliability-v2-20260821] 批次2 config.yaml 注释模板（AC-2-3）：
# 写进用户 config.yaml cli_agents 段的参考（保持在这里作为单一事实源，README
# 同步时引用）。探测间隔/阈值全部可配。
CONFIG_TEMPLATE_COMMENTS = """
cli_agents:
  precheck:            # §2 启动前真实预检（"What is 2+2?" 轻量对话验证端点+模型+凭证）
    enabled: true
    timeout_s: 30      # 独立超时预算（≤30s），失败不启动 CC 主任务（省 token）
    cache_ttl_s: 60    # 60s 内同 Provider 成功则跳过探测
  cc_progress:         # §3 无进展观测（只标记+告警；两阶段自愈默认关）
    stall_threshold_s: 600   # 静默超 600s → stalled_suspected + 飞书告警
    scan_interval_s: 60
    auto_cancel: false       # 默认 OFF；true 时启用两阶段恢复链（followup-20260830 需求B：
                             #   stalled 标记 → 独立宽限窗仍无事件 → 精确 interrupt 该 run 绑定的
                             #   backend，终态由 executor/lease/fencing 收口，不杀其他会话）
    recovery_grace_s: 300    # 二阶段独立宽限窗（stalled 后再静默 300s 才恢复；0 仍需
                             #   一次扫描确认，不存在"一阶段立即取消"）
  retry:               # §4.3 限流恢复健康探测与自动重派
    enabled: true
    probe_interval_s: 240        # 每 4 分钟探测一次（不占 CC 任务槽）
    success_required: 1          # 连续成功 1 次即重派（恢复→重派 ≤60s）
    max_consecutive_failures: 10 # 连续 10 次（≈40 分钟）不恢复 → 升级飞书告警
    max_probe_duration_s: 7200   # 探测总时长 120 分钟 → 放弃并通知人工决策
"""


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
    # [USER-PATCH: cc-reliability-v2-20260821] 批次2 三段：precheck/cc_progress/retry
    precheck = d.get("precheck") or {}
    cc_progress = d.get("cc_progress") or {}
    retry = d.get("retry") or {}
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
        # [USER-PATCH: cc-reliability-v2-20260821] 批次2 precheck/cc_progress/retry
        precheck_enabled=bool(precheck.get("enabled", True)),
        precheck_timeout_s=float(precheck.get("timeout_s", 30.0)),
        precheck_cache_ttl_s=float(precheck.get("cache_ttl_s", 60.0)),
        cc_progress_stall_threshold_s=float(cc_progress.get("stall_threshold_s", 600.0)),
        cc_progress_scan_interval_s=float(cc_progress.get("scan_interval_s", 60.0)),
        cc_progress_auto_cancel=bool(cc_progress.get("auto_cancel", False)),
        cc_progress_recovery_grace_s=float(cc_progress.get("recovery_grace_s", 300.0)),
        retry_enabled=bool(retry.get("enabled", True)),
        retry_probe_interval_s=float(retry.get("probe_interval_s", 240.0)),
        retry_success_required=int(retry.get("success_required", 1)),
        retry_max_consecutive_failures=int(retry.get("max_consecutive_failures", 10)),
        retry_max_probe_duration_s=float(retry.get("max_probe_duration_s", 7200.0)),
    )
