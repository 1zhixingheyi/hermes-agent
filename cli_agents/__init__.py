"""hermes CLI Agent 执行器 — 可靠调用外部 CLI agent（Claude Code / codex）。

仅管 subprocess CLI 形态；API 直连形态走 hermes model provider，不在此模块。

设计目标（spec: docs/cli-agents-cc-backend-design.md）：
- 可靠 spawn（修复 interop 断点）
- 进程生命周期管理（超时/进程组 kill/孤儿回收）
- 全链路可观测（trace + 状态 + 通知）
- 配额防护（频率护栏 + 用量记录）
- 重启安全（持久化 + 不续跑）
- 可扩展（backend 抽象，第二期加 codex）

[P2-3] 日志接入：本模块各文件用 logging.getLogger(__name__)（name 形如
cli_agents.executor），propagate 默认 True，自动传播到 root logger。
Hermes setup_logging()（hermes_logging.py）给 root 配 agent.log handler
（catch-all），所以 cli_agents 的日志自动进 ~/.hermes/logs/agent.log，
grep "execute done"/"cc_agent_tool"/"reap" 即可定位 CC 调用。
如需单独调级别，调 configure_logging(level=...)。
"""

# [USER-PATCH: cli-agents-logging-20260704] cli_agents logger 树配置 helper（propagate 到 Hermes root logger 进 agent.log）；模块 docstring 的 [P2-3] 日志接入说明同属本补丁
from __future__ import annotations

import logging


def configure_logging(level: int | str | None = None) -> logging.Logger:
    """[P2-3] 调整 cli_agents logger 树的级别（可选）。

    默认 propagate=True，日志自动进 Hermes agent.log（无需手动配 handler）。
    传 level（如 logging.DEBUG）可单独放大 cli_agents 日志级别用于调试。
    """
    root = logging.getLogger("cli_agents")
    if level is not None:
        root.setLevel(level)
    return root
