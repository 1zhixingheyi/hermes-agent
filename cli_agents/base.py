"""执行后端抽象层 — 预留给 Claude Code / Codex 等外部 CLI agent。

添加新后端只需：
1. 继承 BackendBase 实现 spawn()
2. 在配置里注册
3. 不改任何调用方

搬运自 plugins/hermes-multi-agent/src/backends/base.py。
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass
class SpawnOutput:
    """spawn() 统一返回结构。

    artifacts 约定（由各 backend 填充）：
      - {"type": "cost", "total_cost_usd": float, "session_id": str}
      - {"type": "trace", "num_turns": int, "session_id": str}
      - {"type": "cc_raw_json", "session_id": str, "raw": dict}
      - {"type": "cc_debug_log", "run_id": str, "path": str, "size_bytes": int}
    token 维度（GLM coding plan 配额真实单位）：
      - {"type": "tokens", "input": int, "output": int, "cache_read": int}
    """

    run_id: str
    exit_code: int
    stdout: str = ""
    stderr: str = ""
    artifacts: list[Any] = field(default_factory=list)
    error: str | None = None


class BackendBase(ABC):
    """执行后端抽象基类。

    所有外部 CLI agent 执行器（Claude Code、Codex 等）必须实现此接口。
    """

    @abstractmethod
    def spawn(
        self,
        task: str,
        *,
        run_id: str | None = None,
        workdir: str | None = None,
        allowed_tools: list[str] | None = None,
        max_turns: int = 20,
        max_budget_usd: float = 1.0,
        model: str | None = None,
        timeout: int | None = 300,
        context: dict[str, Any] | None = None,
        session_id: str | None = None,  # [USER-PATCH: cc-session-resume-20260704]
        force_new: bool = False,  # [N009: force-new-fix-20260705] 强制断开旧 client 开新对话（conversation_id='__new__'）
        on_pid: Callable[[int], None] | None = None,  # [P0-2] backend Popen 后回调，executor 即刻存 pid 供 reaper
        # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §3 观测回调：backend
        # 每收到一条消息/进入一次 429 退避，回调 {"phase": ...} 事件 dict
        # （thinking/tool_running/rate_limited+next_retry_at）。None=不观测。
        on_event: Callable[[dict], None] | None = None,
    ) -> SpawnOutput:
        """启动后端执行。

        Args:
            task: 任务描述
            run_id: 可选 run ID（不传则由实现自动生成）
            workdir: 工作目录
            allowed_tools: 工具白名单
            max_turns: 最大对话轮次
            max_budget_usd: 成本上限（美元，作 CC 侧兜底；主护栏在 executor/cost_guard）
            model: 模型覆盖（None=使用后端默认）
            timeout: 超时秒数；None 表示不设硬超时（仅限调用方显式选择，如后台长任务）
            context: 上下文注入包。CLI 后端（CC）通过文件注入，可忽略；API 后端直接用。
            session_id: 恢复之前的会话上下文（CC --resume）。首次调用不传，后续传入以保持对话连续性。
            force_new: 强制开新对话。常驻 client 后端（SDK）会先断开旧 client 再建新的；
                subprocess 后端每次新进程，天然新对话，忽略此参数。

        Returns:
            SpawnOutput
        """
        ...

    @property
    @abstractmethod
    def backend_name(self) -> str:
        """后端标识名（如 'claude_code', 'codex'）。"""
        ...
