"""配额防护（红线③：防 GLM coding plan 配额耗尽）。

GLM coding plan 包月配额制、单价低（$1≈海量 token）、plan 内不扣钱按 token/次数耗配额。
真正的失控是 runaway（agent loop 高频反复调 CC）或单次跑飞。
所以本模块是【频率护栏 + 用量记录】，不是预算限制。

主维度=调用次数（防 runaway）+ token（可选，按真实 plan 配额）；USD 仅作等价值记录。
单任务不限 token（靠 backend max_turns + timeout 兜底）。
"""

from __future__ import annotations

# [USER-PATCH: cost-guard-atomic-reserve-20260704] check_and_reserve 改为锁内查频率窗 + 即刻标 running 的原子预扣（self._lock），防并发任务双双通过突破频率上限；run_id=None 时退化为纯检查以向后兼容
import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from cli_agents.repository import TaskRepository


@dataclass
class WindowUsage:
    calls_hour: int
    calls_day: int
    tokens_hour: int
    tokens_day: int
    cost_hour: float
    cost_day: float


def _hours_ago(hours: float) -> str:
    now = datetime.now(timezone.utc)
    return (now - timedelta(hours=hours)).strftime("%Y-%m-%d %H:%M:%S")


class CostGuard:
    """频率护栏 + 用量记录。

    check_and_reserve：submit 时查频率窗，超限拒绝 spawn（纯 check，不预扣——
                      任务可能失败，事后统计更准；第一期同步单任务无并发 race）。
    """

    def __init__(
        self,
        repo: TaskRepository,
        *,
        max_calls_per_hour: int = 60,
        max_calls_per_day: int = 300,
        max_tokens_per_task: int | None = None,
        max_tokens_per_day: int | None = None,
    ) -> None:
        self._repo = repo
        self._max_h = max_calls_per_hour
        self._max_d = max_calls_per_day
        self._max_tok_task = max_tokens_per_task
        self._max_tok_day = max_tokens_per_day
        self._lock = threading.Lock()  # [P1-2] 并发预扣原子

    def check_and_reserve(self, run_id: str | None = None) -> bool:
        """[P1-2] 预扣：锁内查频率窗 + 即刻标 running，防并发 race。

        run_id 给定时，允许则在锁内 update_status(running)，使本任务原子计入
        window_sum，后续并发 reserve 能看到（不会双双通过突破上限）。
        不传 run_id 时退化为纯检查（向后兼容）。
        """
        with self._lock:
            calls_h = self._repo.window_sum(field="cnt", since=_hours_ago(1))
            calls_d = self._repo.window_sum(field="cnt", since=_hours_ago(24))
            if calls_h >= self._max_h or calls_d >= self._max_d:
                return False
            if self._max_tok_day is not None:
                tok_d = (
                    self._repo.window_sum(field="input_tokens", since=_hours_ago(24))
                    + self._repo.window_sum(field="output_tokens", since=_hours_ago(24))
                )
                if tok_d >= self._max_tok_day:
                    return False
            if run_id is not None:
                self._repo.update_status(run_id, "running")
            return True

    def check_task_tokens(self, input_tokens: int, output_tokens: int) -> bool:
        """单任务 token 软上限（默认 None=不限，靠 backend max_turns+timeout 兜底）。"""
        if self._max_tok_task is None:
            return True
        return (input_tokens + output_tokens) <= self._max_tok_task

    def window_usage(self) -> WindowUsage:
        return WindowUsage(
            calls_hour=int(self._repo.window_sum(field="cnt", since=_hours_ago(1))),
            calls_day=int(self._repo.window_sum(field="cnt", since=_hours_ago(24))),
            tokens_hour=int(
                self._repo.window_sum(field="input_tokens", since=_hours_ago(1))
                + self._repo.window_sum(field="output_tokens", since=_hours_ago(1))
            ),
            tokens_day=int(
                self._repo.window_sum(field="input_tokens", since=_hours_ago(24))
                + self._repo.window_sum(field="output_tokens", since=_hours_ago(24))
            ),
            cost_hour=self._repo.window_sum(field="cost_usd", since=_hours_ago(1)),
            cost_day=self._repo.window_sum(field="cost_usd", since=_hours_ago(24)),
        )
