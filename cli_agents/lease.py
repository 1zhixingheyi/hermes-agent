"""[USER-PATCH: cc-reliability-v2-20260821] 批次3 §4 租约管理（§5.1）。

SPEC §5.1：attempt_id + owner_instance_id + lease_expires_at；续租/回收全 CAS；
fencing token 防旧 worker 复活覆盖。

- LeaseManager.start(): 在 running 任务上写 attempt 元数据 + 初始租约 + fence=1
  （executor spawn 前调用）。
- renew(): 续租全 CAS（owner+fence 匹配才续期，fencing_token 递增）——旧 worker
  用旧 fence 续租被拒（fencing 语义）。
- is_expired(): 租约是否已过截止（reconciler 判定用）。
- 时间可注水（now_fn 注入，测试拨表）。

续租触发点：ProgressTracker.on_event 在 SDK 消息流上顺带续租（有消息流=活着=
自动续租）；长时无消息流的 subprocess 任务靠 pid 存活判定兜底（reconciler）。
"""

from __future__ import annotations

import logging
import uuid
from datetime import timedelta
from typing import Callable

from cli_agents.progress import fmt_ts, parse_ts, utc_now
from cli_agents.repository import TaskRecord, TaskRepository

logger = logging.getLogger(__name__)

DEFAULT_LEASE_SECONDS = 300  # §4 租约默认 5 分钟


class LeaseManager:
    """§4 租约门面：start/renew/expire 全 CAS + fencing token。"""

    def __init__(
        self, repo: TaskRepository, *,
        lease_seconds: int = DEFAULT_LEASE_SECONDS,
        now_fn=utc_now,
    ) -> None:
        self._repo = repo
        self._lease_seconds = lease_seconds
        self._now_fn = now_fn

    # ── 租约启停 ───────────────────────────────────────────

    def start(
        self, run_id: str, *, logical_task_id: str, owner_instance_id: str,
    ) -> tuple[str, int]:
        """§4: 在 running 任务上开始租约。返回 (attempt_id, initial_fence)。

        logical_task_id 缺省用 run_id（首次 execute）；重派延续原值（F7 去重键）。
        """
        attempt_id = f"att-{uuid.uuid4().hex[:12]}"
        lease_exp = fmt_ts(self._now_fn() + timedelta(seconds=self._lease_seconds))
        fence = self._repo.start_attempt(
            run_id, logical_task_id=logical_task_id, attempt_id=attempt_id,
            owner_instance_id=owner_instance_id, lease_expires_at=lease_exp,
        )
        return attempt_id, fence

    def renew(self, run_id: str, *, owner_instance_id: str, expected_fence: int) -> int | None:
        """§4: 续租（全 CAS）。成功返回新 fence，失败（owner/fence 不匹配）返回 None。"""
        new_exp = fmt_ts(self._now_fn() + timedelta(seconds=self._lease_seconds))
        return self._repo.renew_lease(
            run_id, owner_instance_id=owner_instance_id, expected_fence=expected_fence,
            new_lease_expires_at=new_exp,
        )

    # ── 判定 ───────────────────────────────────────────────

    def is_expired(self, rec: TaskRecord, now=None) -> bool:
        """租约是否已过截止（无租约视为未过期，兼容旧行/旧库）。"""
        if not rec.lease_expires_at:
            return False
        exp = parse_ts(rec.lease_expires_at)
        if exp is None:
            return False
        base = now or self._now_fn()
        return base > exp

    def remaining_s(self, rec: TaskRecord, now=None) -> float:
        """租约剩余秒数（负值=已过期；无租约=∞用大数）。"""
        if not rec.lease_expires_at:
            return float("inf")
        exp = parse_ts(rec.lease_expires_at)
        if exp is None:
            return float("inf")
        base = now or self._now_fn()
        return (exp - base).total_seconds()
