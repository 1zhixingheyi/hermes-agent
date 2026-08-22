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
import threading
import time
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


class LeaseHeartbeat:
    """[USER-PATCH: cc-reliability-final-20260822] R2：后台租约心跳。

    基于真实 worker 生命周期定期续租，独立于模型消息流——subprocess 后端长静默
    阶段（无任何消息事件）也能保持租约有效，不再被 reconciler 误判 expired。

    - fence 跟踪用共享 holder（list[int]）+ 锁：心跳与 executor 收尾共享最新 fence。
    - renew 返回 None（owner/fence 失配 = 任务被接管/终态）→ 心跳自动停跳，
      线程退出，无线程泄漏。
    - stop() 幂等；线程 daemon（进程退出不阻塞）。
    """

    def __init__(
        self, lease: "LeaseManager", run_id: str, owner_instance_id: str, *,
        fence_holder: list[int], interval_s: float | None = None,
    ) -> None:
        self._lease = lease
        self._run_id = run_id
        self._owner = owner_instance_id
        self._fence_holder = fence_holder
        self._fence_lock = threading.Lock()
        # 默认每 lease_seconds/3 续一次（留足余量，覆盖线程调度抖动）
        self._interval_s = interval_s if interval_s is not None else max(
            1.0, lease._lease_seconds / 3.0,
        )
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._thread = threading.Thread(
            target=self._loop, daemon=True, name="cc-lease-heartbeat",
        )
        self._thread.start()

    def _loop(self) -> None:
        while not self._stop.wait(self._interval_s):
            try:
                with self._fence_lock:
                    fence = self._fence_holder[0]
                new_fence = self._lease.renew(
                    self._run_id, owner_instance_id=self._owner,
                    expected_fence=fence,
                )
                if new_fence is None:
                    # 租约被接管（fence/owner 失配）：本 worker 已非当前 attempt，
                    # 停跳避免继续空转烧 CPU。
                    logger.warning(
                        "LeaseHeartbeat renew 失配 run_id=%s（已接管/终态），停跳",
                        self._run_id,
                    )
                    return
                # [USER-PATCH: cc-reliability-a3-20260822] A3 Major-1：成功 renew
                # 后必须先把新 fence 同步进 holder，再响应 stop——in-flight 的
                # renew 可能恰在 stop() 之后才提交并把 DB fence 推进；若此时放弃
                # 写回，executor 将持旧 fence 写结果/终态、全被 CAS 拒（"调用方
                # 成功、DB 仍 running"）。写回只是共享内存同步、不构成续租：stop
                # 已置位时本循环随即返回，绝无下一轮 renew（"停止后绝不再续租"
                # 语义不变，见下方 stop 检查）。
                with self._fence_lock:
                    self._fence_holder[0] = new_fence
                if self._stop.is_set():
                    return
            except Exception as exc:  # noqa: BLE001 — 单次续租失败不杀心跳循环
                logger.warning("LeaseHeartbeat renew error run_id=%s: %s",
                               self._run_id, exc)

    def stop(self, timeout: float = 5.0) -> bool:
        """停止心跳。True=线程已退出；False=超时仍未退出（保留引用，可再次 join）。

        [USER-PATCH: cc-reliability-a2-20260822] A2-1：join 超时不强清 _thread——
        阻塞在 renew() 的线程仍存活时必须保留引用（可再次 stop/join 收口），绝不把
        "假成功"当退出；_stop 一经 set 不再 clear，线程从阻塞恢复后看到 stop 即退出，
        不会再续租。
        """
        self._stop.set()
        thread = self._thread
        if thread is None:
            return True
        thread.join(timeout=timeout)
        if not thread.is_alive():
            self._thread = None
            return True
        return False

    def drain(self, total_timeout: float = 30.0) -> bool:
        """[USER-PATCH: cc-reliability-a3-20260822] A3 Major-1：最终化 barrier——
        停止心跳并等待线程完全退出（分段 join 直至总时限）。

        True 时调用方可安全写终态：线程已死 ⇒ 无 in-flight renew 再推进 DB fence，
        且 _loop 协议保证最后一次成功 renew 的 fence 已同步进 fence_holder——以
        holder 当前值写入即使用当前 fence。False=超时线程仍阻塞（DB 层 hang），
        调用方不得写终态（写入会与未来某次 renew 提交交错），必须显式失败。
        """
        self._stop.set()
        deadline = time.monotonic() + max(0.0, total_timeout)
        while True:
            thread = self._thread
            if thread is None:
                return True
            thread.join(timeout=0.25)
            if not thread.is_alive():
                self._thread = None
                return True
            if time.monotonic() >= deadline:
                return False
