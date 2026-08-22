"""[USER-PATCH: cc-reliability-v2-20260821] 批次3 §5.2 F7 重派去重护栏。

SPEC §5.2（F7）：
- R-F7-1: 统一派发入口——手动消息触发的重派与 cron 定时重试（以及批次2 probe
  恢复重派）必须走同一个 dispatch()，不各自为政。
- R-F7-2: 派发前 CAS 检查——存在 running/pending（本实现 queued/running）有效
  attempt 时拒绝新派发，只记录 retry_rejected（含 attempt_id/起止时间）并通知
  Hermes。
- R-F7-3: 并发安全——双层：①数据库原子查询（活跃 attempt 判定，SQLite 单写者
  串行化）；②进程内 per-logical-task 锁 + in-flight 认领（覆盖"gate 检查通过
  → 异步提交 → 新 attempt 行尚未可见"的竞态窗口；Hermes 单进程 Gateway，跨
  进程由部署层单实例保证）。
- R-F7-4: 幂等产出——即使极端双跑，结果写入有 fencing 守卫（repo.update_result
  expected_fence）——旧 attempt 不覆盖新 attempt 正文，只追加事件。
- R-F7-5: 手动优先——手动已认领后，cron/probe 到点发现已有 attempt 静默跳过
  （不报错、不重复通知）。

in-flight 认领语义：dispatch() 在锁内同步记 logical → monotonic 时刻；新
attempt 行在 DB 可见（queued/running）后由 DB 守卫接管、即刻清认领；认领超过
TTL（默认 600s，覆盖异步提交+executor insert 延迟）视为陈旧可覆盖——派发链
静默失败不会永久堵死重派。

dispatch() 返回 {"status": "dispatched"|"rejected", ...}，rejected 载荷含活跃
attempt 信息（attempt_id/status/started_at）或 in-flight 信息，供上层通知
Hermes 澄清。
"""

from __future__ import annotations

import contextlib
import logging
import threading
import time
from typing import Any, Callable

from cli_agents.repository import (
    ACTIVE_ATTEMPT_STATUSES,
    TaskRecord,
    TaskRepository,
)

logger = logging.getLogger(__name__)

SOURCE_MANUAL = "manual"
SOURCE_CRON = "cron"
SOURCE_PROBE = "probe"

DEFAULT_INFLIGHT_TTL_S = 600.0  # in-flight 认领陈旧阈值（见模块 docstring）


class _LockEntry:
    """[USER-PATCH: cc-reliability-final-20260822] 带引用计数的 per-key 锁。

    引用计数：等待者（已取到 entry、尚未 acquire 完成）也算持有一份引用，
    保证"锁被移除"只发生在没有任何线程持有或等待它时——否则线程 A 释放后移除、
    线程 B 仍阻塞在旧锁上、线程 C 新建一把锁 → B/C 同时进临界区。
    """

    __slots__ = ("lock", "refs")

    def __init__(self, lock: threading.Lock) -> None:
        self.lock = lock
        self.refs = 0


class RedispatchGate:
    """F7 统一派发入口（手动/cron/probe 三路共用）。"""

    def __init__(
        self, repo: TaskRepository, *,
        dispatch_fn: Callable[[Any], Any],
        notify_fn: Callable[[str], None] | None = None,
        inflight_ttl_s: float = DEFAULT_INFLIGHT_TTL_S,
    ) -> None:
        """Args:
            repo: 任务仓库（CAS 检查 + 事件落库）。
            dispatch_fn: 真正派发的 callable（payload -> result）。生产注入
                executor.execute 的后台包装；测试注入记录器。
            notify_fn: 告警钩子（飞书）。None 时降级日志。
            inflight_ttl_s: in-flight 认领陈旧阈值（秒）。
        """
        self._repo = repo
        self._dispatch_fn = dispatch_fn
        self._notify_fn = notify_fn
        self._inflight_ttl_s = inflight_ttl_s
        # per-logical-task 锁：串行化"检查+认领"，防两条路径同时通过检查（R-F7-3）。
        # [USER-PATCH: cc-reliability-final-20260822] 值从裸 Lock 改为 _LockEntry
        # （带引用计数），请求完成后安全回收——不再只增不减。
        self._locks: dict[str, _LockEntry] = {}
        self._locks_guard = threading.Lock()
        # in-flight 认领：logical -> monotonic 认领时刻（R-F7-3 竞态窗口护栏）
        self._inflight: dict[str, float] = {}

    @contextlib.contextmanager
    def _lock_for(self, key: str):
        """取（或创建）per-key 锁并加锁；临界区结束后回收（引用计数归零才移除）。"""
        with self._locks_guard:
            entry = self._locks.get(key)
            if entry is None:
                entry = _LockEntry(threading.Lock())
                self._locks[key] = entry
            entry.refs += 1
        entry.lock.acquire()
        try:
            yield
        finally:
            entry.lock.release()
            with self._locks_guard:
                entry.refs -= 1
                if entry.refs == 0 and self._locks.get(key) is entry:
                    del self._locks[key]

    def _active(self, logical_task_id: str) -> TaskRecord | None:
        """DB 原子查询：该逻辑任务最新 attempt 是否活跃（queued/running）。"""
        rec = self._repo.find_latest_by_logical(logical_task_id)
        if rec is not None and rec.status in ACTIVE_ATTEMPT_STATUSES:
            return rec
        return None

    def dispatch(self, *, logical_task_id: str, source: str, payload: Any) -> dict:
        """统一派发入口（R-F7-1）。返回 {"status": "dispatched"|"rejected", ...}。

        流程（R-F7-2/3）：per-key 锁内 → ①DB 活跃检查（新 attempt 行可见后的
        权威守卫）→ ②in-flight 认领检查（异步提交窗口）→ ③认领 + 派发。
        """
        with self._lock_for(logical_task_id):
            active = self._active(logical_task_id)
            if active is not None:
                # DB 守卫已接管（新 attempt 行可见）→ 清认领
                self._inflight.pop(logical_task_id, None)
                return self._reject_active(logical_task_id, source, active)

            # in-flight 认领检查（覆盖"检查通过→异步提交→行未可见"竞态窗口）
            now = time.monotonic()
            claimed_at = self._inflight.get(logical_task_id)
            if claimed_at is not None:
                if now - claimed_at < self._inflight_ttl_s:
                    return self._reject_inflight(
                        logical_task_id, source, claimed_at,
                    )
                # 陈旧认领（派发链静默失败）→ 覆盖重试
                logger.warning(
                    "F7 in-flight 认领已陈旧（%.0fs > TTL %.0fs），覆盖重派 logical=%s",
                    now - claimed_at, self._inflight_ttl_s, logical_task_id,
                )
                self._inflight.pop(logical_task_id, None)

            # 认领 + 真正派发
            self._inflight[logical_task_id] = now
            try:
                result = self._dispatch_fn(payload)
            except Exception as exc:  # noqa: BLE001 — 派发失败要可见，返回 rejected
                logger.error("F7 dispatch 失败 logical=%s source=%s: %s",
                             logical_task_id, source, exc)
                self._inflight.pop(logical_task_id, None)  # 失败即释放认领
                return {"status": "rejected", "reason": f"dispatch error: {exc}",
                        "logical_task_id": logical_task_id, "source": source}
            # 事件优先挂来源任务行（run_id 可查）；无 record 形态时挂逻辑键。
            event_key = getattr(payload, "run_id", None) or logical_task_id
            self._repo.add_event(event_key, "redispatched_requested", {
                "trigger": source, "logical_task_id": logical_task_id,
            })
            # 同步派发完成：新 attempt 行若已可见（同步 executor 形态），
            # DB 守卫即刻接管；异步形态留给 TTL/下次检查收口。
            if self._active(logical_task_id) is not None:
                self._inflight.pop(logical_task_id, None)
            return {"status": "dispatched", "logical_task_id": logical_task_id,
                    "source": source, "result": result}

    # ── 拒绝路径 ──

    def _reject_active(self, logical_task_id: str, source: str,
                       active: TaskRecord) -> dict:
        """R-F7-2: 拒绝重复派发——只记录事件（含活跃 attempt 信息）+ 通知。"""
        # reject_redispatch 已落 retry_rejected 事件（含 attempt_id/started_at/status）
        self._repo.reject_redispatch(
            logical_task_id=logical_task_id, source=source,
            detail="已有活跃 attempt 在跑",
        )
        rejected = {
            "status": "rejected",
            "reason": "active_attempt",
            "logical_task_id": logical_task_id,
            "source": source,
            "active_attempt_id": active.attempt_id,
            "active_attempt_status": active.status,
            "active_attempt_started_at": active.attempt_started_at,
        }
        if source == SOURCE_MANUAL:
            # R-F7-2: 手动路径把"已有 attempt 在跑"通知 Hermes（供向用户澄清）
            self._notify(
                f"[CC 可靠性] 重派请求被拒：已有 attempt 在跑\n"
                f"逻辑任务: {logical_task_id}\n"
                f"活跃 attempt: {active.attempt_id} ({active.status}, "
                f"started={active.attempt_started_at})\n"
                f"请求源: {source}——已记录，未重复派发。"
            )
        else:
            # R-F7-5: cron/probe 到点发现已有 attempt → 静默跳过（不打扰）
            logger.info(
                "F7 %s 重派静默跳过：逻辑任务 %s 已有活跃 attempt %s",
                source, logical_task_id, active.attempt_id,
            )
        return rejected

    def _reject_inflight(self, logical_task_id: str, source: str,
                         claimed_at: float) -> dict:
        """R-F7-3: in-flight 拒绝——上一条派发还在提交窗口内（行未可见）。"""
        self._repo.reject_redispatch(
            logical_task_id=logical_task_id, source=source,
            detail="上一条派发仍在提交窗口（in-flight）",
        )
        rejected = {
            "status": "rejected",
            "reason": "dispatch_in_progress",
            "logical_task_id": logical_task_id,
            "source": source,
            "inflight_claimed_ago_s": round(time.monotonic() - claimed_at, 3),
        }
        if source == SOURCE_MANUAL:
            self._notify(
                f"[CC 可靠性] 重派请求被拒：该任务已有一条派发在途（提交窗口内）\n"
                f"逻辑任务: {logical_task_id}\n"
                f"请求源: {source}——已记录，未重复派发。"
            )
        else:
            logger.info(
                "F7 %s 重派静默跳过：逻辑任务 %s 派发在途",
                source, logical_task_id,
            )
        return rejected

    def _notify(self, text: str) -> None:
        if self._notify_fn is None:
            logger.warning("RedispatchGate: %s", text.replace("\n", " | "))
            return
        try:
            self._notify_fn(text)
        except Exception as exc:  # noqa: BLE001 — 通知失败不阻断
            logger.warning("RedispatchGate notify 失败: %s", exc)
