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

in-flight 认领语义：dispatch() 在锁内同步记 logical → (token, monotonic 时刻)；
新 attempt 行在 DB 可见（queued/running）后由 DB 守卫接管、即刻清认领。

[USER-PATCH: cc-reliability-a2-2-20260822] A2-2 Codex Major-4：认领不再固定保留
到 TTL——异步 dispatch_fn 返回 DispatchClaimHandle（可完成 handle），gate 经
on_settle 注册收口回调，生产侧在 runner started/completed/failed 时 settle：
started 且 attempt 行已可见 → claim 迁移给 DB 守卫；completed/failed → 释放。
settle 带 token 身份匹配，不会误清新一次派发的认领。TTL（默认 600s）降级为
"settle 链丢失"的兜底（惰性清扫：任一 dispatch 顺带回收全部陈旧 claim，只派
发一次的 logical key 不再永久滞留）。

dispatch() 返回 {"status": "dispatched"|"rejected", ...}，rejected 载荷含活跃
attempt 信息（attempt_id/status/started_at）或 in-flight 信息，供上层通知
Hermes 澄清。
"""

from __future__ import annotations

import contextlib
import logging
import threading
import time
import uuid
from typing import Any, Callable

from cli_agents.repository import TaskRecord, TaskRepository

logger = logging.getLogger(__name__)

SOURCE_MANUAL = "manual"
SOURCE_CRON = "cron"
SOURCE_PROBE = "probe"

DEFAULT_INFLIGHT_TTL_S = 600.0  # in-flight 认领陈旧阈值（见模块 docstring）

# [USER-PATCH: cc-reliability-a2-2-20260822] A2-2 Codex Major-4：claim 生命周期
# settle 事件——dispatch handle 在 runner 生命周期点触发。
SETTLE_STARTED = "started"
SETTLE_COMPLETED = "completed"
SETTLE_FAILED = "failed"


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


class _InflightClaim:
    """[USER-PATCH: cc-reliability-a2-2-20260822] A2-2：带身份 token 的 in-flight
    认领。token 使 settle 回调只收口自己那次派发的认领——attempt A 的迟到
    settle 不会误删 attempt B 已认领的新条目（claim 已被收口/覆盖时 no-op）。"""

    __slots__ = ("token", "claimed_at")

    def __init__(self, token: str, claimed_at: float) -> None:
        self.token = token
        self.claimed_at = claimed_at


class DispatchClaimHandle:
    """[USER-PATCH: cc-reliability-a2-2-20260822] A2-2 Codex Major-4：异步派发的
    可完成 handle。

    dispatch_fn 提交异步 runner 后返回本 handle；gate.dispatch 检测返回值带
    on_settle 即注册收口回调。生产侧（tools 层）在 runner 的生命周期点调
    settle(SETTLE_STARTED/COMPLETED/FAILED)，claim 随 runner 真实进度收口，
    不再固定保留 TTL。注册晚于 settle（runner 先于 gate 注册开跑）时回放最后
    一次事件（gate 侧 token 匹配保证幂等）。回调异常吞掉——收口失败只影响
    claim 清理（TTL 兜底），绝不杀 runner 线程。

    payload：透出给 dispatch() 返回载荷的可序列化内容（handle 本身不下发）。
    """

    def __init__(self, payload: Any = None) -> None:
        self._lock = threading.Lock()
        self._callbacks: list[Callable[[str], None]] = []
        self._last_kind: str | None = None
        self.payload = payload

    def settle(self, kind: str) -> None:
        with self._lock:
            self._last_kind = kind
            callbacks = list(self._callbacks)
        for cb in callbacks:
            try:
                cb(kind)
            except Exception as exc:  # noqa: BLE001 — 回调失败不杀 runner
                logger.warning("DispatchClaimHandle settle 回调失败: %s", exc)

    def on_settle(self, callback: Callable[[str], None]) -> None:
        replay: str | None = None
        with self._lock:
            self._callbacks.append(callback)
            if self._last_kind is not None:
                replay = self._last_kind
        if replay is not None:
            callback(replay)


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
        # in-flight 认领：logical -> _InflightClaim（R-F7-3 竞态窗口护栏）。
        # [USER-PATCH: cc-reliability-a2-2-20260822] 值从 float 时刻改为带 token
        # 的 claim（settle 身份匹配，见 _InflightClaim）。
        self._inflight: dict[str, _InflightClaim] = {}
        # [USER-PATCH: cc-reliability-a2-2-20260822] _inflight 专用守卫锁：settle
        # 回调来自 runner 线程（不持 per-key 锁），与 dispatch 并发读写该字典；
        # 且 dispatch 持 per-key 锁期间 on_settle 同步回放会调 _settle_claim，
        # 复用 per-key 锁即自死锁——故独立成锁。锁序固定 per-key → guard，无环。
        self._inflight_guard = threading.Lock()

    @contextlib.contextmanager
    def _lock_for(self, key: str):
        """取（或创建）per-key 锁并加锁；临界区结束后回收（引用计数归零才移除）。

        [USER-PATCH: cc-reliability-a2-2-20260822] A2-2 Codex Minor-1：acquire 纳入
        外层 try/finally + acquired 标记——refs 已递增后阻塞在 acquire() 时收到
        SIGINT（KeyboardInterrupt）也保证引用递减、entry 回收；未成功 acquire
        绝不 release（release 只在 acquired 后的路径执行）。残余的纳秒级窗口
        （refs 登记与 try 之间）不设防：SIGINT 只中断主线程（Python 信号语义），
        而生产 dispatch 全在后台线程；主线程可观测的阻塞窗口是 acquire()。
        """
        with self._locks_guard:
            entry = self._locks.get(key)
            if entry is None:
                entry = _LockEntry(threading.Lock())
                self._locks[key] = entry
            entry.refs += 1
        acquired = False
        try:
            entry.lock.acquire()
            acquired = True
            yield
        finally:
            if acquired:
                entry.lock.release()
            with self._locks_guard:
                entry.refs -= 1
                if entry.refs == 0 and self._locks.get(key) is entry:
                    del self._locks[key]

    def _active(self, logical_task_id: str) -> TaskRecord | None:
        """DB 原子查询：该逻辑任务是否存在任一活跃 attempt（queued/running）。

        [USER-PATCH: cc-reliability-a2-2-20260822] A2-2 Codex Major-4：从"只看
        最新一行"改为任一活跃行——最新 attempt 已终态而更早 attempt 仍活跃的
        竞态窗口下，latest-only 会漏判放行重复派发。
        """
        return self._repo.find_active_by_logical(logical_task_id)

    def dispatch(self, *, logical_task_id: str, source: str, payload: Any) -> dict:
        """统一派发入口（R-F7-1）。返回 {"status": "dispatched"|"rejected", ...}。

        流程（R-F7-2/3）：per-key 锁内 → ①惰性清扫陈旧认领 → ②DB 活跃检查
        （新 attempt 行可见后的权威守卫）→ ③in-flight 认领检查（异步提交窗口）
        → ④认领 + 派发（异步形态注册 settle 回调）。
        """
        with self._lock_for(logical_task_id):
            now = time.monotonic()
            # [USER-PATCH: cc-reliability-a2-2-20260822] A2-2：惰性清扫——任一
            # dispatch 顺带回收全部超 TTL 的陈旧认领。只派发一次的 logical key
            # 不再有第二次 dispatch 时，其认领由 settle 回调收口；settle 链丢失
            # （极端：runner 线程被杀）时靠这里在下次任一派发时兜底，字典不
            # 无限增长。
            self._sweep_stale_claims(now)

            active = self._active(logical_task_id)
            if active is not None:
                # DB 守卫已接管（新 attempt 行可见）→ 清认领（guard 内，见 __init__）
                with self._inflight_guard:
                    self._inflight.pop(logical_task_id, None)
                return self._reject_active(logical_task_id, source, active)

            # in-flight 认领检查（覆盖"检查通过→异步提交→行未可见"竞态窗口）
            with self._inflight_guard:
                claim = self._inflight.get(logical_task_id)
            if claim is not None:
                return self._reject_inflight(logical_task_id, source, claim)

            # 认领 + 真正派发
            token = uuid.uuid4().hex[:12]
            with self._inflight_guard:
                self._inflight[logical_task_id] = _InflightClaim(token, now)
            try:
                result = self._dispatch_fn(payload)
            except Exception as exc:  # noqa: BLE001 — 派发失败要可见，返回 rejected
                logger.error("F7 dispatch 失败 logical=%s source=%s: %s",
                             logical_task_id, source, exc)
                with self._inflight_guard:
                    self._inflight.pop(logical_task_id, None)  # 失败即释放认领
                return {"status": "rejected", "reason": f"dispatch error: {exc}",
                        "logical_task_id": logical_task_id, "source": source}
            # 事件优先挂来源任务行（run_id 可查）；无 record 形态时挂逻辑键。
            event_key = getattr(payload, "run_id", None) or logical_task_id
            self._repo.add_event(event_key, "redispatched_requested", {
                "trigger": source, "logical_task_id": logical_task_id,
            })
            # [USER-PATCH: cc-reliability-a2-2-20260822] A2-2 Codex Major-4：异步
            # 派发形态——dispatch_fn 返回 DispatchClaimHandle 时注册 settle 回调
            # （started 迁移 / completed·failed 释放），claim 随 runner 真实进度
            # 收口，不再固定保留到 TTL。handle 不透出（不可序列化），载荷用其
            # 公开 payload。
            result_out: Any = result
            on_settle = getattr(result, "on_settle", None)
            if callable(on_settle):
                on_settle(
                    lambda kind: self._settle_claim(logical_task_id, token, kind)
                )
                result_out = getattr(result, "payload", None)
            # 同步派发完成：新 attempt 行若已可见（同步 executor 形态），
            # DB 守卫即刻接管；异步形态由 settle 回调/TTL 收口。
            if self._active(logical_task_id) is not None:
                with self._inflight_guard:
                    cur = self._inflight.get(logical_task_id)
                    if cur is not None and cur.token == token:
                        del self._inflight[logical_task_id]
            return {"status": "dispatched", "logical_task_id": logical_task_id,
                    "source": source, "result": result_out}

    # ── [USER-PATCH: cc-reliability-a2-2-20260822] claim 生命周期收口 ──

    def _settle_claim(self, logical_task_id: str, token: str, kind: str) -> None:
        """A2-2 Codex Major-4：dispatch handle 的生命周期回调收口 claim。

        - token 不匹配（claim 已被收口/被新一次派发覆盖）→ no-op，绝不误删
          新认领；
        - started：attempt 行已可见 → claim 迁移给 DB 守卫（清认领）；行未
          可见（仍在提交窗口）→ 保留；
        - completed/failed：终局释放（旧 attempt 已终态/失败，重派合法）。

        [USER-PATCH: cc-reliability-a2-2-20260822] 全程持 _inflight_guard：校验
        与删除之间不再有可插入窗口（迟到 settle 与 sweep 覆盖/新派发并发时，
        无条件 pop 会误删新认领、重新打开重复派发窗口）。删除用对象身份匹配
        （_discard_locked）——guard 内校验后即使 claim 被并发方替换/清除，
        也绝不越权删别人的条目。
        """
        with self._inflight_guard:
            claim = self._inflight.get(logical_task_id)
            if claim is None or claim.token != token:
                return
            if kind == SETTLE_STARTED:
                try:
                    visible = (
                        self._repo.find_active_by_logical(logical_task_id)
                        is not None
                    )
                except Exception as exc:  # noqa: BLE001 — 查询失败保守保留（TTL 兜底）
                    logger.warning(
                        "F7 settle(started) 活跃检查失败 logical=%s: %s",
                        logical_task_id, exc,
                    )
                    return
                if visible:
                    self._discard_locked(logical_task_id, claim)
                return
            self._discard_locked(logical_task_id, claim)
        logger.info(
            "F7 in-flight 认领随 runner %s 释放 logical=%s", kind, logical_task_id,
        )

    def _discard_locked(self, key: str, expect: _InflightClaim) -> None:
        """[USER-PATCH: cc-reliability-a2-2-20260822] 仅当 key 处仍是 expect 这个
        对象时删除（须持 _inflight_guard 调用）——身份匹配的收口原语。"""
        if self._inflight.get(key) is expect:
            del self._inflight[key]

    def _sweep_stale_claims(self, now: float) -> None:
        """A2-2：惰性清扫超 TTL 的陈旧认领（派发链静默失败的兜底）。"""
        with self._inflight_guard:
            stale = [
                (key, c.claimed_at) for key, c in self._inflight.items()
                if now - c.claimed_at >= self._inflight_ttl_s
            ]
            for key, claimed_at in stale:
                logger.warning(
                    "F7 in-flight 认领已陈旧（%.0fs > TTL %.0fs），惰性清扫 key=%s",
                    now - claimed_at, self._inflight_ttl_s, key,
                )
                self._inflight.pop(key, None)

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
                         claim: _InflightClaim) -> dict:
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
            "inflight_claimed_ago_s": round(time.monotonic() - claim.claimed_at, 3),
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
