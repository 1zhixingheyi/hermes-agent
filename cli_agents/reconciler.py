"""[USER-PATCH: cc-reliability-v2-20260821] 批次3 §4 运行期对账 reconciler（§5.1）。

SPEC §5.1：运行期 reconciler（不依赖 Gateway 重启）：
- PID+启动时间身份失效（连续 2 次确认）→ 落终态（aborted，error=stale worker）。
- 租约过期 → 标记 expired + 通知，不直接改写他人任务（不 kill、不覆盖）。
- Gateway 重启对账：不假装无损续跑，标 interrupted_by_restart 并通知。

身份失效判定注入 pid_identity_fn(pid) -> bool（alive?）：生产用
process_guard.is_pid_alive（+可叠加启动时间身份），测试注入可控桩。
连续 N 次（默认 2）dead 才落终态——防瞬时探活抖动误杀活任务。
daemon 周期扫描；单轮失败不杀循环。
"""

from __future__ import annotations

import logging
import threading
from typing import Callable

from cli_agents import process_guard
from cli_agents.lease import LeaseManager
from cli_agents.repository import TaskRepository

logger = logging.getLogger(__name__)

DEFAULT_CONFIRM_COUNT = 2  # 连续 2 次确认才落终态
DEFAULT_SCAN_INTERVAL_S = 60
# [USER-PATCH: cc-reliability-a2-20260822] PID 存活但租约连续过期（无有效心跳）
# 达到该次数后落 expired 终态（有界处置），不再无限期"只告警不落终态"。
DEFAULT_LEASE_ALIVE_EXPIRED_LIMIT = 3


class Reconciler:
    """运行期对账 daemon（观测+落终态，不主动 kill；kill 留给部署/人工）。"""

    def __init__(
        self, repo: TaskRepository, lease: LeaseManager, *,
        confirm_count: int = DEFAULT_CONFIRM_COUNT,
        scan_interval_s: float = DEFAULT_SCAN_INTERVAL_S,
        notify_fn: Callable[[str], None] | None = None,
        pid_identity_fn: Callable[[int], bool] | None = None,
        # [USER-PATCH: cc-reliability-a2-20260822] A2-1 PID 复用：带 starttime 的
        # 进程身份校验（默认 process_guard.pid_identity_matches）；测试注入桩。
        pid_starttime_identity_fn: Callable[[int, int], bool] | None = None,
        # PID 存活但租约连续过期 N 次（无有效心跳）→ 有界处置落 expired 终态。
        lease_alive_expired_limit: int = DEFAULT_LEASE_ALIVE_EXPIRED_LIMIT,
    ) -> None:
        self._repo = repo
        self._lease = lease
        self._confirm_count = max(1, confirm_count)
        self._interval = scan_interval_s
        self._notify_fn = notify_fn
        # 生产默认 process_guard.is_pid_alive；测试注入可控桩。
        self._pid_alive = pid_identity_fn or (
            (lambda pid: bool(pid) and process_guard.is_pid_alive(pid))
        )
        self._pid_starttime_matches = pid_starttime_identity_fn or (
            process_guard.pid_identity_matches
        )
        self._lease_alive_expired_limit = max(1, lease_alive_expired_limit)
        # 连续 dead 观察计数（run_id -> 连续次数）；扫描后清已恢复/已终态
        self._dead_streak: dict[str, int] = {}
        # [USER-PATCH: cc-reliability-final-20260822] R3：确认存活但租约过期的任务
        # 只告警一次（去重），不落终态——防每轮扫描重复通知。
        self._lease_expired_alive_notified: set[str] = set()
        # [USER-PATCH: cc-reliability-a2-20260822] "PID 存活但租约连续过期"计数
        # （有界处置：达到上限落 expired 终态）。
        self._lease_expired_alive_streak: dict[str, int] = {}
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    # ── 单次扫描（daemon 与测试共用）──

    def scan_once(self) -> dict:
        """对每个 running 任务做一次对账。返回统计
        {checked, stale_aborted, lease_expired, lease_expired_alive,
         still_healthy, dead_suspects}。
        """
        now = self._lease._now_fn()
        stats = {"checked": 0, "stale_aborted": 0, "lease_expired": 0,
                 "lease_expired_alive": 0, "still_healthy": 0, "dead_suspects": 0}
        for rec in self._repo.list_running():
            stats["checked"] += 1
            outcome = self._judge(rec, now)
            if outcome is not None:
                stats[outcome] += 1
        # 清理已终态/已不存在任务的观察计数
        active = {r.run_id for r in self._repo.list_running()}
        for rid in [k for k in self._dead_streak if k not in active]:
            self._dead_streak.pop(rid, None)
        for rid in [k for k in self._lease_expired_alive_notified if k not in active]:
            self._lease_expired_alive_notified.discard(rid)
        for rid in [k for k in self._lease_expired_alive_streak if k not in active]:
            self._lease_expired_alive_streak.pop(rid, None)
        return stats

    def _judge(self, rec, now) -> str | None:
        pid = rec.pid
        lease_expired = self._lease.is_expired(rec, now=now)

        if pid:
            # [USER-PATCH: cc-reliability-a2-20260822] PID 复用防护：有 starttime
            # 记录时用等强身份校验（PID 复用后 starttime 必变 → 判死），否则退化
            # 为仅 PID 存在性。旧记录无 pid_starttime 列 → 维持原判定语义。
            if rec.pid_starttime is not None:
                alive = self._pid_starttime_matches(pid, rec.pid_starttime)
            else:
                alive = self._pid_alive(pid)
        else:
            # 无 pid（SDK 常驻 client 无子进程 pid）：无法确认死亡。
            alive = True

        if not alive:
            # PID 身份失效：连续确认计数
            streak = self._dead_streak.get(rec.run_id, 0) + 1
            self._dead_streak[rec.run_id] = streak
            if streak < self._confirm_count:
                stats_key = "dead_suspects"
                self._repo.add_event(rec.run_id, "pid_dead_suspect", {
                    "pid": pid, "streak": streak, "confirm_required": self._confirm_count,
                })
                return stats_key
            # 连续 N 次确认 dead → 强 CAS 落终态 aborted（stale worker）。
            # [USER-PATCH: cc-reliability-final-20260822] R3：携带扫描时刻的
            # status+owner+fence；若期间 fence 被续租递增（worker 实为存活）或
            # 行被接管，写入失败——不做错误终态化。
            self._dead_streak.pop(rec.run_id, None)
            ok = self._repo._transition_terminal_cas(
                rec.run_id, "aborted",
                error=f"stale worker: pid={pid} 连续 {streak} 次确认身份失效",
                expected_status="running",
                expected_owner=rec.owner_instance_id,
                expected_fence=rec.fencing_token,
            )
            if not ok:
                self._repo.add_event(rec.run_id, "stale_abort_skipped", {
                    "pid": pid, "streak": streak,
                    "expected_owner": rec.owner_instance_id,
                    "expected_fence": rec.fencing_token,
                })
                return "still_healthy"
            self._repo.add_event(rec.run_id, "stale_aborted", {
                "pid": pid, "streak": streak,
            })
            self._notify(
                f"[CC 可靠性] 运行期对账：任务 worker 身份失效（stale_aborted）\n"
                f"run_id: {rec.run_id}\npid: {pid} 连续 {streak} 次确认不可达\n"
                f"已落终态 aborted，不再烧配额。"
            )
            return "stale_aborted"

        # pid 活着（或常驻无 pid）：租约过期
        if lease_expired:
            if pid:
                # [USER-PATCH: cc-reliability-a2-20260822] PID 存活但无有效心跳：
                # 有界处置——连续 N 次扫描都"存活+过期"说明心跳确实失效，落
                # expired 终态；未达上限只观察 + 通知（去重），不落终态。
                streak = self._lease_expired_alive_streak.get(rec.run_id, 0) + 1
                self._lease_expired_alive_streak[rec.run_id] = streak
                if streak >= self._lease_alive_expired_limit:
                    self._lease_expired_alive_streak.pop(rec.run_id, None)
                    self._lease_expired_alive_notified.discard(rec.run_id)
                    ok = self._repo.mark_expired(
                        rec.run_id,
                        detail=(
                            f"lease expired {streak} 次且无有效心跳 "
                            f"(owner={rec.owner_instance_id})"
                        ),
                        expected_owner=rec.owner_instance_id,
                        expected_fence=rec.fencing_token,
                    )
                    if not ok:
                        return "still_healthy"
                    self._repo.add_event(rec.run_id, "lease_expired", {
                        "owner_instance_id": rec.owner_instance_id,
                        "lease_expires_at": rec.lease_expires_at,
                        "pid": pid,
                        "consecutive": streak,
                    })
                    self._notify(
                        f"[CC 可靠性] 租约连续 {streak} 次过期且无有效心跳（expired）\n"
                        f"run_id: {rec.run_id}\npid: {pid} 进程存活但心跳失效\n"
                        f"已标记 expired（有界处置），未 kill。"
                    )
                    return "lease_expired"
                if rec.run_id in self._lease_expired_alive_notified:
                    return "lease_expired_alive"
                self._lease_expired_alive_notified.add(rec.run_id)
                self._repo.add_event(rec.run_id, "lease_expired_alive", {
                    "owner_instance_id": rec.owner_instance_id,
                    "lease_expires_at": rec.lease_expires_at,
                    "pid": pid,
                    "streak": streak,
                })
                self._notify(
                    f"[CC 可靠性] 租约过期但 worker 进程仍存活（未标终态）\n"
                    f"run_id: {rec.run_id}\npid: {pid} 进程存活但租约已过期\n"
                    f"确认存活不落终态，仅告警——请核查心跳是否失效。"
                )
                return "lease_expired_alive"
            # 无 pid（SDK 常驻）：无法确认存活 → 强 CAS 标 expired，不 kill、不改写他人任务
            ok = self._repo.mark_expired(
                rec.run_id, detail=f"lease expired (owner={rec.owner_instance_id})",
                expected_owner=rec.owner_instance_id, expected_fence=rec.fencing_token,
            )
            if not ok:
                return "still_healthy"
            self._repo.add_event(rec.run_id, "lease_expired", {
                "owner_instance_id": rec.owner_instance_id,
                "lease_expires_at": rec.lease_expires_at,
                "pid": pid,
            })
            self._notify(
                f"[CC 可靠性] 租约过期（expired，观测不杀）\n"
                f"run_id: {rec.run_id}\nSDK 常驻任务租约已过期且无法确认存活\n"
                f"已标记 expired，未 kill。如需回收请人工处理。"
            )
            return "lease_expired"

        # 健康：清除连续 dead 观察 + 过期告警去重（下次再过期仍会告警）+ 过期计数
        self._dead_streak.pop(rec.run_id, None)
        self._lease_expired_alive_streak.pop(rec.run_id, None)
        self._lease_expired_alive_notified.discard(rec.run_id)
        return "still_healthy"

    # ── 重启对账（§4：不假装无损续跑）──

    def reconcile_restart(self, exclude_owner: str | None = None) -> int:
        """Gateway 重启后对账：running 任务标 interrupted_by_restart + 通知。

        不 kill（进程是网关子进程，网关重启后它们多数已死；活的由部署层处理），
        只明确标记"被重启打断"，供 Hermes 决定是否重派。
        exclude_owner：跳过 owner 等于本实例的任务（本进程自己的在跑任务不是
        "被重启打断"）——生产在 infra 初始化时传入当前 owner_instance_id，
        使该函数任意时刻调用都安全（幂等防御）。
        """
        count = 0
        for rec in self._repo.list_running():
            if exclude_owner and rec.owner_instance_id == exclude_owner:
                continue
            # [USER-PATCH: cc-reliability-final-20260822] R3：带 owner/fence CAS。
            ok = self._repo.mark_interrupted_by_restart(
                rec.run_id, detail=f"gateway restart (owner={rec.owner_instance_id})",
                expected_owner=rec.owner_instance_id, expected_fence=rec.fencing_token,
            )
            if not ok:
                continue
            self._repo.add_event(rec.run_id, "interrupted_by_restart", {
                "owner_instance_id": rec.owner_instance_id,
                "started_at": rec.started_at,
            })
            count += 1
        if count:
            self._notify(
                f"[CC 可靠性] Gateway 重启对账：{count} 个 in-flight 任务标记 "
                f"interrupted_by_restart（不假装无损续跑），已通知 Hermes 决定是否重派。"
            )
        return count

    def _notify(self, text: str) -> None:
        if self._notify_fn is None:
            logger.warning("Reconciler: %s", text.replace("\n", " | "))
            return
        try:
            self._notify_fn(text)
        except Exception as exc:  # noqa: BLE001 — 告警失败不杀对账主循环
            logger.warning("Reconciler notify 失败: %s", exc)

    # ── daemon 控制 ──

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return

        def _loop() -> None:
            while not self._stop.wait(self._interval):
                try:
                    self.scan_once()
                except Exception as exc:  # noqa: BLE001 — 单轮失败不杀 daemon
                    logger.warning("Reconciler scan error: %s", exc)

        self._thread = threading.Thread(target=_loop, daemon=True, name="cc-reconciler")
        self._thread.start()
        logger.info("Reconciler started (confirm_count=%d interval=%.0fs)",
                    self._confirm_count, self._interval)

    def stop(self, timeout: float = 5.0) -> bool:
        """停止对账。True=线程已退出；False=超时仍未退出（保留引用，可再次 join）。

        [USER-PATCH: cc-reliability-a2-20260822] A2-1：join 超时不强清 _thread、不
        clear _stop——阻塞在 scan_once() 的线程仍存活时，clear 会释放它继续跑第二轮
        扫描（旧 bug）。正确做法：_stop 一经 set 不再 clear，线程从阻塞恢复后看到
        stop 即退出；只有确认退出才清引用 + 复位事件（允许下次 start）。
        """
        self._stop.set()
        thread = self._thread
        if thread is None:
            return True
        thread.join(timeout=timeout)
        if not thread.is_alive():
            self._thread = None
            self._stop.clear()
            return True
        return False
