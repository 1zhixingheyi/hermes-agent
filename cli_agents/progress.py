"""[USER-PATCH: cc-reliability-v2-20260821] §3 无进展观测（批次2 B，观测模式）。

SPEC-CC-SDK-RELIABILITY-V2 §4.2：只记录 + 告警，不自动杀（B3/B4）。

三件套：
- ProgressTracker：execute() 运行期挂在 backend 消息流上，把每条消息映射为
  phase（thinking / tool_running）并刷新 last_event_at / last_progress_at；
  429/1302 退避时显式记 next_retry_at（B2）。
- StallMonitor：daemon 线程周期扫描 running 任务——静默超阈值（默认 600s，
  可配 cc_progress.stall_threshold_s）→ 只标 stalled_suspected + 事件落库 +
  告警钩子（B3），**不自动取消**；auto_cancel 开关默认 OFF（B4，P3 灰度）。
- 退避豁免（B2）：next_retry_at 未到期 → 不触发无进展判定（429 冷却是
  已知静默，不是卡死）。

时间可注水：now_fn 可注入（测试把 last_event_at 拨回过去即可模拟 600s 静默，
不必真等 10 分钟）。

[USER-PATCH: ccsdk-a1fix-20260830] G3 残余风险（auto_cancel 开启时的已知局限）：
SDK 只在收到消息时刷新 last_event_at（claude_sdk.py on_event 回调）——一个
合法但连续 ~15 分钟无 SDK 消息的工具调用（大文件读/长思考/无流式输出的长
工具）仍会满足恢复条件。本版防护是"防抖"（连续 2 个扫描周期、间隔 ≥
recovery_grace_s/2 都满足恢复条件才真正 interrupt），只收窄误杀窗口、防瞬时
误判，**不消除**误杀可能。完整解（工具态/心跳豁免：tool_running 期间冻结
静默计时或要求更高的专用阈值）属后续项，见 cli_agents/README.md。
"""

from __future__ import annotations

import logging
import threading
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from cli_agents.repository import TaskRecord, TaskRepository

logger = logging.getLogger(__name__)

# phase 词汇表（B1）
PHASE_THINKING = "thinking"
PHASE_TOOL_RUNNING = "tool_running"
PHASE_WAITING_PROVIDER = "waiting_provider"
PHASE_RATE_LIMITED = "rate_limited"
PHASE_BACKOFF = "backoff"
PHASE_STALLED_SUSPECTED = "stalled_suspected"
# [USER-PATCH: cc-backend-followup-20260830] 需求B：二阶段恢复已触发的持久标记
# （防重入：phase != stalled_suspected 后续扫描不再触发恢复动作）。
PHASE_STALLED_RECOVERING = "stalled_recovering"

# 进展性 phase（刷新 last_progress_at；waiting/backoff/stalled 是"无事件"态，
# 由 monitor 推导，不算进展）
_PROGRESS_PHASES = frozenset({PHASE_THINKING, PHASE_TOOL_RUNNING})

DEFAULT_STALL_THRESHOLD_S = 600  # B3 默认 600s
DEFAULT_SCAN_INTERVAL_S = 60
# [USER-PATCH: cc-backend-followup-20260830] 需求B：二阶段独立宽限窗——首次
# stalled_suspected 标记后再静默这么久（默认 300s）才允许恢复动作。与阈值
# 独立配置（recovery_grace_s），两段合计 = 实际最小静默时长（600+300=900s）。
DEFAULT_RECOVERY_GRACE_S = 300
# 静默软阈值（waiting_provider 信息态）：超过静默 1/3 阈值即标记"等 provider"，
# 让 Hermes 在 stalled 之前就能看到"活着但没说话"。
_WAITING_RATIO = 3

_TS_FORMAT = "%Y-%m-%d %H:%M:%S"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def fmt_ts(dt: datetime) -> str:
    return dt.strftime(_TS_FORMAT)


def parse_ts(raw: str | None) -> datetime | None:
    """[USER-PATCH: cc-reliability-final-20260822] 统一时间戳解析：一律转 UTC。

    支持三种输入，全部归一为 aware UTC：
    - 显式 offset（"2026-08-22 10:00:00+08:00"）→ astimezone 换算到 UTC；
    - `Z` 后缀（"2026-08-22T10:00:00Z"）→ 归一为 +00:00；
    - naive UTC（"2026-08-22 10:00:00"，repo 旧格式）→ 视为 UTC（无换算）。
    旧实现用 `.replace(tzinfo=utc)` 处理显式 offset，会把 +08:00 的墙钟时间
    直接贴成 UTC（10:00+08:00 误判成 10:00 UTC，应为 02:00 UTC）——已修正。
    """
    if not raw:
        return None
    s = raw.strip()
    if not s:
        return None
    try:
        # 'Z' → '+00:00'（3.11 fromisoformat 已支持 Z，显式归一更稳，兼容旧解释器）
        if s.endswith("Z") or s.endswith("z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
    except (TypeError, ValueError):
        # 兜底旧格式（naive "%Y-%m-%d %H:%M:%S"）：fromisoformat 覆盖不到时再试
        try:
            dt = datetime.strptime(s, _TS_FORMAT)
        except (TypeError, ValueError):
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)  # naive → 视为 UTC
    else:
        dt = dt.astimezone(timezone.utc)  # 显式 offset → 统一转 UTC
    return dt


class ProgressTracker:
    """单次 execute() 的观测挂件：backend 消息流 → tasks 观测列。

    executor 每次 spawn 前构造一个，把 on_event 回调传给 backend。
    backend 每收到一条 SDK 消息调一次 on_event(phase)；429 退避路径调
    on_backoff(next_retry_at)。
    """

    def __init__(self, repo: TaskRepository, run_id: str, *, now_fn=utc_now) -> None:
        self._repo = repo
        self._run_id = run_id
        self._now_fn = now_fn

    def on_start(self) -> None:
        """spawn 开始：初始化观测列（stalled_suspected 判定的基准时刻）。"""
        now = fmt_ts(self._now_fn())
        self._repo.update_progress(
            self._run_id, phase=PHASE_WAITING_PROVIDER,
            last_event_at=now, last_progress_at=now,
        )

    def on_event(self, event: dict) -> None:
        """backend 消息流回调（统一 dict 协议，backend 只需构造事件）：
        {"phase": "thinking"|"tool_running"|...} 或
        {"phase": "rate_limited", "next_retry_at": "<ISO>"}（429 退避，B2）。

        stalled_suspected 后恢复事件会自然清除（phase 被覆盖为实际阶段）。"""
        phase = (event or {}).get("phase") or PHASE_WAITING_PROVIDER
        now = fmt_ts(self._now_fn())
        nra = (event or {}).get("next_retry_at")
        self._repo.update_progress(
            self._run_id, phase=phase, last_event_at=now,
            last_progress_at=now if phase in _PROGRESS_PHASES else None,
            next_retry_at=nra,
        )

    def on_backoff(self, next_retry_at: datetime | str) -> None:
        """B2: 429/1302 显式记录退避截止（退避期间 monitor 不做无进展判定）。"""
        raw = next_retry_at if isinstance(next_retry_at, str) else fmt_ts(next_retry_at)
        self.on_event({"phase": PHASE_RATE_LIMITED, "next_retry_at": raw})

    def on_finish(self, status: str) -> None:
        """终态：清退避标记 + phase 落终态（stalled 判定不再适用于本任务）。"""
        self._repo.update_progress(self._run_id, phase=status, clear_next_retry=True)


class StallMonitor:
    """无进展观测 daemon（B1-B4）+ 两阶段安全自愈（followup-20260830 需求B）。

    阶段一（观测，默认始终开启）：静默超 stall_threshold_s → 标
    stalled_suspected + 事件落库 + 告警，不杀任务。

    阶段二（恢复，auto_cancel=True 且 cancel_fn 注入时才生效）：stalled_
    suspected 标记后，经独立 recovery_grace_s 宽限窗仍无任何 event/progress
    （silent_s >= threshold + grace）→ 触发一次恢复动作（cancel_fn(run_id)）。
    恢复动作应为"精确 interrupt/invalidate 当前 run 绑定的 backend"（tools
    层经 RunBackendRegistry 解析，见 run_binding.py）——动作后由原 Executor/
    lease/fencing/terminal CAS 收口终态，本类不写成功/失败终态、不重派。

    [USER-PATCH: ccsdk-a1fix-20260830] G3 防抖（长工具误杀防护，最小实现）：
    恢复条件满足后不立即 interrupt——同一 run 必须连续 2 个扫描周期、且两次
    判定实际间隔 ≥ recovery_grace_s/2，都满足恢复条件才真正触发。中途任何
    一轮不再满足（任务说话/进 backoff 窗）→ 防抖重置。残余风险见模块
    docstring（完整心跳/工具态豁免属后续项）。

    [USER-PATCH: ccsdk-a1fix-20260830] G2 恢复事件四态（防假成功）：
    requested → sent → confirmed / failed。旧版在调用 cancel_fn 之前就写
    stall_recovery_triggered 事件 + "已精确 interrupt"成功口吻告警——若
    cancel_fn 因无绑定/身份不匹配/不支持 interrupt 而未动作，调用方完全
    不知情（Codex 复审实锤）。现改为：
    - stall_recovery_requested：决定发起恢复（防抖通过，此时尚未调用）；
    - stall_recovery_sent：cancel_fn 调用完成且结果 status=="sent"（或旧
      协议无返回值但未抛异常）——只声明"动作已发出"，不声明任务已死；
    - stall_recovery_confirmed：后续扫描确认 run 已进入终态（interrupt 后
      executor/lease/CAS 收口）才写；
    - stall_recovery_failed：cancel_fn 抛异常/返回 failed（豁免也算——豁免
      即本次恢复未动作，必须可观测）或 confirm 窗口超时仍 running。
    旧 stall_recovery_triggered 事件已移除（其语义即假成功源头）。

    每 run 至多触发一次恢复：DB phase 落 stalled_recovering（持久防重入，
    在 requested 时写入——"恢复流程已启动"是事实，不宣称动作已发生）
    + 进程内 _recovered 集合（防 phase 被新事件覆盖后二次累积再触发）。

    Args:
        repo: 任务仓库。
        stall_threshold_s: 静默判定阈值（默认 600，config cc_progress.stall_threshold_s）。
        scan_interval_s: 扫描周期（默认 60）。
        auto_cancel: 默认 False（B4）。True 时启用两阶段恢复链（不是旧版的
                     "一阶段立即取消"——旧语义会误杀长工具任务，已按施工单
                     followup-20260830 重定义为两阶段）。
        recovery_grace_s: 二阶段独立宽限窗（默认 300，config
                     cc_progress.recovery_grace_s）。防抖间隔 = max(grace/2, 0)。
        notify_fn: 告警钩子（飞书经 Hermes 现有通知设施接线，tools 层注入；
                   本模块不 import gateway——cli_agents 保持独立可测）。
        cancel_fn: 恢复动作（run_id -> dict | None）。auto_cancel=False 时
                   永不调用。返回 dict {"status": "sent"|"failed", "reason":
                   str, ...}（tools 层 _stall_recover 协议）——status 会被
                   消费并落 sent/failed 事件；返回 None（旧协议/测试桩）且
                   未抛异常视为 sent。
        now_fn: 时钟注入（测试注水）。
    """

    def __init__(
        self, repo: TaskRepository, *,
        stall_threshold_s: float = DEFAULT_STALL_THRESHOLD_S,
        scan_interval_s: float = DEFAULT_SCAN_INTERVAL_S,
        auto_cancel: bool = False,
        recovery_grace_s: float = DEFAULT_RECOVERY_GRACE_S,
        notify_fn: Callable[[str], None] | None = None,
        cancel_fn: Callable[[str], Any] | None = None,
        now_fn=utc_now,
    ) -> None:
        self._repo = repo
        self._threshold = stall_threshold_s
        self._interval = scan_interval_s
        self._auto_cancel = auto_cancel
        self._recovery_grace_s = max(0.0, recovery_grace_s)
        self._notify_fn = notify_fn
        self._cancel_fn = cancel_fn
        self._now_fn = now_fn
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        # [需求B] 进程内每 run 一次恢复的防重集合（DB phase 是第一道防线，
        # 此集合防"phase 被恢复后的新事件覆盖、静默再次累积"的二次触发）。
        self._recovered: set[str] = set()
        # [USER-PATCH: ccsdk-a1fix-20260830] G3 防抖状态：run_id → 首次满足
        # 完整恢复条件（silent ≥ threshold+grace 且开关/防重入全过）的时刻。
        # 连续第 2 个周期且实际间隔 ≥ grace/2 才触发；任一轮不再满足即重置。
        self._recover_armed: dict[str, datetime] = {}
        # [USER-PATCH: ccsdk-a1fix-20260830] G2 confirm 轮询：run_id →
        # sent 时刻 + confirm 窗口（deadline）。后续扫描确认 run 终态 →
        # confirmed 事件；超 deadline 仍 running → failed（unconfirmed）。
        self._pending_confirm: dict[str, datetime] = {}
        # G2 确认窗：给 executor/lease/CAS 收口的时间。取 grace（默认 300s，
        # interrupt 后收口是毫秒-秒级，300s 足够宽）；grace=0 的激进配置也给
        # 至少 60s（零窗口会把一切 sent 立即判 failed，失去确认意义）。
        self._confirm_window_s = max(self._recovery_grace_s, 60.0)

    # ── 单次扫描（daemon 与测试共用；返回 (stalled, waiting) 计数）──
    def scan_once(self) -> tuple[int, int]:
        now = self._now_fn()
        stalled = waiting = 0
        running_ids: set[str] = set()
        for rec in self._repo.list_running():
            running_ids.add(rec.run_id)
            judged = self._judge(rec, now)
            # [需求B] stalled_recovering 也计入停滞类（恢复已触发但任务行
            # 仍 running——终态由 executor 收口前的窗口）。
            if judged in (PHASE_STALLED_SUSPECTED, PHASE_STALLED_RECOVERING):
                stalled += 1
            elif judged == PHASE_WAITING_PROVIDER:
                waiting += 1

        # [USER-PATCH: ccsdk-a1fix-20260830] G3：本轮已终态的 run 的防抖
        # 记录直接清掉（防 dict 泄漏；"连续"语义随之自然重置）。
        for rid in list(self._recover_armed):
            if rid not in running_ids:
                del self._recover_armed[rid]

        # [USER-PATCH: ccsdk-a1fix-20260830] G2：sent 之后的终态确认轮询
        # （confirmed 只在 run 真正进入终态后写——防假成功的关键一环）。
        self._check_pending_confirms(now)
        return stalled, waiting

    def _check_pending_confirms(self, now: datetime) -> None:
        """G2：确认已 sent 的恢复动作是否让 run 进入终态。

        终态（status != running，executor/lease/CAS 收口）→ confirmed 事件；
        超过 confirm 窗口仍 running → failed 事件（interrupt 未让阻塞流退出，
        需人工介入）。确认/超时后条目出清（每 run 至多一条）。
        """
        for rid in list(self._pending_confirm):
            deadline = self._pending_confirm[rid]
            try:
                rec = self._repo.get(rid)
            except Exception as exc:  # noqa: BLE001 — 仓库异常不杀扫描
                logger.warning("StallMonitor confirm 查询失败 %s: %s", rid, exc)
                continue
            if rec is None:
                del self._pending_confirm[rid]
                continue
            if rec.status != "running":
                del self._pending_confirm[rid]
                try:
                    self._repo.add_event(rid, "stall_recovery_confirmed", {
                        "final_status": rec.status,
                    })
                except Exception as exc:  # noqa: BLE001 — 事件尽力写
                    logger.warning(
                        "StallMonitor confirmed 事件写入失败 %s: %s", rid, exc,
                    )
            elif now >= deadline:
                del self._pending_confirm[rid]
                try:
                    self._repo.add_event(rid, "stall_recovery_failed", {
                        "reason": (f"confirm 窗口 {int(self._confirm_window_s)}s "
                                   f"超时，run 仍 running（interrupt 未能让阻塞流退出）"),
                        "final_status": rec.status,
                    })
                except Exception as exc:  # noqa: BLE001 — 事件尽力写
                    logger.warning(
                        "StallMonitor confirm 超时事件写入失败 %s: %s", rid, exc,
                    )
                self._alert(
                    f"[CC 可靠性] 停滞恢复 sent 后 {int(self._confirm_window_s)}s "
                    f"仍未确认终态（stall_recovery_failed/unconfirmed）\n"
                    f"run_id: {rid}\ninterrupt 未让阻塞流退出，需人工核查。"
                )

    def _judge(self, rec: TaskRecord, now: datetime) -> str | None:
        # B2 退避豁免：next_retry_at 未到期 → 显式 backoff，不触发无进展判定
        nra = parse_ts(rec.next_retry_at)
        if nra is not None and now < nra:
            # [ccsdk-a1fix-20260830] G3：退避是已知静默 → 防抖重置
            self._recover_armed.pop(rec.run_id, None)
            if rec.phase != PHASE_BACKOFF:
                self._repo.update_progress(rec.run_id, phase=PHASE_BACKOFF)
            return PHASE_BACKOFF

        # 基准时刻：last_event_at 优先，回退 started_at/created_at（旧任务兼容）
        base = parse_ts(rec.last_event_at) or parse_ts(rec.started_at) or parse_ts(rec.created_at)
        if base is None:
            self._recover_armed.pop(rec.run_id, None)
            return None
        silent_s = (now - base).total_seconds()

        if silent_s >= self._threshold:
            # [USER-PATCH: cc-backend-followup-20260830] 需求B：已标记过 stalled
            # （或已触发过恢复）→ 不重复标记/告警（防风暴），进入二阶段判定。
            if rec.phase in (PHASE_STALLED_SUSPECTED, PHASE_STALLED_RECOVERING):
                # [USER-PATCH: ccsdk-a1fix-20260830] G3：恢复条件（完整判定，
                # 含防重入）。不满足 → 防抖重置（"连续"被打断）。
                ready = (
                    rec.phase == PHASE_STALLED_SUSPECTED
                    and self._auto_cancel
                    and self._cancel_fn is not None
                    and rec.run_id not in self._recovered
                    and silent_s >= self._threshold + self._recovery_grace_s
                )
                if not ready:
                    self._recover_armed.pop(rec.run_id, None)
                    return rec.phase  # stalled_suspected（未到宽限/未开恢复）或 recovering

                # G3 防抖：连续第 2 个扫描周期且实际间隔 ≥ grace/2 才真正
                # interrupt；首轮只 arm（日志可观测，不发事件不告警防噪音）。
                armed_at = self._recover_armed.get(rec.run_id)
                debounce_s = self._recovery_grace_s / 2
                if armed_at is None:
                    self._recover_armed[rec.run_id] = now
                    logger.info(
                        "StallMonitor 恢复条件满足（防抖第 1 周期，仅 arm）run_id=%s "
                        "silent=%.0fs debounce>=%.0fs", rec.run_id, silent_s, debounce_s,
                    )
                    return rec.phase
                if (now - armed_at).total_seconds() < debounce_s:
                    return rec.phase  # 间隔不足（如测试同刻连扫/扫描过密）

                # 二阶段恢复：首次 stalled 后又静默了整个独立宽限窗，期间
                # 无任何 event/progress（有则 last_event_at 已刷新、
                # silent_s 归零；phase 也已被覆盖）→ 允许恢复动作。
                # 每 run 至多一次：先置持久 phase + 进程内集合（双保险），
                # 再调 cancel_fn；失败也计为已触发（不重试恢复本身——
                # 恢复失败说明 backend/loop 异常，重复打扰无益，留给人工）。
                self._recovered.add(rec.run_id)
                self._recover_armed.pop(rec.run_id, None)
                self._fire_recovery(rec, silent_s, now)
                return PHASE_STALLED_RECOVERING

            # 阶段一：首次超阈值 → 只标 stalled_suspected + 告警（不杀任务）。
            self._repo.update_progress(rec.run_id, phase=PHASE_STALLED_SUSPECTED,
                                       last_event_at=None)
            self._repo.add_event(rec.run_id, "stalled_suspected", {
                "silent_s": int(silent_s),
                "threshold_s": int(self._threshold),
                "last_event_at": rec.last_event_at,
                "started_at": rec.started_at,
            })
            self._alert(
                f"[CC 可靠性] 任务疑似停滞（stalled_suspected）\n"
                f"run_id: {rec.run_id}\nbackend: {rec.backend}\n"
                f"workdir: {rec.workdir}\n静默已 {int(silent_s)}s "
                f"(阈值 {int(self._threshold)}s)。观测模式：未自动取消，请人工核查。"
            )
            return PHASE_STALLED_SUSPECTED

        # [ccsdk-a1fix-20260830] G3：silent < threshold（任务有新事件/未到
        # 阈值）→ "连续满足"被打断，防抖重置。
        self._recover_armed.pop(rec.run_id, None)

        if silent_s >= self._threshold / _WAITING_RATIO and rec.phase not in (
            PHASE_WAITING_PROVIDER, PHASE_STALLED_SUSPECTED, PHASE_STALLED_RECOVERING
        ):
            # 信息态：活着但一段时间没说话（等 provider 响应）
            self._repo.update_progress(rec.run_id, phase=PHASE_WAITING_PROVIDER)
            return PHASE_WAITING_PROVIDER
        return None

    # [USER-PATCH: ccsdk-a1fix-20260830] G2：恢复触发主体（requested →
    # sent/failed，confirmed 由 _check_pending_confirms 后续轮询落）。
    # 防假成功核心：所有事件/告警都基于 cancel_fn 的真实调用结果，
    # 不再在调用前写"已 interrupt"的成功口吻。
    def _fire_recovery(self, rec: TaskRecord, silent_s: float, now: datetime) -> None:
        try:
            self._repo.update_progress(rec.run_id, phase=PHASE_STALLED_RECOVERING)
        except Exception as exc:  # noqa: BLE001 — 标记失败不阻断动作
            logger.warning(
                "StallMonitor stalled_recovering 标记失败 %s: %s", rec.run_id, exc,
            )
        try:
            self._repo.add_event(rec.run_id, "stall_recovery_requested", {
                "silent_s": int(silent_s),
                "threshold_s": int(self._threshold),
                "grace_s": int(self._recovery_grace_s),
                "debounce_s": int(self._recovery_grace_s / 2),
            })
        except Exception as exc:  # noqa: BLE001 — 事件尽力写
            logger.warning(
                "StallMonitor requested 事件写入失败 %s: %s", rec.run_id, exc,
            )

        result: Any = None
        call_error: BaseException | None = None
        try:
            result = self._cancel_fn(rec.run_id)
        except Exception as exc:  # noqa: BLE001 — 恢复失败不杀 monitor
            call_error = exc
            logger.warning("StallMonitor cancel_fn %s 失败: %s", rec.run_id, exc)

        status = result.get("status") if isinstance(result, dict) else None
        if call_error is not None:
            self._recovery_event_failed(
                rec.run_id, f"cancel_fn 异常: {type(call_error).__name__}: {call_error}",
            )
            self._alert(
                f"[CC 可靠性] 停滞恢复动作失败（stall_recovery_failed）\n"
                f"run_id: {rec.run_id}\nbackend: {rec.backend}\n"
                f"workdir: {rec.workdir}\ncancel_fn 异常: {call_error}"
            )
        elif status == "sent" or status is None:
            # sent：动作已发出（interrupt 已送达/已退化 invalidate——都算
            # "已出手"）；status=None 为旧协议 cancel_fn（调用未抛异常）。
            detail = {}
            if isinstance(result, dict):
                detail = {k: v for k, v in result.items() if k != "status"}
            try:
                self._repo.add_event(rec.run_id, "stall_recovery_sent", detail or {
                    "note": "cancel_fn 未返回结果（旧协议），调用未抛异常",
                })
            except Exception as exc:  # noqa: BLE001 — 事件尽力写
                logger.warning(
                    "StallMonitor sent 事件写入失败 %s: %s", rec.run_id, exc,
                )
            self._pending_confirm[rec.run_id] = now + timedelta(
                seconds=self._confirm_window_s,
            )
            self._alert(
                f"[CC 可靠性] 停滞恢复动作已发出（stall_recovery_sent）\n"
                f"run_id: {rec.run_id}\nbackend: {rec.backend}\n"
                f"workdir: {rec.workdir}\n静默 {int(silent_s)}s "
                f"(阈值 {int(self._threshold)}s + 宽限 "
                f"{int(self._recovery_grace_s)}s)。interrupt 已发出，"
                f"终态确认窗 {int(self._confirm_window_s)}s（confirmed/failed "
                f"事件后续落库）。"
            )
        else:
            # failed：cancel_fn 明确报告未动作（无绑定/身份不匹配/不支持
            # interrupt/内部异常）——豁免即"本次恢复没发生"，必须可观测。
            reason = (result.get("reason") if isinstance(result, dict) else None) \
                or f"cancel_fn 返回 status={status!r}"
            self._recovery_event_failed(rec.run_id, reason)
            self._alert(
                f"[CC 可靠性] 停滞恢复未动作（stall_recovery_failed）\n"
                f"run_id: {rec.run_id}\nbackend: {rec.backend}\n"
                f"workdir: {rec.workdir}\n原因: {reason}\n"
                f"恢复不再重试（每 run 至多一次），需人工核查。"
            )

    def _recovery_event_failed(self, run_id: str, reason: str) -> None:
        try:
            self._repo.add_event(run_id, "stall_recovery_failed", {"reason": reason})
        except Exception as exc:  # noqa: BLE001 — 事件尽力写
            logger.warning(
                "StallMonitor failed 事件写入失败 %s: %s", run_id, exc,
            )

    def _alert(self, text: str) -> None:
        if self._notify_fn is None:
            logger.warning("StallMonitor: %s", text)
            return
        try:
            self._notify_fn(text)
        except Exception as exc:  # noqa: BLE001 — 告警失败不影响观测主循环
            logger.warning("StallMonitor notify 失败: %s", exc)

    # ── daemon 控制 ──
    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return

        def _loop() -> None:
            while not self._stop.wait(self._interval):
                try:
                    self.scan_once()
                except Exception as exc:  # noqa: BLE001 — 单轮失败不杀 daemon
                    logger.warning("StallMonitor scan error: %s", exc)

        self._thread = threading.Thread(target=_loop, daemon=True, name="cc-stall-monitor")
        self._thread.start()
        logger.info(
            "StallMonitor started (threshold=%.0fs interval=%.0fs auto_cancel=%s)",
            self._threshold, self._interval, self._auto_cancel,
        )

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None
        self._stop.clear()


def next_retry_after(cooldown_s: float, *, now: datetime | None = None) -> str:
    """退避截止时刻（backend 429 重试路径用）：now + cooldown 的 ISO 字符串。"""
    base = now or utc_now()
    return fmt_ts(base + timedelta(seconds=cooldown_s))
