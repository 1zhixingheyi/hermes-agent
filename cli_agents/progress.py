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
"""

from __future__ import annotations

import logging
import threading
from datetime import datetime, timedelta, timezone
from typing import Callable

from cli_agents.repository import TaskRecord, TaskRepository

logger = logging.getLogger(__name__)

# phase 词汇表（B1）
PHASE_THINKING = "thinking"
PHASE_TOOL_RUNNING = "tool_running"
PHASE_WAITING_PROVIDER = "waiting_provider"
PHASE_RATE_LIMITED = "rate_limited"
PHASE_BACKOFF = "backoff"
PHASE_STALLED_SUSPECTED = "stalled_suspected"

# 进展性 phase（刷新 last_progress_at；waiting/backoff/stalled 是"无事件"态，
# 由 monitor 推导，不算进展）
_PROGRESS_PHASES = frozenset({PHASE_THINKING, PHASE_TOOL_RUNNING})

DEFAULT_STALL_THRESHOLD_S = 600  # B3 默认 600s
DEFAULT_SCAN_INTERVAL_S = 60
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
    """无进展观测 daemon（B1-B4）。观测模式：只标记 + 告警，不杀任务。

    Args:
        repo: 任务仓库。
        stall_threshold_s: 静默判定阈值（默认 600，config cc_progress.stall_threshold_s）。
        scan_interval_s: 扫描周期（默认 60）。
        auto_cancel: 默认 False（B4）。True 时 stalled → 调 cancel_fn（P3 灰度）。
        notify_fn: 告警钩子（飞书经 Hermes 现有通知设施接线，tools 层注入；
                   本模块不 import gateway——cli_agents 保持独立可测）。
        cancel_fn: auto_cancel=True 时的取消动作（run_id -> None）。
        now_fn: 时钟注入（测试注水）。
    """

    def __init__(
        self, repo: TaskRepository, *,
        stall_threshold_s: float = DEFAULT_STALL_THRESHOLD_S,
        scan_interval_s: float = DEFAULT_SCAN_INTERVAL_S,
        auto_cancel: bool = False,
        notify_fn: Callable[[str], None] | None = None,
        cancel_fn: Callable[[str], None] | None = None,
        now_fn=utc_now,
    ) -> None:
        self._repo = repo
        self._threshold = stall_threshold_s
        self._interval = scan_interval_s
        self._auto_cancel = auto_cancel
        self._notify_fn = notify_fn
        self._cancel_fn = cancel_fn
        self._now_fn = now_fn
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    # ── 单次扫描（daemon 与测试共用；返回 (stalled, waiting) 计数）──
    def scan_once(self) -> tuple[int, int]:
        now = self._now_fn()
        stalled = waiting = 0
        for rec in self._repo.list_running():
            judged = self._judge(rec, now)
            if judged == PHASE_STALLED_SUSPECTED:
                stalled += 1
            elif judged == PHASE_WAITING_PROVIDER:
                waiting += 1
        return stalled, waiting

    def _judge(self, rec: TaskRecord, now: datetime) -> str | None:
        # B2 退避豁免：next_retry_at 未到期 → 显式 backoff，不触发无进展判定
        nra = parse_ts(rec.next_retry_at)
        if nra is not None and now < nra:
            if rec.phase != PHASE_BACKOFF:
                self._repo.update_progress(rec.run_id, phase=PHASE_BACKOFF)
            return PHASE_BACKOFF

        # 基准时刻：last_event_at 优先，回退 started_at/created_at（旧任务兼容）
        base = parse_ts(rec.last_event_at) or parse_ts(rec.started_at) or parse_ts(rec.created_at)
        if base is None:
            return None
        silent_s = (now - base).total_seconds()

        if silent_s >= self._threshold:
            if rec.phase == PHASE_STALLED_SUSPECTED:
                return PHASE_STALLED_SUSPECTED  # 已标记，不重复告警（防风暴）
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
            # B4: auto_cancel 默认 OFF；P3 灰度后才考虑打开
            if self._auto_cancel and self._cancel_fn is not None:
                try:
                    self._cancel_fn(rec.run_id)
                except Exception as exc:  # noqa: BLE001 — 取消失败不杀 monitor
                    logger.warning("StallMonitor cancel_fn %s 失败: %s", rec.run_id, exc)
            return PHASE_STALLED_SUSPECTED

        if silent_s >= self._threshold / _WAITING_RATIO and rec.phase not in (
            PHASE_WAITING_PROVIDER, PHASE_STALLED_SUSPECTED
        ):
            # 信息态：活着但一段时间没说话（等 provider 响应）
            self._repo.update_progress(rec.run_id, phase=PHASE_WAITING_PROVIDER)
            return PHASE_WAITING_PROVIDER
        return None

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
