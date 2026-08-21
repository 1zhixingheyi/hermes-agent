"""[USER-PATCH: cc-reliability-v2-20260821] §4.3 限流恢复健康探测与自动重派（批次2 C）。

SPEC-CC-SDK-RELIABILITY-V2 amend1 §4.3（R-2-1~R-2-6）：

- R-2-1 429/1302 失败 → retry_pending（repo.set_retry_pending，provider +
  next_probe_at 落列），由 executor 终态映射处触发（本模块 RetryPolicy）。
- R-2-2 探测调度器：每 probe_interval_s（默认 240s，可配 retry.probe_interval_s）
  发真实轻量对话探测——复用 §2 precheck 的同一请求（ProviderPrechecker），
  纯 HTTP 不经 CC、不占 CC 任务槽。
- R-2-3 探测连续成功（默认 1 次，可配）→ 立即后台重派原任务（不等固定时刻；
  恢复→重派 ≤60s——探测周期本身就是上界）。
- R-2-4 单次探测失败静默；连续 N 次（默认 10 ≈ 40 分钟）不恢复 → 升级告警
  "Provider 持续不可用"（只发一次，防风暴）；探测总时长超上限（默认 120 分钟）
  → 放弃（abandoned）+ 通知 Hermes 人工决策。
- R-2-6 全链路事件落库：probe_ok / probe_fail / redispatched / abandoned
  （+ retry_pending），重派延迟 = redispatched.created_at − probe_ok.created_at。

状态推导从 task_events 表来（连续失败数 = 最近一次 probe_ok 之后的
probe_fail 轮数），daemon 重启不丢口径。每轮探测带唯一 probe_round 标识，
同轮多任务的事件按轮去重计数。
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from typing import Callable

from cli_agents.base import SpawnOutput
from cli_agents.precheck import ProviderPrechecker, PrecheckResult
from cli_agents.progress import fmt_ts, utc_now
from cli_agents.repository import TaskRecord, TaskRepository

logger = logging.getLogger(__name__)

DEFAULT_PROBE_INTERVAL_S = 240  # R-2-2: 3-5 分钟，默认 240s
DEFAULT_SUCCESS_REQUIRED = 1  # R-2-3: 连续成功 1 次即重派（可配 2）
DEFAULT_MAX_CONSECUTIVE_FAILURES = 10  # R-2-4: ≈40 分钟仍不恢复 → 升级告警
DEFAULT_MAX_PROBE_DURATION_S = 7200  # R-2-5: 探测总时长 120 分钟 → 放弃

# 限流失败特征（GLM 429 + 1302 双口径，与 claude_sdk._is_rate_limit_error 一致）
_RATE_LIMIT_MARKERS = (
    "429", "1302", "usage_limit", "rate limit", "rate_limit", "too many requests",
)


def is_rate_limit_failure(out: SpawnOutput) -> bool:
    """终态失败是否为 429/1302 类限流（R-2-1 的入口判定）。

    依据：SpawnOutput.error 文本（claude_sdk 429 耗尽路径/claude_code stderr
    透传的 API 错误都含标记）或 outcome artifact 的 error_msg。"""
    texts = [out.error or "", out.stderr or ""]
    for a in out.artifacts or []:
        if isinstance(a, dict):
            if a.get("type") == "outcome" and a.get("reason"):
                texts.append(str(a.get("reason")))
            if a.get("type") == "cc_sdk_error":
                texts.append(" ".join(str(e) for e in (a.get("errors") or [])[:5]))
                if a.get("api_error_status"):
                    texts.append(f"api_status={a.get('api_error_status')}")
    low = " | ".join(texts).lower()
    return any(m in low for m in _RATE_LIMIT_MARKERS)


class RetryPolicy:
    """executor 侧的限流重派策略（R-2-1 触发点）。

    executor 拿它判断 failed 是否翻转为 retry_pending，并取 provider 标签
    与首次 next_probe_at。provider_fn 注入（生产从 ProviderPrechecker 取
    base_url host；测试可固定）。"""

    def __init__(
        self, *,
        provider_fn: Callable[[], str],
        probe_interval_s: float = DEFAULT_PROBE_INTERVAL_S,
        enabled: bool = True,
    ) -> None:
        self._provider_fn = provider_fn
        self._probe_interval_s = probe_interval_s
        self.enabled = enabled

    def provider(self) -> str:
        try:
            return self._provider_fn() or "unknown"
        except Exception:  # noqa: BLE001 — 标签解析失败不阻断状态翻转
            return "unknown"

    def next_probe_at(self, *, now=None) -> str:
        base = now or utc_now()
        return fmt_ts(base + timedelta(seconds=self._probe_interval_s))

    def should_retry_pending(self, out: SpawnOutput) -> bool:
        return self.enabled and is_rate_limit_failure(out)


class RetryProbeScheduler:
    """探测 + 重派 daemon（R-2-2~R-2-6）。

    Args:
        repo: 任务仓库（retry_pending 扫描 + 事件读写）。
        precheck: ProviderPrechecker（探测即预检请求，不另造第二套）。
        probe_interval_s: 探测周期（默认 240；测试可调小压缩时间轴）。
        success_required: 连续成功几次后重派（默认 1）。
        max_consecutive_failures: 连续失败几次后升级告警（默认 10，只发一次）。
        max_probe_duration_s: 探测总时长上限（默认 7200s=120min）→ 放弃。
        notify_fn: 告警钩子（飞书经 Hermes 现有通知设施，tools 层注入）。
        redispatch_fn: 重派动作 record -> None（后台执行，不得阻塞探测循环；
                      由 wiring 层走 dispatch_async_delegation 后台派发路径）。
        now_fn: 时钟注入（测试注水）。
    """

    def __init__(
        self, repo: TaskRepository, precheck: ProviderPrechecker, *,
        probe_interval_s: float = DEFAULT_PROBE_INTERVAL_S,
        success_required: int = DEFAULT_SUCCESS_REQUIRED,
        max_consecutive_failures: int = DEFAULT_MAX_CONSECUTIVE_FAILURES,
        max_probe_duration_s: float = DEFAULT_MAX_PROBE_DURATION_S,
        notify_fn: Callable[[str], None] | None = None,
        redispatch_fn: Callable[[TaskRecord], None] | None = None,
        now_fn=utc_now,
    ) -> None:
        self._repo = repo
        self._precheck = precheck
        self._interval = probe_interval_s
        self._success_required = max(1, success_required)
        self._max_failures = max(1, max_consecutive_failures)
        self._max_duration = max_probe_duration_s
        self._notify_fn = notify_fn
        self._redispatch_fn = redispatch_fn
        self._now_fn = now_fn
        self._success_streak: dict[str, int] = {}
        self._escalated: set[str] = set()  # 已发"持续不可用"告警的 provider（防风暴）
        self._sched_id = f"{time.strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:6]}"
        self._round_seq = 0
        self._round_lock = threading.Lock()
        self._pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="cc-redispatch")
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    # ── 事件推导（重启不丢口径：连续失败 = 最近 probe_ok 之后的失败轮数）──

    def _probe_events(self) -> list[dict]:
        evts = self._repo.list_events(event_type="probe_ok", limit=2000)
        evts += self._repo.list_events(event_type="probe_fail", limit=2000)
        evts.sort(key=lambda e: e["id"])
        return evts

    def _streak_stats(self, provider: str) -> tuple[int, str | None]:
        """返回 (连续失败轮数, 本轮第一个 probe_fail 的 created_at)。"""
        fail_rounds: list[str] = []
        first_fail_at: str | None = None
        for e in self._probe_events():
            p = e.get("payload") or {}
            if p.get("provider") != provider:
                continue
            if e["event_type"] == "probe_ok":
                fail_rounds = []  # 恢复点：之后的失败重新计
                first_fail_at = None
            else:
                rid = p.get("probe_round") or f"r{e['id']}"
                if rid not in fail_rounds:
                    fail_rounds.append(rid)
                if first_fail_at is None:
                    first_fail_at = e["created_at"]
        return len(fail_rounds), first_fail_at

    def _next_round(self) -> str:
        with self._round_lock:
            self._round_seq += 1
            return f"{self._sched_id}-{self._round_seq}"

    # ── 单轮扫描（daemon 与测试共用）──

    def scan_once(self) -> dict:
        """一轮探测调度。返回摘要 {providers: {name: {probed, ok, redispatched,
        abandoned, consecutive_failures}}}，供测试断言与日志。"""
        now = self._now_fn()
        tasks = self._repo.list_retry_pending()
        summary: dict = {"providers": {}}
        if not tasks:
            return summary

        by_provider: dict[str, list[TaskRecord]] = {}
        for t in tasks:
            by_provider.setdefault(t.retry_provider or "unknown", []).append(t)

        from cli_agents.progress import parse_ts
        for provider, prov_tasks in by_provider.items():
            # 只在该 provider 有任务到探测时刻时才探测（next_probe_at 顺延节流）
            due = [t for t in prov_tasks if parse_ts(t.next_probe_at) is None
                   or parse_ts(t.next_probe_at) <= now]
            stats = {"probed": 0, "ok": 0, "redispatched": 0, "abandoned": 0,
                     "consecutive_failures": 0}
            summary["providers"][provider] = stats
            if not due:
                continue
            stats["probed"] = 1
            round_id = self._next_round()
            probe = self._precheck.check()
            if probe.ok:
                self._on_probe_ok(provider, due, probe, round_id, now, stats)
            else:
                self._on_probe_fail(provider, prov_tasks, probe, round_id, now, stats)
        return summary

    # ── probe 结果处理 ──

    def _on_probe_ok(self, provider, tasks, probe, round_id, now, stats) -> None:
        streak = self._success_streak.get(provider, 0) + 1
        self._success_streak[provider] = streak
        self._escalated.discard(provider)  # 恢复后重置升级标记（下轮故障可再告警）
        probe_at = fmt_ts(now)
        for t in tasks:
            self._repo.add_event(t.run_id, "probe_ok", {
                "provider": provider, "probe_round": round_id,
                "latency_ms": probe.latency_ms, "probe_ok_at": probe_at,
            })
        stats["ok"] = 1
        if streak < self._success_required:
            logger.info(
                "probe ok (streak %d/%d) provider=%s，未达重派阈值",
                streak, self._success_required, provider,
            )
            for t in tasks:
                self._repo.push_next_probe(t.run_id, fmt_ts(now + timedelta(seconds=self._interval)))
            return
        logger.info("probe ok streak=%d provider=%s → 重派 %d 个任务",
                    streak, provider, len(tasks))
        for t in tasks:
            # C3 CAS 认领：仅当仍 retry_pending 时置 redispatched，防与手动重派双跑
            if not self._repo.claim_for_redispatch(t.run_id):
                logger.info("redispatch claim 失败（状态已变，跳过）run_id=%s", t.run_id)
                continue
            self._repo.add_event(t.run_id, "redispatched", {
                "provider": provider, "probe_ok_at": probe_at,
                "trigger": "probe_scheduler",
            })
            stats["redispatched"] += 1
            record = self._repo.get(t.run_id)  # 认领后重取（status=redispatched）
            # 后台派发路径（C3）：探测循环不等执行——线程池异步交给 redispatch_fn
            self._pool.submit(self._safe_redispatch, record)
        self._success_streak[provider] = 0  # 已重派，本轮收敛

    def _safe_redispatch(self, record) -> None:
        if self._redispatch_fn is None or record is None:
            return
        try:
            self._redispatch_fn(record)
        except Exception as exc:  # noqa: BLE001 — 重派失败要可见，但不杀调度器
            logger.error("redispatch_fn %s 失败: %s", record.run_id, exc)

    def _on_probe_fail(self, provider, tasks, probe, round_id, now, stats) -> None:
        self._success_streak[provider] = 0
        next_at = fmt_ts(now + timedelta(seconds=self._interval))
        for t in tasks:
            self._repo.add_event(t.run_id, "probe_fail", {
                "provider": provider, "probe_round": round_id,
                "category": probe.category, "status_code": probe.status_code,
                "detail": probe.detail[:200],
            })
            self._repo.push_next_probe(t.run_id, next_at)

        consecutive, first_fail_at = self._streak_stats(provider)
        stats["consecutive_failures"] = consecutive
        # R-2-5 探测总时长上限 → 放弃 + 通知人工决策
        from cli_agents.progress import parse_ts
        first_dt = parse_ts(first_fail_at)
        if first_dt is not None and (now - first_dt).total_seconds() >= self._max_duration:
            logger.warning(
                "probe 放弃：provider=%s 持续失败 %d 轮且超时长上限 %.0fs",
                provider, consecutive, self._max_duration,
            )
            for t in tasks:
                self._repo.abandon_retry(
                    t.run_id,
                    error=(
                        f"retry abandoned: provider={provider} 探测 "
                        f"{int((now - first_dt).total_seconds())}s 未恢复（连续失败 "
                        f"{consecutive} 轮），需人工决策（切 Provider/改期）"
                    ),
                )
                self._repo.add_event(t.run_id, "abandoned", {
                    "provider": provider, "consecutive_failures": consecutive,
                    "probe_duration_s": int((now - first_dt).total_seconds()),
                })
                stats["abandoned"] += 1
            self._notify(
                f"[CC 可靠性] 限流探测放弃（abandoned）\nprovider: {provider}\n"
                f"连续失败 {consecutive} 轮、探测总时长 "
                f"{int((now - first_dt).total_seconds())}s 超上限 "
                f"{int(self._max_duration)}s。\n"
                f"涉及 {len(tasks)} 个任务已落终态 failed，请人工决策：切 Provider / 改期。"
            )
            return

        # R-2-4 单次失败静默；连续 N 次仍不恢复 → 升级告警（只发一次，防风暴）
        if consecutive >= self._max_failures and provider not in self._escalated:
            self._escalated.add(provider)
            self._notify(
                f"[CC 可靠性] Provider 持续不可用\nprovider: {provider}\n"
                f"连续 {consecutive} 轮探测失败（每轮间隔 {int(self._interval)}s ≈ "
                f"{int(consecutive * self._interval / 60)} 分钟）。\n"
                f"任务保持 retry_pending，继续探测（总时长上限 "
                f"{int(self._max_duration / 60)} 分钟）。"
            )
        elif consecutive < self._max_failures:
            logger.info("probe fail provider=%s category=%s（连续 %d/%d，静默）",
                        provider, probe.category, consecutive, self._max_failures)

    def _notify(self, text: str) -> None:
        if self._notify_fn is None:
            logger.warning("RetryProbeScheduler: %s", text.replace("\n", " | "))
            return
        try:
            self._notify_fn(text)
        except Exception as exc:  # noqa: BLE001 — 告警失败不杀调度
            logger.warning("RetryProbeScheduler notify 失败: %s", exc)

    # ── daemon 控制 ──

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return

        def _loop() -> None:
            while not self._stop.wait(self._interval):
                try:
                    self.scan_once()
                except Exception as exc:  # noqa: BLE001 — 单轮失败不杀 daemon
                    logger.warning("RetryProbeScheduler scan error: %s", exc)

        self._thread = threading.Thread(target=_loop, daemon=True, name="cc-retry-probe")
        self._thread.start()
        logger.info(
            "RetryProbeScheduler started (interval=%.0fs success_required=%d "
            "max_failures=%d max_duration=%.0fs)",
            self._interval, self._success_required, self._max_failures, self._max_duration,
        )

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None
        self._stop.clear()
        self._pool.shutdown(wait=False)
