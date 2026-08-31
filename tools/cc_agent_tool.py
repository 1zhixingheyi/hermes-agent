"""Hermes tool：把任务 delegate 给 cli_agents（CC/codex 后端执行器）。

[P0-4: hermes-integration-20260704] 把 cli_agents 接入 Hermes agent loop。
[T11: concurrent-backends-20260705] 按 (backend, workdir) 池化 executor：
跨 workdir（多项目）并发，同 workdir 串行（防 SDK client 串话、续对话）。

定位（用户策略偏好）：CC 是领域执行器（代码编写），做完向 Hermes 汇报、
**不接管 Hermes**。Hermes 是调度者，经 BackendRegistry 管理多个常驻后端。
接入点：tools/registry.py 的 discover_builtin_tools() 扫描 tools/*.py 顶层
registry.register() 调用，本文件顶层即注册，无需改主进程。
"""

from __future__ import annotations

import atexit
import logging
import re
import threading
import time
from pathlib import Path
from typing import Any

from tools.registry import registry, tool_result, tool_error

logger = logging.getLogger(__name__)

# 模块级共享基础设施（懒加载）：repo/guard/trace 跨后端共享。
# [USER-PATCH: cc-sdk-conversation-isolation-20260707]
# per-(backend, workdir, conversation_scope) Executor 缓存：多项目并发；同项目内
# 不同 conversation_id 也隔离，避免常驻 SDK client 串话。conversation_id 为空
# 使用 "__implicit__"，保留原“按 workdir 隐式续对话”语义。
_lock = threading.Lock()
_config = None
_repo = None
_guard = None
_trace = None
_backend_registry = None
_executors: dict[tuple[str, str | None, str], Any] = {}
# [USER-PATCH: cc-reliability-v2-20260821] 批次2 可靠性设施（懒加载，与 infra 同生命周期）：
# _precheck=§2 真实预检门；_retry_policy=§4.3 限流重派策略；_stall_monitor=§3
# 无进展观测 daemon；_probe_scheduler=§4.3 探测重派 daemon。
_precheck = None
_retry_policy = None
_stall_monitor = None
_probe_scheduler = None
# [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4/§5.2：租约 + reconciler +
# F7 统一重派门（进程实例身份 owner_instance_id 每进程唯一）。
_owner_instance_id = None
_lease = None
_reconciler = None
_redispatch_gate = None
# [USER-PATCH: cc-backend-followup-20260830] 需求B：run→backend 运行期绑定表。
# 后台任务（timeout=None）spawn 前 executor 绑定、结束后解除；StallMonitor
# 两阶段恢复经 _stall_recover 精确 interrupt 当前 run 的 backend。
_run_bindings = None


def _ensure_infra() -> None:
    """懒加载共享 infra（config/repo/guard/trace/BackendRegistry）。只建一次。"""
    global _config, _repo, _guard, _trace, _backend_registry
    if _repo is not None:
        return
    with _lock:
        if _repo is not None:
            return
        from cli_agents.config import load_cli_agents_config
        from cli_agents.cost_guard import CostGuard
        from cli_agents.repository import TaskRepository
        from cli_agents.trace import TraceWriter
        from cli_agents.backend_factory import BackendRegistry

        _config = load_cli_agents_config()
        # [USER-PATCH: ops-pg-dual-write-20260805] 传 pg_dsn 启用双写；PG 不可达时静默降级
        _repo = TaskRepository(
            _config.db_path,
            pg_dsn="host=127.0.0.1 port=5435 dbname=ops user=ops password=ops_local_2026",
        )
        _trace = TraceWriter(_config.trace_dir)
        _guard = CostGuard(
            _repo,
            max_calls_per_hour=_config.max_calls_per_hour,
            max_calls_per_day=_config.max_calls_per_day,
            max_tokens_per_task=_config.max_tokens_per_task,
            max_tokens_per_day=_config.max_tokens_per_day,
        )
        # [USER-PATCH: cc-reliability-final-20260822] R6：BackendRegistry 每次 get()
        # 经 runtime_config_fn 解析 CC 运行路由（settings.json env）算指纹，检测
        # Provider/模型变化→只重建受影响 backend，不重启 Gateway。
        from cli_agents.precheck import resolve_provider_config
        _backend_registry = BackendRegistry(
            _config,
            runtime_config_fn=lambda: resolve_provider_config("~/.claude/settings.json"),
        )
        logger.info("cc_agent_tool: infra ready (default_backend=%s)", _config.default_backend)
        # [N011: idle-reaper-20260705] 启动空闲进程清理 daemon（幂等，只启动一次）
        _start_idle_reaper()
        # [USER-PATCH: cc-reliability-v2-20260821] 批次2 可靠性设施接线：
        # 预检门（§2）+ 限流重派策略（§4.3）+ 观测/探测 daemon（§3/§4.3）。
        global _precheck, _retry_policy
        if _config.precheck_enabled:
            from cli_agents.precheck import ProviderPrechecker
            _precheck = ProviderPrechecker(
                timeout_s=_config.precheck_timeout_s,
                cache_ttl_s=_config.precheck_cache_ttl_s,
            )
            logger.info(
                "cc_agent_tool: precheck ready (timeout=%.0fs cache_ttl=%.0fs)",
                _config.precheck_timeout_s, _config.precheck_cache_ttl_s,
            )
        if _config.retry_enabled:
            from cli_agents.retry_probe import RetryPolicy
            _retry_policy = RetryPolicy(
                provider_fn=(
                    _precheck.provider_label if _precheck is not None
                    else (lambda: "unknown")
                ),
                probe_interval_s=_config.retry_probe_interval_s,
            )
        # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4：进程实例身份 + 租约 +
        # 运行期 reconciler。owner_instance_id 每进程唯一（重启即新身份——
        # 旧进程遗留的 running 任务由重启对账收口，见 reconcile_restart）。
        import uuid as _uuid_mod
        _owner_instance_id = f"inst-{_uuid_mod.uuid4().hex[:12]}"
        # [USER-PATCH: cc-backend-followup-20260830] 需求B：run→backend 绑定表
        # （与 infra 同生命周期；executor 构造时注入）。
        global _run_bindings
        from cli_agents.run_binding import RunBackendRegistry
        _run_bindings = RunBackendRegistry()
        from cli_agents.lease import LeaseManager
        _lease = LeaseManager(_repo)
        from cli_agents.reconciler import Reconciler
        _reconciler = Reconciler(
            _repo, _lease,
            notify_fn=_alert_feishu,  # B3 同款通知钩子（复用现有设施）
        )
        # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §5.2 F7：统一重派门
        # （手动/cron(probe) 两路共用 dispatch()，CAS 去重）。真正派发动作复用
        # _redispatch_cc_task（同一执行路径），gate 只做守门 + 记录。
        from cli_agents.redispatch import RedispatchGate
        _redispatch_gate = RedispatchGate(
            _repo,
            dispatch_fn=_redispatch_cc_task,
            notify_fn=_alert_feishu,
        )
        # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4：重启对账——新进程
        # 身份下，所有非本实例的 running 任务都是"被重启打断"，明确标记
        # interrupted_by_restart + 通知（不假装无损续跑，不 kill——kill 留给
        # 部署/人工）。幂等：终态任务不受影响。
        try:
            n = _reconciler.reconcile_restart(exclude_owner=_owner_instance_id)
            if n:
                logger.info(
                    "cc_agent_tool: 重启对账标记 %d 个 in-flight 任务 "
                    "interrupted_by_restart", n,
                )
        except Exception as exc:  # noqa: BLE001 — 对账失败不阻断 infra 起来
            logger.warning("cc_agent_tool: 重启对账失败: %s", exc)
        _start_reliability_daemons()


def _get_executor(
    backend_name: str | None = None,
    workdir: str | None = None,
    conversation_id: str | None = None,
):
    """取（或创建）指定 (backend, workdir, conversation_scope) 的 Executor。

    [USER-PATCH: cc-sdk-conversation-isolation-20260707]
    常驻 SDK client 是 stateful 的；按 conversation_scope 隔离，防止同 workdir
    不同 conversation_id 共用一个 client。

    [USER-PATCH: cc-reliability-final-20260822] R6：每次任务都经 registry 取
    backend——registry 内部做 CC 运行配置指纹检查，Provider/模型变化时关闭旧
    backend 重建；executor 缓存仅在 backend 身份未变时复用，变了就重建。
    """
    _ensure_infra()
    name = backend_name or _config.default_backend
    conversation_scope = conversation_id or "__implicit__"
    key = (name, workdir, conversation_scope)
    # 每次都经 registry 解析：触发 A6 配置变化检测（重建受影响 backend）
    backend = _backend_registry.get(name, workdir, conversation_id)
    cached = _executors.get(key)
    if cached is not None and getattr(cached, "_backend", None) is backend:
        return cached
    with _lock:
        cached = _executors.get(key)
        if cached is not None and getattr(cached, "_backend", None) is backend:
            return cached
        from cli_agents.executor import Executor
        _executors[key] = Executor(
            backend=backend, repo=_repo, guard=_guard, trace=_trace,
            default_timeout=_config.default_timeout_seconds,
            # [USER-PATCH: cc-reliability-v2-20260821] 批次2：预检门 + 限流重派
            # 策略（None 时回退旧行为，向后兼容）。
            precheck=_precheck,
            retry=_retry_policy,
            # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4：租约 +
            # 进程实例身份（fencing/续租）；reconciler 供重启对账入口。
            owner_instance_id=_owner_instance_id,
            lease=_lease,
            reconciler=_reconciler,
            # [USER-PATCH: cc-backend-followup-20260830] 需求B：run→backend
            # 绑定（后台任务精确恢复的定位依据）。
            run_bindings=_run_bindings,
        )
        logger.info(
            "cc_agent_tool: executor ready backend=%s workdir=%s conversation_scope=%s",
            name, workdir, conversation_scope,
        )
    return _executors[key]


def _close_all() -> None:
    """进程退出时关闭所有常驻 backend（SDK 等）。"""
    global _backend_registry, _executors
    # [USER-PATCH: cc-reliability-v2-20260821] 批次2：先停观测/探测 daemon；
    # 批次3 §4：再停运行期 reconciler daemon。
    if _stall_monitor is not None:
        try:
            _stall_monitor.stop()
        except Exception as exc:  # noqa: BLE001
            logger.warning("stall monitor stop error: %s", exc)
    if _probe_scheduler is not None:
        try:
            _probe_scheduler.stop()
        except Exception as exc:  # noqa: BLE001
            logger.warning("probe scheduler stop error: %s", exc)
    if _reconciler is not None:
        try:
            _reconciler.stop()
        except Exception as exc:  # noqa: BLE001
            logger.warning("reconciler stop error: %s", exc)
    if _backend_registry is not None:
        try:
            _backend_registry.close()
        except Exception as exc:  # noqa: BLE001
            logger.warning("cc_agent_tool close error: %s", exc)
    _executors.clear()


# ── [USER-PATCH: cc-reliability-v2-20260821] 批次2：告警钩子 + 重派 + daemon ──

def _alert_feishu(text: str) -> None:
    """B3/C4 告警钩子：复用 Hermes 现有通知设施（cron 同款 feishu 投递路径：
    tools.send_message_tool._send_to_platform + gateway config 的 home channel），
    不新建通道。独立线程 + 独立事件循环，绝不阻塞调用方（观测/探测 daemon）。

    声明：发往 Feishu 的消息经 lark-oapi（现有依赖）；未配置 home channel 时
    降级为日志（不报错——告警通道缺失不应拖垮可靠性设施本身）。
    """
    def _run() -> None:
        try:
            import asyncio

            async def _send() -> None:
                import os as _os
                from tools.send_message_tool import _send_to_platform
                from gateway.config import load_gateway_config, Platform
                cfg = load_gateway_config()
                pconfig = cfg.platforms.get(Platform.FEISHU)
                home = getattr(pconfig, "home_channel", None) if pconfig else None
                chat_id = (getattr(home, "chat_id", None) if home else None) \
                    or _os.getenv("FEISHU_HOME_CHANNEL")
                if pconfig is None or not chat_id:
                    logger.warning("cc 可靠性告警无投递目标（feishu 未配置）: %s", text[:160])
                    return
                result = await _send_to_platform(Platform.FEISHU, pconfig, chat_id, text)
                if isinstance(result, dict) and result.get("error"):
                    logger.warning("cc 可靠性告警发送失败: %s", result["error"])
                else:
                    logger.info("cc 可靠性告警已投递 chat_id=%s", chat_id)

            asyncio.run(_send())
        except Exception as exc:  # noqa: BLE001 — 告警失败只留日志
            logger.warning("cc 可靠性告警异常: %s", exc)

    threading.Thread(target=_run, daemon=True, name="cc-reliability-alert").start()


def _redispatch_cc_task(record):
    """C3/R-2-3 重派动作：探测恢复后把原任务重新走后台派发路径。

    在 RetryProbeScheduler 的后台线程池里被调（不占探测循环、不占 Gateway），
    再经 dispatch_async_delegation 提交到 Hermes async daemon（与
    _dispatch_background 同一条后台执行 + 完成通知链路；session_key 无上下文
    时回退 "default"，与 cron 场景一致）。executor.execute 会建新 run_id 任务行
    （旧 attempt 已 CAS 置 redispatched，产出各归各行）。

    批次2 边界：跨进程双派防护是批次3 F7（统一 redispat 入口 + 全局 CAS）；
    本批保证单进程内 claim_for_redispatch 的 at-most-once。

    [USER-PATCH: cc-reliability-a2-2-20260822] A2-2 Codex Major-4：返回
    DispatchClaimHandle（可完成 handle）——runner 的 started/completed/failed
    生命周期点 settle，RedispatchGate 的 in-flight claim 随真实进度释放/迁移，
    不再固定保留 TTL（600s）或永久滞留。
    """
    try:
        ex = _get_executor(record.backend, record.workdir, None)
        name = record.backend or _config.default_backend
        lock = _backend_registry.get_lock(name, record.workdir, None)
    except Exception as exc:  # noqa: BLE001
        logger.error("redispatch: executor 解析失败 run_id=%s: %s", record.run_id, exc)
        if _repo is not None:
            _repo.add_event(record.run_id, "redispatch_error", {"error": str(exc)[:300]})
        # [USER-PATCH: cc-reliability-a3-20260822] A3 Major-2：handle 创建前的
        # 前置失败不再吞异常返回 None——None 会被 RedispatchGate.dispatch 当作
        # 派发成功（报 dispatched 且 in-flight claim 滞留至 TTL，期间该逻辑任务
        # 的后续重派全被 dispatch_in_progress 堵死）。异常穿透给 gate，由其
        # except 路径原子释放认领并返回 rejected（真实"未派发"语义，可立即重派）。
        raise

    from cli_agents.redispatch import (
        SETTLE_COMPLETED,
        SETTLE_FAILED,
        SETTLE_STARTED,
        DispatchClaimHandle,
    )
    handle = DispatchClaimHandle()

    task_text = record.task
    workdir = record.workdir
    old_run_id = record.run_id
    # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §5.2 F7：重派延续逻辑任务键
    # ——新 attempt 与旧 attempt 同 logical_task_id，供统一派发门去重。
    logical_task_id = getattr(record, "logical_task_id", None) or old_run_id

    def _runner() -> dict:
        handle.settle(SETTLE_STARTED)
        ok = False
        try:
            with lock:
                out = ex.execute(
                    task_text, workdir=workdir,
                    conversation_id="__new__",  # 重试开新会话（旧 attempt 上下文不续）
                    use_default_timeout=False,  # 后台不限时（与 _dispatch_background 一致）
                    logical_task_id=logical_task_id,  # [USER-PATCH: cc-reliability-v2-20260821] 批次3 F7
                )
            ok = True
        except Exception as exc:  # noqa: BLE001
            import traceback
            logger.exception("redispatch _runner crashed")
            return {
                "status": "error", "run_id": old_run_id, "exit_code": -1,
                "error": f"redispatch crashed: {type(exc).__name__}: {exc}",
                "summary": traceback.format_exc()[-500:],
                "api_calls": None, "duration_seconds": None,
            }
        finally:
            # A2-2：runner 终局（成功/失败）→ claim 释放（token 匹配在 gate 侧）
            handle.settle(SETTLE_COMPLETED if ok else SETTLE_FAILED)
        return {
            "status": "completed" if (out.exit_code == 0 and not out.error) else "error",
            "run_id": out.run_id,
            "redispatch_of": old_run_id,
            "exit_code": out.exit_code,
            "stdout": out.stdout,
            "error": out.error,
            "summary": (out.stdout or out.error or "")[:500],
            "api_calls": None,
            "duration_seconds": None,
            "actions": [],
        }

    try:
        from tools.async_delegation import dispatch_async_delegation
        from tools.approval import get_current_session_key
        session_key = get_current_session_key()  # 无会话上下文 → "default"
    except ImportError as exc:
        # 退路：async_delegation 不可用时直接在调度器线程池跑（仍是后台线程）
        logger.warning("redispatch 退路（无 async_delegation: %s）——线程池直跑", exc)
        _runner()  # runner 内部自带 started/completed·failed settle
        return handle

    result = dispatch_async_delegation(
        goal=f"CC 限流恢复重派: {task_text[:80]}",
        context=workdir,
        toolsets=None,
        role="leaf",
        model=None,
        session_key=session_key,
        runner=_runner,
        interrupt_fn=None,
    )
    if isinstance(result, dict) and result.get("status") == "rejected":
        logger.error("redispatch 被拒（容量满）: %s", result.get("error"))
        if _repo is not None:
            _repo.add_event(old_run_id, "redispatch_error",
                            {"error": str(result.get("error"))[:300]})
        # A2-2：容量拒绝 = runner 永不跑 → settle failed 释放 claim（不留 600s）
        handle.settle(SETTLE_FAILED)
    return handle


# [USER-PATCH: cc-reliability-v2-20260821] 批次3 §5.2 F7：统一派发门封装。
# 手动（cc_agent_redispatch 工具）与 cron/probe（RetryProbeScheduler 到点重派）
# 都必须经 _redispatch_via_gate → RedispatchGate.dispatch——已有 running/pending
# 有效 attempt 时拒绝重复派发（只记录 retry_rejected + 按来源决定是否通知），
# 不再各自为政。dispatch_fn 即 _redispatch_cc_task（同一执行路径）。
def _redispatch_via_gate(record, source: str) -> dict:
    """F7 统一入口包装：probe/cron 定时重派与手动重派共用。"""
    if _redispatch_gate is None:
        # 防御：gate 未初始化（异常场景）——直接执行旧路径并记录。
        logger.warning("F7 gate 未初始化，退回直派路径 run_id=%s", record.run_id)
        _redispatch_cc_task(record)
        return {"status": "dispatched", "logical_task_id": record.run_id,
                "source": source, "degraded": True}
    logical = getattr(record, "logical_task_id", None) or record.run_id
    return _redispatch_gate.dispatch(
        logical_task_id=logical, source=source, payload=record,
    )


# [USER-PATCH: cc-backend-followup-20260830] 需求B：两阶段恢复动作——经 run→backend
# 绑定精确 interrupt 当前 run 的 SDK client。模块级（依赖模块级 _repo/_run_bindings）
# 以便 E2E 测试直接驱动生产行为。严格豁免链：
# ① 绑定缺失（前台任务/未绑定/进程重启后的旧 run）→ 不动作；
# ② try_mark_recovery 原子标记 → 每 run 至多一次；
# ③ DB 复核 status=running 且 owner/fence/attempt 与绑定时一致（已变化=任务
#   被 reconciler 接管/F7 重派 → 不动作）；
# ④ 只动该 run 绑定的 backend 实例（registry 按 conversation 池化，不关其他
#   会话、不 kill Gateway）；
# ⑤ 不写成功/失败终态、不重派——interrupt 后由原 Executor/lease/fencing/
#   terminal CAS 收口。
#
# [USER-PATCH: ccsdk-a1fix-20260830] G2：返回结果协议——每个豁免/异常分支
# 都返回 {"status": "failed", "reason": ...}，interrupt 已发出返回
# {"status": "sent", ...}。调用方（StallMonitor）消费结果落
# stall_recovery_sent / stall_recovery_failed 事件——修复 Codex 复审实锤的
# "豁免静默 return、调用方不知情 → 上层事件假成功"。
def _stall_recover(run_id: str) -> dict:
    if _run_bindings is None:
        return {"status": "failed", "reason": "RunBackendRegistry 未接线（恢复链不可用）"}
    # 先 resolve 区分"无绑定"与"已尝试过"（标记仍走原子 try_mark_recovery）
    if _run_bindings.resolve(run_id) is None:
        return {"status": "failed",
                "reason": "无 run→backend 绑定（前台任务/已解绑/进程重启后的旧 run）"}
    binding = _run_bindings.try_mark_recovery(run_id)
    if binding is None:
        return {"status": "failed", "reason": "该 run 恢复已尝试过（每 run 至多一次）"}
    try:
        rec = _repo.get(run_id)
        if rec is None or rec.status != "running":
            return {"status": "failed",
                    "reason": f"任务已非 running（status={getattr(rec, 'status', None)}）"}
        if (
            rec.owner_instance_id != binding.owner_instance_id
            or (binding.attempt_id is not None
                and rec.attempt_id != binding.attempt_id)
            # fence 是随续租单调递增的序数（LeaseHeartbeat 每 tick +1），不是
            # 固定身份——不能用精确相等核对（长静默任务必已续租多次，会被
            # 永远误豁免）。身份语义由 owner+attempt 承载；DB fence 小于绑定
            # 初始值才是异常态（被重置/换 attempt），防御性豁免。
            or rec.fencing_token < (binding.fencing_token or 0)
        ):
            logger.info(
                "stall 恢复豁免（owner/attempt 已变或 fence 异常）run_id=%s", run_id,
            )
            return {"status": "failed",
                    "reason": "owner/attempt 身份已变或 fence 异常（任务已被接管/重派）"}
        interrupt = getattr(binding.backend, "interrupt_current_run", None)
        if not callable(interrupt):
            # 后端不支持温和中断（如 claude_code subprocess 有自身超时兜底）
            # → 不动作（不 kill 进程、不写终态）
            logger.info(
                "stall 恢复豁免（backend=%s 无 interrupt_current_run）run_id=%s",
                binding.backend_name, run_id,
            )
            return {"status": "failed",
                    "reason": f"backend={binding.backend_name} 不支持 interrupt_current_run"}
        delivered = interrupt()
        # interrupt_current_run 返回 True=interrupt 精确送达；False=已退化
        # _invalidate_client（优雅断开）——两者都表示"恢复动作已发出"，
        # 阻塞流都会被唤醒收口；区别只在手段，不影响 sent 语义。
        return {"status": "sent", "interrupt_delivered": bool(delivered)}
    except Exception as exc:  # noqa: BLE001 — 恢复动作失败不杀 monitor
        logger.warning("stall 恢复动作异常 run_id=%s: %s", run_id, exc)
        return {"status": "failed",
                "reason": f"恢复动作异常: {type(exc).__name__}: {exc}"}


def _start_reliability_daemons() -> None:
    """启动 §3 观测 daemon + §4.3 探测重派 daemon（幂等，只启动一次）。

    测试注意：daemon 只在生产 infra（_ensure_infra）里起；单测直接构造
    StallMonitor/RetryProbeScheduler 并调 scan_once()，不起线程。
    """
    global _stall_monitor, _probe_scheduler
    if _stall_monitor is not None or _probe_scheduler is not None:
        return
    # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4：运行期 reconciler daemon
    # （PID 身份失效连续 2 次确认落终态；租约过期标 expired 只通知不 kill）。
    if _reconciler is not None:
        _reconciler.start()
    from cli_agents.progress import StallMonitor
    _stall_monitor = StallMonitor(
        _repo,
        stall_threshold_s=_config.cc_progress_stall_threshold_s,
        scan_interval_s=_config.cc_progress_scan_interval_s,
        auto_cancel=_config.cc_progress_auto_cancel,  # B4 默认 OFF（恢复链总开关）
        recovery_grace_s=_config.cc_progress_recovery_grace_s,  # 需求B 二阶段宽限窗
        notify_fn=_alert_feishu,  # B3 复用现有通知设施
        cancel_fn=_stall_recover,  # 需求B：auto_cancel=True 时两阶段后精确恢复
    )
    _stall_monitor.start()
    if _config.retry_enabled and _precheck is not None:
        from cli_agents.retry_probe import RetryProbeScheduler
        from cli_agents.redispatch import SOURCE_PROBE
        _probe_scheduler = RetryProbeScheduler(
            _repo, _precheck,
            probe_interval_s=_config.retry_probe_interval_s,
            success_required=_config.retry_success_required,
            max_consecutive_failures=_config.retry_max_consecutive_failures,
            max_probe_duration_s=_config.retry_max_probe_duration_s,
            notify_fn=_alert_feishu,          # C4 升级告警/放弃通知
            # [USER-PATCH: cc-reliability-v2-20260821] 批次3 F7：cron/probe 路径
            # 改经统一派发门（与手动重派同一入口，CAS 去重）。
            redispatch_fn=lambda rec: _redispatch_via_gate(rec, SOURCE_PROBE),
        )
        _probe_scheduler.start()


# [N011: idle-reaper-20260705] daemon 每次扫描间隔（秒）。
# [USER-PATCH: cc-idle-reaper-extend-20260709] 扫描间隔 300s→600s（10 分钟），
# idle 阈值 600s→3600s（1 小时）。用户确认：后端一直在工作不会被关；只有 1 小时
# 无调用才回收，避免长任务跑完后 10 分钟内冷启动 5.4s。
_REAPER_INTERVAL_SECONDS = 600.0


def _idle_reap_once(idle_seconds: float = 3600.0) -> int:
    """[N011: idle-reaper-20260705] 单次清理空闲 backend，返回关闭数。

    [USER-PATCH: cc-idle-reaper-extend-20260709] 默认 idle 阈值 600s→3600s。
    抽成模块级函数供 daemon 线程循环 + 单元测试复用（daemon 本身 sleep 不便直测）。
    """
    if _backend_registry is None:
        return 0
    try:
        closed = _backend_registry.close_idle(idle_seconds=idle_seconds)
        if closed:
            logger.info("cc_agent_tool idle reaper: closed %d backend(s)", closed)
        return closed
    except Exception as exc:  # noqa: BLE001
        logger.warning("cc_agent_tool idle reaper error: %s", exc)
        return 0


def _run_session_gc() -> None:
    """[USER-PATCH: session-gc-20260709] O6: 对所有活跃 workdir 跑 session GC。

    idle reaper daemon 每 6 次扫描（~1h）调一次。扫描 cc_debug_sdk_*.log + session
    JSONL，按「7 天保护 / 保留最新 100 / 3 天以上短对话优先删」清理。GC 失败不阻断
    reaper 主循环（全部 try/except）。
    """
    if _backend_registry is None:
        return
    try:
        from cli_agents.backends.session_gc import clean_sessions
        for key in list(_backend_registry._backends.keys()):
            # key = (backend_name, workdir, conversation_scope)
            if isinstance(key, tuple) and len(key) >= 2:
                workdir = key[1]
                if workdir:
                    result = clean_sessions(workdir)
                    if result["deleted"] > 0:
                        logger.info(
                            "session_gc for %s: deleted %d files (%d short)",
                            workdir, result["deleted"], result["deleted_short"],
                        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("session_gc error: %s", exc)


def _start_idle_reaper() -> None:
    """[N011: idle-reaper-20260705] 启动空闲进程清理 daemon 线程（幂等）。

    [USER-PATCH: cc-idle-reaper-extend-20260709] daemon 每 _REAPER_INTERVAL_SECONDS
    （600s）调一次 _idle_reap_once，关闭空闲超 3600s 的常驻 CC 子进程（释放内存）。
    _started 标记保证只启动一个 daemon。
    """
    if getattr(_start_idle_reaper, "_started", False):
        return

    def _loop() -> None:
        # [USER-PATCH: session-gc-20260709] gc_counter：每 6 次扫描（~1h）跑一次 session GC
        gc_counter = 0
        while True:
            time.sleep(_REAPER_INTERVAL_SECONDS)
            _idle_reap_once()
            gc_counter += 1
            if gc_counter >= 6:
                gc_counter = 0
                _run_session_gc()

    thread = threading.Thread(target=_loop, daemon=True, name="cc-idle-reaper")
    thread.start()
    _start_idle_reaper._started = True
    logger.info(
        "cc_agent_tool: idle reaper daemon started (%.0fs interval, 3600s idle timeout)",
        _REAPER_INTERVAL_SECONDS,
    )


atexit.register(_close_all)


CC_AGENT_TASK_SCHEMA = {
    "description": (
        "把一个代码/文件操作任务 delegate 给 Claude Code 后端（领域执行器）执行。"
        "CC 在隔离会话里跑完，返回结果文本 + 用量（cost/tokens/turns）。"
        "适合：读改代码、多轮探索、跑分析。不适合需要 Hermes 当前上下文的对话。"
        "[T11] 不同 workdir 用独立常驻后端（多项目并发），同 workdir 串行续对话。"
        "[USER-PATCH: backend-dispatch-brief-20260831] 推荐走派发单路径：只传 "
        "dispatch_brief+dispatch_role+dispatch_phase+expected_sha256 四要素，"
        "门禁（CC/Codex 共用 cli_agents.dispatch_brief 校验器）通过才执行。"
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "task": {"type": "string", "description": "任务描述（交给 CC 执行）"},
            "workdir": {"type": "string", "description": "工作目录（决定用哪个常驻后端，同目录续对话）"},
            "backend": {
                "type": "string",
                "enum": ["claude_code", "claude_sdk"],
                "description": "选择后端（可选，默认走 config default_backend）",
            },
            "allowed_tools": {
                "type": "array", "items": {"type": "string"},
                "description": "工具白名单（可选，如 [\"Read\",\"Edit\"]）",
            },
            "max_turns": {"type": "integer", "description": "最大对话轮次（可选）"},
            "timeout": {"type": "integer", "description": "超时秒（可选）"},
            # [N005: multi-turn-20260705] 多轮对话：透传 conversation_id 给 executor 双键恢复
            "conversation_id": {
                "type": "string",
                "description": (
                    "会话标识。传上次的值=继续对话（CC 知道上下文）；"
                    "不传=新对话（按 workdir 隐式续）；传'__new__'=强制新对话。"
                ),
            },
            # [N007: background-exec-20260705] 后台执行：立即返回 run_id，完成后通知
            "background": {
                "type": "boolean",
                "description": "true=后台执行（立即返回 run_id，完成后通知）；false=同步等待",
                "default": True,
            },
            # [USER-PATCH: backend-dispatch-brief-20260831] D-20260831-003 / R-20260831-001
            # 派发执行单路径（推荐）：只传派发单绝对路径 + 本轮角色 + 阶段 + 内容
            # hash 四要素。门禁 fail-closed：读取失败/hash 不匹配/缺 Task 引用/
            # 角色冲突/final_verifier 非 Hermes/缺停止条件/scope 或验收证据缺失/
            # 建议级冒充 release-blocking 一律拒绝执行。走此路径时 *_refs 以派发单
            # 为唯一事实源（显式传参被忽略并留痕），不形成双事实源。
            "dispatch_brief": {
                "type": "string",
                "description": (
                    "派发执行单绝对路径（Hermes 按 dispatch-brief-template.md 落盘）。"
                    "传入即启用统一 fail-closed 门禁；必须同时传 dispatch_role/"
                    "dispatch_phase/expected_sha256。"
                ),
            },
            "dispatch_role": {
                "type": "string",
                "description": "本轮角色 '<backend>:<duty>'，如 cc:implementer / codex:reviewer",
            },
            "dispatch_phase": {
                "type": "string",
                "description": "本轮阶段（须在派发单 allowed_phases 内，如 build/review/fix）",
            },
            "expected_sha256": {
                "type": "string",
                "description": (
                    "派发单内容 hash（64 位 hex，口径=剔除 content_sha256 行的全文"
                    " sha256）。与实算不一致立即停止。"
                ),
            },
            # [USER-PATCH: p5-trace-context-20260819] SCHEMA-20260819-001 §4
            # 派发时声明追溯上下文，写入 PG agent_tasks.trace_context。
            # 派发任务时把你正在处理的决策/需求/规约 ID 带上（如知道就传，不确定可不传）。
            "requirement_refs": {
                "type": "array", "items": {"type": "string"},
                "description": "本次施工实现的规约 ID 列表（R-YYYYMMDD-NNN，须已存在于 requirement_index.json）",
            },
            "decision_refs": {
                "type": "array", "items": {"type": "string"},
                "description": "触发本次派发的决策 ID 列表（D-YYYYMMDD-NNN）",
            },
            "need_refs": {
                "type": "array", "items": {"type": "string"},
                "description": "关联的需求 ID 列表（N-YYYYMMDD-NNN）",
            },
        },
        "required": ["task"],
    },
}


# [USER-PATCH: p5-trace-context-20260819] P8 写入拦截：requirement_refs 必须存在于
# task-system requirement_index.json。索引不可读时降级放行（跨系统文件依赖不能
# 阻塞 CC 派发），ID 不存在时拒绝（治理违规应让调用方改正）。
_REQUIREMENT_INDEX = "/home/liuyan/projects_wsl/mine/task-system/.taskmaster/requirement_index.json"


# [USER-PATCH: codex-review-d234-20260820] D-② fail-open 留痕：requirement 索引
# 不可读时仍放行（跨系统文件依赖不能阻塞派发），但必须 warning 日志留痕，
# 不静默跳过校验（Codex 审查 D-②）。
def _load_requirement_known() -> set[str] | None:
    """读 requirement_index.json 返回已知 ID 集合；不可读返回 None
    （fail-open 放行，warning 已留痕）。"""
    try:
        import json as _json
        with open(_REQUIREMENT_INDEX, encoding="utf-8") as f:
            index = _json.load(f)
        return {
            r.get("requirement_id") or r.get("id")
            for r in index.get("requirements", []) if isinstance(r, dict)
        }
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "p5 校验降级（fail-open）：requirement_index.json 不可读(%s)，跳过校验放行", exc,
        )
        return None


def _validate_requirement_refs(refs: list[str]) -> str | None:
    """返回错误消息；None=通过（或索引不可读已降级放行+留痕）。"""
    known = _load_requirement_known()
    if known is None:
        return None
    missing = [r for r in refs if r not in known]
    if missing:
        return f"requirement_refs 不存在于 requirement_index.json: {missing}（先创建规约再派发）"
    return None


# [USER-PATCH: codex-review-d234-20260820] D-④ 项目名注册表：
# cli_agents/project_registry.json（canonical 名 → 绝对路径，初始内容复制自
# task-system/projects.json）。project_canonical 优先从注册表解析 workdir；
# 未命中注册表写 NULL 不猜测（废弃旧路径启发式，注册表是唯一权威，
# SCHEMA-20260819-001 §3 / Codex 审查 D-④）。
_PROJECT_REGISTRY = Path(__file__).resolve().parents[1] / "cli_agents" / "project_registry.json"


def _load_project_registry() -> dict[str, str]:
    """读注册表 {canonical: abs_path}。不可读返回 {}（fail-open 不阻塞派发，
    warning 留痕——project_canonical 将为 NULL）。每次读文件：注册表可被
    外部更新（加项目不需重启），派发频率低，文件 IO 成本可忽略。"""
    try:
        import json as _json
        data = _json.loads(Path(_PROJECT_REGISTRY).read_text(encoding="utf-8"))
        projects = data.get("projects") if isinstance(data, dict) else None
        if not isinstance(projects, dict):
            return {}
        return {str(k): str(v) for k, v in projects.items() if isinstance(v, str)}
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "project_registry.json 不可读(%s)：project_canonical 将为 NULL", exc,
        )
        return {}


def _derive_project_canonical(workdir: str | None) -> str | None:
    """[USER-PATCH: p5-trace-context-20260819] SCHEMA-20260819-001 §3：
    workdir → canonical 项目名。
    [USER-PATCH: codex-review-d234-20260820] D-④：注册表优先——workdir 等于
    注册路径或为其子路径 → 返回该 canonical 名；未命中返回 None（写 NULL，
    不猜测，dashboard 侧自行归一化兜底）。
    """
    if not workdir:
        return None
    try:
        wd = str(Path(workdir).expanduser()).rstrip("/")
    except Exception:  # noqa: BLE001  # 极端输入（如纯 '~' 展开异常）兜底
        return None
    if not wd:
        return None
    for canonical, root in _load_project_registry().items():
        r = root.rstrip("/")
        if wd == r or wd.startswith(r + "/"):
            return canonical
    return None


# [USER-PATCH: codex-review-d234-20260820] D-② trace_context 自动提取：
# 调用方未显式传 *_refs 时，从任务描述文本提取格式完全匹配的
# R-/D-/N-YYYYMMDD-NNN ID。保守：词边界 + 定长（8 位日期、3 位序号），
# 模糊变体（位数不符、前缀粘连）一律不提取（Codex 审查 D-②）。
_TRACE_ID_RE = re.compile(r"\b([RDN])-(\d{8})-(\d{3})\b")


def _extract_trace_ids(text: str) -> dict[str, list[str]]:
    """从文本提取 {'R': [...], 'D': [...], 'N': [...]}，去重保序。"""
    found: dict[str, list[str]] = {"R": [], "D": [], "N": []}
    for prefix, date, seq in _TRACE_ID_RE.findall(text or ""):
        rid = f"{prefix}-{date}-{seq}"
        if rid not in found[prefix]:
            found[prefix].append(rid)
    return found


def _filter_extracted_requirements(refs: list[str]) -> list[str]:
    """D-② 自动提取的 R-ID 软过滤：不在 requirement 索引中的剔除
    （warning 留痕），不阻塞派发。与显式传参的硬校验
    （_validate_requirement_refs：不存在→拒绝）语义不同：显式=治理声明
    必须真实存在；提取=文本弱关联，宁缺毋滥，避免文本误引用阻塞派发。"""
    known = _load_requirement_known()
    if known is None:  # 索引不可读 fail-open（warning 已在 _load 内留痕）
        return refs
    dropped = [r for r in refs if r not in known]
    if dropped:
        logger.warning("自动提取的 requirement_refs 不在索引中，已剔除: %s", dropped)
    return [r for r in refs if r in known]


def _build_trace_context(args: dict, workdir: str | None):
    """[USER-PATCH: p5-trace-context-20260819] 从派发参数组装追溯上下文。
    [USER-PATCH: codex-review-d234-20260820] D-②：各 *_refs 字段独立
    "显式优先，缺省自动提取"——显式传参代表调用方声明（requirement 走
    _validate_requirement_refs 硬校验）；未显式传时从 task 文本提取
    格式完全匹配的 ID（requirement 提取值经索引软过滤，不阻塞派发）。
    返回 (requirement_refs, project_canonical, trace_context)。
    """
    from datetime import datetime, timezone
    task_text = str(args.get("task") or "")

    def _clean(raw) -> list[str]:
        return [str(r).strip() for r in (raw or []) if str(r).strip()]

    extracted = _extract_trace_ids(task_text)
    requirement_refs = _clean(args.get("requirement_refs"))
    if not requirement_refs:
        requirement_refs = _filter_extracted_requirements(extracted["R"])
    decision_refs = _clean(args.get("decision_refs")) or extracted["D"]
    need_refs = _clean(args.get("need_refs")) or extracted["N"]
    trace_ctx = {
        "requirement_refs": requirement_refs,
        "decision_refs": decision_refs,
        "need_refs": need_refs,
        "dispatched_by": "hermes",
        "dispatched_at": datetime.now(timezone.utc).isoformat(),
    }
    return requirement_refs, _derive_project_canonical(workdir), trace_ctx


# [USER-PATCH: backend-dispatch-brief-20260831] 交付模板去重改用稳定标记：
# 旧实现以"task 末尾 200 字符内出现普通 Markdown 分隔线 ---"判断已注入——
# 任务正文里的任何 ---（表格/分节/前置 YAML）都会误判"已注入"导致静默跳过
# （R-20260831-001 派发单治理缺口 6）。标记是 HTML 注释，不会被渲染，
# 也不会与正文冲突；注入始终由代码写入标记行，模板文件内容不参与判重。
# [USER-PATCH: backend-dispatch-brief-20260831-r2] MF-01（Codex 复审）：
# 只凭公开起始标记判"已注入"可被裸标记伪造——标记在、模板块不在 → 静默
# 漏注入。注入块改为 begin/end 闭环标记 + 块内容与当前模板文件比对：
# end 标记缺失或块内容被篡改 → warning 留痕并安全补注入完整块（re-injected），
# 绝不因"标记存在"而静默跳过。
_DELIVERY_TEMPLATE_MARKER = "<!-- hermes:delivery-template:v1 -->"
_DELIVERY_TEMPLATE_END_MARKER = "<!-- /hermes:delivery-template:v1 -->"

# 注入结果状态（写入 trace_context 供运行台账观测，缺文件/读失败不再静默）
_DELIVERY_STATUS_INJECTED = "injected"
_DELIVERY_STATUS_ALREADY = "already-injected"
_DELIVERY_STATUS_REINJECTED = "re-injected"  # 标记在但完整块校验失败 → 安全补注入
_DELIVERY_STATUS_MISSING = "missing-template-file"
_DELIVERY_STATUS_EMPTY = "empty-template"
_DELIVERY_STATUS_ERROR = "read-error"


def _delivery_block(tpl: str) -> str:
    """完整注入块：begin 标记 + --- 分隔 + 模板内容 + end 标记（闭环可校验）。"""
    return f"{_DELIVERY_TEMPLATE_MARKER}\n\n---\n\n{tpl}\n\n{_DELIVERY_TEMPLATE_END_MARKER}"


def _marker_line_spans(text: str, marker: str) -> list[tuple[int, int]]:
    """text 中"独占一行"的 marker 的 (行起点, 行尾) 偏移列表。

    [USER-PATCH: backend-dispatch-brief-20260831-r3] RRB-01（Codex r2 复审）：
    契约收敛为**标记必须独占一行**（整行仅含 marker，允许行首行尾空白）才具
    结构意义。真实模板正文以行内代码/说明文字提及标记（不独占行），不得被
    当成块边界——否则第一次注入后块校验永远失败，第二次误判被篡改并重复
    追加模板（RB-3 重复注入）。子串查找（in/find）因此全部废弃。
    """
    spans: list[tuple[int, int]] = []
    pos = 0
    for line in text.split("\n"):
        end = pos + len(line)
        if line.strip() == marker:
            spans.append((pos, end))
        pos = end + 1
    return spans


def _has_valid_delivery_block(task: str, tpl: str) -> bool:
    """task 中已存在**完整且未被篡改**的注入块才视为已注入。

    必须同时满足：独占行的 begin 标记存在、其后存在独占行的 end 标记、
    两标记行之间的块内容与当前模板文件一致（MF-01：裸标记/缺 end/被篡改
    的块都不算已注入）。遍历全部 begin 行而非只看第一个——补注入
    （re-injected）会在尾部追加完整块，早期残留的裸标记不能掩盖它。
    """
    want_inner = f"---\n\n{tpl.strip()}"
    begin_spans = _marker_line_spans(task, _DELIVERY_TEMPLATE_MARKER)
    if not begin_spans:
        return False
    end_spans = _marker_line_spans(task, _DELIVERY_TEMPLATE_END_MARKER)
    for _bs, be in begin_spans:
        for es, _ee in end_spans:
            if es <= be:  # end 行必须位于 begin 行之后
                continue
            # 只认 begin 之后第一条 end 行（块的闭合边界）
            if task[be + 1:es].strip() == want_inner:
                return True
            break
    return False


def _inject_delivery_template(task: str) -> tuple[str, str]:
    """[USER-PATCH: delivery-template-injection-20260706]
    自动在 task 末尾注入后端交付标准模板。
    模板文件：~/.hermes/cli_agents/delivery_template.md
    [USER-PATCH: backend-dispatch-brief-20260831] 缺文件/读取失败不再静默：
    返回 (task, status)，status 记入 trace_context（运行台账可查）并 warning
    留痕；去重用稳定标记 _DELIVERY_TEMPLATE_MARKER，不用普通 --- 分隔线。
    [USER-PATCH: backend-dispatch-brief-20260831-r2] 完整块校验（MF-01）：
    只有 begin/end 闭环标记且块内容与当前模板一致的才算 already-injected；
    裸标记/缺 end/块被篡改 → warning + 安全补注入完整块（re-injected）。
    """
    from pathlib import Path
    tpl_path = Path.home() / ".hermes" / "cli_agents" / "delivery_template.md"
    try:
        if not tpl_path.exists():
            logger.warning(
                "delivery_template.md 缺失(%s)：交付标准未注入（status=%s）",
                tpl_path, _DELIVERY_STATUS_MISSING,
            )
            return task, _DELIVERY_STATUS_MISSING
        tpl = tpl_path.read_text(encoding="utf-8").strip()
    except Exception as exc:  # noqa: BLE001 — 读取失败必须可观测，不再静默吞掉
        logger.warning(
            "delivery_template.md 读取失败(%s: %s)：交付标准未注入（status=%s）",
            type(exc).__name__, exc, _DELIVERY_STATUS_ERROR,
        )
        return task, _DELIVERY_STATUS_ERROR
    if not tpl:
        logger.warning(
            "delivery_template.md 为空(%s)：交付标准未注入（status=%s）",
            tpl_path, _DELIVERY_STATUS_EMPTY,
        )
        return task, _DELIVERY_STATUS_EMPTY
    if _marker_line_spans(task, _DELIVERY_TEMPLATE_MARKER):
        if _has_valid_delivery_block(task, tpl):
            return task, _DELIVERY_STATUS_ALREADY
        logger.warning(
            "delivery 模板独占行标记存在但完整块校验失败（裸标记/缺结束标记/块被篡改）"
            "——不静默跳过，安全补注入完整块（status=%s）",
            _DELIVERY_STATUS_REINJECTED,
        )
        return task.rstrip() + "\n\n" + _delivery_block(tpl) + "\n", _DELIVERY_STATUS_REINJECTED
    return task.rstrip() + "\n\n" + _delivery_block(tpl) + "\n", _DELIVERY_STATUS_INJECTED


def _gate_dispatch_brief(args: dict) -> tuple[dict | None, str]:
    """[USER-PATCH: backend-dispatch-brief-20260831] 派发执行单 fail-closed 门禁。

    D-20260831-003 / R-20260831-001：调用传 dispatch_brief（绝对路径）时，
    先过 cli_agents.dispatch_brief 统一校验器（CC/Codex 共用同一套逻辑）。
    任何拒绝（读取失败/hash 不匹配/缺 Task 引用/角色冲突/final_verifier 非
    Hermes/缺停止条件/scope 或验收证据缺失/建议级冒充 release-blocking）都
    在启动后端前返回错误——错误清单来自校验器，Hermes 可直接照着修任务书。

    返回 (brief_data, gate_error)。brief_data=None 且 gate_error="" 表示本轮
    未走派发单路径（兼容旧调用，refs 语义不变）。
    [USER-PATCH: backend-dispatch-brief-20260831-r2] RB-01（Codex 复审）：
    dispatch_brief 传了但为空字符串 → 明确拒绝（不得静默回落旧路径——
    传了字段就是走派发单路径，四要素缺一不可）。role/phase/hash 的必填
    由共用校验器强制，本入口不再放过任何 None。
    """
    brief_path = args.get("dispatch_brief")
    if brief_path is None:
        return None, ""
    if not str(brief_path).strip():
        return None, (
            "派发执行单门禁拒绝: dispatch_brief 为空字符串——传了 dispatch_brief"
            " 字段即走派发单路径，四要素（绝对路径+角色+阶段+hash）缺一不可；"
            "不走派发单路径就不要传该字段"
        )
    from cli_agents.dispatch_brief import validate_dispatch_brief

    result = validate_dispatch_brief(
        brief_path,
        role=args.get("dispatch_role"),
        phase=args.get("dispatch_phase"),
        expected_sha256=args.get("expected_sha256"),
    )
    if not result.ok:
        lines = "\n".join(f"  - {e}" for e in result.errors)
        return None, (
            f"派发执行单门禁拒绝: {brief_path}\n以下问题修复（Hermes 改派发单）后重新派发:\n{lines}"
        )
    return result.brief or {}, ""


def _handle_cc_agent_task(args: dict, **kw) -> str:
    """tool handler：调 Executor.execute 跑 CC 任务，返回 JSON 结果。"""
    task = args.get("task")
    if not task:
        return tool_error("task 必填")

    workdir = args.get("workdir")
    requested = args.get("backend")
    conversation_id = args.get("conversation_id")

    # [USER-PATCH: backend-dispatch-brief-20260831] 派发单硬门禁：先于模板注入
    # 与 executor 初始化（最便宜的拒绝路径在前，不浪费 token/连接）。
    brief_data, gate_error = _gate_dispatch_brief(args)
    if gate_error:
        return tool_error(gate_error)

    # [USER-PATCH: delivery-template-injection-20260706] 注入交付标准模板
    # [USER-PATCH: backend-dispatch-brief-20260831] 返回 (task, status)：
    # 缺文件/读取失败 warning 留痕 + status 进 trace_context，不再静默。
    task, delivery_status = _inject_delivery_template(task)

    # [USER-PATCH: p5-trace-context-20260819] P8 写入拦截：requirement_refs 必须真实存在
    requirement_refs, project_canonical, trace_ctx = _build_trace_context(args, workdir)
    if brief_data is not None:
        # [USER-PATCH: backend-dispatch-brief-20260831] 派发单是唯一事实源：
        # 走派发单路径时 refs 一律取自派发单（校验器已核存在性），显式传参
        # 只作冗余兼容——同时传了且与派发单不一致时以派发单为准并 warning
        # 留痕，不形成第二套可独立演化的 refs。
        upstream = brief_data.get("upstream") or {}
        brief_req = [str(r) for r in (upstream.get("requirement_refs") or []) if str(r).strip()]
        brief_dec = [str(r) for r in (upstream.get("decision_refs") or []) if str(r).strip()]
        brief_need = [str(r) for r in (upstream.get("need_refs") or []) if str(r).strip()]
        if sorted(requirement_refs or []) != sorted(brief_req) or \
                args.get("requirement_refs") or args.get("decision_refs") or args.get("need_refs"):
            logger.info(
                "dispatch_brief 路径：显式 *_refs 参数与派发单合并时以派发单为准 "
                "(brief=%s args 忽略)", brief_data.get("dispatch_id"),
            )
        requirement_refs = brief_req
        trace_ctx["requirement_refs"] = brief_req
        trace_ctx["decision_refs"] = brief_dec
        trace_ctx["need_refs"] = brief_need
        trace_ctx["dispatch_id"] = brief_data.get("dispatch_id")
        trace_ctx["dispatch_sha256"] = args.get("expected_sha256")
        # 派发单是治理入口，不取代运行台账：dispatch_* 只落 trace_context 供
        # 观测，tasks.db/PG 仍只记录 run/process 状态（三层边界）。
        provenance = (
            f"【派发执行单】{args.get('dispatch_brief')}"
            f"（sha256 已验证: {str(args.get('expected_sha256'))[:12]}…，"
            f"本轮角色: {args.get('dispatch_role')}，阶段: {args.get('dispatch_phase')}，"
            f"dispatch_id: {brief_data.get('dispatch_id')}）\n"
            "开工前先读取该派发单并严格遵守其 scope/禁止事项/停止条件；"
            "完成后按派发单 handoffs 交接。\n\n"
        )
        task = provenance + task
    trace_ctx["delivery_template_status"] = delivery_status
    if requirement_refs:
        err = _validate_requirement_refs(requirement_refs)
        if err:
            return tool_error(err)

    try:
        ex = _get_executor(requested, workdir, conversation_id)
    except Exception as exc:  # noqa: BLE001
        return tool_error(f"cc_agent_tool 初始化失败: {type(exc).__name__}: {exc}")

    # [USER-PATCH: cc-sdk-conversation-isolation-20260707]
    # 同 (backend, workdir, conversation_id) 串行：SDK client stateful，并发 query 会串话；
    # 跨 workdir / 跨 conversation_id 用不同锁 → 多项目并发 + 同项目多会话隔离。
    name = requested or _config.default_backend
    lock = _backend_registry.get_lock(name, workdir, conversation_id)
    # [N007: background-exec-20260705] 后台执行：提交到 Hermes daemon，立即返回 run_id
    if args.get("background", True):
        return _dispatch_background(
            ex=ex,
            task=task,
            workdir=workdir,
            name=name,
            lock=lock,
            allowed_tools=args.get("allowed_tools"),
            max_turns=args.get("max_turns"),
            timeout=args.get("timeout"),
            conversation_id=conversation_id,
            requirement_refs=requirement_refs,  # [USER-PATCH: p5-trace-context-20260819]
            project_canonical=project_canonical,
            trace_context=trace_ctx,
        )
    try:
        with lock:
            out = ex.execute(
                task,
                workdir=workdir,
                allowed_tools=args.get("allowed_tools"),
                max_turns=args.get("max_turns"),
                timeout=args.get("timeout"),
                conversation_id=conversation_id,  # [N005: multi-turn-20260705]
                requirement_refs=requirement_refs,  # [USER-PATCH: p5-trace-context-20260819]
                project_canonical=project_canonical,
                trace_context=trace_ctx,
            )
    except Exception as exc:  # noqa: BLE001
        return tool_error(f"cc_agent_tool execute 失败: {type(exc).__name__}: {exc}")

    # [N005: multi-turn-20260705] 回传 conversation_id + 本次 session_id：
    # 下次调用把 session_id/conversation_id 传入即可续对话。
    # [N006: actions-summary-20260705] 同时提取 actions 放顶层，Hermes 直接看到"干了什么"。
    session_id = None
    actions: list = []
    for a in (out.artifacts or []):
        if isinstance(a, dict):
            if session_id is None and a.get("session_id"):
                session_id = a["session_id"]
            if a.get("type") == "actions":
                actions = a.get("actions", [])

    return tool_result({
        "run_id": out.run_id,
        "exit_code": out.exit_code,
        "stdout": out.stdout,
        "stderr": out.stderr,
        "error": out.error,
        "conversation_id": conversation_id,  # 回传，调用方续对话用
        "session_id": session_id,  # 本次 CC session，下次传入续对话
        "actions": actions,  # [N006] 执行动作清单（读/写/改/跑/搜）
        "artifacts": out.artifacts,
    })


def _dispatch_background(
    ex, task, workdir, name, lock, **kwargs,
) -> str:
    """[N007: background-exec-20260705] 把 CC 任务提交到 Hermes async daemon，立即返回 run_id。

    复用 dispatch_async_delegation：runner 在 daemon 工作线程持 lock 跑 ex.execute(...)，
    完成后 completion_queue 推事件 → Hermes idle 时自动收到结果（不阻塞当前对话）。
    session_key 必须在父线程（contextvar 活着时）取，daemon 线程不携带 contextvar。

    [USER-PATCH: cc-bg-result-completeness-20260709] Bug A+B+C 修复（D-20260709-001）：
    _runner() 返回完整 result dict（status/api_calls/summary/duration_seconds），
    异常时返回 error dict 而非静默吞掉。
    """
    import time as _time
    import uuid as _uuid
    run_id = f"cc-bg-{_uuid.uuid4().hex[:12]}"
    t0 = _time.monotonic()

    # [USER-PATCH: cc-bg-result-completeness-20260709] ④ 后台默认 __new__：隔离上下文
    conversation_id = kwargs.get("conversation_id")
    if not conversation_id:
        conversation_id = "__new__"

    def _runner() -> dict:
        # [USER-PATCH: cc-bg-result-completeness-20260709] ③ 异常返回完整 error dict
        # [USER-PATCH: cc-bg-no-timeout-20260712] 后台任务强制不限时：
        # use_default_timeout=False 只在 timeout=None 时生效，调用方显式传值会绕过。
        # 这里强制覆盖为 None，确保后台任务永远不会被 timeout 硬杀。
        try:
            with lock:
                out = ex.execute(
                    task, workdir=workdir,
                    allowed_tools=kwargs.get("allowed_tools"),
                    max_turns=kwargs.get("max_turns"),
                    timeout=None,  # 强制不限时（86400s 兜底在 _run_async 层）
                    conversation_id=conversation_id,
                    use_default_timeout=False,  # [N012] 后台不按默认 1200s 硬杀
                    requirement_refs=kwargs.get("requirement_refs"),  # [USER-PATCH: p5-trace-context-20260819]
                    project_canonical=kwargs.get("project_canonical"),
                    trace_context=kwargs.get("trace_context"),
                )
        except Exception as exc:
            import traceback
            logger.exception("cc_agent_task _runner crashed")
            return {
                "status": "error",
                "run_id": run_id,
                "exit_code": -1,
                "error": f"_runner crashed: {type(exc).__name__}: {exc}",
                "summary": traceback.format_exc()[-500:],
                "api_calls": None,  # 未知，不报 0（D-20260709-001）
                "duration_seconds": round(_time.monotonic() - t0, 2),
            }

        # ① 返回完整 result dict（D-20260709-001 Bug A+B 修复）
        duration = round(_time.monotonic() - t0, 2)
        is_success = (out.exit_code == 0 and not out.error)
        is_timeout = out.error and "timeout" in str(out.error).lower()

        # 从 artifacts 提取 api_calls（CC debug log 有但 SDK 不直接返回 api_calls 计数）
        # 短期方案：从 trace artifact 的 num_turns 推导（每 turn >= 1 API call）
        api_calls = None
        actions = []
        for a in (out.artifacts or []):
            if isinstance(a, dict):
                if a.get("type") == "trace" and a.get("num_turns"):
                    api_calls = a["num_turns"]  # 最佳近似：num_turns ≈ API calls
                if a.get("type") == "actions":
                    actions = a.get("actions", [])

        # [USER-PATCH: cc-reliability-v2-20260821] H7 结果投影（SPEC §3.1）：
        # 完成通知正文从 CC 会话 JSONL 重投影——修复"报告 + Stop-hook 自检文本
        # 并存时误选自检文本"。载荷附 session_id + result_ref（可重取完整正文）；
        # >40KB 截断保护在 assemble_notification_result 内做（绝不静默截断）。
        # summary 预览也改用投影后正文（预览错了正文必错）。
        try:
            from cli_agents.result_projection import assemble_notification_result
            projection = assemble_notification_result(
                stdout=out.stdout, artifacts=out.artifacts, workdir=workdir,
            )
        except Exception as exc:  # noqa: BLE001 — 投影失败退回旧行为（stdout 直传）
            logger.warning("cc_agent_tool: H7 结果投影失败，退回 stdout: %s", exc)
            projection = {
                "result_text": out.stdout or "",
                "result_ref": None, "cc_session_id": None,
                "result_truncated": False, "result_original_bytes": 0,
                "result_source": "stdout_fallback",
            }

        projected_body = projection.get("result_text") or ""
        return {
            "status": "timeout" if is_timeout else ("completed" if is_success else "error"),
            "run_id": out.run_id,
            "exit_code": out.exit_code,
            "stdout": out.stdout,
            "error": out.error,
            "summary": projected_body[:500] if projected_body else (out.error or "")[:500],
            # [USER-PATCH: cc-reliability-v2-20260821] R-H7-1/2/3：投影正文 + 可重取引用
            "result_text": projected_body,
            "result_ref": projection.get("result_ref"),
            "cc_session_id": projection.get("cc_session_id"),
            "result_truncated": projection.get("result_truncated", False),
            "result_original_bytes": projection.get("result_original_bytes"),
            "result_source": projection.get("result_source"),
            "api_calls": api_calls,  # None = 未知（不报假 0）
            "duration_seconds": duration,
            "actions": actions,
        }

    try:
        from tools.async_delegation import dispatch_async_delegation
        from tools.approval import get_current_session_key
        session_key = get_current_session_key()
    except ImportError as exc:  # noqa: BLE001
        return tool_error(f"后台执行需要 Hermes async_delegation: {exc}")

    result = dispatch_async_delegation(
        goal=f"CC 后台任务: {task[:80]}",
        context=workdir,
        toolsets=None,
        role="leaf",
        model=None,
        session_key=session_key,
        runner=_runner,
        interrupt_fn=None,
    )
    # [N007] 真实 API 达并发上限时返回 {"status": "rejected"}（mock 不会暴露此失败路径）
    if isinstance(result, dict) and result.get("status") == "rejected":
        return tool_error(f"后台执行被拒: {result.get('error', 'capacity reached')}")

    return tool_result({"run_id": run_id, "status": "running", "background": True})


def _check_cc_agent_available() -> bool:
    """check_fn：claude binary 可用（PATH 里能找到）即认为后端可用。"""
    try:
        from shutil import which
        return bool(which("claude") or which("claude.exe"))
    except Exception:  # noqa: BLE001
        return False


registry.register(
    name="cc_agent_task",
    toolset="delegation",
    schema=CC_AGENT_TASK_SCHEMA,
    handler=_handle_cc_agent_task,
    check_fn=_check_cc_agent_available,
    emoji="🤖",
)


# [N008: interrupt-20260705] 中断正在运行的 CC 任务（仅 SDK 后端有 client.interrupt）
CC_AGENT_INTERRUPT_SCHEMA = {
    "description": (
        "中断指定工作目录上正在运行的 CC 后端任务（仅对常驻 SDK 后端有效，"
        "调 SDK client.interrupt()）。需要 workdir + conversation_id 定位是哪个 backend client。"
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "workdir": {"type": "string", "description": "工作目录（定位哪个常驻 backend client）"},
            "conversation_id": {
                "type": "string",
                "description": "会话 ID（可选；未传则中断 workdir 的隐式续对话 client）",
            },
            "backend": {
                "type": "string", "enum": ["claude_code", "claude_sdk"],
                "description": "选择后端（可选，默认 config default_backend；仅 claude_sdk 支持 interrupt）",
            },
        },
        "required": ["workdir"],
    },
}


def _handle_cc_agent_interrupt(args: dict, **kw) -> str:
    """[N008: interrupt-20260705] 调 SDK client.interrupt() 中断正在进行的 CC 任务。"""
    workdir = args.get("workdir")
    if not workdir:
        return tool_error("workdir 必填（定位哪个 backend client）")

    _ensure_infra()
    name = args.get("backend") or _config.default_backend
    conversation_id = args.get("conversation_id")
    try:
        backend = _backend_registry.get(name, workdir, conversation_id)
    except Exception as exc:  # noqa: BLE001
        return tool_error(f"找不到 backend: {exc}")

    # ClaudeSDKBackend 才有常驻 SDK client 可 interrupt；subprocess 后端每次新进程，无可中断句柄
    if not hasattr(backend, "_client") or backend._client is None:
        return tool_error(
            f"该 workdir={workdir!r} 无活跃 SDK client（后端={name}，"
            "可能已结束/未启动/是 subprocess 后端）"
        )

    try:
        backend._run_async(backend._client.interrupt(), timeout=5)
        return tool_result({
            "status": "interrupted",
            "workdir": workdir,
            "backend": name,
            "conversation_id": conversation_id,
        })
    except Exception as exc:  # noqa: BLE001
        return tool_error(f"中断失败: {type(exc).__name__}: {exc}")


registry.register(
    name="cc_agent_task_interrupt",
    toolset="delegation",
    schema=CC_AGENT_INTERRUPT_SCHEMA,
    handler=_handle_cc_agent_interrupt,
    check_fn=_check_cc_agent_available,
    emoji="⏹️",
)


# [USER-PATCH: cc-reliability-v2-20260821] 批次3 §5.2 F7：手动重派工具——与
# cron/probe 定时重派同一派发入口（RedispatchGate）。派发前 CAS 检查：该逻辑
# 任务已有 running/pending 有效 attempt 时拒绝重复派发（返回活跃 attempt 信息
# 供 Hermes 向用户澄清），只记录 retry_rejected 事件。
CC_AGENT_REDISPATCH_SCHEMA = {
    "description": (
        "手动重派一个 CC 后端任务（按 run_id 定位原任务，同 logical_task_id "
        "重建 attempt）。与 cron/probe 自动重派走同一派发入口：已有活跃 "
        "attempt 在跑时会被拒绝并返回其信息（run_id/status/started_at）。"
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "run_id": {
                "type": "string",
                "description": "原任务 run_id（重派目标，logical_task_id 取该行）",
            },
        },
        "required": ["run_id"],
    },
}


def _handle_cc_agent_redispatch(args: dict, **kw) -> str:
    """F7 手动重派：经统一派发门（与 cron/probe 共用），CAS 去重。"""
    run_id = args.get("run_id")
    if not run_id:
        return tool_error("run_id 必填")
    _ensure_infra()
    if _repo is None:
        return tool_error("infra 未初始化")
    rec = _repo.get(run_id)
    if rec is None:
        return tool_error(f"找不到任务 run_id={run_id}")
    from cli_agents.redispatch import SOURCE_MANUAL
    verdict = _redispatch_via_gate(rec, SOURCE_MANUAL)
    # rejected 也是正常返回（含活跃 attempt 信息，供 Hermes 向用户澄清，
    # 不是错误——这是 F7 去重护栏起作用的预期形态）
    return tool_result(verdict)


registry.register(
    name="cc_agent_redispatch",
    toolset="delegation",
    schema=CC_AGENT_REDISPATCH_SCHEMA,
    handler=_handle_cc_agent_redispatch,
    check_fn=_check_cc_agent_available,
    emoji="🔁",
)
