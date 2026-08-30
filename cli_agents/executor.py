"""核心编排：execute / status / reap_on_start。

串联 backend.spawn + cost_guard + repository + trace。
第一期同步执行（无并发、无重试）。on_pid/running+pid 完整链路留第二期
（第一期 spawn 同步阻塞，崩溃 pid 收集 + orphan-kill 在第二期加 on_pid 回调后，
reap_on_start 自动生效）。
"""

from __future__ import annotations

import logging
import time
import uuid
from typing import Any

from cli_agents import process_guard
from cli_agents.base import BackendBase, SpawnOutput
from cli_agents.cost_guard import CostGuard
from cli_agents.repository import TaskRecord, TaskRepository
from cli_agents.trace import TraceWriter

logger = logging.getLogger(__name__)


class Executor:
    """同步编排 CC/codex 任务：insert → precheck → guard → spawn → record → trace。"""

    def __init__(
        self, *,
        backend: BackendBase,
        repo: TaskRepository,
        guard: CostGuard,
        trace: TraceWriter,
        default_timeout: int = 1200,  # 前台默认 1200s（原值，不改）
        # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §2 预检门（A）：
        # None=不预检（向后兼容旧测试/旧部署）；生产由 tools 层注入。
        precheck: "ProviderPrechecker | None" = None,
        # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §4.3 限流重派策略（C1）：
        # None=429 失败仍落 failed（旧行为）。
        retry: "RetryPolicy | None" = None,
        # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4 租约（§5.1）：
        # owner_instance_id=执行 worker 实例标识（Hermes 进程 UUID）；lease=None
        # 时跳过租约（向后兼容旧测试/旧部署）。
        owner_instance_id: str | None = None,
        lease: "LeaseManager | None" = None,
        # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4 reconciler（§5.1）：
        # None=不跑对账（旧行为）。
        reconciler: "Reconciler | None" = None,
        # [USER-PATCH: cc-reliability-a2-2-20260822] A2-2 Codex Major-5：租约认领
        # 失败的有限重试参数（可靠性启用时 fail-closed，见 execute 内）。
        lease_start_attempts: int = 3,
        lease_retry_backoff_s: float = 0.2,
        # [USER-PATCH: cc-reliability-a3-20260822] A3 Major-1：最终化 barrier 总时限
        # （心跳线程阻塞在 in-flight renew 时等待其退出的上限；超时则拒绝以可能
        # 过期的 fence 写终态，见 execute 的 fail 路径）。
        heartbeat_finalize_timeout_s: float = 30.0,
        # 心跳续租间隔；None=LeaseHeartbeat 默认（lease_seconds/3）。回归测试注入
        # 小值以确定性驱动 in-flight renew 与 stop 的交错。
        heartbeat_interval_s: float | None = None,
        # [USER-PATCH: cc-backend-followup-20260830] 需求B：run→backend 运行期
        # 绑定表。后台任务（effective_timeout=None）spawn 前 bind、spawn 结束
        # finally unbind——StallMonitor 两阶段恢复经它精确 interrupt 当前 run
        # 的 backend（不能 registry 全关/影响同 workdir 其他 conversation）。
        # None=不绑定（向后兼容旧测试；前台任务不绑定=天然豁免恢复动作）。
        run_bindings: "RunBackendRegistry | None" = None,
    ) -> None:
        self._backend = backend
        self._repo = repo
        self._guard = guard
        self._trace = trace
        self._default_timeout = default_timeout
        self._precheck = precheck
        self._retry = retry
        self._owner_instance_id = owner_instance_id
        self._lease = lease
        self._reconciler = reconciler
        self._lease_start_attempts = max(1, lease_start_attempts)
        self._lease_retry_backoff_s = max(0.0, lease_retry_backoff_s)
        self._heartbeat_finalize_timeout_s = max(0.0, heartbeat_finalize_timeout_s)
        self._heartbeat_interval_s = (
            None if heartbeat_interval_s is None else max(0.01, heartbeat_interval_s)
        )
        self._run_bindings = run_bindings

    def reap_on_start(self) -> int:
        """启动时收孤儿（红线④）。第一期 repo 通常无 running，空跑。"""
        n = process_guard.reap(self._repo)
        if n:
            logger.info("reap_on_start: %d orphaned tasks aborted", n)
        return n

    def reconcile_restart(self) -> int:
        """[USER-PATCH: cc-reliability-v2-20260821] 批次3 §4 重启对账：不假装无损
        续跑——所有 running 任务标 interrupted_by_restart + 事件 + 通知。
        由 Gateway 启动路径调用（替代直接 reap 的"静默标 aborted"语义）。"""
        if self._reconciler is None:
            return 0
        return self._reconciler.reconcile_restart()

    def status(self, run_id: str) -> TaskRecord | None:
        return self._repo.get(run_id)

    def execute(
        self, task: str, *,
        workdir: str | None = None,
        allowed_tools: list[str] | None = None,
        max_turns: int | None = None,
        max_budget_usd: float | None = None,
        timeout: int | None = None,
        conversation_id: str | None = None,
        use_default_timeout: bool = True,
        requirement_refs: list[str] | None = None,
        project_canonical: str | None = None,
        trace_context: dict | None = None,
        # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §5.2 F7：逻辑任务键。
        # 首次 execute 缺省 = run_id；重派延续原值（F7 去重按它）。
        logical_task_id: str | None = None,
    ) -> SpawnOutput:
        """同步执行：insert → precheck → guard → spawn → record → trace。返回 SpawnOutput。

        [P1-1] 会话恢复：conversation_id 显式优先，否则按 workdir 隐式续上次 session；
        conversation_id='__new__' 强制开新对话（不查不写）。
        [N012: background-no-hard-timeout-20260706] 后台任务不传 timeout 时可传
        use_default_timeout=False，保留 timeout=None 交给 backend 表示不限时。
        [USER-PATCH: p5-trace-context-20260819] SCHEMA-20260819-001 §4：
        追溯上下文三参数透传给 repo.insert 落 PG agent_tasks 新列；
        写入失败在 repo 层静默降级，不阻塞派发。
        """
        run_id = f"{self._backend.backend_name}-{uuid.uuid4().hex[:12]}"
        self._repo.insert(
            run_id=run_id, task=task, backend=self._backend.backend_name, workdir=workdir,
            requirement_refs=requirement_refs,
            project_canonical=project_canonical,
            trace_context=trace_context,
        )

        # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §2 真实预检（A1-A3）：
        # insert 之后、guard 预扣之前——预检失败不启动 CC 主任务（省 token），
        # 也不消耗频率窗（未 reserve）。分类结果（A2）落 tasks.precheck_result；
        # 缓存命中（A4）时零 HTTP 开销。
        if self._precheck is not None:
            from cli_agents.precheck import PrecheckResult
            try:
                pre = self._precheck.check()
            except Exception as exc:  # noqa: BLE001 — A3：预检自身异常不拖垮启动
                pre = PrecheckResult(
                    ok=False, category="network_error",
                    detail=f"precheck internal error: {type(exc).__name__}: {exc}",
                )
            self._repo.set_precheck(run_id, pre.to_dict())
            if not pre.ok:
                self._repo.add_event(run_id, "precheck_failed", pre.to_dict())
                err = f"precheck_failed:{pre.category}: {pre.detail[:300]}"
                self._repo.update_status(run_id, "failed", error=err)
                self._trace.write({
                    "run_id": run_id, "backend": self._backend.backend_name,
                    "exit_code": -1, "status": "failed", "error": err,
                    "precheck": pre.to_dict(),
                    "workdir": workdir, "conversation_id": conversation_id,
                })
                logger.warning(
                    "execute 预检失败 run_id=%s category=%s detail=%s",
                    run_id, pre.category, pre.detail[:120],
                )
                return SpawnOutput(run_id=run_id, exit_code=-1, error=err)

        # 红线③ + [P1-2] 频率护栏预扣：锁内查窗 + 即刻标 running（原子，防并发 race）
        if not self._guard.check_and_reserve(run_id):
            self._repo.update_status(
                run_id, "budget_exceeded", error="rate limit (frequency window)",
            )
            self._trace.write({
                "run_id": run_id, "backend": self._backend.backend_name,
                "exit_code": -1, "status": "budget_exceeded",
                "error": "rate_limited",
                "workdir": workdir,
                "conversation_id": conversation_id,
            })
            return SpawnOutput(run_id=run_id, exit_code=-1, error="rate limit (frequency window)")

        # [P1-1] 双键查上次 session：conversation_id 优先 > workdir；'__new__' 强制新对话
        session_to_pass: str | None = None
        if conversation_id != "__new__":
            session_to_pass = self._repo.find_session(
                backend=self._backend.backend_name,
                conversation_id=conversation_id,
                workdir=workdir,
            )
            # [USER-PATCH: cc-sdk-direct-session-id-resume-20260707]
            # tool 对外回传的是 CC 原生 session_id；调用方把它作为 conversation_id
            # 传回来时，repo 可能没有逻辑会话映射（典型：上一轮是 '__new__'，按
            # 设计不写回）。如果显式值本身就是 UUID 形态的 CC session，就直接
            # 作为 resume id 传给 backend，避免落到“无映射→新会话”。
            if session_to_pass is None and conversation_id and self._looks_like_session_id(conversation_id):
                session_to_pass = conversation_id

        # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4 租约：guard reserve 后
        # 在 running 任务上写 attempt 元数据 + 初始租约 + 单调 fencing token（§5.1）。
        # fence 用于结束时结果写入守卫（防旧 worker 复活覆盖）。fence_holder[0]
        # 随续租递增（heartbeat 与结尾共享最新值）。
        fence_holder: list[int] | None = None
        owner: str | None = None
        attempt_id: str | None = None  # [需求B] 绑定/恢复核对用（无 lease 路径为 None）
        heartbeat = None
        if self._lease is not None:
            owner = self._owner_instance_id or "unknown-owner"
            logical = logical_task_id or run_id
            # [USER-PATCH: cc-reliability-a2-2-20260822] A2-2 Codex Major-5：租约
            # 认领失败 fail-closed——可靠性启用（lease 非 None）时，start_attempt
            # 因 SQLite 锁/CAS miss/其他 DB 异常失败，不再仅 warning 后无 owner/
            # fence 继续调 backend。有限重试（瞬态 SQLite 锁常几跳内恢复）后仍
            # 失败 → 落明确失败终态 + 事件 + trace，拒绝执行。终态写入尽力而为
            # （DB 本身异常时可能也失败——此时任务行留 running，由 reconciler/
            # reap 按 PID 身份收口，绝不无保护执行）。
            last_lease_exc: Exception | None = None
            for attempt_no in range(self._lease_start_attempts):
                try:
                    attempt_id, fence = self._lease.start(
                        run_id, logical_task_id=logical, owner_instance_id=owner,
                    )
                    fence_holder = [fence]
                    # [USER-PATCH: cc-reliability-final-20260822] R2：后台租约心跳——
                    # 基于真实 worker 生命周期续租，独立于模型消息流。subprocess 后端
                    # 长静默阶段（无消息事件）也不再因租约过期被 reconciler 误标。
                    from cli_agents.lease import LeaseHeartbeat
                    heartbeat = LeaseHeartbeat(
                        self._lease, run_id, owner, fence_holder=fence_holder,
                        interval_s=self._heartbeat_interval_s,
                    )
                    heartbeat.start()
                    last_lease_exc = None
                    break
                except Exception as exc:  # noqa: BLE001 — 计入重试，最终 fail-closed
                    last_lease_exc = exc
                    heartbeat = None
                    logger.warning(
                        "start_attempt 失败（第 %d/%d 次）run_id=%s: %s",
                        attempt_no + 1, self._lease_start_attempts, run_id, exc,
                    )
                    if attempt_no < self._lease_start_attempts - 1:
                        time.sleep(self._lease_retry_backoff_s * (attempt_no + 1))
            if last_lease_exc is not None:
                err = (f"lease_claim_failed: {type(last_lease_exc).__name__}: "
                       f"{last_lease_exc}")
                logger.error(
                    "execute 租约认领失败（fail-closed）run_id=%s: %s", run_id, err,
                )
                try:
                    self._repo.update_status(run_id, "failed", error=err)
                except Exception as exc:  # noqa: BLE001 — 终态尽力写，DB 异常不掩盖拒绝
                    logger.error(
                        "lease_claim_failed 终态写入也失败 run_id=%s: %s", run_id, exc,
                    )
                try:
                    self._repo.add_event(run_id, "lease_claim_failed", {
                        "error": err[:300],
                        "attempts": self._lease_start_attempts,
                    })
                except Exception:  # noqa: BLE001 — 同上，尽力写
                    pass
                self._trace.write({
                    "run_id": run_id, "backend": self._backend.backend_name,
                    "exit_code": -1, "status": "failed", "error": err,
                    "workdir": workdir, "conversation_id": conversation_id,
                })
                return SpawnOutput(run_id=run_id, exit_code=-1, error=err)

        # [P0-2] backend Popen 后经 on_pid 即刻补 pid + 进程 starttime（running 已
        # 由 reserve 标记）；spawn 进行中崩溃留下的孤儿，reaper 启动时能按 pid 精确
        # kill（红线①+④）。
        # [USER-PATCH: cc-reliability-a2-20260822] PID 复用防护 + fence 守卫：
        # - 记录 /proc/<pid>/stat starttime，reconciler 用 (pid,starttime) 校验身份；
        # - expected_status='running' + owner + fence 守卫——旧 worker 复活迟到的
        #   on_pid 不得把已终态行翻回 running（也不得覆盖新 attempt 的 pid）。
        def _on_pid(pid: int) -> None:
            starttime = process_guard.read_pid_starttime(pid)
            fence = fence_holder[0] if fence_holder is not None else None
            self._repo.update_status(
                run_id, "running", pid=pid, pid_starttime=starttime,
                # 无 lease 路径无 fence → 不守卫（向后兼容旧测试/旧部署）
                expected_status="running" if fence is not None else None,
                expected_fence=fence, expected_owner=owner,
            )

        # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §3 观测挂件（B1/B2）：
        # spawn 开始即初始化观测列；backend 消息流经 on_event 刷新 phase/
        # last_event_at，429 退避路径记 next_retry_at。StallMonitor（daemon）另
        # 由 tools 层启动，按这些列做 stalled_suspected 判定。
        from cli_agents.progress import ProgressTracker
        tracker = ProgressTracker(self._repo, run_id)
        tracker.on_start()

        # spawn（backend 内部 Popen + timeout + kill_process_tree）。心跳线程在
        # finally 里必停（含 spawn 抛异常的路径），保证无线程泄漏。
        effective_timeout = (
            timeout
            if timeout is not None
            else (self._default_timeout if use_default_timeout else None)
        )
        # [USER-PATCH: cc-backend-followup-20260830] 需求B：仅后台任务（无硬超时，
        # backend timeout=None）绑定 run→backend——前台有 wait_for 超时兜底，绑定
        # 缺失即恢复豁免。绑定记录 owner/fence/attempt，恢复动作执行前与 DB
        # 当前值核对（已变化=任务被接管/重派 → 不动作）。
        run_bound = False
        if self._run_bindings is not None and effective_timeout is None:
            self._run_bindings.bind(
                run_id, self._backend,
                backend_name=self._backend.backend_name,
                workdir=workdir,
                owner_instance_id=owner,
                fencing_token=fence_holder[0] if fence_holder is not None else None,
                attempt_id=attempt_id,
            )
            run_bound = True
        t0 = time.monotonic()
        # [USER-PATCH: cc-reliability-a3-20260822] A3 Major-1：最终化 barrier 结果
        # （finally 里赋值——spawn 抛异常时 barrier 先收口、异常继续向上传播，
        # 不吞不换）。
        hb_finalized = True
        try:
            out = self._backend.spawn(
                task,
                run_id=run_id,
                workdir=workdir,
                allowed_tools=allowed_tools,
                max_turns=max_turns if max_turns is not None else 200,  # [USER-PATCH: cc-no-timeout-20260708] 20→200，对齐"预算已移除"决策
                max_budget_usd=max_budget_usd if max_budget_usd is not None else 1.0,
                timeout=effective_timeout,
                session_id=session_to_pass,
                force_new=(conversation_id == "__new__"),  # [N009: force-new-fix-20260705] __new__ 强制 backend 重建 client
                on_pid=_on_pid,
                on_event=tracker.on_event,  # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §3
            )
        finally:
            # [USER-PATCH: cc-backend-followup-20260830] 需求B：执行结束（成功/
            # 失败/抛异常）必须解除绑定，防泄漏——恢复动作只对 in-flight query
            # 有意义，spawn 返回即使命完成。
            if run_bound:
                self._run_bindings.unbind(run_id)
            if heartbeat is not None:
                # [USER-PATCH: cc-reliability-a3-20260822] A3 Major-1：最终化与
                # 心跳建立真正 barrier——drain 等心跳线程完全退出后才返回。线程
                # 已死 ⇒ 无 in-flight renew 再推进 DB fence，且最后一次成功 renew
                # 的 fence 已同步进 fence_holder（lease._loop 协议），下方终态
                # 写入用的就是当前 fence。旧实现忽略 stop() 返回值，in-flight
                # renew 在 stop 后提交会把 executor 手里的 fence 变旧 → 写入全被
                # CAS 拒（"调用方成功、DB 仍 running"）。
                hb_finalized = heartbeat.drain(
                    total_timeout=self._heartbeat_finalize_timeout_s,
                )
        duration_ms = int((time.monotonic() - t0) * 1000)
        if not hb_finalized:
            # barrier 超限（心跳线程仍阻塞在 renew，DB 层 hang）：以当前 holder
            # 写终态会与未来某次 renew 提交交错、可能再被 CAS 拒——绝不假报成功。
            # 行保持 running 由 reconciler 按租约过期收口；调用方拿到明确失败。
            err = (
                "heartbeat_finalization_timeout: 心跳线程未能在 "
                f"{self._heartbeat_finalize_timeout_s:.0f}s 内退出，拒绝以可能"
                f"过期的 fence 写终态 run_id={run_id}"
            )
            logger.error("execute 心跳最终化 barrier 超时 run_id=%s", run_id)
            try:
                self._repo.add_event(run_id, "heartbeat_finalization_timeout", {
                    "timeout_s": self._heartbeat_finalize_timeout_s,
                })
            except Exception as exc:  # noqa: BLE001 — 事件尽力写，不掩盖失败返回
                logger.error("heartbeat_finalization_timeout 事件写入失败: %s", exc)
            self._trace.write({
                "run_id": run_id, "backend": self._backend.backend_name,
                "exit_code": -1, "status": "failed", "error": err,
                "workdir": workdir, "conversation_id": conversation_id,
            })
            return SpawnOutput(run_id=run_id, exit_code=-1, error=err)

        # 映射 SpawnOutput → repo status + result
        status = self._map_status(out)
        # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §4.3 R-2-1：429/1302 类
        # 限流失败不落 failed——翻转为 retry_pending（记 provider + next_probe_at），
        # 由探测调度器接管（探测恢复→自动重派；超时→放弃）。旧部署（无 retry
        # 策略）保持 failed 原语义。
        retry_pending = False
        if status == "failed" and self._retry is not None and self._retry.should_retry_pending(out):
            status = "retry_pending"
            retry_pending = True
        cost, tokens = self._extract_usage(out)
        # [USER-PATCH: cc-reliability-v2-20260821] B2 §1 分类持久化：从 outcome
        # artifact 取 classify_outcome 结果写入 tasks.outcome/outcome_reason。
        # 无该 artifact 的后端/旧路径 → 两列保持 NULL（向后兼容）。
        outcome_fields = self._extract_outcome(out)
        # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4 fencing：带 expected_fence
        # 写结果——若租约已被接管（fence 不匹配），写入被拒（旧 worker 复活不覆盖
        # 新 attempt 正文，AC-F7-4 幂等产出）。用 fence_holder[0]（续租后的最新值）。
        # [USER-PATCH: cc-reliability-a2-20260822] A2-1：结果/状态写入必须
        # status='running' + owner + fence 全匹配——旧 worker 复活写自己已终态的
        # rid1 被拒（不把 interrupted_by_restart 翻回 done）。
        fence_arg = fence_holder[0] if fence_holder is not None else None
        # 只有 lease 路径（fence_arg 非 None）才有"旧 worker 复活写自己 rid1"的
        # 跨 attempt 竞争；无 lease 路径保持旧语义（expected_status=None 不守卫）。
        expected_status = "running" if fence_arg is not None else None
        result_ok = self._repo.update_result(
            run_id,
            exit_code=out.exit_code,
            cost_usd=cost,
            input_tokens=tokens["input"],
            output_tokens=tokens["output"],
            cache_read_tokens=tokens["cache_read"],
            num_turns=self._extract_num_turns(out),
            cc_debug_log_path=self._extract_debug_log(out),
            outcome=outcome_fields["outcome"],
            outcome_reason=outcome_fields["reason"],
            expected_fence=fence_arg,
            expected_status=expected_status,
            expected_owner=owner,
        )
        status_ok = self._repo.update_status(run_id, status, error=out.error,
                                             expected_fence=fence_arg,
                                             expected_status=expected_status,
                                             expected_owner=owner)
        if (fence_arg is not None) and (not result_ok or not status_ok):
            # 幂等产出防御：fence 不匹配说明本 attempt 已被接管/终态由他方写入，
            # 只追加事件，不覆盖正文。
            logger.warning(
                "executor fence 不匹配 run_id=%s fence=%s result_ok=%s status_ok=%s "
                "（旧 worker 复活，写入被拒，已记录冲突事件）",
                run_id, fence_arg, result_ok, status_ok,
            )
            self._repo.add_event(run_id, "result_conflict_fenced", {
                "expected_fence": fence_arg, "status": status,
            })
        if retry_pending:
            next_probe_at = self._retry.next_probe_at()
            self._repo.set_retry_pending(
                run_id, provider=self._retry.provider(), next_probe_at=next_probe_at,
            )
            self._repo.add_event(run_id, "retry_pending", {
                "provider": self._retry.provider(), "next_probe_at": next_probe_at,
                "error": (out.error or "")[:300],
            })
            logger.info(
                "execute 限流失败 → retry_pending run_id=%s provider=%s next_probe_at=%s",
                run_id, self._retry.provider(), next_probe_at,
            )
        # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §3：终态清退避标记，
        # phase 落终态（stalled 判定不再适用）。
        tracker.on_finish(status)

        # [P1-1] 写回本次 session_id，供下次双键恢复（'__new__' 不写回）
        if conversation_id != "__new__":
            new_sid = self._extract_session_id(out)
            if new_sid:
                self._repo.save_session(
                    backend=self._backend.backend_name,
                    session_id=new_sid,
                    conversation_id=conversation_id,
                    workdir=workdir,
                )

        self._trace.write({
            "run_id": run_id, "backend": self._backend.backend_name,
            "exit_code": out.exit_code, "status": status,
            "cost_usd": cost, "tokens": tokens,
            "duration_ms": duration_ms, "error": out.error,
            "workdir": workdir,
            "conversation_id": conversation_id,
            "session_id": self._extract_session_id(out),
            "pid": self._extract_pid(out),
        })
        logger.info(
            "execute done run_id=%s status=%s cost=%s duration_ms=%s",
            run_id, status, cost, duration_ms,
        )
        return out

    # ── SpawnOutput → 状态/用量映射 ─────────────────────────
    @staticmethod
    def _map_status(out: SpawnOutput) -> str:
        if out.error and "timeout" in out.error:
            return "timeout"
        if out.exit_code == 0:
            return "done"
        return "failed"

    @staticmethod
    def _looks_like_session_id(value: str) -> bool:
        """CC 原生 session_id 是 UUID；只对 UUID 形态启用直接 resume。"""
        try:
            uuid.UUID(value)
        except (TypeError, ValueError):
            return False
        return True

    @staticmethod
    def _extract_usage(out: SpawnOutput) -> tuple[float | None, dict[str, int]]:
        cost: float | None = None
        tokens = {"input": 0, "output": 0, "cache_read": 0}
        for a in out.artifacts:
            if not isinstance(a, dict):
                continue
            if a.get("type") == "cost":
                cost = a.get("total_cost_usd")
            elif a.get("type") == "tokens":
                tokens["input"] += a.get("input", 0)
                tokens["output"] += a.get("output", 0)
                tokens["cache_read"] += a.get("cache_read", 0)
        return cost, tokens

    @staticmethod
    def _extract_num_turns(out: SpawnOutput) -> int | None:
        for a in out.artifacts:
            if isinstance(a, dict) and a.get("type") == "trace":
                return a.get("num_turns")
        return None

    @staticmethod
    def _extract_debug_log(out: SpawnOutput) -> str | None:
        for a in out.artifacts:
            if isinstance(a, dict) and a.get("type") == "cc_debug_log":
                return a.get("path")
        return None

    @staticmethod
    def _extract_outcome(out: SpawnOutput) -> dict:
        """[USER-PATCH: cc-reliability-v2-20260821] B2 从 artifacts 提取 §1 分类
        结果（backend spawn 阶段 classify_outcome 附加的 type=outcome artifact）。
        缺失时返回 {'outcome': None, 'reason': None}（向后兼容旧后端）。"""
        for a in out.artifacts:
            if isinstance(a, dict) and a.get("type") == "outcome":
                return {"outcome": a.get("outcome"), "reason": a.get("reason")}
        return {"outcome": None, "reason": None}

    @staticmethod
    def _extract_session_id(out: SpawnOutput) -> str | None:
        """[P1-1] 从 artifacts 提取 session_id（取第一个非空）。"""
        for a in out.artifacts:
            if isinstance(a, dict):
                sid = a.get("session_id")
                if sid:
                    return sid
        return None

    @staticmethod
    def _extract_pid(out: SpawnOutput) -> int | None:
        """[P2-5] 从 artifacts 提取 pid（subprocess 后端）。"""
        for a in out.artifacts:
            if isinstance(a, dict) and a.get("type") == "pid":
                return a.get("pid")
        return None
