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
    """同步编排 CC/codex 任务：insert → guard → spawn → record → trace。"""

    def __init__(
        self, *,
        backend: BackendBase,
        repo: TaskRepository,
        guard: CostGuard,
        trace: TraceWriter,
        default_timeout: int = 1200,
    ) -> None:
        self._backend = backend
        self._repo = repo
        self._guard = guard
        self._trace = trace
        self._default_timeout = default_timeout

    def reap_on_start(self) -> int:
        """启动时收孤儿（红线④）。第一期 repo 通常无 running，空跑。"""
        n = process_guard.reap(self._repo)
        if n:
            logger.info("reap_on_start: %d orphaned tasks aborted", n)
        return n

    def status(self, run_id: str) -> TaskRecord | None:
        return self._repo.get(run_id)

    def execute(
        self, task: str, *,
        workdir: str | None = None,
        allowed_tools: list[str] | None = None,
        max_turns: int | None = None,
        max_budget_usd: float | None = None,
        timeout: int | None = None,
        # [USER-PATCH: executor-session-resume-20260705] 会话恢复：conversation_id 显式优先、否则按 workdir 续上次 session；'__new__' 强制开新对话（不查不写）。本方法贯穿的 session 查询/写回 + trace workdir/conversation_id 字段均属本补丁
        conversation_id: str | None = None,
    ) -> SpawnOutput:
        """同步执行：insert → guard 预检 → spawn → record → trace。返回 SpawnOutput。

        [P1-1] 会话恢复：conversation_id 显式优先，否则按 workdir 隐式续上次 session；
        conversation_id='__new__' 强制开新对话（不查不写）。
        """
        run_id = f"{self._backend.backend_name}-{uuid.uuid4().hex[:12]}"
        self._repo.insert(
            run_id=run_id, task=task, backend=self._backend.backend_name, workdir=workdir,
        )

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

        # [USER-PATCH: executor-pid-tracking-20260705] on_pid 回调：backend Popen 后即刻把 pid 补进 repo（running 已由 reserve 标记），reaper 启动时按 pid 精确 kill 孤儿（红线①+④）；下方 spawn 的 on_pid= 参数 + trace pid 字段同属本补丁
        # [P0-2] backend Popen 后经 on_pid 即刻补 pid（running 已由 reserve 标记）；
        # spawn 进行中崩溃留下的孤儿，reaper 启动时能按 pid 精确 kill（红线①+④）。
        def _on_pid(pid: int) -> None:
            self._repo.update_status(run_id, "running", pid=pid)

        # spawn（backend 内部 Popen + timeout + kill_process_tree）
        t0 = time.monotonic()
        out = self._backend.spawn(
            task,
            run_id=run_id,
            workdir=workdir,
            allowed_tools=allowed_tools,
            max_turns=max_turns if max_turns is not None else 20,
            max_budget_usd=max_budget_usd if max_budget_usd is not None else 1.0,
            timeout=timeout or self._default_timeout,
            session_id=session_to_pass,
            force_new=(conversation_id == "__new__"),  # [N009: force-new-fix-20260705] __new__ 强制 backend 重建 client
            on_pid=_on_pid,
        )
        duration_ms = int((time.monotonic() - t0) * 1000)

        # 映射 SpawnOutput → repo status + result
        status = self._map_status(out)
        cost, tokens = self._extract_usage(out)
        self._repo.update_result(
            run_id,
            exit_code=out.exit_code,
            cost_usd=cost,
            input_tokens=tokens["input"],
            output_tokens=tokens["output"],
            cache_read_tokens=tokens["cache_read"],
            num_turns=self._extract_num_turns(out),
            cc_debug_log_path=self._extract_debug_log(out),
        )
        self._repo.update_status(run_id, status, error=out.error)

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

    # [USER-PATCH: executor-session-resume-20260705] 提取 session_id 写回 sessions 表，供下次双键恢复
    @staticmethod
    def _extract_session_id(out: SpawnOutput) -> str | None:
        """[P1-1] 从 artifacts 提取 session_id（取第一个非空）。"""
        for a in out.artifacts:
            if isinstance(a, dict):
                sid = a.get("session_id")
                if sid:
                    return sid
        return None

    # [USER-PATCH: executor-pid-tracking-20260705] 提取 subprocess pid 写进 trace
    @staticmethod
    def _extract_pid(out: SpawnOutput) -> int | None:
        """[P2-5] 从 artifacts 提取 pid（subprocess 后端）。"""
        for a in out.artifacts:
            if isinstance(a, dict) and a.get("type") == "pid":
                return a.get("pid")
        return None
