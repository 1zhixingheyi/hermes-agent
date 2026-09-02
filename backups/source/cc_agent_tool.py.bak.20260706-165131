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
import threading
import time
from typing import Any

from tools.registry import registry, tool_result, tool_error

logger = logging.getLogger(__name__)

# 模块级共享基础设施（懒加载）：repo/guard/trace 跨后端共享。
# [T11] per-(backend, workdir) Executor 缓存 → 多项目并发，同 workdir 续对话。
_lock = threading.Lock()
_config = None
_repo = None
_guard = None
_trace = None
_backend_registry = None
_executors: dict[tuple[str, str | None], Any] = {}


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
        _repo = TaskRepository(_config.db_path)
        _trace = TraceWriter(_config.trace_dir)
        _guard = CostGuard(
            _repo,
            max_calls_per_hour=_config.max_calls_per_hour,
            max_calls_per_day=_config.max_calls_per_day,
            max_tokens_per_task=_config.max_tokens_per_task,
            max_tokens_per_day=_config.max_tokens_per_day,
        )
        _backend_registry = BackendRegistry(_config)
        logger.info("cc_agent_tool: infra ready (default_backend=%s)", _config.default_backend)
        # [N011: idle-reaper-20260705] 启动空闲进程清理 daemon（幂等，只启动一次）
        _start_idle_reaper()


def _get_executor(backend_name: str | None = None, workdir: str | None = None):
    """取（或创建）指定 (backend, workdir) 的 Executor。

    [T11] 按 (backend, workdir) 缓存：同 workdir 复用常驻 SDK client（续对话），
    跨 workdir 不同实例（多项目并发）。
    """
    _ensure_infra()
    name = backend_name or _config.default_backend
    key = (name, workdir)
    cached = _executors.get(key)
    if cached is not None:
        return cached
    with _lock:
        if key not in _executors:
            from cli_agents.executor import Executor
            backend = _backend_registry.get(name, workdir)
            _executors[key] = Executor(
                backend=backend, repo=_repo, guard=_guard, trace=_trace,
                default_timeout=_config.default_timeout_seconds,
            )
            logger.info("cc_agent_tool: executor ready backend=%s workdir=%s", name, workdir)
    return _executors[key]


def _close_all() -> None:
    """进程退出时关闭所有常驻 backend（SDK 等）。"""
    global _backend_registry, _executors
    if _backend_registry is not None:
        try:
            _backend_registry.close()
        except Exception as exc:  # noqa: BLE001
            logger.warning("cc_agent_tool close error: %s", exc)
    _executors.clear()


# [N011: idle-reaper-20260705] daemon 每次扫描间隔（秒）。spec: 5 分钟。
_REAPER_INTERVAL_SECONDS = 300.0


def _idle_reap_once(idle_seconds: float = 600.0) -> int:
    """[N011: idle-reaper-20260705] 单次清理空闲 backend，返回关闭数。

    抽成模块级函数供 daemon 线程循环 + 单元测试复用（daemon 本身 sleep 5min 不便直测）。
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


def _start_idle_reaper() -> None:
    """[N011: idle-reaper-20260705] 启动空闲进程清理 daemon 线程（幂等）。

    daemon 每 _REAPER_INTERVAL_SECONDS 调一次 _idle_reap_once，关闭空闲超 600s
    的常驻 CC 子进程（释放内存）。_started 标记保证只启动一个 daemon。
    """
    if getattr(_start_idle_reaper, "_started", False):
        return

    def _loop() -> None:
        while True:
            time.sleep(_REAPER_INTERVAL_SECONDS)
            _idle_reap_once()

    thread = threading.Thread(target=_loop, daemon=True, name="cc-idle-reaper")
    thread.start()
    _start_idle_reaper._started = True
    logger.info(
        "cc_agent_tool: idle reaper daemon started (%.0fs interval, 600s idle timeout)",
        _REAPER_INTERVAL_SECONDS,
    )


atexit.register(_close_all)


CC_AGENT_TASK_SCHEMA = {
    "description": (
        "把一个代码/文件操作任务 delegate 给 Claude Code 后端（领域执行器）执行。"
        "CC 在隔离会话里跑完，返回结果文本 + 用量（cost/tokens/turns）。"
        "适合：读改代码、多轮探索、跑分析。不适合需要 Hermes 当前上下文的对话。"
        "[T11] 不同 workdir 用独立常驻后端（多项目并发），同 workdir 串行续对话。"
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
                "description": "true=后台执行（立即返回 run_id，完成后通知）；false=同步等待（默认）",
                "default": False,
            },
        },
        "required": ["task"],
    },
}


def _handle_cc_agent_task(args: dict, **kw) -> str:
    """tool handler：调 Executor.execute 跑 CC 任务，返回 JSON 结果。"""
    task = args.get("task")
    if not task:
        return tool_error("task 必填")

    workdir = args.get("workdir")
    requested = args.get("backend")
    try:
        ex = _get_executor(requested, workdir)
    except Exception as exc:  # noqa: BLE001
        return tool_error(f"cc_agent_tool 初始化失败: {type(exc).__name__}: {exc}")

    # [T11] 同 (backend, workdir) 串行：SDK client stateful，并发 query 会串话；
    # 跨 (backend, workdir) 用不同锁 → 多项目并发。
    name = requested or _config.default_backend
    lock = _backend_registry.get_lock(name, workdir)
    # [N007: background-exec-20260705] 后台执行：提交到 Hermes daemon，立即返回 run_id
    if args.get("background"):
        return _dispatch_background(
            ex=ex,
            task=task,
            workdir=workdir,
            name=name,
            lock=lock,
            allowed_tools=args.get("allowed_tools"),
            max_turns=args.get("max_turns"),
            timeout=args.get("timeout"),
            conversation_id=args.get("conversation_id"),
        )
    try:
        with lock:
            out = ex.execute(
                task,
                workdir=workdir,
                allowed_tools=args.get("allowed_tools"),
                max_turns=args.get("max_turns"),
                timeout=args.get("timeout"),
                conversation_id=args.get("conversation_id"),  # [N005: multi-turn-20260705]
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
        "conversation_id": args.get("conversation_id"),  # 回传，调用方续对话用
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
    """
    import uuid as _uuid
    run_id = f"cc-bg-{_uuid.uuid4().hex[:12]}"

    def _runner() -> dict:
        with lock:
            out = ex.execute(
                task, workdir=workdir,
                allowed_tools=kwargs.get("allowed_tools"),
                max_turns=kwargs.get("max_turns"),
                timeout=kwargs.get("timeout"),
                conversation_id=kwargs.get("conversation_id"),
            )
        return {
            "run_id": out.run_id,
            "exit_code": out.exit_code,
            "stdout": out.stdout,
            "error": out.error,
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
        "调 SDK client.interrupt()）。需要 workdir 定位是哪个 backend client。"
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "workdir": {"type": "string", "description": "工作目录（定位哪个常驻 backend client）"},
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
    try:
        backend = _backend_registry.get(name, workdir)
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
        return tool_result({"status": "interrupted", "workdir": workdir, "backend": name})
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
