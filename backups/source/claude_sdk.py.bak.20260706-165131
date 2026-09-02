"""Claude Agent SDK 执行后端 — 通过 ClaudeSDKClient 常驻连接调用 CC。

与 ClaudeCodeBackend（subprocess -p）的区别：
- ClaudeCodeBackend 每次 spawn 新进程，5.4s 启动开销
- ClaudeSDKBackend 进程常驻，后续 query() 零启动开销（PoC 实测第3轮仅 5.7s）

底层引擎完全一样——SDK bundle 了 CC CLI 二进制，读同一份 ~/.claude/settings.json。
配置继承：通过 setting_sources=["user"] 读 WSL 本地配置（智谱 BYOK + bypassPermissions + xhigh）。

安全约束（与 ClaudeCodeBackend 一致）：
- 禁 Bash(*)（通过 allowed_tools 过滤，不传 Bash）
- permission_mode 设为 bypassPermissions（settings.json 已配，SDK 继承）
- max_budget_usd 硬上限
"""

from __future__ import annotations

import asyncio
import logging
import threading
import uuid
from typing import Any

from cli_agents.base import BackendBase, SpawnOutput

logger = logging.getLogger(__name__)

_FORBIDDEN_TOOLS = frozenset({"Bash(*)", "bash(*)"})
_DEFAULT_ALLOWED_TOOLS = ("Read", "Grep", "Glob", "Edit", "Write")


class ClaudeSDKBackend(BackendBase):
    """通过 ClaudeSDKClient 常驻连接调用 Claude Code。

    工作模式：
    - 首次 spawn() → 创建 ClaudeSDKClient + connect()（一次性 ~2-3s 开销）
    - 后续 spawn() → 复用同一个 client，零启动开销
    - session_id 首次为 None（新对话），后续可传入保持上下文

    线程安全：spawn() 是同步方法，内部用 asyncio.run() 包装异步 SDK 调用。
    如果 Hermes executor 是异步的，可以改为 async spawn()（但当前 BackendBase 接口是同步的）。
    """

    def __init__(
        self,
        *,
        model: str = "glm-5.2",
        default_allowed_tools: list[str] | None = None,
        default_max_turns: int = 20,
        default_max_budget_usd: float = 1.0,
    ) -> None:
        self._model = model
        self._default_tools = tuple(default_allowed_tools) if default_allowed_tools else _DEFAULT_ALLOWED_TOOLS
        self._default_max_turns = default_max_turns
        self._default_max_budget_usd = default_max_budget_usd
        self._client: Any = None  # ClaudeSDKClient 实例（延迟初始化）
        self._connected = False
        # [USER-PATCH: fix-cross-loop-20260704] 持久事件循环：connect 和 query 必须在
        # 同一个事件循环里，否则 SDK 的 transport（stdio 管道）跨循环失效。
        # 用一个后台线程的独立事件循环，所有异步操作都提交到这个循环执行。
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread: threading.Thread | None = None

    @property
    def backend_name(self) -> str:
        return "claude_sdk"

    def _get_loop(self) -> asyncio.AbstractEventLoop:
        """获取（或创建）持久事件循环。connect 和 query 共用同一个循环。"""
        if self._loop is not None and not self._loop.is_closed():
            return self._loop

        self._loop = asyncio.new_event_loop()
        self._loop_thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._loop_thread.start()
        logger.debug("ClaudeSDKBackend: created persistent event loop")
        return self._loop

    def _run_async(self, coro, timeout: int = 300):
        """在持久循环上执行协程，同步等待结果。"""
        loop = self._get_loop()
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        return future.result(timeout=timeout)

    def _ensure_client(self, session_id: str | None = None, force_new: bool = False):
        """延迟初始化 SDK client（首次调用时创建）。

        [USER-PATCH: fix-cross-loop-20260704] connect/query 同持久事件循环。
        [T10: session-persist-20260705] session_id 给定时 options.resume=<id>，
        让 CC 加载该 session 历史恢复对话（跨进程恢复）。仅首次 connect 生效，
        后续 client stateful 自动续对话。
        [N009: force-new-fix-20260705] SDK client 是 stateful 的——复用同一个 client
        就是在续上次对话。force_new=True 时先断开旧 client，强制创建新对话
        （对应 conversation_id='__new__'）。单靠 session_id=None 无法区分"首次调用"
        和"__new__"，必须显式 force_new。

        Args:
            session_id: 要恢复的 session UUID（来自 repo 双键查）。None=新对话。
            force_new: 强制断开旧 client 创建新对话（__new__ 场景）。
        """
        # force_new 时先杀旧 client（即使还连着）——否则复用旧 client = 续上次对话
        if force_new and self._client is not None:
            logger.info("ClaudeSDKBackend: force_new → invalidate old client for new conversation")
            self._invalidate_client()

        if self._client is not None and self._connected:
            return

        from claude_agent_sdk import ClaudeSDKClient, ClaudeAgentOptions

        options_kwargs: dict[str, Any] = dict(
            model=self._model,
            max_turns=self._default_max_turns,
            max_budget_usd=self._default_max_budget_usd,
            setting_sources=["user"],  # 读 ~/.claude/settings.json
            allowed_tools=list(self._default_tools),
            permission_mode="bypassPermissions",
        )
        if session_id:  # 跨进程恢复：resume 指定 session（CC --resume 的 SDK 等价）
            options_kwargs["resume"] = session_id
            logger.info("ClaudeSDKBackend: resuming session %s", session_id)
        options = ClaudeAgentOptions(**options_kwargs)

        self._client = ClaudeSDKClient(options=options)
        logger.info("ClaudeSDKBackend: connecting...")
        self._run_async(self._client.connect())
        self._connected = True
        logger.info("ClaudeSDKBackend: connected")

    def _normalize_tools(self, allowed_tools: list[str] | None) -> tuple[str, ...]:
        if allowed_tools is None:
            return self._default_tools
        normalized = []
        for tool in allowed_tools:
            tool_s = tool.strip()
            if not tool_s:
                continue
            if tool_s in _FORBIDDEN_TOOLS:
                raise ValueError(
                    f"不允许的工具: {tool_s!r}。禁止使用 Bash(*)。"
                )
            normalized.append(tool_s)
        if not normalized:
            return self._default_tools
        return tuple(normalized)

    async def _async_query(self, task: str, session_id: str | None) -> dict[str, Any]:
        """异步执行单次 query，返回结果字典。

        [N006: actions-summary-20260705] 同时收集 AssistantMessage 里的 tool_use
        block，转成人类可读 actions 列表（读了/写了/改了/跑了/搜了什么），
        让 Hermes 在 CC 跑完后看到"干了什么"，不必干等整段执行。
        """
        await self._client.query(task)

        result_text = ""
        sid = session_id or ""
        usage_data: dict[str, Any] = {}
        cost = 0.0
        num_turns = 0
        actions: list[str] = []  # [N006] tool_use → 人类可读动作清单

        async for msg in self._client.receive_response():
            # ResultMessage 是每轮的最终消息
            if hasattr(msg, "result") and msg.result:
                result_text = msg.result
            if hasattr(msg, "session_id") and msg.session_id:
                sid = msg.session_id
            if hasattr(msg, "usage"):
                usage_data = msg.usage or {}
            if hasattr(msg, "total_cost_usd"):
                cost = msg.total_cost_usd or 0.0
            if hasattr(msg, "num_turns"):
                num_turns = msg.num_turns or 0

            # [N006] 收集 tool_use → actions
            actions.extend(self._extract_actions(msg))

        return {
            "result_text": result_text,
            "session_id": sid,
            "usage": usage_data,
            "cost": cost,
            "num_turns": num_turns,
            "actions": actions,  # [N006]
        }

    @staticmethod
    def _extract_actions(msg: Any) -> list[str]:
        """[N006: actions-summary-20260705] 从一条消息的 content 提取 tool_use 动作。

        SDK 的 AssistantMessage.content 是 block 列表；block 可能是 dict，也可能是
        带 .type/.name/.input 属性的对象（不同 SDK 版本表现不一），两者都兼容。
        非 tool_use block（text/thinking 等）忽略。
        """
        content = getattr(msg, "content", None)
        if not isinstance(content, list):
            return []

        def _get(block: Any, key: str, default: Any = None) -> Any:
            # Why: block 形态不定（dict 或 dataclass），统一取值入口
            if isinstance(block, dict):
                return block.get(key, default)
            return getattr(block, key, default)

        out: list[str] = []
        for block in content:
            # [N006-FIX] SDK 返回 ToolUseBlock 对象（无 .type 属性，有 .name/.input），
            # dict 形态有 type="tool_use"。用类名+type+name 三路兼容判断。
            is_tool_use = (
                _get(block, "type") == "tool_use"
                or type(block).__name__ == "ToolUseBlock"
            )
            if not is_tool_use:
                continue
            name = _get(block, "name", "") or ""
            inp = _get(block, "input", {}) or {}
            if not isinstance(inp, dict):
                inp = {}
            if name == "Read":
                out.append(f"读 {inp.get('file_path', '')}")
            elif name == "Write":
                out.append(f"写 {inp.get('file_path', '')}")
            elif name == "Edit":
                out.append(f"改 {inp.get('file_path', '')}")
            elif name == "Bash":
                cmd = (inp.get("command") or "")[:80]
                out.append(f"跑: {cmd}")
            elif name in ("Grep", "Glob"):
                pattern = inp.get("pattern", inp.get("glob", ""))
                out.append(f"搜 \"{pattern}\"")
            else:
                out.append(name)
        return out

    def spawn(
        self,
        task: str,
        *,
        run_id: str | None = None,
        workdir: str | None = None,
        allowed_tools: list[str] | None = None,
        max_turns: int | None = None,
        max_budget_usd: float | None = None,
        model: str | None = None,
        timeout: int = 300,
        context: dict[str, Any] | None = None,
        session_id: str | None = None,
        force_new: bool = False,  # [N009: force-new-fix-20260705] 强制断开旧 client 开新对话
        on_pid: Any = None,  # [P0-2] SDK 常驻 client 无单次子进程 pid 暴露，不回调（签名对齐基类）
    ) -> SpawnOutput:
        if run_id is None:
            run_id = f"cc-sdk-{uuid.uuid4().hex[:12]}"

        # 安全检查：过滤禁用工具
        self._normalize_tools(allowed_tools)

        try:
            self._ensure_client(session_id, force_new=force_new)
        except Exception as exc:
            return SpawnOutput(
                run_id=run_id,
                exit_code=-1,
                error=f"ClaudeSDKBackend connect 失败: {type(exc).__name__}: {exc}",
            )

        # [P1-3] 带 断线重连 的 query：连接类错误 → invalidate + 重建 client + 重试一次。
        result = None
        for attempt in (0, 1):
            try:
                result = self._run_async(
                    asyncio.wait_for(self._async_query(task, session_id), timeout=timeout),
                    timeout=timeout + 10,  # 多给 10s 余量给 _run_async 的调度
                )
                break
            except asyncio.TimeoutError:
                self._invalidate_client()  # [P0-3] 超时后 client 状态不可信，置失效下次重建
                return SpawnOutput(
                    run_id=run_id,
                    exit_code=-1,
                    error=f"ClaudeSDKBackend timeout after {timeout}s",
                )
            except Exception as exc:
                if attempt == 0 and self._is_reconnectable(exc):
                    logger.warning(
                        "ClaudeSDKBackend query failed (%s: %s), reconnect+retry",
                        type(exc).__name__, exc,
                    )
                    self._invalidate_client()
                    try:
                        self._ensure_client(session_id)  # 重建 client
                    except Exception as conn_exc:  # noqa: BLE001
                        return SpawnOutput(
                            run_id=run_id,
                            exit_code=-1,
                            error=f"ClaudeSDKBackend reconnect 失败: {type(conn_exc).__name__}: {conn_exc}",
                        )
                    continue  # 重试一次
                self._invalidate_client()  # [P0-3] query 异常后 client 可能已坏，置失效下次重建
                return SpawnOutput(
                    run_id=run_id,
                    exit_code=-1,
                    error=f"ClaudeSDKBackend query 失败: {type(exc).__name__}: {exc}",
                )

        # 构建 artifacts（与 ClaudeCodeBackend 一致的格式）
        sid = result["session_id"]
        artifacts: list[Any] = [
            {"type": "cc_sdk_result", "session_id": sid, "backend": "claude_sdk"},
        ]

        if result["cost"]:
            artifacts.append({"type": "cost", "total_cost_usd": result["cost"], "session_id": sid})

        if result["num_turns"]:
            artifacts.append({"type": "trace", "num_turns": result["num_turns"], "session_id": sid})

        # token 统计
        usage = result["usage"]
        if usage:
            input_t = usage.get("input_tokens", 0)
            output_t = usage.get("output_tokens", 0)
            cache_t = usage.get("cache_read_input_tokens", 0)
            if input_t or output_t:
                artifacts.append({
                    "type": "tokens",
                    "input": input_t,
                    "output": output_t,
                    "cache_read": cache_t,
                    "session_id": sid,
                })

        # [N006: actions-summary-20260705] 执行动作清单（读/写/改/跑/搜），供 Hermes 汇总
        if result.get("actions"):
            artifacts.append({"type": "actions", "actions": result["actions"]})

        return SpawnOutput(
            run_id=run_id,
            exit_code=0,
            stdout=result["result_text"],
            artifacts=artifacts,
        )

    def _invalidate_client(self) -> None:
        """[N010: graceful-invalidate-20260705] 优雅中断 client，再断开。

        [P0-3] 原逻辑：超时/异常后 client 状态不可信（wait_for 取消了 query，底层
        stdio 管道可能半死），保留 _connected=True 会让下次 spawn 复用死 client。
        [N010] 改进：disconnect 前先 interrupt()，给 CC 机会把当前 query/session
        状态落盘——下次 _ensure_client(options.resume=<sid>) 才能真正恢复上下文，
        而不是只拿到一个空壳 session。interrupt 失败 best-effort，不阻断 disconnect。
        """
        client = self._client
        self._client = None
        self._connected = False
        if client is not None:
            # [N010] 先 interrupt（让 CC 有机会保存 session 状态）；失败只 debug 不阻断
            try:
                self._run_async(client.interrupt(), timeout=3)
            except Exception as exc:  # noqa: BLE001
                logger.debug("ClaudeSDKBackend interrupt before invalidate: %s", exc)
            # 再 disconnect（原 P0-3 逻辑）
            try:
                self._run_async(client.disconnect(), timeout=5)
            except Exception as exc:  # noqa: BLE001
                logger.warning("ClaudeSDKBackend invalidate disconnect failed: %s", exc)

    def _is_reconnectable(self, exc: BaseException) -> bool:
        """[P1-3] 判断异常是否值得重连重试。

        连接类错误（client 断开、CC 子进程崩溃、stdio 管道断）可重建 client 重试；
        参数/逻辑错误（ValueError 等）不重试，直接返回。
        """
        try:
            from claude_agent_sdk import CLIConnectionError, ProcessError
        except ImportError:
            return isinstance(exc, (ConnectionError, RuntimeError))
        return isinstance(exc, (CLIConnectionError, ProcessError, ConnectionError, RuntimeError))

    def close(self):
        """关闭 SDK client 连接。Hermes 关闭时调用。"""
        if self._client and self._connected:
            try:
                self._run_async(self._client.disconnect())
            except Exception as exc:
                logger.warning("ClaudeSDKBackend disconnect error: %s", exc)
            self._connected = False
            self._client = None
        # 停止持久事件循环
        if self._loop is not None and not self._loop.is_closed():
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._loop_thread is not None:
            self._loop_thread.join(timeout=5)
        self._loop = None
        self._loop_thread = None
