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
import os
import threading
import uuid
from typing import Any

from cli_agents.base import BackendBase, SpawnOutput

logger = logging.getLogger(__name__)

_FORBIDDEN_TOOLS = frozenset({"Bash(*)", "bash(*)"})
_DEFAULT_ALLOWED_TOOLS = (
    "Read", "Grep", "Glob", "Edit", "MultiEdit", "Write",
    "NotebookRead", "NotebookEdit", "WebFetch", "TodoWrite",
    "Bash(git:*)", "Bash(uv:*)", "Bash(python:*)", "Bash(python3:*)",
    "Bash(pytest:*)", "Bash(npm:*)", "Bash(node:*)",
)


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
        # [USER-PATCH: no-budget-limit-20260706] 后台运行由 Hermes 监控，CC 侧不设限制
        default_max_turns: int | None = None,
        default_max_budget_usd: float | None = None,
    ) -> None:
        self._model = model
        self._default_tools = tuple(default_allowed_tools) if default_allowed_tools else _DEFAULT_ALLOWED_TOOLS
        self._default_max_turns = default_max_turns
        self._default_max_budget_usd = default_max_budget_usd
        self._client: Any = None  # ClaudeSDKClient 实例（延迟初始化）
        self._connected = False
        # [USER-PATCH: cc-sdk-workdir-cwd-20260706] 当前 client 绑定的 cwd（None=尚无 client）。
        # SDK client stateful，cwd 在 connect 时固定——workdir 变化时靠此字段检测并
        # invalidate 重建，避免跨 workdir 复用导致 cwd 串扰。
        self._workdir: str | None = None
        # [USER-PATCH: sdk-error-detection-20260706] R001/R004: 当前 client 的 CC debug 日志路径。
        # client 常驻（跨 query 复用），debug-file 在 connect 时固定，故为 client 级；
        # 重建 client（force_new/workdir 变化）时换新文件。spawn 暴露给 Hermes 排查空转。
        self._debug_path: str | None = None
        # [USER-PATCH: cc-sdk-query-session-key-20260707]
        # ClaudeSDKClient.query() 自身还有一个“流式输入会话键”，默认值是
        # "default"。多个业务 conversation 共用同一个 SDK client 时会串话；即使
        # 上层已按 conversation 隔离 client，也显式传非 default key，避免回退到
        # SDK 默认桶。这个 key 是 client 级：同一个常驻 client 内多轮 query 共用。
        self._query_session_key: str | None = None
        # [USER-PATCH: fix-cross-loop-20260704] 持久事件循环：connect 和 query 必须在
        # 同一个事件循环里，否则 SDK 的 transport（stdio 管道）跨循环失效。
        # 用一个后台线程的独立事件循环，所有异步操作都提交到这个循环执行。
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread: threading.Thread | None = None
        # [USER-PATCH: cc-sdk-query-lock-20260707] Bug B 并发防御：同一常驻 SDK client
        # 同一时间只允许一个 query/receive_response。上层 BackendRegistry 已按
        # (backend, workdir, conversation_scope) 给锁，这里加 client 级 asyncio.Lock
        # 做双保险——若有路径绕过 registry 锁（或未来重构），仍保证 client 不串流。
        # 必须在持久事件循环线程里创建（asyncio.Lock 首次 acquire 绑定 loop），
        # 故 lazy 到 _async_query（它只在持久 loop 上跑）首次用时建。
        self._query_lock: asyncio.Lock | None = None

    @property
    def backend_name(self) -> str:
        return "claude_sdk"

    def _get_query_lock(self) -> asyncio.Lock:
        """[USER-PATCH: cc-sdk-query-lock-20260707] 取（或首次创建）query 互斥锁。

        在 _async_query 的 async 上下文里调（即持久 loop 线程），保证 asyncio.Lock
        绑定到正确的 loop。asyncio 单线程事件循环里 `self._query_lock is None` 的
        check 不存在并发 race，无需额外同步。
        """
        if self._query_lock is None:
            self._query_lock = asyncio.Lock()
        return self._query_lock

    @staticmethod
    def _is_empty_success(result: dict[str, Any]) -> bool:
        """[USER-PATCH: cc-sdk-empty-success-retry-20260707] Bug B: 检测“秒级空返回”异常态。

        CC 返回了 subtype=success 的 ResultMessage，但既无正文（result_text 空）也无
        动作（actions 空），且 num_turns<=1（没真正对话）。这是常驻 SDK client 的典型
        空返回形态——CC 侧/中转（glm-5.2 经智谱）偶发空响应，或 session 状态错位让 CC
        立即返回空壳。

        根因澄清（源码确认，非猜测）：receive_response() 一定消费到 ResultMessage 才
        return（SDK client.py L603-606 遇 ResultMessage 即 return），不存在“上轮残留
        ResultMessage 被下轮秒读”。真正残留的是 ResultMessage 之后的
        system/session_state_changed（SDK query.py L311-319），那是 system 消息、非
        ResultMessage，不会触发秒级 return。所以这里的空 num_turns<=1 是 CC 这一轮
        真实产生的空成功，正确处置是 invalidate client + 重试一次。

        判定边界（避免误伤合法空回复）：
        - result_text 非空 → False（CC 说了话，不是空返回）
        - actions 非空 → False（CC 干了活，走 Bug A 的“有动作无正文”逻辑）
        - num_turns>1 → False（CC 多轮执行后偶发空 result，不归 Bug B）
        - is_error / subtype 非 success → False（已被错误态检测覆盖）
        """
        return (
            not result.get("result_text")
            and not result.get("actions")
            and (result.get("num_turns") or 0) <= 1
            and not result.get("is_error")
            and result.get("subtype", "") in ("", "success")
        )

    def _get_loop(self) -> asyncio.AbstractEventLoop:
        """获取（或创建）持久事件循环。connect 和 query 共用同一个循环。"""
        if self._loop is not None and not self._loop.is_closed():
            return self._loop

        self._loop = asyncio.new_event_loop()
        self._loop_thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._loop_thread.start()
        logger.debug("ClaudeSDKBackend: created persistent event loop")
        return self._loop

    def _run_async(self, coro, timeout: int | None = 86400):  # [USER-PATCH: cc-no-timeout-20260708] 默认 24h 兜底，实际由 spawn 传入
        """在持久循环上执行协程，同步等待结果。"""
        loop = self._get_loop()
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        return future.result(timeout=timeout)

    def _ensure_client(
        self,
        session_id: str | None = None,
        force_new: bool = False,
        workdir: str | None = None,
    ):
        """延迟初始化 SDK client（首次调用时创建）。

        [USER-PATCH: fix-cross-loop-20260704] connect/query 同持久事件循环。
        [T10: session-persist-20260705] session_id 给定时 options.resume=<id>，
        让 CC 加载该 session 历史恢复对话（跨进程恢复）。仅首次 connect 生效，
        后续 client stateful 自动续对话。
        [N009: force-new-fix-20260705] SDK client 是 stateful 的——复用同一个 client
        就是在续上次对话。force_new=True 时先断开旧 client，强制创建新对话
        （对应 conversation_id='__new__'）。单靠 session_id=None 无法区分"首次调用"
        和"__new__"，必须显式 force_new。
        [USER-PATCH: cc-sdk-workdir-cwd-20260706] workdir 落到 ClaudeAgentOptions(cwd=...)。
        SDK client stateful，cwd 在 connect 时固定，workdir 变化必须 invalidate 重建，
        否则跨 workdir 复用会让 CC 跑在旧目录（cwd 串扰）。

        Args:
            session_id: 要恢复的 session UUID（来自 repo 双键查）。None=新对话。
            force_new: 强制断开旧 client 创建新对话（__new__ 场景）。
            workdir: CC 执行目录。变化时 invalidate 旧 client 重建，None 用进程 cwd。
        """
        # [USER-PATCH: cc-sdk-workdir-cwd-20260706] workdir 必须落到 ClaudeAgentOptions(cwd=...)，
        # 否则常驻 client 用 Python 进程 cwd（默认 .hermes），CC 文件操作全在错目录。
        # 与 claude_code.py 的 cwd=workdir or os.getcwd() 对齐。
        cwd = workdir if workdir else os.getcwd()

        # force_new 时先杀旧 client（即使还连着）——否则复用旧 client = 续上次对话
        if force_new and self._client is not None:
            logger.info("ClaudeSDKBackend: force_new → invalidate old client for new conversation")
            self._invalidate_client()

        # [USER-PATCH: cc-sdk-workdir-cwd-20260706] workdir 变化 → cwd 串扰：
        # SDK client stateful，cwd 在 connect 时固定，跨 workdir 复用会让 CC 跑在旧目录。
        # _workdir is not None 守卫：首次创建（或测试手动置 client）时跳过，避免误杀。
        if (
            self._client is not None
            and self._connected
            and self._workdir is not None
            and self._workdir != cwd
        ):
            logger.info(
                "ClaudeSDKBackend: workdir changed (%s → %s), invalidate old client to avoid cwd 串扰",
                self._workdir, cwd,
            )
            self._invalidate_client()

        if self._client is not None and self._connected:
            return

        from claude_agent_sdk import ClaudeSDKClient, ClaudeAgentOptions

        # [USER-PATCH: sdk-error-detection-20260706] R001/R004: CC debug 日志——client 级，
        # connect 时固定。透传 --debug-file 给 CC CLI（extra_args 机制已确认可用：
        # ClaudeAgentOptions.extra_args: dict[str, str | None]，default_factory=dict）。
        # 让空转/错误态有 CC 侧日志可查——之前 SDK 后端无 debug 产出，3 次空转查无对证。
        self._debug_path = os.path.join(cwd, f"cc_debug_sdk_{uuid.uuid4().hex[:12]}.log")
        self._query_session_key = session_id or f"hermes-{uuid.uuid4().hex}"
        logger.info("ClaudeSDKBackend: CC debug-file=%s", self._debug_path)

        # [USER-PATCH: cc-native-config-20260707] 让 CC 读 settings.json 全量继承配置，
        # 和交互式 CC 行为完全一致——hooks（5个）、plugins（3个）、effort=xhigh、
        # statusLine 全部生效。不再手动传 allowed_tools/permission_mode——这些由
        # settings.json 的 permissions.defaultMode=bypassPermissions 全权控制。
        # 实测：不传 allowed_tools 时 CC 自动列出全部工具（Bash/Edit/Write/Agent...）。
        options_kwargs: dict[str, Any] = dict(
            model=self._model,
            cwd=cwd,  # [USER-PATCH: cc-sdk-workdir-cwd-20260706] 真实执行目录
            extra_args={"debug-file": self._debug_path},  # [USER-PATCH: sdk-error-detection-20260706]
        )

        # [USER-PATCH: cc-sdk-mcp-tools-20260707] 注入进程内 MCP 工具——让 CC
        # 能直接调用 Hermes 内部能力（TaskMaster 任务/Hindsight 记忆/项目状态），
        # 不需要走外部 npx 子进程。实测：CC 成功调用 get_hermes_status 返回版本号。
        try:
            from cli_agents.backends.sdk_mcp_tools import create_hermes_mcp_server
            options_kwargs["mcp_servers"] = {"hermes-bridge": create_hermes_mcp_server()}
        except Exception as exc:
            logger.warning("ClaudeSDKBackend: MCP 工具注入失败（非阻塞）: %s: %s", type(exc).__name__, exc)

        # [USER-PATCH: sdk-hooks-20260709] O2/O3/O4: SDK 级 Hooks
        # PostToolUse 语法检查 + PreToolUse 危险命令拦截 + Stop 交付提醒。
        # 比 Hermes 事后验证更早更可靠：CC 在同一轮对话中自动修复。注入失败 fail-open。
        try:
            from cli_agents.backends.sdk_hooks import build_sdk_hooks
            options_kwargs["hooks"] = build_sdk_hooks()
            logger.info("ClaudeSDKBackend: SDK hooks injected (syntax/bash-guard/stop)")
        except Exception as exc:
            logger.warning("ClaudeSDKBackend: SDK hooks 注入失败（非阻塞）: %s: %s", type(exc).__name__, exc)

        if session_id:  # 跨进程恢复：resume 指定 session（CC --resume 的 SDK 等价）
            options_kwargs["resume"] = session_id
            logger.info("ClaudeSDKBackend: resuming session %s", session_id)
        options = ClaudeAgentOptions(**options_kwargs)

        # [USER-PATCH: sdk-resume-fallback-20260706] resume 旧 session 可能失败
        # （session 已过期/损坏/来自不同 CC 实例）。connect() 抛异常时，如果
        # 当前是 resume 模式，回退为新对话重试一次，而不是直接报错失败。
        try:
            self._client = ClaudeSDKClient(options=options)
            logger.info("ClaudeSDKBackend: connecting (cwd=%s)...", cwd)
            self._run_async(self._client.connect())
        except Exception as connect_exc:
            if session_id:
                logger.warning(
                    "ClaudeSDKBackend: connect with resume=%s failed (%s: %s), "
                    "falling back to new session",
                    session_id, type(connect_exc).__name__, connect_exc,
                )
                # 回退：不带 resume 重新创建 client
                options_kwargs.pop("resume", None)
                options = ClaudeAgentOptions(**options_kwargs)
                self._client = ClaudeSDKClient(options=options)
                logger.info("ClaudeSDKBackend: connecting (cwd=%s, new session)...", cwd)
                self._run_async(self._client.connect())
            else:
                raise  # 非 resume 场景的失败，不回退
        self._connected = True
        self._workdir = cwd  # [USER-PATCH: cc-sdk-workdir-cwd-20260706] 记录新 client 绑定的 cwd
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

    async def _async_query(
        self, task: str, session_id: str | None,
        on_event: Any = None,  # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §3
    ) -> dict[str, Any]:
        """[USER-PATCH: cc-sdk-query-lock-20260707] query 互斥锁入口——转发到真实实现。

        同一常驻 SDK client 同一时间只允许一个 query/receive_response，防止并发
        query 把两条流绞进同一 transport（串话/秒级空返回）。锁在持久事件循环上
        创建（_get_query_lock 在此 async 上下文里调）。真实逻辑见 _async_query_unlocked。
        """
        async with self._get_query_lock():
            return await self._async_query_unlocked(task, session_id, on_event=on_event)

    async def _async_query_unlocked(
        self, task: str, session_id: str | None,
        on_event: Any = None,  # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §3
    ) -> dict[str, Any]:
        """异步执行单次 query，返回结果字典。

        [N006: actions-summary-20260705] 同时收集 AssistantMessage 里的 tool_use
        block，转成人类可读 actions 列表（读了/写了/改了/跑了/搜了什么），
        让 Hermes 在 CC 跑完后看到“干了什么”，不必干等整段执行。
        """
        # [USER-PATCH: cc-sdk-query-session-key-20260707]
        # SDK 默认 session_id="default"，会把同一 client 内不同 query 写进同一个
        # 输入桶。显式传 client 级 key，避免“秒级空返回/串话”。
        query_session_key = self._query_session_key or session_id or f"hermes-{uuid.uuid4().hex}"
        await self._client.query(task, session_id=query_session_key)

        result_text = ""
        assistant_texts: list[str] = []  # [P0-1] ResultMessage.result 为空时用 AssistantMessage text fallback
        sid = session_id or ""
        usage_data: dict[str, Any] = {}
        cost = 0.0
        num_turns = 0
        actions: list[str] = []  # [N006] tool_use → 人类可读动作清单
        # [USER-PATCH: sdk-error-detection-20260706] R001: 错误态字段——之前完全没读，
        # 导致 subtype="error"/is_error=True 的 ResultMessage 被当成"成功+空正文"返回，
        # 表现为空转（exit_code=0, stdout="", num_turns=1）。对齐 CLI 后端 claude_code.py。
        is_error = False
        subtype = ""
        errors: list[str] = []
        api_error_status: int | None = None
        stop_reason: str | None = None

        async for msg in self._client.receive_response():
            # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §3 观测（B1）：每条
            # 消息映射 phase（tool_use/tool_result → tool_running；assistant 文本/
            # thinking → thinking；system → waiting_provider）回调给 executor 的
            # ProgressTracker 刷 last_event_at/phase。回调异常不得打断消息流。
            #
            # [USER-PATCH: ccsdk-a1fix-20260830] G3 已知局限：last_event_at 只在
            # 收到 SDK 消息时刷新——合法但长时间无消息的工具调用（无流式输出
            # 的长工具/长思考）会被 StallMonitor 视为静默。进程内无消息间隙的
            # 心跳信号（本回调刷不了），缓解手段在 monitor 侧（防抖：连续 2 个
            # 扫描周期且间隔 ≥ recovery_grace_s/2 才 interrupt）；完整工具态/
            # 心跳豁免属后续项，见 cli_agents/README.md。
            if on_event is not None:
                try:
                    on_event({"phase": self._phase_of_message(msg)})
                except Exception:  # noqa: BLE001 — 观测回调失败不影响执行
                    logger.debug("on_event callback failed", exc_info=True)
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

            # [USER-PATCH: sdk-error-detection-20260706] R001: 收集 ResultMessage 错误态字段。
            # 这些属性只在 ResultMessage 上存在；非 ResultMessage 消息收不到，保持初值。
            if hasattr(msg, "is_error"):
                is_error = bool(getattr(msg, "is_error", False))
            if hasattr(msg, "subtype"):
                subtype = getattr(msg, "subtype", "") or ""
            if hasattr(msg, "errors"):
                errors = getattr(msg, "errors", None) or []
            if hasattr(msg, "api_error_status"):
                api_error_status = getattr(msg, "api_error_status", None)
            if hasattr(msg, "stop_reason"):
                stop_reason = getattr(msg, "stop_reason", None)

            # [N006] 收集 tool_use → actions
            actions.extend(self._extract_actions(msg))
            assistant_texts.extend(self._extract_text_blocks(msg))

        # [USER-PATCH: cc-sdk-assistant-text-fallback-20260707]
        # Claude Agent SDK 的正文常在 AssistantMessage.content 的 TextBlock 里，
        # ResultMessage.result 可能为空。以前只读 result，导致“有动作无正文”。
        # 优先保留 result；只有 result 为空时才拼接 AssistantMessage 文本。
        if not result_text and assistant_texts:
            result_text = "\n\n".join(t for t in assistant_texts if t).strip()

        return {
            "result_text": result_text,
            "session_id": sid,
            "usage": usage_data,
            "cost": cost,
            "num_turns": num_turns,
            "actions": actions,  # [N006]
            # [USER-PATCH: sdk-error-detection-20260706] R001: 错误态字段，供 spawn 据此设 exit_code
            "is_error": is_error,
            "subtype": subtype,
            "errors": errors,
            "api_error_status": api_error_status,
            "stop_reason": stop_reason,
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

    @staticmethod
    def _extract_text_blocks(msg: Any) -> list[str]:
        """[USER-PATCH: cc-sdk-assistant-text-fallback-20260707] 从消息 content 提取 text block。"""
        content = getattr(msg, "content", None)
        if not isinstance(content, list):
            return []

        out: list[str] = []
        for block in content:
            if isinstance(block, dict):
                is_text = block.get("type") == "text"
                text = block.get("text", "")
            else:
                is_text = type(block).__name__ == "TextBlock" or hasattr(block, "text")
                text = getattr(block, "text", "")
            if is_text and isinstance(text, str) and text.strip():
                out.append(text.strip())
        return out

    @staticmethod
    def _phase_of_message(msg: Any) -> str:
        """[USER-PATCH: cc-reliability-v2-20260821] 批次2 §3（B1）：SDK 消息 →
        phase 词汇表（progress.py）。

        - AssistantMessage：content 含 tool_use → tool_running；纯文本/thinking
          → thinking。
        - UserMessage（tool_result 回流）→ tool_running。
        - SystemMessage / ResultMessage / 其他 → waiting_provider（事件本身证明
          活性，但无模型输出进展；ResultMessage 的终态由 executor 收尾）。
        block 形态不定（dict/dataclass），与 _extract_actions 同款三路兼容。
        """
        content = getattr(msg, "content", None)
        if not isinstance(content, list):
            return "waiting_provider"
        for block in content:
            if isinstance(block, dict):
                if block.get("type") == "tool_use":
                    return "tool_running"
            else:
                if type(block).__name__ == "ToolUseBlock" or (
                    getattr(block, "type", None) == "tool_use"
                ):
                    return "tool_running"
        return "thinking"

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
        timeout: int | None = 600,  # [USER-PATCH: cc-no-timeout-20260708] 前台默认 600s，后台走 executor use_default_timeout=False 传 None
        context: dict[str, Any] | None = None,
        session_id: str | None = None,
        force_new: bool = False,  # [N009: force-new-fix-20260705] 强制断开旧 client 开新对话
        on_pid: Any = None,  # [P0-2] SDK 常驻 client 无单次子进程 pid 暴露，不回调（签名对齐基类）
        on_event: Any = None,  # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §3 观测回调
    ) -> SpawnOutput:
        if run_id is None:
            run_id = f"cc-sdk-{uuid.uuid4().hex[:12]}"

        # 安全检查：过滤禁用工具
        self._normalize_tools(allowed_tools)

        # [USER-PATCH: cc-sdk-workdir-cwd-20260706] workdir 非空时先校验存在且是目录：
        # ClaudeAgentOptions(cwd=...) 指向不存在的路径会让 CC 起不来，直接返回明确错误。
        if workdir and not os.path.isdir(workdir):
            return SpawnOutput(
                run_id=run_id,
                exit_code=-1,
                error=f"ClaudeSDKBackend workdir 不存在或不是目录: {workdir!r}",
            )

        try:
            self._ensure_client(session_id, force_new=force_new, workdir=workdir)
        except Exception as exc:
            return SpawnOutput(
                run_id=run_id,
                exit_code=-1,
                error=f"ClaudeSDKBackend connect 失败: {type(exc).__name__}: {exc}",
            )

        # [USER-PATCH: cc-bg-empty-retry-20260709] range 扩展到 7：原 6 次（连接重试+429）+ 空返回 3 次
        result = None
        # [USER-PATCH: cc-sdk-selfheal-20260830] R2: 401/auth 类错误的进程内立即重试标记。
        # 局部变量（非实例级）：每次 spawn（含 RetryProbeScheduler/RedispatchGate 重派
        # 触发的新 spawn）各有一轮 auth 立即重试机会——重派粒度即配额粒度，不在
        # 单次 spawn 内对同一坏 key 反复撞 401（防风暴），也不跨 spawn 记仇。
        auth_retry_used = False
        for attempt in range(7):
            try:
                runner_timeout = timeout + 10 if timeout is not None else None
                # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §3：on_event 仅在
                # 有观测回调时透传——不破坏既有调用方/测试桩的 _async_query 签名
                # （兼容优先，观测是可选增强）。
                query_coro = (
                    self._async_query(task, session_id, on_event=on_event)
                    if on_event is not None
                    else self._async_query(task, session_id)
                )
                result = self._run_async(
                    asyncio.wait_for(query_coro, timeout=timeout),
                    timeout=runner_timeout,  # 多给 10s 余量；None 表示后台长任务不限时
                )
            except asyncio.TimeoutError:
                self._invalidate_client()  # [P0-3] 超时后 client 状态不可信，置失效下次重建
                return SpawnOutput(
                    run_id=run_id,
                    exit_code=-1,
                    error=f"ClaudeSDKBackend timeout after {timeout}s" if timeout is not None else "ClaudeSDKBackend timeout",
                )
            except Exception as exc:
                # [USER-PATCH: cc-429-retry-20260708] 429 独立重试（30s 冷却 × 3 次，线性退避）
                if self._is_rate_limit_error(exc):
                    retried_429 = getattr(self, '_429_retry_count', 0)
                    if retried_429 < self._RATE_LIMIT_MAX_RETRIES:
                        self._429_retry_count = retried_429 + 1
                        # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §3 B2：
                        # 429 退避显式记 next_retry_at（冷却截止）——退避期间
                        # StallMonitor 不得做无进展判定。
                        if on_event is not None:
                            try:
                                from cli_agents.progress import next_retry_after
                                cooldown = self._RATE_LIMIT_COOLDOWN_S * (retried_429 + 1)
                                on_event({
                                    "phase": "rate_limited",
                                    "next_retry_at": next_retry_after(cooldown),
                                })
                            except Exception:  # noqa: BLE001 — 观测回调失败不影响重试
                                logger.debug("on_event backoff callback failed", exc_info=True)
                        self._rate_limit_sleep(retried_429)
                        # 429 不需要 invalidate client（连接没断，只是 API 限流）
                        continue  # 重新走 for attempt 循环
                    else:
                        logger.error(
                            "ClaudeSDKBackend: 429 重试 %d 次后仍被限流，放弃",
                            self._RATE_LIMIT_MAX_RETRIES,
                        )
                        self._429_retry_count = 0  # reset
                        # [USER-PATCH: cc-sdk-selfheal-20260830] R1: 429 耗尽后必须
                        # invalidate——旧注释「429 不需要 invalidate」是单 key 时代假设。
                        # 双 key 时代：failoverd 轮换 key 后，RetryProbeScheduler 延迟
                        # 重派走新 spawn；若常驻 client 不失效，_ensure_client 直接复用
                        # 旧 client（key 在 connect 时已烧进 CC 子进程），重派仍撞旧 key
                        # 的 429。失效后新 spawn 重建 client 才能读到轮换后的新 key。
                        self._invalidate_client()
                        return SpawnOutput(
                            run_id=run_id,
                            exit_code=-1,
                            error=f"ClaudeSDKBackend 429 rate limit: 重试 {self._RATE_LIMIT_MAX_RETRIES} 次后仍被限流",
                        )
                # [USER-PATCH: cc-backend-followup-20260830] 需求A：确定性模型
                # 400/model-not-found/model incompatible 零重连。放在 429 判定之后
                # （"状态 400 + code 1302" 类限流仍走 429 退避，口径不变）、auth/
                # reconnect 之前（400 是 API 确定性应答，不是凭证竞态也不是连接
                # 坏——重连/重建 client 用同一模型名，注定再 400）。连接本身没断，
                # client 状态可信，无需 invalidate。一次失败直接返回终态失败，由
                # executor 落 failed（exit_code=-1 非限流 → 不进 retry_pending/重派）。
                if self._is_model_incompatible_error(exc):
                    logger.error(
                        "ClaudeSDKBackend: model 错误 (%s: %s) → 零重连，直接终态失败",
                        type(exc).__name__, exc,
                    )
                    # [USER-PATCH: ccsdk-a1fix-20260830] G1：异常路径同样附带
                    # outcome artifact（failed/model_incompatible）——executor 经
                    # _extract_outcome 把它写进 tasks.outcome，与 result 形态
                    # （classify_outcome 规则1）同源同口径；reason 不含限流标记
                    # → is_rate_limit_failure=False，不进 retry_pending。
                    model_code = self._model_error_code(exc)
                    return SpawnOutput(
                        run_id=run_id,
                        exit_code=-1,
                        error=f"ClaudeSDKBackend model 错误(零重连): {type(exc).__name__}: {exc}",
                        artifacts=[{
                            "type": "outcome",
                            "outcome": "failed",
                            "exit_code": 1,
                            "error_category": "model_incompatible",
                            "reason": (
                                f"exception api_error_status={model_code} → "
                                "model_incompatible 零重连"
                                if model_code is not None else
                                "exception 文本命中模型不兼容关键词 → "
                                "model_incompatible 零重连"
                            ),
                        }],
                    )
                # [USER-PATCH: cc-sdk-selfheal-20260830] R2: 401/auth 类错误（异常形态：
                # query/receive_response 抛出、message 含 401/403/unauthorized 等）→
                # 无条件 invalidate（client 在 connect 时把旧 key 烧进 CC 子进程，凭证
                # 已失效即 client 状态不可信），随后进程内立即重试恰好一次——重建
                # client 走新 attempt，connect 时经 apiKeyHelper 读 failoverd 轮换后的
                # 新 key。不退避：401 不是瞬态限流，等再久旧 key 也不会变好；能否
                # 恢复只取决于 failoverd 是否已换 key（已换→本次重试即恢复，未换→
                # 第二次 401 返回 failed 交 failoverd 层处置）。
                # 必须放在 _is_reconnectable 之前：401 常以 RuntimeError 形态抛出，
                # 落进 reconnect 分支会被 attempt==0 限制且语义错位（不是连接坏了）。
                #
                # [USER-PATCH: ccsdk-a1fix-20260830] G4 决策落档：401/403 定案为
                # "invalidate → 重建 → 重试一次"（有界单次），不是零重试。理由：
                # 重建 client 会重读 settings/env（apiKeyHelper），让 failoverd 的
                # key 轮转在下一次重试即生效；零重试的只有 400 模型不兼容（换 key
                # 也注定再 400，见上方 _is_model_incompatible_error 分支）。超出
                # 一次的重试交 failoverd 层（换 key/切 provider），进程内不做无界
                # 退避——单次 spawn 内对同一坏 key 只多撞一次（防风暴）。
                if self._is_auth_error(exc):
                    self._invalidate_client()
                    if not auth_retry_used:
                        auth_retry_used = True
                        logger.warning(
                            "ClaudeSDKBackend: auth 错误 (%s: %s) → invalidate + 换 key 立即重试 1 次",
                            type(exc).__name__, exc,
                        )
                        try:
                            self._ensure_client(session_id, workdir=workdir)
                        except Exception as conn_exc:  # noqa: BLE001
                            return SpawnOutput(
                                run_id=run_id,
                                exit_code=-1,
                                error=f"ClaudeSDKBackend auth 重连失败: {type(conn_exc).__name__}: {conn_exc}",
                            )
                        continue  # 新 client 新 attempt，读新 key
                    logger.error(
                        "ClaudeSDKBackend: auth 错误进程内重试 1 次后仍失败 (%s: %s)，"
                        "返回 failed 交 failoverd 层处理（换 key/切 provider）",
                        type(exc).__name__, exc,
                    )
                    return SpawnOutput(
                        run_id=run_id,
                        exit_code=-1,
                        error=f"ClaudeSDKBackend auth 错误: 进程内重试 1 次后仍 {type(exc).__name__}: {exc}",
                    )
                if attempt == 0 and self._is_reconnectable(exc):
                    logger.warning(
                        "ClaudeSDKBackend query failed (%s: %s), reconnect+retry",
                        type(exc).__name__, exc,
                    )
                    self._invalidate_client()
                    try:
                        # [USER-PATCH: cc-sdk-workdir-cwd-20260706] 重建 client 时保留当前 workdir，
                        # 否则重连后 cwd 回落到进程默认目录
                        self._ensure_client(session_id, workdir=workdir)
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

            # [USER-PATCH: cc-sdk-selfheal-20260830] R2: auth 失败的 result 形态——
            # ResultMessage 带 api_error_status=401/403（生产实测 7 条 401 假 success：
            # subtype=success 但 api_error_status=401）。与异常形态同一套处置
            # （invalidate + 立即重试一次），口径与 outcome.py _AUTH_FAILURE_STATUSES
            # (401/403) 一致。必须在 _is_empty_success 之前检测：401 假 success 的
            # dict（无正文无动作 num_turns<=1 subtype=success）会被空返回逻辑误吞，
            # 走 3 次空返回重试——根因是凭证不是 session 状态，重试方向错。
            # [USER-PATCH: ccsdk-a1fix-20260830] G4 决策落档：与异常形态同一定案
            # ——"invalidate → 重建 → 重试一次"（有界单次，非零重试）：重建时
            # connect 重读 settings/env（apiKeyHelper），failoverd 已轮换的新 key
            # 在本次重试即生效；400 模型不兼容才零重试（见 _model_error_status）。
            auth_status = self._auth_error_status(result)
            if auth_status is not None:
                self._invalidate_client()
                if not auth_retry_used:
                    auth_retry_used = True
                    logger.warning(
                        "ClaudeSDKBackend: result 带 api_error_status=%s（假 success 形态）"
                        "→ invalidate + 换 key 立即重试 1 次",
                        auth_status,
                    )
                    try:
                        self._ensure_client(session_id, workdir=workdir)
                    except Exception as conn_exc:  # noqa: BLE001
                        return SpawnOutput(
                            run_id=run_id,
                            exit_code=-1,
                            error=f"ClaudeSDKBackend auth 重连失败: {type(conn_exc).__name__}: {conn_exc}",
                        )
                    continue
                logger.error(
                    "ClaudeSDKBackend: api_error_status=%s 进程内重试 1 次后仍失败，"
                    "返回 failed 交 failoverd 层处理",
                    auth_status,
                )
                return SpawnOutput(
                    run_id=run_id,
                    exit_code=-1,
                    error=f"ClaudeSDKBackend auth 错误: api_error_status={auth_status}，进程内重试 1 次后仍失败",
                )

            # [USER-PATCH: cc-backend-followup-20260830] 需求A：result 形态的确定性
            # 模型 400（api_error_status=400，可能是 subtype=success 的假成功形态）
            # 不得掉进 _is_empty_success 的 3 次空返回重试——模型不存在是配置级
            # 错误，重试方向错。也不做 auth 的 invalidate+重建（不是凭证问题）。
            # 直接 break 进入 classify_outcome：其规则 1（api_error_status 优先，
            # _MODEL_INCOMPATIBLE_STATUSES={400}）输出 failed/model_incompatible
            # 终态——即"一次失败直接进入现有 outcome 终态"。
            if self._model_error_status(result) is not None:
                logger.error(
                    "ClaudeSDKBackend: result 带 api_error_status=400（model 不兼容，"
                    "subtype=%s）→ 零重试，交给 classify_outcome 终态收口",
                    result.get("subtype"),
                )
                break

            # [USER-PATCH: cc-sdk-empty-success-retry-20260707] Bug B: 秒级空返回 →
            # invalidate client + 重试。CC 返回了 success 但无正文无动作且
            # num_turns<=1（典型空壳响应：中转偶发空响应 / session 状态错位），清掉
            # 可能脏的 client 状态再跑一遍。
            #
            # [USER-PATCH: cc-bg-empty-retry-20260709] 重试从 1 次增加到 3 次：
            # GLM-5.2 中转偶发空返回不是个例，单次重试仍有较高概率二次空返回。
            # 3 次重试后如果仍然空返回，标记为 error（假成功防御）。
            if self._is_empty_success(result) and attempt < 3:
                logger.warning(
                    "ClaudeSDKBackend: 秒级空返回 (num_turns=%s, 无正文无动作, "
                    "subtype=%s) → invalidate client + 重试一次",
                    result.get("num_turns"), result.get("subtype"),
                )
                self._invalidate_client()
                try:
                    # 重建 client 时保留 workdir（与重连路径一致，避免 cwd 回落）
                    self._ensure_client(session_id, workdir=workdir)
                except Exception as conn_exc:  # noqa: BLE001
                    return SpawnOutput(
                        run_id=run_id,
                        exit_code=-1,
                        error=f"ClaudeSDKBackend 空返回重连失败: {type(conn_exc).__name__}: {conn_exc}",
                    )
                continue  # 重试
            # [USER-PATCH: cc-bg-empty-retry-20260709] 3 次重试后仍空返回 → 假成功防御：
            # 标记 error + 明确错误信息，不让空壳结果以 completed 状态完成
            if self._is_empty_success(result):
                logger.error(
                    "ClaudeSDKBackend: 3 次重试后仍空返回 (num_turns=%s, subtype=%s)，判定为假成功",
                    result.get("num_turns"), result.get("subtype"),
                )
                # [USER-PATCH: cc-sdk-selfheal-20260830] R3: 空返回耗尽出口补
                # invalidate——最后一次空壳响应说明当前 client 状态不可信（空返回
                # 根因之一即 session 状态错位），返回 failed 前失效，避免下个
                # spawn 复用脏 client。此前这是 attempt 循环唯一漏 invalidate 的
                # 失败出口。
                self._invalidate_client()
                return SpawnOutput(
                    run_id=run_id,
                    exit_code=-1,
                    error=f"ClaudeSDKBackend: 3 次重试后仍空返回（GLM 中转可能不可用），最后 subtype={result.get('subtype')}",
                )
            break  # 正常 result（非空成功），跳出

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

        # [USER-PATCH: cc-reliability-v2-20260821] §1 终态判定收敛为共享 classify_outcome
        # 纯函数（cli_agents/outcome.py，v2 修正移植自 83736a5559）。原 inline 逻辑
        # （sdk-error-detection-20260706 R001/R002/R004 + Bug B 兜底）全部迁入，语义
        # 见 outcome.py 规则注释。关键修复：① 中间事件（thinking_tokens）不再判
        # failed；② api_error_status 优先于 subtype（治 401 假 success）；③
        # error_max_turns 有产出 → done_max_turns 警告级；④ 未知 subtype fail-safe
        # 判失败；⑤ 中间事件无产出 → cancelled。
        from cli_agents.outcome import classify_outcome

        outcome = classify_outcome(
            subtype=result.get("subtype", ""),
            is_error=result.get("is_error", False),
            api_error_status=result.get("api_error_status"),
            errors=result.get("errors", []) or [],
            stop_reason=result.get("stop_reason"),
            result_text=result.get("result_text", ""),
            actions=result.get("actions", []),
            num_turns=result.get("num_turns") or 0,
            cost=result.get("cost") or 0.0,
        )
        subtype = result.get("subtype", "")
        is_error = result.get("is_error", False)
        api_error_status = result.get("api_error_status")
        errors = result.get("errors", []) or []
        stop_reason = result.get("stop_reason")
        exit_code = outcome.exit_code
        error_msg = outcome.error_msg
        # [USER-PATCH: cc-reliability-v2-20260821] §1.2 outcome artifact：分类结果
        # （outcome/依据摘要）随 SpawnOutput 上行，executor 写入 tasks.db。
        artifacts.append({
            "type": "outcome",
            "outcome": outcome.outcome,
            "exit_code": outcome.exit_code,
            "error_category": outcome.error_category,
            "reason": outcome.reason,
        })

        # [USER-PATCH: sdk-error-detection-20260706] 错误态详情进 artifact，供 Hermes
        # 汇总/事后分析（之前完全无观测手段，is_error/subtype/errors 全被丢）。
        if subtype or is_error or api_error_status:
            artifacts.append({
                "type": "cc_sdk_error",
                "subtype": subtype,
                "is_error": is_error,
                "errors": errors[:5],  # 最多保留 5 条
                "api_error_status": api_error_status,
                "stop_reason": stop_reason,
            })

        # [USER-PATCH: stop-reason-artifact-20260709] O7: 记录 stop_reason 让 Hermes 区分
        # end_turn(正常完成) / max_tokens(截断) / tool_use(调工具中停) / error(错误)
        if stop_reason:
            artifacts.append({
                "type": "stop_reason",
                "value": stop_reason,
                "interpretation": {
                    "end_turn": "CC 正常完成",
                    "max_tokens": "CC 响应被截断（可能不完整）",
                    "tool_use": "CC 在工具调用中停止（可能需要继续）",
                    "stop_sequence": "CC 遇到停止序列",
                    "error": "CC 遇到错误",
                }.get(stop_reason, stop_reason),
            })

        # [USER-PATCH: cost-aggregator-20260709] O8: 记录成本到 JSONL
        _cost = result.get("cost") or 0.0
        if _cost:
            try:
                from cli_agents.backends.cost_aggregator import record_cost
                usage = result.get("usage") or {}
                record_cost(
                    workdir=workdir or os.getcwd(),
                    cost_usd=_cost,
                    input_tokens=usage.get("input_tokens", 0),
                    output_tokens=usage.get("output_tokens", 0),
                    cache_read_tokens=usage.get("cache_read_input_tokens", 0),
                    run_id=run_id,
                )
            except Exception:
                pass  # 成本记录失败不影响主流程

        # [USER-PATCH: sdk-error-detection-20260706] R004: 暴露 CC debug 日志路径，空转/
        # 错误态时可直查 CC 侧 [API]/subtype/errors（对齐 CLI 后端 cc_debug_log artifact）。
        if self._debug_path:
            artifacts.append({"type": "cc_sdk_debug_log", "path": self._debug_path})

        return SpawnOutput(
            run_id=run_id,
            exit_code=exit_code,  # 不再无条件 0
            stdout=result["result_text"],
            stderr=error_msg or "",
            error=error_msg or None,
            artifacts=artifacts,
        )

    def interrupt_current_run(self, timeout_s: float = 3.0) -> bool:
        """[USER-PATCH: cc-backend-followup-20260830] 需求B：温和中断当前 in-flight
        query（后台 SDK 静默自愈的恢复动作）。

        优先精确 interrupt：把 interrupt 协程提交到持久事件循环（query 协程
        await 挂起时 loop 可调度其他协程），CC 收到中断信号后当前 query 的
        receive_response 会返回/抛异常——阻塞在 _run_async 的 spawn 线程醒来，
        走正常出口（result/异常分支）→ executor 的 lease/fencing/terminal CAS
        收口终态。不动 query_lock（query 正持有它挂在 transport 上）。

        interrupt 失败/超时（transport 半死）→ 退化为 _invalidate_client
        （interrupt→disconnect 优雅断开），断管同样会让 spawn 线程醒来收口。

        返回 True=interrupt 已送达；False=已退化 invalidate。本方法幂等安全
        （client 已 None 时直接 False 不动作），每 run 由调用方（RunBackendRegistry.
        try_mark_recovery + StallMonitor）保证至多触发一次。
        """
        client = self._client
        if client is None or not self._connected:
            return False
        try:
            self._run_async(client.interrupt(), timeout=timeout_s)
            logger.info("ClaudeSDKBackend: stall 恢复 → interrupt 已送达")
            return True
        except Exception as exc:  # noqa: BLE001 — interrupt 失败退化 invalidate
            logger.warning(
                "ClaudeSDKBackend: stall 恢复 interrupt 失败 (%s: %s) → invalidate",
                type(exc).__name__, exc,
            )
            self._invalidate_client()
            return False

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
        self._query_session_key = None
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

    # [USER-PATCH: cc-429-retry-20260708] 429 感知重试
    _RATE_LIMIT_COOLDOWN_S = 30   # 429 后冷却 30 秒
    _RATE_LIMIT_MAX_RETRIES = 3   # 最多重试 3 次

    @staticmethod
    def _is_rate_limit_error(exc: BaseException) -> bool:
        """检测异常是否为 429 rate limit / usage_limit_reached。

        GLM API 返回的 429 可能在不同层级被包装：
        - claude_agent_sdk 原始异常的 message 含 "429" / "usage_limit" / "rate limit"
        - HTTP response body 含 {"error": {"type": "usage_limit_reached"}}
        """
        msg = str(exc).lower()
        return any(kw in msg for kw in ("429", "usage_limit", "rate limit", "rate_limit", "too many requests"))

    # [USER-PATCH: cc-sdk-selfheal-20260830] R2: auth 失败特征（异常形态）。
    # 状态码口径与 outcome.py _AUTH_FAILURE_STATUSES={401,403} 一致：
    # 401=凭证无效/过期（换 key 可救），403=forbidden/权限封禁（换 key 可能可救）。
    # 文本匹配与 _is_rate_limit_error 同等粒度（SDK 各层包装只保 message）；
    # 误伤后果有界——至多多一次 invalidate+重试（auth_retry_used 封顶）。
    _AUTH_ERROR_MARKERS = (
        "401", "403", "unauthorized", "forbidden",
        "invalid api key", "invalid_api_key", "authenticat",
    )

    @staticmethod
    def _is_auth_error(exc: BaseException) -> bool:
        """检测异常是否为 401/403 auth 类错误（凭证失效，换 key 可恢复）。"""
        msg = str(exc).lower()
        return any(kw in msg for kw in ClaudeSDKBackend._AUTH_ERROR_MARKERS)

    @staticmethod
    def _auth_error_status(result: dict[str, Any]) -> int | None:
        """[USER-PATCH: cc-sdk-selfheal-20260830] R2: 检测 result 是否带 auth 失败状态。

        只认 ResultMessage.api_error_status（与 classify_outcome 规则1同源同口径：
        api_error_status 优先于 subtype）——401 假 success（subtype=success +
        api_error_status=401）只有这个字段能识别。返回 401/403 状态码，否则 None。
        """
        status = result.get("api_error_status")
        return status if status in (401, 403) else None

    # [USER-PATCH: cc-backend-followup-20260830] 需求A：模型不兼容/不存在的确定性
    # 特征。结构化 status/code 优先（SDK/HTTP 异常的 status_code/status/code 属性，
    # httpx.HTTPStatusError 在 .response.status_code）；文本仅守旧回退——关键词
    # 均含 "model" 词干，天然不受 "14003" 等数字子串干扰（不匹配裸 "400" 子串）。
    _MODEL_INCOMPATIBLE_MARKERS = (
        "model not found", "model_not_found", "no such model", "unknown model",
        "not a valid model", "invalid model", "model does not exist",
        "model is incompatible", "incompatible model", "model_incompatible",
    )

    @staticmethod
    def _model_error_code(exc: BaseException) -> int | None:
        """结构化状态码提取：异常自带 api_error_status/status_code/status/code。

        返回第一个命中的状态码；无任何结构化属性 → None（调用方走文本回退）。

        [USER-PATCH: ccsdk-a1fix-20260830] G1：增读 api_error_status 并置于
        首位——SDK 0.2.144 的 ResultError 把失败 API 调用的 HTTP 状态放在
        api_error_status 属性（claude_agent_sdk/_errors.py），没有
        status_code/status/code；只读旧三字段时裸 "API Error: 400"（无模型
        关键词文本）提取得 None → 误入 reconnect 分支重连。getattr 防御：
        旧 SDK/其他异常形态无此属性 → 自然跳过，继续读旧字段（兼容旧字段）。
        """
        for obj in (exc, getattr(exc, "response", None)):
            if obj is None:
                continue
            for attr in ("api_error_status", "status_code", "status", "code"):
                v = getattr(obj, attr, None)
                if isinstance(v, bool):
                    continue
                if isinstance(v, int):
                    return v
                if isinstance(v, str) and v.strip().isdigit():
                    return int(v.strip())
        return None

    @classmethod
    def _is_model_incompatible_error(cls, exc: BaseException) -> bool:
        """[USER-PATCH: cc-backend-followup-20260830] 需求A：确定性模型 400 判定。

        - 结构化 status/code == 400 → 命中（确定性 HTTP 应答）；
        - 有结构化但非 400（如 429/401）→ 不命中（交还对应分支，口径不变）；
        - 无结构化 → 文本守旧回退：消息含模型不兼容/不存在关键词。
        命中 = 零重连（不进 429 退避/auth 重试/reconnect），直接终态失败。
        """
        code = cls._model_error_code(exc)
        if code is not None:
            return code == 400
        msg = str(exc).lower()
        return any(kw in msg for kw in cls._MODEL_INCOMPATIBLE_MARKERS)

    @staticmethod
    def _model_error_status(result: dict[str, Any]) -> int | None:
        """[USER-PATCH: cc-backend-followup-20260830] 需求A：result 形态模型 400。

        与 classify_outcome 规则1同源同口径（_MODEL_INCOMPATIBLE_STATUSES={400}，
        api_error_status 优先于 subtype）——拦截 subtype=success 的 400 假成功，
        防止其掉进空返回重试。返回 400 状态码，否则 None。
        """
        status = result.get("api_error_status")
        return status if status == 400 else None

    def _rate_limit_sleep(self, attempt: int) -> None:
        """429 冷却：第 1 次 30s，第 2 次 60s，第 3 次 90s（线性退避）。"""
        import time as _time
        cooldown = self._RATE_LIMIT_COOLDOWN_S * (attempt + 1)
        logger.warning(
            "ClaudeSDKBackend: 429 rate limit detected, cooldown %ds (attempt %d/%d)",
            cooldown, attempt + 1, self._RATE_LIMIT_MAX_RETRIES,
        )
        _time.sleep(cooldown)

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
