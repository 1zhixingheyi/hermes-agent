"""Claude Code 执行后端 — 通过 Claude Agent SDK query() 无状态调用 Claude Code。

[USER-PATCH: cc-code-query-backend-20260707]
改造自 subprocess Popen + Print Mode JSON，改为 Claude Agent SDK query() 无状态调用
（TaskMaster 模式）。底层仍 spawn CC CLI，但 options 结构化（ClaudeAgentOptions）、输出是
SDK 消息流（ResultMessage / AssistantMessage），不再手动拼 CLI 参数和 parse stdout JSON。

与 ClaudeSDKBackend（ClaudeSDKClient 常驻连接）的区别：
- ClaudeCodeBackend 每次 spawn() 独立 query()，无状态、无连接管理、无重连
- ClaudeSDKBackend 常驻 client，多轮低延迟

配置继承：读 WSL 本地 ~/.claude/settings.json（智谱 BYOK + bypassPermissions + xhigh），
和交互式 CC 行为完全一致——不硬编码 permission_mode / allowed_tools，由 settings.json
全权控制。只有调用方显式传参才覆盖。

安全约束：
- 禁 Bash(*)（_normalize_tools 校验，调用方显式传入时拦截）
- timeout 由 asyncio.wait_for 在持久事件循环上保证
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading
import uuid
from typing import Any, Callable

from cli_agents.base import BackendBase, SpawnOutput

logger = logging.getLogger(__name__)

_FORBIDDEN_TOOLS = frozenset({"Bash(*)", "bash(*)"})
_MAX_LOG_LEN = 2000


class ClaudeCodeBackend(BackendBase):
    """通过 Claude Agent SDK query() 无状态调用 Claude Code（TaskMaster 模式）。

    [USER-PATCH: cc-code-query-backend-20260707] 每次 spawn() 独立 query()：
    - 无常驻 client、无连接管理（query() 内部自管 CC CLI 子进程生命周期）
    - options 结构化（ClaudeAgentOptions），不再手动拼 CLI 参数
    - 输出是 SDK 消息流（ResultMessage / AssistantMessage），不再 parse stdout JSON
    - timeout 由 asyncio.wait_for 在持久事件循环上保证

    工具/权限模型（对齐 SDK 后端 + 交互式 CC）：
    - allowed_tools 默认 None → 不传，由 settings.json 控制；显式传入才设 options
    - permission_mode 不硬编码，继承 settings.json
    - max_turns / max_budget_usd / model 默认 None → 不传；显式非 None 才设 options
    """

    def __init__(
        self,
        *,
        model: str | None = None,
        default_allowed_tools: list[str] | None = None,
        default_max_turns: int | None = None,
        default_max_budget_usd: float | None = None,
    ) -> None:
        # [USER-PATCH: cc-code-query-backend-20260707]
        # model / 限额默认 None：不传给 options，让 settings.json 全权控制（对齐 SDK 后端）。
        # default_* 仅为 backend_factory 签名兼容保留；spawn 层只认调用方显式传入的值，
        # 不再回退构造默认（避免 config 的限制性 allowlist 覆盖 settings.json 的 bypassPermissions）。
        self._model = model
        self._default_tools = tuple(default_allowed_tools) if default_allowed_tools else None
        self._default_max_turns = default_max_turns
        self._default_max_budget_usd = default_max_budget_usd
        # 持久事件循环：query() 是 async generator，sync spawn() 用它驱动。
        # [USER-PATCH: fix-cross-loop-20260704] 同 claude_sdk.py：避免被外部已运行的事件循环
        # 影响（asyncio.run 在已有 loop 时会报错），用后台线程独立循环提交协程。
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread: threading.Thread | None = None
        self._loop_lock = threading.Lock()

    @property
    def backend_name(self) -> str:
        return "claude_code"

    # ── 事件循环 ─────────────────────────────────────────────
    def _get_loop(self) -> asyncio.AbstractEventLoop:
        """获取（或创建）持久事件循环，驱动 async query()。"""
        if self._loop is not None and not self._loop.is_closed():
            return self._loop
        with self._loop_lock:
            if self._loop is None or self._loop.is_closed():
                self._loop = asyncio.new_event_loop()
                self._loop_thread = threading.Thread(
                    target=self._loop.run_forever, daemon=True, name="cc-code-query-loop",
                )
                self._loop_thread.start()
                logger.debug("ClaudeCodeBackend: created persistent event loop")
        return self._loop

    def _run_async(self, coro, timeout: int | None = 86400):  # [USER-PATCH: cc-no-timeout-20260708] 默认 24h 兜底
        """在持久循环上执行协程，同步等待结果。"""
        loop = self._get_loop()
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        return future.result(timeout=timeout)

    def close(self) -> None:
        """[USER-PATCH: cc-code-query-backend-20260707] 停止持久事件循环。

        BackendRegistry.close / close_idle 调用。query() 无状态，无 client 需断开。
        """
        loop = self._loop
        self._loop = None
        self._loop_thread = None
        if loop is not None and not loop.is_closed():
            try:
                loop.call_soon_threadsafe(loop.stop)
            except Exception:  # noqa: BLE001
                pass
            try:
                loop.close()
            except Exception:  # noqa: BLE001
                pass

    # ── 工具校验 ─────────────────────────────────────────────
    def _normalize_tools(self, allowed_tools: list[str] | None) -> list[str] | None:
        """[USER-PATCH: cc-code-query-backend-20260707] allowed_tools 校验。

        - None → 返回 None（不传 options，由 settings.json 全权控制）
        - 显式列表 → 校验禁用工具（拒 Bash(*)）、去空，返回 list（可能为空）

        不再回退构造默认值：spawn 层只认调用方显式传入的 allowed_tools。
        """
        if allowed_tools is None:
            return None
        normalized: list[str] = []
        for tool in allowed_tools:
            tool_s = tool.strip()
            if not tool_s:
                continue
            if tool_s in _FORBIDDEN_TOOLS:
                raise ValueError(
                    f"不允许的工具: {tool_s!r}。禁止使用 Bash(*)，安全边界不允许任意 Shell 执行。"
                )
            normalized.append(tool_s)
        return normalized

    # ── options 构建 ─────────────────────────────────────────
    def _build_options(
        self,
        *,
        cwd: str,
        debug_path: str,
        session_id: str | None,
        allowed_tools: list[str] | None,
        max_turns: int | None,
        max_budget_usd: float | None,
        model: str | None,
    ):
        """[USER-PATCH: cc-code-query-backend-20260707] 构建 ClaudeAgentOptions。

        默认不设 allowed_tools / permission_mode / max_turns / max_budget_usd / model，
        让 settings.json 全权控制（对齐交互式 CC + SDK 后端）。只有调用方显式传非 None
        才覆盖。permission_mode 始终不传（不硬编码 bypassPermissions），继承 settings.json。
        """
        from claude_agent_sdk import ClaudeAgentOptions

        kwargs: dict[str, Any] = dict(
            cwd=cwd,  # workdir 必须映射到 ClaudeAgentOptions(cwd=...)
            extra_args={"debug-file": debug_path},  # CC 侧 debug 日志（透传 --debug-file）
        )

        effective_model = model or self._model
        if effective_model:
            kwargs["model"] = effective_model

        # 只有调用方显式传 allowed_tools 才设；None → settings.json 控制
        if allowed_tools is not None:
            kwargs["allowed_tools"] = list(allowed_tools)

        # session_id → resume（跨调用恢复对话，CC --resume 的 SDK 等价）
        if session_id:
            kwargs["resume"] = session_id

        # 限额：显式非 None 才设；None → CC 侧不限（后台由 Hermes 监控）
        if max_turns is not None:
            kwargs["max_turns"] = max_turns
        if max_budget_usd is not None:
            kwargs["max_budget_usd"] = max_budget_usd

        # [USER-PATCH: cc-code-query-backend-20260707] MCP 工具注入（进程内）——让 CC
        # 能直接调用 Hermes 内部能力（TaskMaster 任务 / Hindsight 记忆 / 项目状态），
        # 不走外部 npx 子进程。注入失败 fail-open，只 warning 不阻断任务。
        try:
            from cli_agents.backends.sdk_mcp_tools import create_hermes_mcp_server
            kwargs["mcp_servers"] = {"hermes-bridge": create_hermes_mcp_server()}
        except Exception as exc:  # noqa: BLE001
            logger.warning("ClaudeCodeBackend: MCP 工具注入失败（非阻塞）: %s: %s", type(exc).__name__, exc)

        return ClaudeAgentOptions(**kwargs)

    # ── 异步 query ───────────────────────────────────────────
    async def _async_query(self, prompt: str, options: Any) -> dict[str, Any]:
        """异步执行单次 query()，收集消息流，返回结果字典。

        [USER-PATCH: cc-code-query-backend-20260707] 复用 claude_sdk.py 的消息收集逻辑：
        - ResultMessage.result / session_id / usage / total_cost_usd / num_turns / 错误态字段
        - AssistantMessage.content 的 TextBlock 作为 result fallback
        - ToolUseBlock → 人类可读 actions 列表
        """
        from claude_agent_sdk import query

        result_text = ""
        assistant_texts: list[str] = []
        sid = ""
        usage_data: dict[str, Any] = {}
        cost = 0.0
        num_turns = 0
        actions: list[str] = []
        is_error = False
        subtype = ""
        errors: list[str] = []
        api_error_status: int | None = None
        stop_reason: str | None = None

        async for msg in query(prompt=prompt, options=options):
            # ResultMessage 字段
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

            actions.extend(self._extract_actions(msg))
            assistant_texts.extend(self._extract_text_blocks(msg))

        # ResultMessage.result 为空时用 AssistantMessage 文本兜底
        if not result_text and assistant_texts:
            result_text = "\n\n".join(t for t in assistant_texts if t).strip()

        return {
            "result_text": result_text,
            "session_id": sid,
            "usage": usage_data,
            "cost": cost,
            "num_turns": num_turns,
            "actions": actions,
            "is_error": is_error,
            "subtype": subtype,
            "errors": errors,
            "api_error_status": api_error_status,
            "stop_reason": stop_reason,
        }

    @staticmethod
    def _extract_actions(msg: Any) -> list[str]:
        """从一条消息的 content 提取 tool_use 动作（复用 claude_sdk.py 逻辑）。

        SDK 的 AssistantMessage.content 是 block 列表；block 可能是 dict，也可能是带
        .type/.name/.input 属性的对象（不同 SDK 版本表现不一），两者都兼容。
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
                out.append(f'搜 "{pattern}"')
            else:
                out.append(name)
        return out

    @staticmethod
    def _extract_text_blocks(msg: Any) -> list[str]:
        """从消息 content 提取 text block（result 为空时兜底）。"""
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

    # ── spawn ────────────────────────────────────────────────
    def spawn(
        self,
        task: str,
        *,
        run_id: str | None = None,
        workdir: str | None = None,
        allowed_tools: list[str] | None = None,
        max_turns: int | None = None,  # [USER-PATCH: cc-code-query-backend-20260707] 默认 None 不传
        max_budget_usd: float | None = None,
        model: str | None = None,
        timeout: int | None = 600,  # [USER-PATCH: cc-no-timeout-20260708] 前台默认 600s
        context: dict[str, Any] | None = None,
        session_id: str | None = None,
        force_new: bool = False,  # query() 无状态，每次新查询，忽略
        on_pid: Callable[[int], None] | None = None,  # query() 不暴露子进程 pid，不回调
        # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §3：签名对齐基类。
        # subprocess 后端无流式消息，on_event 接受但忽略（观测列退化为
        # executor on_start/on_finish 的时间戳，stalled 判定仍可用）。
        on_event: Callable[[dict], None] | None = None,
    ) -> SpawnOutput:
        if run_id is None:
            run_id = f"cc-code-{uuid.uuid4().hex[:12]}"

        # 安全校验：拒 Bash(*)（即使不传 options 也要拦截调用方显式传入的禁用工具）
        try:
            resolved_tools = self._normalize_tools(allowed_tools)
        except ValueError as exc:
            return SpawnOutput(run_id=run_id, exit_code=-1, error=str(exc))

        # workdir → cwd。校验存在性，避免 query() 连到不存在目录起不来
        cwd = workdir if workdir else os.getcwd()
        if not os.path.isdir(cwd):
            return SpawnOutput(
                run_id=run_id,
                exit_code=-1,
                error=f"ClaudeCodeBackend workdir 不存在或不是目录: {cwd!r}",
            )

        # debug-file：cwd/cc_debug_claude_code_{run_id}.log
        # [USER-PATCH: cc-debug-unified-dir-20260812] debug 日志统一到
        # HERMES_HOME/backups/cc_debug/，不再散落 workdir
        from hermes_constants import get_hermes_home
        _debug_dir = get_hermes_home() / "backups" / "cc_debug"
        _debug_dir.mkdir(parents=True, exist_ok=True)
        debug_path = os.path.join(str(_debug_dir), f"cc_debug_claude_code_{run_id}.log")

        try:
            options = self._build_options(
                cwd=cwd,
                debug_path=debug_path,
                session_id=session_id,
                allowed_tools=resolved_tools,
                max_turns=max_turns,
                max_budget_usd=max_budget_usd,
                model=model,
            )
        except Exception as exc:  # noqa: BLE001
            return SpawnOutput(
                run_id=run_id,
                exit_code=-1,
                error=f"ClaudeCodeBackend options 构建失败: {type(exc).__name__}: {exc}",
            )

        logger.info(
            "spawn claude_code(query) run_id=%s cwd=%s tools=%s session_id=%s",
            run_id, cwd, resolved_tools, session_id,
        )

        # 执行 query()（带 timeout）。query() 是 async generator，用 asyncio.wait_for 包成
        # 可超时的协程，提交到持久事件循环同步等待。
        try:
            runner_timeout = timeout + 10 if timeout is not None else None
            result = self._run_async(
                asyncio.wait_for(self._async_query(task, options), timeout=timeout),
                timeout=runner_timeout,  # 多给 10s 余量；None 表示后台长任务不限时
            )
        except asyncio.TimeoutError:
            return SpawnOutput(
                run_id=run_id,
                exit_code=-1,
                error=(
                    f"ClaudeCodeBackend timeout after {timeout}s"
                    if timeout is not None
                    else "ClaudeCodeBackend timeout"
                ),
            )
        except Exception as exc:  # noqa: BLE001
            return SpawnOutput(
                run_id=run_id,
                exit_code=-1,
                error=f"ClaudeCodeBackend query 失败: {type(exc).__name__}: {exc}",
            )

        return self._build_output(run_id, result, debug_path)

    def _build_output(self, run_id: str, result: dict[str, Any], debug_path: str) -> SpawnOutput:
        """[USER-PATCH: cc-code-query-backend-20260707] 把 query 结果字典组装成 SpawnOutput + artifacts。

        artifact 格式对齐 executor 的提取逻辑：
        - _extract_session_id：取第一个非空 session_id
        - _extract_pid：type=="pid"（query 无 pid，置 None 不崩）
        - _extract_debug_log：type=="cc_debug_log" 的 path
        - _extract_usage：type=="cost" / "tokens"
        - _extract_num_turns：type=="trace"
        """
        sid = result.get("session_id", "") or ""
        artifacts: list[Any] = [
            # backend 标识 + session_id
            {"type": "cc_query_result", "session_id": sid, "backend": "claude_code"},
            # pid 标识：query() 不暴露子进程 pid，置 None 保持 _extract_pid 返回 None 不崩
            {"type": "pid", "pid": None, "backend": "claude_code"},
        ]

        cost = result.get("cost")
        if cost:
            artifacts.append({"type": "cost", "total_cost_usd": cost, "session_id": sid})

        num_turns = result.get("num_turns")
        if num_turns:
            artifacts.append({"type": "trace", "num_turns": num_turns, "session_id": sid})

        usage = result.get("usage") or {}
        if usage:
            input_t = usage.get("input_tokens", 0)
            output_t = usage.get("output_tokens", 0)
            cache_t = usage.get("cache_read_input_tokens", 0)
            if input_t or output_t:
                artifacts.append({
                    "type": "tokens", "input": input_t, "output": output_t,
                    "cache_read": cache_t, "session_id": sid,
                })

        actions = result.get("actions") or []
        if actions:
            artifacts.append({"type": "actions", "actions": actions})

        # [USER-PATCH: cc-reliability-v2-20260821] §1 终态判定收敛为共享 classify_outcome
        # 纯函数（cli_agents/outcome.py）。原 inline 逻辑语义全部迁入；回放 fixture 里
        # error_max_turns 误判样本（bc3a7bea16af）即来自本后端（default_backend）。
        # 关键修复同 claude_sdk.py：中间事件不判 failed / api_status 优先 /
        # max_turns 二义语义 / 未知 subtype fail-safe / cancelled。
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
            cost=cost or 0.0,
        )
        subtype = result.get("subtype", "")
        is_error = result.get("is_error", False)
        api_error_status = result.get("api_error_status")
        errors = result.get("errors", []) or []
        stop_reason = result.get("stop_reason")
        result_text = result.get("result_text", "")
        exit_code = outcome.exit_code
        # claude_code 前缀保留（回放 fixture 的 evidence_error_prefix 依赖该格式）
        error_msg = (
            outcome.error_msg.replace("ClaudeSDK subtype=", "ClaudeCode subtype=", 1)
            if outcome.error_msg else None
        )
        # [USER-PATCH: cc-reliability-v2-20260821] §1.2 outcome artifact（同 claude_sdk）
        artifacts.append({
            "type": "outcome",
            "outcome": outcome.outcome,
            "exit_code": outcome.exit_code,
            "error_category": outcome.error_category,
            "reason": outcome.reason,
        })

        if subtype or is_error or api_error_status:
            artifacts.append({
                "type": "cc_query_error", "subtype": subtype, "is_error": is_error,
                "errors": errors[:5], "api_error_status": api_error_status,
                "stop_reason": stop_reason,
            })

        # debug-file artifact（executor._extract_debug_log 取 type==cc_debug_log 的 path）
        artifacts.append({
            "type": "cc_debug_log", "run_id": run_id, "path": debug_path,
        })

        return SpawnOutput(
            run_id=run_id,
            exit_code=exit_code,
            stdout=result_text,
            stderr=error_msg or "",
            error=error_msg or None,
            artifacts=artifacts,
        )
