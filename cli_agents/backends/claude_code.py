"""Claude Code 执行后端 — 通过 subprocess + Print Mode JSON 调用 Claude Code。

搬运自 plugins/hermes-multi-agent/src/backends/claude_code.py + 4 处加固
（实测 2026-07-04，spec docs/cli-agents-cc-backend-design.md §7）：
1. _find_claude_binary 带 .exe 后缀（WSL interop 必需；实测 which claude=MISS / claude.exe=HIT）
2. 删除 CLAUDE_CONFIG_DIR 注入（CC 是 Windows 进程，自动读 Windows .claude）
3. _build_command 不传 --model（BigModel 只认 glm-5.2，传 claude-* 无效）
4. subprocess stdin=DEVNULL（避免 CC 等 stdin 3s）

增强：_parse_output 抽取 token artifact（GLM coding plan 配额维度）。

安全约束（硬编码，不可覆盖）：
- 禁止 allowed_tools 含 Bash(*)
- 强制 --output-format json
- --permission-mode default（不允许 acceptEdits）
"""

from __future__ import annotations

import json
import logging
import os
import shlex
import shutil
import subprocess
import uuid
from pathlib import Path
from typing import Any

from cli_agents._json import safe_json_parse
from cli_agents.base import BackendBase, SpawnOutput

logger = logging.getLogger(__name__)

# ── 安全常量 ──────────────────────────────────────────────
_FORBIDDEN_TOOLS = frozenset({"Bash(*)", "bash(*)"})
_DEFAULT_ALLOWED_TOOLS = ("Read", "Grep", "Glob")
_MAX_LOG_LEN = 2000  # 日志中 stdout/stderr 截断长度

# Windows 独立安装器默认路径（feedback_claude_install_single：单点安装）
_WINDOWS_CLAUDE_EXE = "/mnt/c/Users/liuyan/AppData/Local/Programs/ClaudeCode/claude.exe"


def _find_claude_binary() -> str:
    """查找 claude 可执行文件。

    WSL interop 下必须带 .exe 后缀才能命中 Windows 可执行（实测）。
    优先 PATH（shutil.which），回退独立安装器路径，最后字面兜底。
    """
    path = shutil.which("claude.exe")  # 加固1：带 .exe
    if path:
        return path
    if os.access(_WINDOWS_CLAUDE_EXE, os.X_OK):
        return _WINDOWS_CLAUDE_EXE
    return "claude.exe"  # 兜底，subprocess 会报 FileNotFoundError


class ClaudeCodeBackend(BackendBase):
    """通过 subprocess 调用 Claude Code Print Mode 的执行后端。

    每次 spawn() 启动一个独立 Claude Code 进程，不维护长期会话。

    Security:
        - 不允许 Bash(*) 工具
        - 不允许 acceptEdits 权限模式
        - 强制 JSON 输出
        - --max-budget-usd 是 CC 侧事后兜底；主护栏在 executor/cost_guard（事前频率熔断）
    """

    def __init__(
        self,
        *,
        claude_path: str | None = None,
        default_model: str | None = None,
        default_allowed_tools: list[str] | None = None,
        default_max_turns: int = 20,
        default_max_budget_usd: float = 1.0,
    ) -> None:
        self._claude_path = claude_path or _find_claude_binary()
        self._default_model = default_model  # 保留接口；CC backend 不传 --model（加固3）
        self._default_tools = tuple(default_allowed_tools) if default_allowed_tools else _DEFAULT_ALLOWED_TOOLS
        self._default_max_turns = default_max_turns
        self._default_max_budget_usd = default_max_budget_usd

    @property
    def backend_name(self) -> str:
        return "claude_code"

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
        verbose: bool = False,
    ) -> SpawnOutput:
        if run_id is None:
            run_id = f"cc-{uuid.uuid4().hex[:12]}"

        normalized_tools = self._normalize_tools(allowed_tools or list(self._default_tools))

        target_dir = Path(workdir) if workdir else Path.home() / ".hermes" / "cc_traces"
        target_dir.mkdir(parents=True, exist_ok=True)
        debug_log = target_dir / f"cc_debug_{run_id}.log"

        cmd = self._build_command(
            task=task,
            allowed_tools=normalized_tools,
            max_turns=max_turns if max_turns is not None else self._default_max_turns,
            max_budget_usd=max_budget_usd if max_budget_usd is not None else self._default_max_budget_usd,
            verbose=verbose,
            debug_file=str(debug_log),
        )
        cmd_str = " ".join(shlex.quote(arg) for arg in cmd)
        logger.info("spawn claude_code run_id=%s workdir=%s tools=%s", run_id, workdir, normalized_tools)
        logger.debug("claude command: %s", cmd_str[:500])

        env = os.environ.copy()
        env.setdefault("HTTP_PROXY", os.environ.get("HTTP_PROXY", ""))
        env.setdefault("HTTPS_PROXY", os.environ.get("HTTPS_PROXY", ""))
        # 加固2：不注入 CLAUDE_CONFIG_DIR —— CC 是 Windows 进程，自动读 Windows .claude

        try:
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
                cwd=workdir or os.getcwd(),
                env=env,
                stdin=subprocess.DEVNULL,  # 加固4：避免 CC 等 stdin 3s
            )
        except FileNotFoundError:
            return SpawnOutput(
                run_id=run_id,
                exit_code=-1,
                error=f"claude CLI not found at '{self._claude_path}'. 请确认 Claude Code 已安装。",
            )
        except subprocess.TimeoutExpired:
            return SpawnOutput(
                run_id=run_id,
                exit_code=-1,
                error=f"timeout after {timeout}s",
            )
        except Exception as exc:  # noqa: BLE001 — backend 边界，兜底所有异常
            return SpawnOutput(
                run_id=run_id,
                exit_code=-1,
                error=f"unexpected error: {type(exc).__name__}: {exc}",
            )

        output = self._parse_output(run_id, result.stdout, result.stderr, result.returncode)

        if debug_log.exists():
            output.artifacts.append({
                "type": "cc_debug_log",
                "run_id": run_id,
                "path": str(debug_log),
                "size_bytes": debug_log.stat().st_size,
            })

        return output

    def _build_command(
        self,
        task: str,
        *,
        allowed_tools: tuple[str, ...] = _DEFAULT_ALLOWED_TOOLS,
        max_turns: int = 20,
        max_budget_usd: float = 1.0,
        verbose: bool = False,
        debug_file: str | None = None,
    ) -> list[str]:
        """构造 claude CLI 命令（public 便于单测）。"""
        cmd = [
            self._claude_path,
            "-p", task,
            "--output-format", "json",
            "--max-turns", str(max_turns),
            "--max-budget-usd", str(max_budget_usd),
        ]
        if verbose:
            cmd.append("--verbose")
        if debug_file:
            cmd.extend(["--debug-file", debug_file])
        if allowed_tools:
            cmd.extend(["--allowedTools", ",".join(allowed_tools)])
        # 加固3：不传 --model（BigModel 只认 glm-5.2，传 claude-* 无效）
        cmd.extend(["--permission-mode", "default"])
        return cmd

    def _normalize_tools(self, allowed_tools: list[str] | None) -> tuple[str, ...]:
        """标准化工具白名单，对禁止工具抛 ValueError。"""
        if allowed_tools is None:
            return _DEFAULT_ALLOWED_TOOLS

        normalized = []
        for tool in allowed_tools:
            tool_s = tool.strip()
            if not tool_s:
                continue
            if tool_s in _FORBIDDEN_TOOLS:
                raise ValueError(
                    f"不允许的工具: {tool_s!r}。禁止使用 Bash(*)，"
                    f"安全边界不允许任意 Shell 执行。"
                )
            normalized.append(tool_s)

        if not normalized:
            return _DEFAULT_ALLOWED_TOOLS
        return tuple(normalized)

    def _parse_output(
        self,
        run_id: str,
        stdout: str,
        stderr: str,
        process_returncode: int,
    ) -> SpawnOutput:
        """解析 Claude Code JSON 输出为 SpawnOutput。"""
        stdout = stdout.strip()
        stderr = stderr.strip()

        # 进程非零且无 stdout → 直接错误
        if process_returncode != 0 and not stdout:
            return SpawnOutput(
                run_id=run_id,
                exit_code=process_returncode,
                stdout="",
                stderr=stderr,
                error=f"Claude Code exited with code {process_returncode}: {stderr[:_MAX_LOG_LEN]}",
            )

        # 解析 JSON
        try:
            data = safe_json_parse(stdout)
        except json.JSONDecodeError as exc:
            logger.warning("Failed to parse Claude Code JSON output for run_id=%s: %s", run_id, exc)
            return SpawnOutput(
                run_id=run_id,
                exit_code=-1,
                stdout=stdout[:_MAX_LOG_LEN],
                stderr=stderr,
                error=f"failed to parse Claude Code JSON output: {exc}",
                artifacts=[{"raw_stdout_length": len(stdout)}],
            )

        # CC 有时返回 list[dict]，取最后一个 result/assistant
        if isinstance(data, list):
            if not data:
                logger.warning("Claude Code returned empty JSON array for run_id=%s", run_id)
            result_msg = None
            for item in reversed(data):
                if isinstance(item, dict) and item.get("type") in ("result", "assistant"):
                    result_msg = item
                    break
            if result_msg is None and data:
                result_msg = data[-1] if isinstance(data[-1], dict) else {}
            data = result_msg or {}

        subtype = data.get("subtype", "unknown")
        result_text = data.get("result", "")
        session_id = data.get("session_id", "")

        exit_code = 0 if subtype == "success" else (process_returncode or 1)

        artifacts: list[Any] = []

        artifacts.append({"type": "cc_raw_json", "session_id": session_id, "raw": data})

        total_cost = data.get("total_cost_usd")
        if total_cost is not None:
            artifacts.append({"type": "cost", "total_cost_usd": total_cost, "session_id": session_id})

        num_turns = data.get("num_turns")
        if num_turns is not None:
            artifacts.append({"type": "trace", "num_turns": num_turns, "session_id": session_id})

        # token 维度（GLM coding plan 配额单位）：从 usage 或 modelUsage 聚合
        usage = data.get("usage") or {}
        model_usage = data.get("modelUsage") or {}
        input_tokens = usage.get("input_tokens") or 0
        output_tokens = usage.get("output_tokens") or 0
        cache_read = usage.get("cache_read_input_tokens") or 0
        if not input_tokens and model_usage:
            # modelUsage 形如 {"glm-5.2": {"inputTokens":..,"outputTokens":..,"cacheReadInputTokens":..}}
            for _model, mu in model_usage.items():
                input_tokens += mu.get("inputTokens", 0)
                output_tokens += mu.get("outputTokens", 0)
                cache_read += mu.get("cacheReadInputTokens", 0)
        if input_tokens or output_tokens:
            artifacts.append({
                "type": "tokens",
                "input": input_tokens,
                "output": output_tokens,
                "cache_read": cache_read,
                "session_id": session_id,
            })

        error_msg: str | None = None
        if subtype == "budget_exceeded":
            error_msg = f"budget exceeded (total_cost_usd={total_cost})"
            exit_code = 1
        elif subtype not in ("success",):
            error_msg = f"Claude Code subtype={subtype}: {result_text[:_MAX_LOG_LEN]}"

        return SpawnOutput(
            run_id=run_id,
            exit_code=exit_code,
            stdout=result_text,
            stderr=stderr,
            artifacts=artifacts,
            error=error_msg,
        )
