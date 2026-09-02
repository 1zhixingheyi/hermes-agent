"""Claude Code 执行后端 — 通过 subprocess Popen + Print Mode JSON 调用 Claude Code。

[USER-PATCH: cc-wsl-migration-20260704]
CC 现在跑在 WSL 原生环境（npm 全局安装），不再通过 Windows interop 调用。
配置在 WSL 本地 ~/.claude/settings.json（智谱 BYOK + bypassPermissions + xhigh）。
支持持久化对话：spawn(session_id=xxx) → CC --resume 恢复之前会话的完整上下文。

历史加固（spec §7）：
1. _find_claude_binary 优先 PATH（WSL 原生 claude）
2. 不注入 CLAUDE_CONFIG_DIR（CC 读 WSL 本地 ~/.claude/）
3. _build_command 不传 --model（BigModel 只认 glm-5.2）
4. stdin=DEVNULL（避免 CC 等 stdin 3s）
5. Popen（非 subprocess.run）—— 拿 pid 存 repo 供 reaper 收孤儿 + 超时用
   kill_process_tree 杀整树（红线①）

安全约束（硬编码）：禁 Bash(*)、强制 --output-format json、--permission-mode default。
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
from typing import Any, Callable

from cli_agents._json import safe_json_parse
from cli_agents.base import BackendBase, SpawnOutput
from cli_agents.process_guard import kill_process_tree

logger = logging.getLogger(__name__)

_FORBIDDEN_TOOLS = frozenset({"Bash(*)", "bash(*)"})
_DEFAULT_ALLOWED_TOOLS = ("Read", "Grep", "Glob")
_MAX_LOG_LEN = 2000

_WINDOWS_CLAUDE_EXE = "/mnt/c/Users/liuyan/AppData/Local/Programs/ClaudeCode/claude.exe"


def _find_claude_binary() -> str:
    """[USER-PATCH: cc-wsl-migration-20260704] CC 现在是 WSL 原生安装（npm 全局）。
    优先 PATH 里的 claude（WSL 原生），回退旧 Windows 安装器路径（备胎场景）。
    """
    path = shutil.which("claude") or shutil.which("claude.exe")
    if path:
        return path
    if os.access(_WINDOWS_CLAUDE_EXE, os.X_OK):
        return _WINDOWS_CLAUDE_EXE
    return "claude.exe"


class ClaudeCodeBackend(BackendBase):
    """通过 Popen 调用 Claude Code Print Mode。

    每次 spawn() 启动独立 CC 进程。pid 写入 SpawnOutput.artifacts[0]
    （type=pid），供 executor 存 repo、reaper 收孤儿。

    [USER-PATCH: cc-session-resume-20260704] 持久化对话：
    spawn(session_id=xxx) 会加 --resume，让 CC 恢复之前会话的完整上下文。
    首次调用不传 session_id → CC 创建新会话 → 返回的 artifacts 里有 session_id。
    后续调用传入该 session_id → CC --resume 恢复 → 跨调用保持对话连续性。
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
        session_id: str | None = None,  # [USER-PATCH: cc-session-resume-20260704]
        force_new: bool = False,  # [N009: force-new-fix-20260705] subprocess 每次 spawn 新进程，天然新对话，忽略
        on_pid: Callable[[int], None] | None = None,  # [P0-2] Popen 后回调，executor 即刻存 pid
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
            session_id=session_id,
        )
        logger.info("spawn claude_code run_id=%s workdir=%s tools=%s", run_id, workdir, normalized_tools)
        logger.debug("claude command: %s", " ".join(shlex.quote(a) for a in cmd)[:500])

        env = os.environ.copy()
        env.setdefault("HTTP_PROXY", os.environ.get("HTTP_PROXY", ""))
        env.setdefault("HTTPS_PROXY", os.environ.get("HTTPS_PROXY", ""))
        # [USER-PATCH: cc-wsl-migration-20260704] CC 现在跑在 WSL 原生环境（非 Windows interop）
        # 不再需要 CLAUDE_CONFIG_DIR 桥接——CC 自动读 WSL 本地 ~/.claude/settings.json

        try:
            proc = subprocess.Popen(  # 加固5：Popen 拿 pid
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                cwd=workdir or os.getcwd(),
                env=env,
                stdin=subprocess.DEVNULL,  # 加固4
                start_new_session=True,  # [P0-1] POSIX 下拿独立进程组，供 kill_process_tree 的 os.killpg 杀整树（Windows 下忽略）
            )
        except FileNotFoundError:
            return SpawnOutput(
                run_id=run_id,
                exit_code=-1,
                error=f"claude CLI not found at '{self._claude_path}'. 请确认 Claude Code 已安装。",
            )

        if on_pid is not None:  # [P0-2] Popen 后、communicate 前回调，pid 即刻入库供 reaper 扫孤儿
            on_pid(proc.pid)
        pid_artifact = {"type": "pid", "pid": proc.pid, "backend": "claude_code"}

        try:
            stdout, stderr = proc.communicate(timeout=timeout)
            rc = proc.returncode
        except subprocess.TimeoutExpired:
            # 超时：杀整树（taskkill /T /F，含 CC 子进程），再收一次 stdout 防 PIPE 满
            kill_process_tree(proc.pid)
            try:
                stdout, stderr = proc.communicate(timeout=5)
            except Exception:  # noqa: BLE001
                stdout, stderr = "", ""
            rc = proc.returncode if proc.returncode is not None else -1
            output = self._parse_output(run_id, stdout or "", stderr or "", rc)
            output.exit_code = -1
            output.error = f"timeout after {timeout}s"
            output.artifacts.insert(0, pid_artifact)
            return output
        except Exception as exc:  # noqa: BLE001
            kill_process_tree(proc.pid)
            return SpawnOutput(
                run_id=run_id,
                exit_code=-1,
                error=f"unexpected error: {type(exc).__name__}: {exc}",
                artifacts=[pid_artifact],
            )

        output = self._parse_output(run_id, stdout, stderr, rc)
        output.artifacts.insert(0, pid_artifact)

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
        session_id: str | None = None,  # [USER-PATCH: cc-session-resume-20260704]
    ) -> list[str]:
        cmd = [
            self._claude_path, "-p", task,
            "--output-format", "json",
            "--max-turns", str(max_turns),
            "--max-budget-usd", str(max_budget_usd),
        ]
        # [USER-PATCH: cc-session-resume-20260704] 持久化对话：传 session_id 时加 --resume
        if session_id:
            cmd.extend(["--resume", session_id])
        if verbose:
            cmd.append("--verbose")
        if debug_file:
            cmd.extend(["--debug-file", debug_file])
        if allowed_tools:
            cmd.extend(["--allowedTools", ",".join(allowed_tools)])
        # 加固3：不传 --model（BigModel 只认 glm-5.2，由 settings.json 配置）
        cmd.extend(["--permission-mode", "default"])
        return cmd

    def _normalize_tools(self, allowed_tools: list[str] | None) -> tuple[str, ...]:
        if allowed_tools is None:
            return _DEFAULT_ALLOWED_TOOLS
        normalized = []
        for tool in allowed_tools:
            tool_s = tool.strip()
            if not tool_s:
                continue
            if tool_s in _FORBIDDEN_TOOLS:
                raise ValueError(
                    f"不允许的工具: {tool_s!r}。禁止使用 Bash(*)，安全边界不允许任意 Shell 执行。"
                )
            normalized.append(tool_s)
        if not normalized:
            return _DEFAULT_ALLOWED_TOOLS
        return tuple(normalized)

    def _parse_output(
        self, run_id: str, stdout: str, stderr: str, process_returncode: int,
    ) -> SpawnOutput:
        stdout = stdout.strip()
        stderr = stderr.strip()

        if process_returncode != 0 and not stdout:
            return SpawnOutput(
                run_id=run_id, exit_code=process_returncode, stdout="", stderr=stderr,
                error=f"Claude Code exited with code {process_returncode}: {stderr[:_MAX_LOG_LEN]}",
            )

        try:
            data = safe_json_parse(stdout)
        except json.JSONDecodeError as exc:
            logger.warning("Failed to parse Claude Code JSON output for run_id=%s: %s", run_id, exc)
            return SpawnOutput(
                run_id=run_id, exit_code=-1, stdout=stdout[:_MAX_LOG_LEN], stderr=stderr,
                error=f"failed to parse Claude Code JSON output: {exc}",
                artifacts=[{"raw_stdout_length": len(stdout)}],
            )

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

        artifacts: list[Any] = [{"type": "cc_raw_json", "session_id": session_id, "raw": data}]

        total_cost = data.get("total_cost_usd")
        if total_cost is not None:
            artifacts.append({"type": "cost", "total_cost_usd": total_cost, "session_id": session_id})

        num_turns = data.get("num_turns")
        if num_turns is not None:
            artifacts.append({"type": "trace", "num_turns": num_turns, "session_id": session_id})

        # token 维度（GLM 配额单位）：从 usage 或 modelUsage 聚合
        usage = data.get("usage") or {}
        model_usage = data.get("modelUsage") or {}
        input_tokens = usage.get("input_tokens") or 0
        output_tokens = usage.get("output_tokens") or 0
        cache_read = usage.get("cache_read_input_tokens") or 0
        if not input_tokens and model_usage:
            for _model, mu in model_usage.items():
                input_tokens += mu.get("inputTokens", 0)
                output_tokens += mu.get("outputTokens", 0)
                cache_read += mu.get("cacheReadInputTokens", 0)
        if input_tokens or output_tokens:
            artifacts.append({
                "type": "tokens", "input": input_tokens, "output": output_tokens,
                "cache_read": cache_read, "session_id": session_id,
            })

        error_msg: str | None = None
        if subtype == "budget_exceeded":
            error_msg = f"budget exceeded (total_cost_usd={total_cost})"
            exit_code = 1
        elif subtype not in ("success",):
            error_msg = f"Claude Code subtype={subtype}: {result_text[:_MAX_LOG_LEN]}"

        return SpawnOutput(
            run_id=run_id, exit_code=exit_code, stdout=result_text, stderr=stderr,
            artifacts=artifacts, error=error_msg,
        )
