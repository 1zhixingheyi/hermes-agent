"""[USER-PATCH: sdk-hooks-20260709] CC Agent SDK 级 Hooks（O2/O3/O4）。

SDK Hooks 在 CC 每次 tool 调用 / 停止时触发，比 Hermes 事后验证更早、更可靠：
- O2 PostToolUse(Write|Edit): 写文件后秒级语法检查，CC 同轮自动修复
- O3 PreToolUse(Bash): 危险命令内容级拦截（deny）
- O4 Stop: CC 说"完成"时注入交付标准提醒（block + reason，靠 stop_hook_active 防递归）

参考：https://code.claude.com/docs/en/agent-sdk/hooks

Hook 回调契约（claude_agent_sdk 0.2.x，已核对真实 API）：
- 签名: async def fn(input_data: HookInput(TypedDict), tool_use_id: str|None, context: HookContext)
  -> dict(SyncHookJSONOutput)
- input_data 是 TypedDict（运行期即 dict），用 .get() 取字段
- 输出顶层字段: decision/continue_/reason/hookSpecificOutput 等
- PreToolUse deny: {"hookSpecificOutput": {"hookEventName":"PreToolUse","permissionDecision":"deny",
    "permissionDecisionReason": "..."}}
- PostToolUse 注入: {"hookSpecificOutput": {"hookEventName":"PostToolUse","additionalContext":"..."}}
- Stop 提醒: 顶层 {"decision":"block","reason":"..."}（注意：HookSpecificOutput 联合类型
  里没有 Stop 变体，Stop 必须用顶层 decision，不能用 hookSpecificOutput）

所有 hook 回调内部 try/except 非阻塞——hook 失败绝不影响 CC 正常运行。
"""

from __future__ import annotations

import asyncio
import logging
import os
import subprocess
from typing import Any

logger = logging.getLogger(__name__)

# ── O2: 语法检查工具映射 ──
# (binary, argv 前缀)；最终命令 = [binary] + argv + [file_path]
# [USER-PATCH: sdk-hooks-20260709] yaml 检查器修正：spec 原版读 sys.stdin（文件被忽略），
# 改为通过 sys.argv[1] 真正读文件。
_SYNTAX_CHECKERS: dict[str, tuple[str, list[str]]] = {
    ".py": ("python3", ["-m", "py_compile"]),
    ".js": ("node", ["--check"]),
    ".ts": ("npx", ["tsc", "--noEmit", "--skipLibCheck"]),
    ".json": ("python3", ["-m", "json.tool"]),
    ".yaml": ("python3", ["-c", "import yaml,sys; yaml.safe_load(open(sys.argv[1]))"]),
    ".yml": ("python3", ["-c", "import yaml,sys; yaml.safe_load(open(sys.argv[1]))"]),
}


def _get_file_ext(file_path: str) -> str:
    return os.path.splitext(file_path)[1].lower()


def _run_syntax_check(file_path: str) -> tuple[bool, str]:
    """对文件跑语法检查，返回 (ok, error_message)。

    非阻塞：检查器没装 / 超时 / 出错一律放行（返回 ok=True），绝不因检查本身失败阻断 CC。
    """
    ext = _get_file_ext(file_path)
    if ext not in _SYNTAX_CHECKERS:
        return True, ""  # 无检查器的文件类型直接通过

    binary, args = _SYNTAX_CHECKERS[ext]
    cmd = [binary] + args + [file_path]
    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=10,
            cwd=os.path.dirname(file_path) or ".",
        )
        if result.returncode == 0:
            return True, ""
        return False, result.stderr.strip()[:2000]
    except FileNotFoundError:
        return True, ""  # 检查器没装，跳过
    except subprocess.TimeoutExpired:
        return True, ""  # 超时跳过，不阻塞
    except Exception as exc:  # noqa: BLE001
        logger.debug("syntax check error for %s: %s", file_path, exc)
        return True, ""  # 出错跳过


# ── O2: PostToolUse Hook — 写文件后语法检查 ──

async def post_tool_use_syntax_check(
    input_data: dict[str, Any],
    tool_use_id: str | None,
    context: Any,
) -> dict[str, Any]:
    """[O2] Write/Edit 后自动语法检查。

    PostToolUse Hook 在 CC 工具执行完成后触发。语法检查失败时通过 additionalContext
    注入错误给 CC，让 CC 在同一轮对话中自动修复。

    Hook 输入（PostToolUseHookInput，TypedDict/dict）：tool_name / tool_input / cwd ...
    """
    try:
        tool_name = input_data.get("tool_name", "")
        if tool_name not in ("Write", "Edit"):
            return {}

        file_path = input_data.get("tool_input", {}).get("file_path", "")
        if not file_path:
            return {}
        if not os.path.isabs(file_path):
            file_path = os.path.join(input_data.get("cwd", os.getcwd()), file_path)

        if not os.path.exists(file_path):
            return {}  # 文件不存在可能是删除操作，跳过

        ok, error_msg = await asyncio.to_thread(_run_syntax_check, file_path)
        if ok:
            return {}

        logger.info(
            "sdk_hooks: syntax check FAILED for %s (%s), injecting feedback",
            file_path, tool_name,
        )
        return {
            "hookSpecificOutput": {
                "hookEventName": "PostToolUse",
                "additionalContext": (
                    f"⚠️ 刚写的文件 {os.path.basename(file_path)} 语法检查失败：\n\n"
                    f"{error_msg}\n\n"
                    f"请立即修复语法错误后继续。"
                ),
            }
        }
    except Exception as exc:  # noqa: BLE001  非阻塞：hook 失败不影响 CC
        logger.warning("sdk_hooks post_tool_use error: %s", exc)
        return {}


# ── O3: PreToolUse Hook — 危险命令拦截 ──

# 危险命令模式（内容级，比静态黑名单更精准）
_DANGEROUS_PATTERNS: list[tuple[str, str]] = [
    ("rm -rf /", "根目录递归删除"),
    ("rm -rf ~", "用户目录递归删除"),
    ("rm -rf --no-preserve-root", "绕过根目录保护"),
    ("git push --force", "强制推送覆盖远程"),
    ("git push -f origin main", "强制推送到主分支"),
    ("git push -f origin master", "强制推送到主分支"),
    (":(){:|:&};:", "fork 炸弹"),
    ("dd if=/dev/zero of=/dev/sda", "覆写磁盘设备"),
    ("mkfs", "格式化文件系统"),
    ("docker system prune -af", "清理所有 Docker 资源（含运行中容器）"),
    ("> /dev/sda", "覆写磁盘"),
    ("chmod -R 777 /", "全局权限开放"),
]

# 白名单上下文：这些目录里的操作放宽
_SAFE_CWD_PREFIXES = [
    "/tmp/",
    "/var/tmp/",
]


def _is_dangerous_command(command: str, cwd: str) -> tuple[bool, str]:
    """检查 Bash 命令是否危险，返回 (is_dangerous, reason)。"""
    for prefix in _SAFE_CWD_PREFIXES:
        if cwd.startswith(prefix):
            return False, ""
    cmd_lower = command.lower().strip()
    for pattern, reason in _DANGEROUS_PATTERNS:
        if pattern.lower() in cmd_lower:
            return True, reason
    return False, ""


async def pre_tool_use_bash_guard(
    input_data: dict[str, Any],
    tool_use_id: str | None,
    context: Any,
) -> dict[str, Any]:
    """[O3] Bash 工具调用前的危险命令拦截。

    PreToolUse Hook 在 CC 工具执行前触发。匹配危险模式时 deny。
    """
    try:
        tool_name = input_data.get("tool_name", "")
        if tool_name != "Bash":
            return {}

        command = input_data.get("tool_input", {}).get("command", "")
        cwd = input_data.get("cwd", "")

        is_dangerous, reason = _is_dangerous_command(command, cwd)
        if not is_dangerous:
            return {}

        logger.warning(
            "sdk_hooks: BLOCKED dangerous command: %s (reason: %s, cwd: %s)",
            command[:100], reason, cwd,
        )
        return {
            "hookSpecificOutput": {
                "hookEventName": "PreToolUse",
                "permissionDecision": "deny",
                "permissionDecisionReason": (
                    f"🚫 危险操作被拦截：{reason}。"
                    f"如果确实需要执行，请联系管理员。"
                ),
            }
        }
    except Exception as exc:  # noqa: BLE001  非阻塞
        logger.warning("sdk_hooks pre_tool_use error: %s", exc)
        return {}


# ── O4: Stop Hook — 交付标准提醒 ──

async def stop_delivery_check(
    input_data: dict[str, Any],
    tool_use_id: str | None,
    context: Any,
) -> dict[str, Any]:
    """[O4] CC 说"完成"时注入交付标准提醒。

    [USER-PATCH: sdk-hooks-20260709] 偏差说明：spec 原写 hookSpecificOutput.hookEventName=
    "Stop"，但 claude_agent_sdk 0.2.x 的 HookSpecificOutput 联合类型里没有 Stop 变体
    （核对 types.py 确认）。Stop hook 必须用顶层 {"decision":"block","reason":...}：
    CC 收到 block 不停止，把 reason 当作续接提示再跑一轮；下一轮 Stop 时 SDK 置
    stop_hook_active=True，本 hook 返回 {} 放行，从而只多一轮自检、不会死循环。
    """
    try:
        # 防递归：stop_hook 已激活（block 过一次后的第二次 Stop）→ 放行
        if input_data.get("stop_hook_active"):
            return {}

        return {
            "decision": "block",
            "reason": (
                "📋 交付前自检：\n"
                "1. 代码改动是否已通过语法检查？\n"
                "2. 是否跑了相关测试（如果有的话）？\n"
                "3. 是否有遗留的 TODO/FIXME？\n"
                "4. 改动文件列表是否清晰？\n"
                "5. 结果描述是否包含：改了什么、为什么改、怎么验证？\n"
                "如果以上都确认，可以结束。"
            ),
        }
    except Exception as exc:  # noqa: BLE001  非阻塞
        logger.warning("sdk_hooks stop error: %s", exc)
        return {}


# ── 统一构建 Hooks 配置 ──

def build_sdk_hooks() -> dict[str, list]:
    """[USER-PATCH: sdk-hooks-20260709] 构建全部 SDK Hooks 配置，供
    ClaudeAgentOptions(hooks=...) 使用。返回按事件类型分组的 HookMatcher 列表字典。

    matcher 是匹配工具名的正则（CC hook 约定）：None=匹配全部。
    """
    from claude_agent_sdk import HookMatcher

    return {
        "PreToolUse": [
            HookMatcher(matcher="Bash", hooks=[pre_tool_use_bash_guard]),
        ],
        "PostToolUse": [
            HookMatcher(matcher="Write|Edit", hooks=[post_tool_use_syntax_check]),
        ],
        "Stop": [
            HookMatcher(hooks=[stop_delivery_check]),
        ],
    }
