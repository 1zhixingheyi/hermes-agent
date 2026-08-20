"""[USER-PATCH: cc-sdk-mcp-tools-20260707] CC SDK 进程内 MCP 工具。

通过 create_sdk_mcp_server + @tool 装饰器，让 CC 在进程内直接调用
Hermes 内部能力（TaskMaster 任务/Hindsight 记忆/项目状态），
不需要走外部 MCP server（npx 子进程）。

实测验证：
- get_hermes_status("version") → CC 回答 "0.14.0" ✅

当前工具：
- get_taskmaster_tasks：读 TaskMaster tasks.json
- get_taskmaster_task：读单个任务详情
- hermes_recall：查 Hindsight 记忆
- get_hermes_status：获取 Hermes 状态信息
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


async def _read_tasks_json(project_root: str) -> dict[str, Any]:
    """读 TaskMaster tasks.json。"""
    tasks_path = Path(project_root) / ".taskmaster" / "tasks" / "tasks.json"
    if not tasks_path.exists():
        return {"error": f"tasks.json 不存在: {tasks_path}"}
    with open(tasks_path) as f:
        return json.load(f)


async def _get_taskmaster_tasks(input_data: dict[str, Any]) -> dict[str, Any]:
    """读 TaskMaster 所有任务。

    args:
        project_root: 项目根目录绝对路径（默认 agent-ops）
        status: 过滤状态（pending/in-progress/done/review）
    """
    project_root = input_data.get("project_root", "/mnt/e/OpenClaw/Projects/mine/agent-ops")
    status_filter = input_data.get("status")

    data = await _read_tasks_json(project_root)
    if "error" in data:
        return {"content": [{"type": "text", "text": json.dumps(data, ensure_ascii=False)}]}

    tag = data.get("master", {})
    tasks = tag.get("tasks", [])

    if status_filter:
        tasks = [t for t in tasks if t.get("status") == status_filter]

    # 精简输出——只留关键字段
    summary = []
    for t in tasks:
        item = {
            "id": t.get("id"),
            "title": t.get("title", "")[:100],
            "status": t.get("status"),
            "priority": t.get("priority"),
            "dependencies": t.get("dependencies", []),
        }
        subtasks = t.get("subtasks", [])
        if subtasks:
            item["subtasks_count"] = len(subtasks)
        summary.append(item)

    result = {
        "total": len(tasks),
        "tasks": summary,
        "current_tag": data.get("master", {}).get("metadata", {}).get("description", "master"),
    }
    return {"content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False, indent=2)}]}


async def _get_taskmaster_task(input_data: dict[str, Any]) -> dict[str, Any]:
    """读单个 TaskMaster 任务详情（含子任务）。

    args:
        task_id: 任务 ID（如 "3" 或 "3.1"）
        project_root: 项目根目录绝对路径
    """
    task_id = str(input_data.get("task_id", ""))
    project_root = input_data.get("project_root", "/mnt/e/OpenClaw/Projects/mine/agent-ops")

    data = await _read_tasks_json(project_root)
    if "error" in data:
        return {"content": [{"type": "text", "text": json.dumps(data, ensure_ascii=False)}]}

    tasks = data.get("master", {}).get("tasks", [])

    # 支持 "3.1" 格式（子任务）
    if "." in task_id:
        parent_id, sub_id = task_id.split(".", 1)
        for t in tasks:
            if str(t.get("id")) == parent_id:
                for st in t.get("subtasks", []):
                    if str(st.get("id")) == sub_id:
                        return {"content": [{"type": "text", "text": json.dumps(st, ensure_ascii=False, indent=2)}]}
        return {"content": [{"type": "text", "text": f"子任务 {task_id} 不存在"}]}

    for t in tasks:
        if str(t.get("id")) == task_id:
            return {"content": [{"type": "text", "text": json.dumps(t, ensure_ascii=False, indent=2)}]}

    return {"content": [{"type": "text", "text": f"任务 {task_id} 不存在"}]}


async def _hermes_recall(input_data: dict[str, Any]) -> dict[str, Any]:
    """搜索 Hermes 长期记忆（通过 Hindsight API）。

    Hindsight 搜索端点是 POST /v1/default/banks/hermes_v4/memories/search。
    如果 API 不可用，返回友好提示让 CC 用自己的工具（Bash/Read）查找。

    args:
        query: 搜索关键词
        limit: 返回条数（默认 3）
    """
    query = input_data.get("query", "")
    limit = input_data.get("limit", 3)

    try:
        import urllib.request

        url = "http://localhost:8888/v1/default/banks/hermes_v4/memories:search"
        payload = json.dumps({"query": query, "top_k": limit}).encode()
        req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=10) as resp:
            result = json.loads(resp.read())

        memories = result.get("memories", [])
        summary = []
        for m in memories[:limit]:
            summary.append({
                "content": m.get("content", "")[:200],
                "score": round(m.get("score", 0), 3),
            })
        return {"content": [{"type": "text", "text": json.dumps(summary, ensure_ascii=False, indent=2)}]}
    except Exception as e:
        # 非阻塞降级——告诉 CC Hindsight 不可用，用 Hermes 自带的 hindsight_recall 工具
        return {"content": [{"type": "text", "text": f"Hindsight API 不可用（{type(e).__name__}）。请在 Hermes 侧用 hindsight_recall 工具搜索: {query}"}]}


async def _get_hermes_status(input_data: dict[str, Any]) -> dict[str, Any]:
    """获取 Hermes 状态信息。

    args:
        what: 想查什么（status/version/config）
    """
    what = input_data.get("what", "status")
    info = {
        "status": "running",
        "version": "0.14.0",
        "model": "glm-5.2",
        "provider": "zai (智谱 GLM Coding Plan)",
        "cc_backend": "claude_sdk (常驻连接)",
        "config": "~/.hermes/config.yaml",
    }
    val = info.get(what, f"未知字段: {what}。可用: {', '.join(info.keys())}")
    return {"content": [{"type": "text", "text": f"{what}: {val}"}]}


# ── [USER-PATCH: sdk-mcp-tools-extend-20260709] O5: 新增 3 个工具 ──
# 注意：tool() 装饰器要求回调返回 dict（Awaitable[dict]），不能返回裸 str。
# 故所有工具统一返回 MCP content 格式 {"content":[{"type":"text","text":...}]}，
# 与现有 4 个工具一致（spec 原文返回 str，会触发 SDK 返回类型校验失败）。


async def _read_agents_md(input_data: dict[str, Any]) -> dict[str, Any]:
    """[O5] 读取项目的 AGENTS.md / CLAUDE.md 文件，获取项目操作手册。"""
    project_root = input_data.get("project_root", "")
    cwd = project_root if project_root else os.getcwd()

    for fname in ("AGENTS.md", "CLAUDE.md"):
        path = os.path.join(cwd, fname)
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    content = f.read()
                text = f"=== {fname} ({path}) ===\n{content[:8000]}"
                return {"content": [{"type": "text", "text": text}]}
            except Exception as exc:  # noqa: BLE001
                return {"content": [{"type": "text", "text": f"读取 {fname} 失败: {exc}"}]}

    return {"content": [{"type": "text", "text": f"未找到 AGENTS.md 或 CLAUDE.md（{cwd}）"}]}


async def _get_project_status(input_data: dict[str, Any]) -> dict[str, Any]:
    """[O5] 获取项目状态：git 分支/状态 + TaskMaster 任务概要。"""
    cwd = input_data.get("project_root") or os.getcwd()
    parts: list[str] = []

    # git 状态
    try:
        branch = subprocess.check_output(
            ["git", "branch", "--show-current"],
            cwd=cwd, stderr=subprocess.DEVNULL, timeout=5,
        ).decode().strip()
        status = subprocess.check_output(
            ["git", "status", "--short"],
            cwd=cwd, stderr=subprocess.DEVNULL, timeout=5,
        ).decode().strip()
        parts.append(f"Git 分支: {branch}")
        if status:
            lines = status.split("\n")
            parts.append(f"Git 状态: {len(lines)} 个改动")
            parts.append(f"改动文件: {', '.join(l.split()[-1] for l in lines[:10])}")
        else:
            parts.append("Git 状态: 干净")
    except Exception as exc:  # noqa: BLE001
        parts.append(f"Git: {exc}")

    # TaskMaster 任务概要
    tm_dir = os.path.join(cwd, ".taskmaster")
    if os.path.isdir(tm_dir):
        tasks_file = os.path.join(tm_dir, "tasks", "tasks.json")
        if os.path.exists(tasks_file):
            try:
                with open(tasks_file) as f:
                    tasks = json.load(f)
                master = tasks.get("master", {}).get("tasks", [])
                pending = sum(1 for t in master if t.get("status") == "pending")
                done = sum(1 for t in master if t.get("status") == "done")
                in_prog = sum(1 for t in master if t.get("status") == "in-progress")
                parts.append(f"TaskMaster: {done}done/{in_prog}wip/{pending}pending (共{len(master)})")
            except Exception:  # noqa: BLE001
                pass

    text = "\n".join(parts) if parts else "无项目状态信息"
    return {"content": [{"type": "text", "text": text}]}


async def _search_hindsight(input_data: dict[str, Any]) -> dict[str, Any]:
    """[O5] 搜索 Hindsight 长期记忆（直接 REST API，比 hermes_recall 走 MCP 更轻量）。"""
    query = input_data.get("query", "")
    limit = input_data.get("limit", 5)

    try:
        import urllib.request

        url = "http://localhost:8888/v1/default/banks/hermes_v4/memories/search"
        payload = json.dumps({"query": query, "limit": limit}).encode()
        req = urllib.request.Request(
            url, data=payload, headers={"Content-Type": "application/json"}, method="POST",
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read())

        memories = data.get("memories", data.get("results", []))
        if not memories:
            text = f"Hindsight 搜索 '{query}' 无结果"
            return {"content": [{"type": "text", "text": text}]}

        lines = []
        for i, m in enumerate(memories[:limit], 1):
            content = m.get("content", "")[:500]
            score = m.get("score", "")
            lines.append(f"{i}. [{score}] {content}")
        text = f"Hindsight 搜索 '{query}' ({len(memories)} 条):\n\n" + "\n\n".join(lines)
        return {"content": [{"type": "text", "text": text}]}
    except Exception as exc:  # noqa: BLE001
        text = f"Hindsight 搜索失败: {type(exc).__name__}: {exc}"
        return {"content": [{"type": "text", "text": text}]}


def create_hermes_mcp_server():
    """创建 Hermes Bridge MCP Server，注入所有自定义工具。

    用法：
        from cli_agents.backends.sdk_mcp_tools import create_hermes_mcp_server
        options = ClaudeAgentOptions(
            mcp_servers={"hermes-bridge": create_hermes_mcp_server()}
        )
    """
    from claude_agent_sdk import create_sdk_mcp_server, tool

    tools = [
        tool(
            "get_taskmaster_tasks",
            "获取 TaskMaster 所有任务列表。可按状态过滤（pending/in-progress/done/review）。",
            {
                "type": "object",
                "properties": {
                    "project_root": {"type": "string", "description": "项目根目录绝对路径"},
                    "status": {"type": "string", "description": "过滤状态: pending/in-progress/done/review"},
                },
            },
        )(_get_taskmaster_tasks),

        tool(
            "get_taskmaster_task",
            "获取单个 TaskMaster 任务详情（含子任务）。支持 '3' 或 '3.1' 格式。",
            {
                "type": "object",
                "properties": {
                    "task_id": {"type": "string", "description": "任务 ID（如 '3' 或 '3.1'）"},
                    "project_root": {"type": "string", "description": "项目根目录绝对路径"},
                },
                "required": ["task_id"],
            },
        )(_get_taskmaster_task),

        tool(
            "hermes_recall",
            "搜索 Hindsight 长期记忆。查找过去对话/决策/经验。",
            {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "搜索关键词"},
                    "limit": {"type": "number", "description": "返回条数（默认 3）"},
                },
                "required": ["query"],
            },
        )(_hermes_recall),

        tool(
            "get_hermes_status",
            "获取 Hermes 运行状态（版本/模型/后端/配置路径）。",
            {
                "type": "object",
                "properties": {
                    "what": {"type": "string", "description": "查什么: status/version/model/provider/config"},
                },
            },
        )(_get_hermes_status),

        # [USER-PATCH: sdk-mcp-tools-extend-20260709] O5: 3 个新工具
        tool(
            "read_agents_md",
            "读取项目的 AGENTS.md 或 CLAUDE.md 文件，获取项目操作手册。",
            {
                "type": "object",
                "properties": {
                    "project_root": {"type": "string", "description": "项目根目录（默认当前目录）"},
                },
            },
        )(_read_agents_md),

        tool(
            "get_project_status",
            "获取项目状态：git 分支/改动 + TaskMaster 任务概要。",
            {
                "type": "object",
                "properties": {
                    "project_root": {"type": "string", "description": "项目根目录"},
                },
            },
        )(_get_project_status),

        tool(
            "search_hindsight",
            "搜索 Hindsight 长期记忆。查找过去对话、决策、经验。",
            {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "搜索关键词"},
                    "limit": {"type": "number", "description": "返回条数（默认 5）"},
                },
                "required": ["query"],
            },
        )(_search_hindsight),
    ]

    server = create_sdk_mcp_server("hermes-bridge", tools=tools)
    logger.info("Hermes Bridge MCP Server created with %d tools", len(tools))
    return server
