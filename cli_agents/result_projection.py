"""H7 结果投影：后台 CC 任务完成通知的正文选择与可重取引用。

[USER-PATCH: cc-reliability-v2-20260821] SPEC-CC-SDK-RELIABILITY-V2 §3.1。

真实故障（2026-08-21 复审第一手证据）：CC 完成并持久化完整报告后，通知正文
错误选择了最后一条 Stop-hook 自检文本。生产 JSONL 实测结构（样本
~/.claude/projects/-home-liuyan-projects-wsl-mine-deepseek-harness/
012fe007-….jsonl 行 211/212/215）：

    行211  assistant [text]  ← 完整报告（"# DeepSeek Harness …源码审计"）
    行212  user isMeta=True  ← Stop-hook feedback（"Stop hook feedback:\\n📋 交付前自检：…"）
    行215  assistant [text]  ← 自检确认（"📋 自检确认（只读审计…）"——被误选为正文）

根因：SDK 的 ResultMessage.result = Stop-hook 循环后的最后一条 assistant 文本
（即自检确认），完整报告在它前面一条。修复：通知组装时按 result_ref 从 CC 会话
JSONL 重投影正文——排除 Stop-hook 响应区段的 assistant 文本，取最后一个含正文
的报告生成段。

选择规则（R-H7-1）：
- 候选 = 非 meta 的 assistant text 块。
- 排除：isMeta=true 条目；tool_result（user 侧，天然不在 assistant 文本里，
  显式忽略）；Stop-hook feedback 响应——其前面最近的 user 消息是 isMeta=true
  （Stop-hook 注入的 feedback）的 assistant 文本，即"自检文本"。
- 同一生成段（同一 user 提问后的连续 assistant 文本）按序拼接（报告可能拆多条）；
  取最后一个含正文的生成段；全部为空时退回调用方传入的 stdout。
  多候选取整段拼接而非只取"最长单块"——拆分报告两半都是正文，丢任何一半
  都是静默截断（与 R-H7-1 "不静默截断" 冲突）。
- 截断保护（R-H7-3）：>40KB 时截断并显式标注 "[结果超长，已截断至 N 字节，
  完整正文见 result_ref]"，绝不无提示丢失。
- 可重取（R-H7-2）：result_ref = {jsonl_path, report_uuid}，Hermes 可用
  fetch_full_body(result_ref) 取回完整正文。

Stop-hook 自检文本本身保留在 CC 会话 JSONL 与 trace 中不删除（R-H7-5）——
本模块对 JSONL 只读。
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterator

logger = logging.getLogger(__name__)

# [USER-PATCH: cc-reliability-v2-20260821] R-H7-3 截断阈值（默认 40KB，字节计）。
REPORT_BODY_LIMIT_BYTES = 40 * 1024

# Stop-hook 注入的 feedback 文本前缀（sdk_hooks.stop_delivery_check 的 reason
# 经 CC 注入 user 消息后带此前缀；isMeta=true 是主判据，前缀是防御性副判据）。
_STOP_HOOK_FEEDBACK_PREFIX = "Stop hook feedback"


@dataclass
class ReportSelection:
    """select_report_text 的选择结果。"""

    text: str = ""
    uuid: str | None = None        # 末条贡献报告的 assistant 条目 uuid（result_ref 用）
    generation_index: int = -1     # 第几个生成段（审计用）
    skipped_stop_hook_texts: int = 0  # 被排除的 Stop-hook 响应文本数（审计用）
    source: str = "jsonl"          # jsonl | stdout_fallback


@dataclass
class _Generation:
    """一个 user 提问后的连续 assistant 文本段。"""

    index: int
    parts: list[tuple[str | None, str]] = field(default_factory=list)  # (uuid, text)

    @property
    def text(self) -> str:
        return "\n\n".join(t for _, t in self.parts if t).strip()


def _parse_jsonl_entries(path: Path) -> Iterator[dict]:
    """逐行解析 CC 会话 JSONL；坏行跳过（只读，绝不写回）。"""
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    entry = json.loads(line)
                except (TypeError, ValueError):
                    continue
                if isinstance(entry, dict):
                    yield entry
    except OSError as exc:
        logger.warning("result_projection: 读 CC 会话 JSONL 失败 %s: %s", path, exc)


def _entry_message(entry: dict) -> dict:
    msg = entry.get("message")
    return msg if isinstance(msg, dict) else {}


def _entry_content(entry: dict) -> Any:
    return _entry_message(entry).get("content")


def _is_stop_hook_feedback(entry: dict) -> bool:
    """Stop-hook feedback 判定：isMeta=true 的 user 消息（主判据），
    或内容以 'Stop hook feedback' 开头（防御：个别 CC 版本 isMeta 缺失）。"""
    if not _entry_message(entry):
        return False
    if entry.get("isMeta"):
        return True
    content = _entry_content(entry)
    return isinstance(content, str) and content.lstrip().startswith(_STOP_HOOK_FEEDBACK_PREFIX)


def _is_tool_result_entry(entry: dict) -> bool:
    """tool_result 条目判定：user 消息 content 为 tool_result 块（工具回传，
    不是新提问——不切换生成段）。"""
    content = _entry_content(entry)
    if not isinstance(content, list):
        return False
    return any(
        isinstance(b, dict) and b.get("type") == "tool_result" for b in content
    )


def _entry_text_blocks(entry: dict) -> list[str]:
    """取 assistant 条目 content 里的非空 text 块。"""
    content = _entry_content(entry)
    if not isinstance(content, list):
        return []
    out: list[str] = []
    for block in content:
        if isinstance(block, dict) and block.get("type") == "text":
            text = block.get("text")
            if isinstance(text, str) and text.strip():
                out.append(text.strip())
    return out


def select_report_text(entries: list[dict]) -> ReportSelection:
    """[USER-PATCH: cc-reliability-v2-20260821] R-H7-1 正文选择纯函数。

    入参：按文件序排列的 CC 会话 JSONL 解析条目列表。
    出参：选中的报告正文 + 末条贡献条目 uuid + 审计计数。

    算法（zone 追踪，证据见模块 docstring）：
    - user isMeta=true（Stop-hook feedback）→ 进入 stophook 区，其后的
      assistant 文本全部排除（它们是对自检提醒的响应，不是任务报告）。
    - user 非 meta 且非 tool_result（真实新提问）→ 回到 normal 区并开启新
      生成段。
    - tool_result → 不切段（工具回传属于当前段的继续）。
    - assistant 非 meta 文本 → 归入当前 normal 生成段。
    - 选择：最后一个含正文的生成段（多块拼接）。
    """
    generations: list[_Generation] = [_Generation(index=0)]
    zone = "normal"
    skipped = 0

    for entry in entries:
        etype = entry.get("type")
        if etype == "user":
            if _is_stop_hook_feedback(entry):
                zone = "stophook"
            elif not _is_tool_result_entry(entry):
                # 真实新提问：回到 normal 区并开启新生成段
                zone = "normal"
                generations.append(_Generation(index=len(generations)))
            # tool_result：不切段、不改 zone
            continue
        if etype != "assistant":
            continue
        if entry.get("isMeta"):
            continue  # meta assistant 条目排除（R-H7-1）
        texts = _entry_text_blocks(entry)
        if not texts:
            continue
        if zone == "stophook":
            skipped += 1
            continue  # Stop-hook 响应文本排除（R-H7-1 核心修复点）
        generations[-1].parts.append((entry.get("uuid"), "\n\n".join(texts)))

    # 选择：最后一个含正文的生成段
    for gen in reversed(generations):
        if gen.parts:
            return ReportSelection(
                text=gen.text,
                uuid=gen.parts[-1][0],
                generation_index=gen.index,
                skipped_stop_hook_texts=skipped,
                source="jsonl",
            )
    return ReportSelection(skipped_stop_hook_texts=skipped, source="jsonl")


def session_jsonl_path(
    session_id: str | None,
    workdir: str | None = None,
    claude_home: Path | None = None,
) -> Path | None:
    """[USER-PATCH: cc-reliability-v2-20260821] R-H7-2 定位 CC 会话 JSONL。

    CC 会话存储：<claude_home>/projects/<munged-cwd>/<session_id>.jsonl，
    munged-cwd = workdir 把 '/' 替换成 '-'（WSSL/Linux）。workdir 未知或按
    workdir 算出的路径不存在时，glob 兜底搜 projects/*/<session_id>.jsonl。
    找不到返回 None（调用方退回 stdout fallback）。
    """
    if not session_id:
        return None
    home = claude_home or (Path.home() / ".claude")
    projects = home / "projects"
    if workdir:
        candidate = projects / str(workdir).replace("/", "-") / f"{session_id}.jsonl"
        if candidate.exists():
            return candidate
    try:
        matches = sorted(projects.glob(f"*/{session_id}.jsonl"))
    except OSError:
        return None
    return matches[0] if matches else None


def _truncate_with_marker(text: str) -> tuple[str, int]:
    """R-H7-3 截断保护：>40KB 时按 UTF-8 字节截断 + 显式标注，返回
    (截断后文本, 实际保留字节数)。"""
    raw = text.encode("utf-8")
    if len(raw) <= REPORT_BODY_LIMIT_BYTES:
        return text, len(raw)
    kept = raw[:REPORT_BODY_LIMIT_BYTES].decode("utf-8", errors="ignore")
    kept_bytes = len(kept.encode("utf-8"))
    marked = (
        kept
        + f"\n\n[结果超长，已截断至 {kept_bytes} 字节，完整正文见 result_ref]"
    )
    return marked, kept_bytes


def assemble_notification_result(
    *,
    stdout: str | None,
    artifacts: list | None,
    workdir: str | None,
    claude_home: Path | None = None,
) -> dict:
    """[USER-PATCH: cc-reliability-v2-20260821] H7 通知正文组装入口。

    cc_agent_tool 后台 _runner 在任务完成后调用：按 session_id 定位 CC 会话
    JSONL 重投影正文（select_report_text），失败退回 stdout。绝不抛异常——
    投影失败不能杀死后台结果回传（退回旧行为）。

    返回 dict（并入后台 result，经 async_delegation completion 事件透传）：
      result_text          投影后正文（≤40KB+截断标注）
      result_ref           {"jsonl_path": …, "report_uuid": …}（可重取引用）
      cc_session_id        CC 会话 id
      result_truncated     是否触发截断保护
      result_original_bytes 投影前正文字节数（审计）
      result_source        jsonl | stdout_fallback
    """
    fallback = {
        "result_text": (stdout or ""),
        "result_ref": None,
        "cc_session_id": None,
        "result_truncated": False,
        "result_original_bytes": len((stdout or "").encode("utf-8")),
        "result_source": "stdout_fallback",
    }
    try:
        session_id: str | None = None
        for a in artifacts or []:
            if isinstance(a, dict) and a.get("session_id"):
                session_id = str(a["session_id"])
                break

        path = session_jsonl_path(session_id, workdir, claude_home=claude_home)
        if path is None:
            if session_id:
                # 有会话 id 但找不到 JSONL：仍带 session_id + 空 result_ref 落载荷
                text, kept = _truncate_with_marker(stdout or "")
                return {
                    "result_text": text,
                    "result_ref": {"jsonl_path": None, "report_uuid": None},
                    "cc_session_id": session_id,
                    "result_truncated": len((stdout or "").encode("utf-8")) > REPORT_BODY_LIMIT_BYTES,
                    "result_original_bytes": len((stdout or "").encode("utf-8")),
                    "result_source": "stdout_fallback",
                }
            return fallback

        selection = select_report_text(list(_parse_jsonl_entries(path)))
        body = selection.text or (stdout or "")
        source = "jsonl" if selection.text else "stdout_fallback"
        original_bytes = len(body.encode("utf-8"))
        truncated_text, _ = _truncate_with_marker(body)
        return {
            "result_text": truncated_text,
            "result_ref": {
                "jsonl_path": str(path),
                "report_uuid": selection.uuid,
            },
            "cc_session_id": session_id,
            "result_truncated": original_bytes > REPORT_BODY_LIMIT_BYTES,
            "result_original_bytes": original_bytes,
            "result_source": source,
        }
    except Exception as exc:  # noqa: BLE001 — 投影绝不杀死结果回传
        logger.warning("result_projection: 组装失败，退回 stdout: %s", exc)
        return fallback


def fetch_full_body(result_ref: dict | None) -> str | None:
    """[USER-PATCH: cc-reliability-v2-20260821] R-H7-2 按引用重取完整正文。

    Hermes 收到截断正文后，用通知载荷里的 result_ref 取回未截断报告。
    result_ref 无效 / JSONL 已被 GC / 无正文 → None。
    """
    if not isinstance(result_ref, dict):
        return None
    path_raw = result_ref.get("jsonl_path")
    if not path_raw:
        return None
    path = Path(path_raw)
    if not path.exists():
        return None
    selection = select_report_text(list(_parse_jsonl_entries(path)))
    return selection.text or None
