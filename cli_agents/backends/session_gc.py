"""[USER-PATCH: session-gc-20260709] CC Session JSONL 定期清理（O6）。

CC SDK 的 session 存为 JSONL 文件，堆积在 workdir 中。
本模块按安全策略清理：
1. 7 天内的任何 session 不删（保护近期短对话）
2. 超过 3 天的短对话（<5 条消息）优先清理
3. 保留最新 100 个 session，超出部分从最老的开始删

清理逻辑：
- 扫描 workdir 下的 cc_debug_sdk_*.log + session JSONL
- 按 mtime 排序
- 短对话优先删，老对话次之
- 近期保护 + 数量保护双重保险
"""
import logging
import os
import time
from pathlib import Path

logger = logging.getLogger(__name__)

# 配置常量
SESSION_MAX_AGE_DAYS = 7           # 7 天内的不删
SESSION_RETAIN_COUNT = 100         # 保留最新 100 个
SHORT_SESSION_THRESHOLD = 5        # <5 条消息算短对话
SHORT_SESSION_CLEAN_AGE_DAYS = 3   # 3 天以上的短对话可以清理


def _count_jsonl_messages(file_path: str) -> int:
    """统计 JSONL 文件的行数（消息数）。"""
    try:
        with open(file_path, "r", encoding="utf-8", errors="replace") as f:
            return sum(1 for line in f if line.strip())
    except Exception:
        return 0  # 读不了的不删（安全第一）


def _get_session_files(workdir: str) -> list[dict]:
    """扫描 workdir 下的 session 相关文件。"""
    wd = Path(workdir)
    sessions = []

    # CC SDK debug 日志（cc_debug_sdk_*.log）
    for f in wd.glob("cc_debug_sdk_*.log"):
        try:
            stat = f.stat()
            sessions.append({
                "path": str(f),
                "mtime": stat.st_mtime,
                "size": stat.st_size,
                "lines": 0,  # debug log 不是 session
                "type": "debug_log",
            })
        except Exception:
            pass

    # CC session JSONL（~/.claude/projects/ 下的 .jsonl 文件）
    session_dirs = [
        wd / ".claude" / "sessions",
        Path.home() / ".claude" / "projects",
    ]
    for sdir in session_dirs:
        if sdir.exists():
            for f in sdir.rglob("*.jsonl"):
                try:
                    stat = f.stat()
                    sessions.append({
                        "path": str(f),
                        "mtime": stat.st_mtime,
                        "size": stat.st_size,
                        "lines": _count_jsonl_messages(str(f)),
                        "type": "session",
                    })
                except Exception:
                    pass

    return sessions


def clean_sessions(workdir: str) -> dict:
    """清理过期 session 文件，返回统计信息。

    Returns:
        {
            "scanned": int,        # 扫描到的文件总数
            "deleted": int,        # 删除数
            "retained": int,       # 保留数
            "deleted_short": int,  # 删除的短对话数
            "details": list,       # 删除详情（前 10 条）
        }
    """
    now = time.time()
    seven_days_ago = now - (SESSION_MAX_AGE_DAYS * 86400)
    three_days_ago = now - (SHORT_SESSION_CLEAN_AGE_DAYS * 86400)

    sessions = _get_session_files(workdir)
    if not sessions:
        return {"scanned": 0, "deleted": 0, "retained": 0, "deleted_short": 0, "details": []}

    # 按 mtime 降序排（最新在前）
    sessions.sort(key=lambda s: s["mtime"], reverse=True)

    to_delete: list[tuple[dict, str]] = []
    retained: list[dict] = []

    for i, session in enumerate(sessions):
        is_recent = session["mtime"] > seven_days_ago
        is_short = session["type"] == "session" and session["lines"] < SHORT_SESSION_THRESHOLD
        is_old_short = session["mtime"] < three_days_ago and is_short

        # 保护规则 1：7 天内的不删（包括短对话）
        if is_recent:
            retained.append(session)
            continue

        # 保护规则 2：前 100 个不删（数量保护）
        if i < SESSION_RETAIN_COUNT:
            retained.append(session)
            continue

        # 清理规则 1：3 天以上的短对话优先删
        if is_old_short:
            to_delete.append((session, "short_old"))
            continue

        # 清理规则 2：超过 100 个的，从最老的开始删
        to_delete.append((session, "overflow"))

    # 执行删除
    deleted_details: list[dict] = []
    deleted_count = 0
    deleted_short = 0
    for session, reason in to_delete:
        try:
            os.remove(session["path"])
            deleted_count += 1
            if reason == "short_old":
                deleted_short += 1
            deleted_details.append({
                "path": session["path"],
                "reason": reason,
                "age_hours": round((now - session["mtime"]) / 3600, 1),
                "size_kb": round(session["size"] / 1024, 1),
            })
        except Exception as exc:
            logger.warning("session_gc: 删除失败 %s: %s", session["path"], exc)

    logger.info(
        "session_gc: scanned=%d deleted=%d (short=%d) retained=%d",
        len(sessions), deleted_count, deleted_short, len(retained),
    )

    return {
        "scanned": len(sessions),
        "deleted": deleted_count,
        "deleted_short": deleted_short,
        "retained": len(retained),
        "details": deleted_details[:10],
    }
