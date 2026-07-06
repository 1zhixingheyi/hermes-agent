"""sqlite 持久化 + 状态查询（红线④：重启安全 + 红线②：可观测）。

tasks 表记录每次 CC/codex 任务的生命周期。重启后 in-flight 任务由
process_guard.reaper() 标 aborted（不续跑，用户接受重启丢，红线④排最后）。
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# 任务状态机
STATES = (
    "queued",       # 已持久化，待执行
    "running",      # backend.spawn 进行中（记 pid）
    "done",         # 成功完成
    "failed",       # 执行失败（非超时）
    "timeout",      # 超时被 kill
    "aborted",      # 重启时孤儿回收（pid 已死）
    "budget_exceeded",  # 频率护栏拒绝（未 spawn）
)
_TERMINAL = {"done", "failed", "timeout", "aborted", "budget_exceeded"}
# 计入频率窗的状态（已真正发起 spawn 的）
_SPAWNED = {"running", "done", "failed", "timeout", "aborted"}


@dataclass
class TaskRecord:
    run_id: str
    backend: str
    task: str
    status: str
    workdir: str | None = None
    pid: int | None = None
    exit_code: int | None = None
    cost_usd: float | None = None
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    num_turns: int | None = None
    error: str | None = None
    cc_debug_log_path: str | None = None
    created_at: str = ""
    started_at: str | None = None
    finished_at: str | None = None


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _hours_ago(hours: float) -> str:
    now = datetime.now(timezone.utc)
    from datetime import timedelta

    return (now - timedelta(hours=hours)).strftime("%Y-%m-%d %H:%M:%S")


class TaskRepository:
    """sqlite 任务仓库。线程安全靠每次操作新建连接（sqlite 默认 serialized）。"""

    def __init__(self, db_path: str | Path):
        self._db_path = str(db_path)
        Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_schema(self) -> None:
        with self._conn() as c:
            c.executescript(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    run_id TEXT PRIMARY KEY,
                    backend TEXT NOT NULL,
                    task TEXT NOT NULL,
                    workdir TEXT,
                    status TEXT NOT NULL,
                    pid INTEGER,
                    exit_code INTEGER,
                    cost_usd REAL,
                    input_tokens INTEGER DEFAULT 0,
                    output_tokens INTEGER DEFAULT 0,
                    cache_read_tokens INTEGER DEFAULT 0,
                    num_turns INTEGER,
                    error TEXT,
                    cc_debug_log_path TEXT,
                    created_at TEXT NOT NULL,
                    started_at TEXT,
                    finished_at TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);
                CREATE INDEX IF NOT EXISTS idx_tasks_created ON tasks(created_at);
                -- [USER-PATCH: repository-sessions-table-20260705] sessions 表：按 (backend,conversation_id,workdir) 存上次 session_id，配 find_session/save_session 供 executor 会话恢复
                CREATE TABLE IF NOT EXISTS sessions (
                    conversation_id TEXT NOT NULL DEFAULT '',
                    workdir TEXT NOT NULL DEFAULT '',
                    backend TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (backend, conversation_id, workdir)
                );
                """
            )

    def insert(self, *, run_id: str, task: str, backend: str, workdir: str | None = None) -> str:
        with self._conn() as c:
            c.execute(
                "INSERT INTO tasks(run_id, backend, task, workdir, status, created_at) "
                "VALUES(?, ?, ?, ?, 'queued', ?)",
                (run_id, backend, task, workdir, _now_iso()),
            )
        return run_id

    def get(self, run_id: str) -> TaskRecord | None:
        with self._conn() as c:
            row = c.execute("SELECT * FROM tasks WHERE run_id=?", (run_id,)).fetchone()
        return _row_to_record(row) if row else None

    def list(self, limit: int = 100) -> list[TaskRecord]:
        with self._conn() as c:
            rows = c.execute(
                "SELECT * FROM tasks ORDER BY created_at DESC LIMIT ?", (limit,)
            ).fetchall()
        return [_row_to_record(r) for r in rows]

    def list_running(self) -> list[TaskRecord]:
        with self._conn() as c:
            rows = c.execute(
                "SELECT * FROM tasks WHERE status='running' ORDER BY created_at"
            ).fetchall()
        return [_row_to_record(r) for r in rows]

    def update_status(
        self, run_id: str, status: str,
        *, pid: int | None = None, error: str | None = None,
    ) -> None:
        sets: list[str] = ["status = ?"]
        args: list[Any] = [status]
        if status == "running":
            # [USER-PATCH: repository-running-status-20260705] running 必记 started_at；pid 改为可选（backend Popen 后经 on_pid 补），配合 executor pid-tracking
            # [P0-2] running 必记 started_at；pid 可选（backend Popen 后经 on_pid 补）
            sets.append("started_at = ?")
            args.append(_now_iso())
            if pid is not None:
                sets.append("pid = ?")
                args.append(pid)
        if status in _TERMINAL:
            sets.append("finished_at = ?")
            args.append(_now_iso())
        if error is not None:
            sets.append("error = ?")
            args.append(error)
        args.append(run_id)
        with self._conn() as c:
            c.execute(f"UPDATE tasks SET {', '.join(sets)} WHERE run_id=?", args)

    def update_result(
        self, run_id: str, *, exit_code: int, cost_usd: float | None = None,
        input_tokens: int = 0, output_tokens: int = 0, cache_read_tokens: int = 0,
        num_turns: int | None = None, cc_debug_log_path: str | None = None,
    ) -> None:
        with self._conn() as c:
            c.execute(
                "UPDATE tasks SET exit_code=?, cost_usd=?, input_tokens=?, "
                "output_tokens=?, cache_read_tokens=?, num_turns=?, cc_debug_log_path=? "
                "WHERE run_id=?",
                (exit_code, cost_usd, input_tokens, output_tokens,
                 cache_read_tokens, num_turns, cc_debug_log_path, run_id),
            )

    def window_sum(self, *, field: str, since: str) -> float:
        """自 since(UTC ISO) 以来某字段的累计和。

        field='cnt' → 已 spawn 的任务数（频率护栏用）；
        field in {cost_usd, input_tokens, output_tokens, cache_read_tokens} → 对应和。
        注意：since 用 created_at 比较（提交时刻），window_sum 只统计 _SPAWNED 状态。
        """
        if field == "cnt":
            placeholders = ",".join("?" for _ in _SPAWNED)
            sql = (
                f"SELECT COUNT(*) FROM tasks WHERE created_at >= ? "
                f"AND status IN ({placeholders})"
            )
            with self._conn() as c:
                row = c.execute(sql, (since, *_SPAWNED)).fetchone()
            return int(row[0]) if row else 0
        allowed = {"cost_usd", "input_tokens", "output_tokens", "cache_read_tokens"}
        if field not in allowed:
            raise ValueError(f"unsupported field: {field!r}")
        sql = f"SELECT COALESCE(SUM({field}), 0) FROM tasks WHERE created_at >= ?"
        with self._conn() as c:
            row = c.execute(sql, (since,)).fetchone()
        return float(row[0]) if row else 0.0

    # [USER-PATCH: repository-sessions-table-20260705] find_session/save_session：双键查/写回 session_id（见上方 sessions 表补丁）
    def find_session(self, *, backend: str, conversation_id: str | None = None,
                     workdir: str | None = None) -> str | None:
        """[P1-1] 双键查上次 session_id：conversation_id 优先，否则 workdir。"""
        with self._conn() as c:
            if conversation_id:
                row = c.execute(
                    "SELECT session_id FROM sessions WHERE backend=? AND conversation_id=? "
                    "ORDER BY updated_at DESC LIMIT 1",
                    (backend, conversation_id),
                ).fetchone()
                if row:
                    return row[0]
            if workdir:
                row = c.execute(
                    "SELECT session_id FROM sessions WHERE backend=? AND workdir=? "
                    "ORDER BY updated_at DESC LIMIT 1",
                    (backend, workdir),
                ).fetchone()
                if row:
                    return row[0]
        return None

    def save_session(self, *, backend: str, session_id: str,
                     conversation_id: str | None = None, workdir: str | None = None) -> None:
        """[P1-1] 写回 session 映射（UPSERT）。空键归一为 '' 避免 NULL 主键歧义。"""
        cid = conversation_id or ""
        wd = workdir or ""
        with self._conn() as c:
            c.execute(
                "INSERT INTO sessions(conversation_id, workdir, backend, session_id, updated_at) "
                "VALUES(?, ?, ?, ?, ?) "
                "ON CONFLICT(backend, conversation_id, workdir) DO UPDATE SET "
                "session_id=excluded.session_id, updated_at=excluded.updated_at",
                (cid, wd, backend, session_id, _now_iso()),
            )


def _row_to_record(row: sqlite3.Row) -> TaskRecord:
    return TaskRecord(
        run_id=row["run_id"], backend=row["backend"], task=row["task"],
        status=row["status"], workdir=row["workdir"], pid=row["pid"],
        exit_code=row["exit_code"], cost_usd=row["cost_usd"],
        input_tokens=row["input_tokens"] or 0,
        output_tokens=row["output_tokens"] or 0,
        cache_read_tokens=row["cache_read_tokens"] or 0,
        num_turns=row["num_turns"], error=row["error"],
        cc_debug_log_path=row["cc_debug_log_path"],
        created_at=row["created_at"], started_at=row["started_at"],
        finished_at=row["finished_at"],
    )
