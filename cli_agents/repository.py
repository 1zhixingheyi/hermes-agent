"""sqlite 持久化 + 状态查询（红线④：重启安全 + 红线②：可观测）。

tasks 表记录每次 CC/codex 任务的生命周期。重启后 in-flight 任务由
process_guard.reaper() 标 aborted（不续跑，用户接受重启丢，红线④排最后）。
"""

from __future__ import annotations

import logging
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

# 任务状态机
STATES = (
    "queued",       # 已持久化，待执行
    "running",      # backend.spawn 进行中（记 pid）
    "done",         # 成功完成
    "failed",       # 执行失败（非超时）
    "timeout",      # 超时被 kill
    "aborted",      # 重启时孤儿回收（pid 已死）
    "budget_exceeded",  # 频率护栏拒绝（未 spawn）
    # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §4.3 R-2-1：429/1302 限流
    # 失败不再静默落 failed——进 retry_pending 等 probe 调度器探测恢复后重派。
    "retry_pending",    # 限流失败待重派（记 retry_provider + next_probe_at）
    # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §4.3 R-2-3：探测恢复后已重派
    # 出新任务（新 run_id），本 attempt 的终态。
    "redispatched",     # 已被探测调度器重派到新任务
    # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4 租约与对账（§5.1）：
    # 运行期 reconciler 落的新终态，与批次2 既有终态并集。
    "interrupted_by_restart",  # 重启对账：不假装无损续跑，明确标记并通知
    "expired",                 # 租约过期但 worker 进程仍活着（通知，不改写他人任务）
)
_TERMINAL = {
    "done", "failed", "timeout", "aborted", "budget_exceeded", "redispatched",
    "interrupted_by_restart", "expired",
}
# 计入频率窗的状态（已真正发起 spawn 的；retry_pending/redispatched 都 spawn 过）
_SPAWNED = {
    "running", "done", "failed", "timeout", "aborted", "retry_pending",
    "redispatched", "interrupted_by_restart", "expired",
}
# [USER-PATCH: cc-reliability-v2-20260821] 批次3 §5.2 F7：视为"有活跃 attempt"的状态
# （F7 派发前 CAS 检查据此拒绝重复派发）。retry_pending 是"待重派"而非"执行中"，
# 不阻塞重派；真正执行中的是 queued/running。
ACTIVE_ATTEMPT_STATUSES = frozenset({"queued", "running"})


@dataclass
class TaskRecord:
    run_id: str
    backend: str
    task: str
    status: str
    workdir: str | None = None
    pid: int | None = None
    # [USER-PATCH: cc-reliability-a2-20260822] PID 复用防护：Linux /proc/<pid>/stat
    # 的 starttime（进程身份，防旧 worker 退出后 PID 被无关进程复用仍被误判存活）。
    # 非 Linux / 读取失败时为 None（退化回"仅 PID 存在"判定）。
    pid_starttime: int | None = None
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
    # [USER-PATCH: codex-review-d234-20260820] D-③ SQLite 权威源补追溯三列
    # （TEXT 存 JSON；旧库由 _ensure_trace_columns 幂等 ALTER 补列）
    requirement_refs: list[str] | None = None
    project_canonical: str | None = None
    trace_context: dict | None = None
    # [USER-PATCH: cc-reliability-v2-20260821] B2 §1 终态分类持久化：
    # outcome=classify_outcome 词汇表（success/failed/done_max_turns/cancelled/
    # budget_exceeded）；outcome_reason=分类依据摘要。旧记录/旧库为 NULL。
    outcome: str | None = None
    outcome_reason: str | None = None
    # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §2 预检结果（A2）：
    # JSON {ok,category,detail,status_code,model,provider,latency_ms,checked_at}，
    # 四类失败 auth_401/model_mismatch_400/rate_limited_429/network_error。
    precheck_result: dict | None = None
    # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §3 无进展观测（B1）：
    # phase ∈ thinking/tool_running/waiting_provider/rate_limited/backoff/
    # stalled_suspected（+终态 done/failed 等）；next_retry_at 为 429/1302
    # 显式退避截止（B2：退避截止前不得触发无进展判定）。
    last_event_at: str | None = None
    last_progress_at: str | None = None
    phase: str | None = None
    next_retry_at: str | None = None
    # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §4.3 限流重派（C1）：
    retry_provider: str | None = None
    next_probe_at: str | None = None
    # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4 租约 + §5.2 F7（§5.1）：
    # attempt_id=本次派发的 attempt UUID；logical_task_id=逻辑任务键（F7 去重单位，
    # 重派延续原值）；owner_instance_id=执行 worker 实例标识（Hermes 进程 UUID）；
    # lease_expires_at=租约截止（UTC ISO）；fencing_token=单调递增 fence，防旧
    # worker 复活覆盖（续租/写结果全 CAS）；attempt_started_at=本次 attempt 启动
    # 时刻（reconciler 校验 PID 身份用，防 PID 复用误判）。
    attempt_id: str | None = None
    logical_task_id: str | None = None
    owner_instance_id: str | None = None
    lease_expires_at: str | None = None
    fencing_token: int = 0
    attempt_started_at: str | None = None


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _hours_ago(hours: float) -> str:
    now = datetime.now(timezone.utc)
    from datetime import timedelta

    return (now - timedelta(hours=hours)).strftime("%Y-%m-%d %H:%M:%S")


class TaskRepository:
    """sqlite 任务仓库。线程安全靠每次操作新建连接（sqlite 默认 serialized）。

    [USER-PATCH: ops-pg-dual-write-20260805]
    双写模式：SQLite 为权威源（Hermes 现有代码读它），Postgres(ops-postgres:5435)
    为镜像同步（供 Dashboard/跨系统查询）。所有写操作同时写两边；读操作只读 SQLite。
    PG 不可达时静默降级（只写 SQLite），不阻塞主链路。
    """

    def __init__(self, db_path: str | Path, pg_dsn: str | None = None,
                 sqlite_busy_timeout_s: float = 5.0):
        # [USER-PATCH: db-path-expanduser-20260805]
        # 必须 expanduser！否则 sqlite3.connect 和 Path.mkdir 不展开 '~'，
        # 会按进程 cwd 字面创建 '~' 目录（Gateway cwd=~/.hermes → 嵌套路径）。
        self._db_path = str(Path(db_path).expanduser())
        Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        # [USER-PATCH: cc-reliability-a2-2-20260822] A2-2：busy timeout 可注入——
        # executor 租约认领有限重试时，每跳等待应与重试预算匹配（默认 5s 保持
        # 原行为；测试/短重试链注入小值）。
        self._busy_timeout_s = float(sqlite_busy_timeout_s)
        self._init_schema()
        self._pg = None
        if pg_dsn:
            try:
                import psycopg2  # noqa: F401
                self._pg = pg_dsn
            except ImportError:
                self._pg = None

    def _pg_conn(self):
        """PG 连接（不可达时返回 None，调用方静默跳过）"""
        if not self._pg:
            return None
        try:
            import psycopg2
            conn = psycopg2.connect(self._pg, connect_timeout=3)
            return conn
        except Exception:
            return None

    def _pg_execute(self, sql: str, args: tuple = (), context: str = "") -> None:
        """PG 执行（尽力而为，不阻塞主链路）。
        [USER-PATCH: codex-review-d234-20260820] D-③ 失败不静默：降级/失败都
        必须留 warning 日志（含 context/run_id）——SQLite 权威源已保底，但
        PG 镜像缺失必须可观测（Codex 审查 D-③）。未配置 PG（_pg=None）
        静默跳过，不算失败。"""
        if not self._pg:
            return
        conn = self._pg_conn()
        if conn is None:
            logger.warning(
                "PG 双写降级（连接不可达）%s sql=%s...", context, sql[:80],
            )
            return
        try:
            with conn:
                with conn.cursor() as c:
                    c.execute(sql, args)
        except Exception as exc:  # noqa: BLE001
            logger.warning("PG 双写失败 %s: %s", context, exc)
        finally:
            try:
                conn.close()
            except Exception:
                pass

    def _conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._db_path, timeout=self._busy_timeout_s)
        conn.row_factory = sqlite3.Row
        return conn

    # [USER-PATCH: codex-review-d234-20260820] D-③ SQLite 权威源补追溯三列：
    # requirement_refs/project_canonical/trace_context（TEXT 存 JSON；SQLite
    # 无 text[]/jsonb）。新库 CREATE TABLE 自带；旧库（表已存在、缺列）由
    # PRAGMA table_info 检查后幂等 ALTER 补列（Codex 审查 D-③：权威源必须
    # 存追溯字段，不能只写 PG 镜像）。
    _TRACE_COLUMNS = (
        ("requirement_refs", "ALTER TABLE tasks ADD COLUMN requirement_refs TEXT"),
        ("project_canonical", "ALTER TABLE tasks ADD COLUMN project_canonical TEXT"),
        ("trace_context", "ALTER TABLE tasks ADD COLUMN trace_context TEXT"),
        # [USER-PATCH: cc-reliability-v2-20260821] B2 outcome 两列并入同一幂等迁移
        # 机制（PRAGMA table_info 检查 + ALTER，重复执行无副作用，旧库向后兼容）。
        ("outcome", "ALTER TABLE tasks ADD COLUMN outcome TEXT"),
        ("outcome_reason", "ALTER TABLE tasks ADD COLUMN outcome_reason TEXT"),
        # [USER-PATCH: cc-reliability-v2-20260821] 批次2 §2/§3/§4.3 七列同机制幂等补齐：
        # precheck_result（A2 预检分类）、观测四列（B1/B2）、限流重派两列（C1）。
        ("precheck_result", "ALTER TABLE tasks ADD COLUMN precheck_result TEXT"),
        ("last_event_at", "ALTER TABLE tasks ADD COLUMN last_event_at TEXT"),
        ("last_progress_at", "ALTER TABLE tasks ADD COLUMN last_progress_at TEXT"),
        ("phase", "ALTER TABLE tasks ADD COLUMN phase TEXT"),
        ("next_retry_at", "ALTER TABLE tasks ADD COLUMN next_retry_at TEXT"),
        ("retry_provider", "ALTER TABLE tasks ADD COLUMN retry_provider TEXT"),
        ("next_probe_at", "ALTER TABLE tasks ADD COLUMN next_probe_at TEXT"),
        # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4/§5.2 六列同机制幂等补齐：
        # attempt_id/logical_task_id/owner_instance_id/lease_expires_at/attempt_started_at
        # （TEXT）+ fencing_token（INTEGER，默认 0）。
        ("attempt_id", "ALTER TABLE tasks ADD COLUMN attempt_id TEXT"),
        ("logical_task_id", "ALTER TABLE tasks ADD COLUMN logical_task_id TEXT"),
        ("owner_instance_id", "ALTER TABLE tasks ADD COLUMN owner_instance_id TEXT"),
        ("lease_expires_at", "ALTER TABLE tasks ADD COLUMN lease_expires_at TEXT"),
        ("attempt_started_at", "ALTER TABLE tasks ADD COLUMN attempt_started_at TEXT"),
        ("fencing_token", "ALTER TABLE tasks ADD COLUMN fencing_token INTEGER DEFAULT 0"),
        # [USER-PATCH: cc-reliability-a2-20260822] PID 复用防护：进程 starttime 身份。
        ("pid_starttime", "ALTER TABLE tasks ADD COLUMN pid_starttime INTEGER"),
    )

    def _ensure_trace_columns(self, c: sqlite3.Connection) -> None:
        """幂等补列：表已存在但缺追溯/outcome 列时 ALTER（重复执行无副作用）。"""
        existing = {row[1] for row in c.execute("PRAGMA table_info(tasks)")}
        for col, ddl in self._TRACE_COLUMNS:
            if col not in existing:
                c.execute(ddl)
                logger.info("repository: tasks 表补列 %s（幂等迁移）", col)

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
                    pid_starttime INTEGER,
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
                    finished_at TEXT,
                    requirement_refs TEXT,
                    project_canonical TEXT,
                    trace_context TEXT,
                    outcome TEXT,
                    outcome_reason TEXT,
                    precheck_result TEXT,
                    last_event_at TEXT,
                    last_progress_at TEXT,
                    phase TEXT,
                    next_retry_at TEXT,
                    retry_provider TEXT,
                    next_probe_at TEXT,
                    attempt_id TEXT,
                    logical_task_id TEXT,
                    owner_instance_id TEXT,
                    lease_expires_at TEXT,
                    attempt_started_at TEXT,
                    fencing_token INTEGER DEFAULT 0
                );
                CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);
                CREATE INDEX IF NOT EXISTS idx_tasks_created ON tasks(created_at);
                -- [USER-PATCH: cc-reliability-v2-20260821] 批次2 §4.3 R-2-6 全链路
                -- 事件表：probe_ok/probe_fail/redispatched/abandoned（+ stalled_suspected/
                -- retry_pending/precheck_failed）。验收 AC-2-4 直接对它做时间差计算。
                CREATE TABLE IF NOT EXISTS task_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload TEXT,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_task_events_run ON task_events(run_id);
                CREATE INDEX IF NOT EXISTS idx_task_events_type ON task_events(event_type, created_at);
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
            self._ensure_trace_columns(c)
            # [USER-PATCH: cc-reliability-v2-20260821] 批次3 F7：逻辑任务索引
            # （重派去重按 logical_task_id 查最新 attempt）。
            # Why: 必须在 _ensure_trace_columns 之后建——旧库缺 logical_task_id
            # 列时，先建索引会 OperationalError；补列后再建对旧/新库都成立。
            c.execute(
                "CREATE INDEX IF NOT EXISTS idx_tasks_logical "
                "ON tasks(logical_task_id, created_at)"
            )

    # [USER-PATCH: p5-trace-context-20260819] SCHEMA-20260819-001 §4：
    # 派发时携带追溯上下文写入 agent_tasks 新列（requirement_refs/project_canonical/
    # trace_context）。
    # [USER-PATCH: codex-review-d234-20260820] D-③：SQLite 权威源必存三列
    # （旧版只写 PG 镜像，PG 失败即追溯永久缺失）；PG 失败降级留 warning
    # 含 run_id（_pg_execute context 参数），不阻塞派发（Codex 审查 D-③）。
    def insert(
        self, *, run_id: str, task: str, backend: str, workdir: str | None = None,
        requirement_refs: list[str] | None = None,
        project_canonical: str | None = None,
        trace_context: dict | None = None,
    ) -> str:
        import json as _json
        now = _now_iso()
        req_json = _json.dumps(list(requirement_refs or []), ensure_ascii=False)
        ctx_json = _json.dumps(trace_context or {}, ensure_ascii=False)
        # SQLite 权威源：三列必存（TEXT 存 JSON）
        with self._conn() as c:
            c.execute(
                "INSERT INTO tasks(run_id, backend, task, workdir, status, created_at, "
                "requirement_refs, project_canonical, trace_context) "
                "VALUES(?, ?, ?, ?, 'queued', ?, ?, ?, ?)",
                (run_id, backend, task, workdir, now,
                 req_json, project_canonical, ctx_json),
            )
        # [USER-PATCH: ops-pg-dual-write-20260805] PG 镜像
        # [USER-PATCH: p5-trace-context-20260819] 追溯列与基础列一次写入（DDL 已幂等加列）
        self._pg_execute(
            "INSERT INTO agent_tasks(run_id, backend, task, workdir, status, created_at, "
            "requirement_refs, project_canonical, trace_context) "
            "VALUES(%s, %s, %s, %s, 'queued', %s, %s, %s, %s::jsonb) "
            "ON CONFLICT (run_id) DO NOTHING",
            (run_id, backend, task, workdir, now,
             list(requirement_refs or []), project_canonical, ctx_json),
            context=f"insert run_id={run_id}",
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
        # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4 fencing：调用方持当前
        # fencing_token 时，UPDATE 带 `AND fencing_token=?` —— 旧 worker 复活用旧
        # token 写终态会被拒（AC-F7-4 幂等产出：不覆盖新 attempt 状态）。返回
        # rowcount>0 表示写入生效；expected_fence=None 时行为与旧版一致。
        expected_fence: int | None = None,
        # [USER-PATCH: cc-reliability-a2-20260822] A2-1 跨 attempt fence：终态/结果/
        # PID/续租写入必须校验 status=running + owner，且终态转换原子失效旧 fence。
        # expected_status/expected_owner 为 None 时跳过对应守卫（向后兼容）。
        expected_status: str | None = None,
        expected_owner: str | None = None,
        pid_starttime: int | None = None,
    ) -> bool:
        sets: list[str] = ["status = ?"]
        args: list[Any] = [status]
        if status == "running":
            # [P0-2] running 必记 started_at；pid 可选（backend Popen 后经 on_pid 补）
            sets.append("started_at = ?")
            args.append(_now_iso())
            if pid is not None:
                sets.append("pid = ?")
                args.append(pid)
            if pid_starttime is not None:
                sets.append("pid_starttime = ?")
                args.append(pid_starttime)
        if status in _TERMINAL:
            sets.append("finished_at = ?")
            args.append(_now_iso())
            # [USER-PATCH: cc-reliability-a2-20260822] 终态转换原子失效旧 fence：
            # fencing_token+1 使旧 worker 复活后持旧 token 写回（结果/状态/续租）
            # 全部被 CAS 拒——即使某一写路径漏了 status='running' 守卫也兜底。
            if expected_fence is not None:
                sets.append("fencing_token = fencing_token + 1")
        if error is not None:
            sets.append("error = ?")
            args.append(error)
        args.append(run_id)
        where = "run_id=?"
        if expected_status is not None:
            where += " AND status=?"
            args.append(expected_status)
        if expected_owner is not None:
            where += " AND owner_instance_id=?"
            args.append(expected_owner)
        if expected_fence is not None:
            where += " AND fencing_token=?"
            args.append(expected_fence)
        with self._conn() as c:
            cur = c.execute(
                f"UPDATE tasks SET {', '.join(sets)} WHERE {where}", args
            )
            ok = cur.rowcount > 0
        # [USER-PATCH: ops-pg-dual-write-20260805] PG 镜像（sets 内 ? 改 %s）
        pg_sets = [s.replace("?", "%s") for s in sets]
        self._pg_execute(
            f"UPDATE agent_tasks SET {', '.join(pg_sets)} WHERE run_id=%s",
            tuple(args),
            context=f"update_status run_id={run_id}",  # [USER-PATCH: codex-review-d234-20260820]
        )
        return ok

    def update_result(
        self, run_id: str, *, exit_code: int, cost_usd: float | None = None,
        input_tokens: int = 0, output_tokens: int = 0, cache_read_tokens: int = 0,
        num_turns: int | None = None, cc_debug_log_path: str | None = None,
        # [USER-PATCH: cc-reliability-v2-20260821] B2 §1 分类持久化（可选，缺省
        # 不写列——无 outcome artifact 的后端/旧路径保持 NULL，向后兼容）。
        # PG 镜像暂不加列：生产 PG agent_tasks 表未迁移（动生产库超出本批范围），
        # 先落 SQLite 权威源；PG 列迁移列批次2 前置项。
        outcome: str | None = None,
        outcome_reason: str | None = None,
        # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4 fencing：带 expected_fence
        # 时结果写入受 fence 守卫（AC-F7-4：旧 worker 复活不得覆盖新 attempt 正文）。
        expected_fence: int | None = None,
        # [USER-PATCH: cc-reliability-a2-20260822] A2-1：结果写入必须 status=running
        # + owner + fence 全匹配——旧 worker 复活写自己的已终态 rid1 被拒（不覆盖
        # num_turns/exit_code/usage）。expected_status/expected_owner=None 时跳过守卫。
        expected_status: str | None = None,
        expected_owner: str | None = None,
    ) -> bool:
        args: list[Any] = [exit_code, cost_usd, input_tokens, output_tokens,
                           cache_read_tokens, num_turns, cc_debug_log_path,
                           outcome, outcome_reason, run_id]
        where = "run_id=?"
        if expected_status is not None:
            where += " AND status=?"
            args.append(expected_status)
        if expected_owner is not None:
            where += " AND owner_instance_id=?"
            args.append(expected_owner)
        if expected_fence is not None:
            where += " AND fencing_token=?"
            args.append(expected_fence)
        with self._conn() as c:
            cur = c.execute(
                "UPDATE tasks SET exit_code=?, cost_usd=?, input_tokens=?, "
                "output_tokens=?, cache_read_tokens=?, num_turns=?, cc_debug_log_path=?, "
                "outcome=?, outcome_reason=? WHERE " + where,
                args,
            )
            ok = cur.rowcount > 0
        # [USER-PATCH: ops-pg-dual-write-20260805] PG 镜像
        self._pg_execute(
            "UPDATE agent_tasks SET exit_code=%s, cost_usd=%s, input_tokens=%s, "
            "output_tokens=%s, cache_read_tokens=%s, num_turns=%s, cc_debug_log_path=%s "
            "WHERE run_id=%s",
            (exit_code, cost_usd, input_tokens, output_tokens,
             cache_read_tokens, num_turns, cc_debug_log_path, run_id),
            context=f"update_result run_id={run_id}",  # [USER-PATCH: codex-review-d234-20260820]
        )
        return ok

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

    # ── [USER-PATCH: cc-reliability-v2-20260821] 批次2：预检/观测/重派持久化 ──

    def set_precheck(self, run_id: str, result: dict) -> None:
        """A2: 预检结果（JSON dict）写入 tasks.precheck_result。"""
        import json as _json
        with self._conn() as c:
            c.execute(
                "UPDATE tasks SET precheck_result=? WHERE run_id=?",
                (_json.dumps(result, ensure_ascii=False), run_id),
            )

    def update_progress(
        self, run_id: str, *,
        phase: str | None = None,
        last_event_at: str | None = None,
        last_progress_at: str | None = None,
        next_retry_at: str | None = ...,
        clear_next_retry: bool = False,
    ) -> None:
        """B1/B2: 观测列部分更新（None 字段不动；next_retry_at 用哨兵区分"不改"
        与"清空"——clear_next_retry=True 时置 NULL）。"""
        sets, args = [], []
        if phase is not None:
            sets.append("phase=?"); args.append(phase)
        if last_event_at is not None:
            sets.append("last_event_at=?"); args.append(last_event_at)
        if last_progress_at is not None:
            sets.append("last_progress_at=?"); args.append(last_progress_at)
        if clear_next_retry:
            sets.append("next_retry_at=NULL")
        elif next_retry_at is not ...:
            sets.append("next_retry_at=?"); args.append(next_retry_at)
        if not sets:
            return
        args.append(run_id)
        with self._conn() as c:
            c.execute(f"UPDATE tasks SET {', '.join(sets)} WHERE run_id=?", args)

    def set_retry_pending(self, run_id: str, *, provider: str, next_probe_at: str) -> None:
        """C1/R-2-1: 限流失败 → retry_pending（记 provider + 首次 next_probe_at）。
        非终态：finished_at 不写，等重派/放弃时再落。executor 终态映射处调用
        （status 已由 update_status 置为 retry_pending，这里补 provider/探测列）。"""
        with self._conn() as c:
            c.execute(
                "UPDATE tasks SET retry_provider=?, next_probe_at=?, phase='rate_limited' "
                "WHERE run_id=? AND status='retry_pending'",
                (provider, next_probe_at, run_id),
            )

    def push_next_probe(self, run_id: str, next_probe_at: str) -> None:
        """探测失败后顺延下一次探测时刻（仍 retry_pending 的任务）。"""
        with self._conn() as c:
            c.execute(
                "UPDATE tasks SET next_probe_at=?, phase='backoff' "
                "WHERE run_id=? AND status='retry_pending'",
                (next_probe_at, run_id),
            )

    def claim_for_redispatch(self, run_id: str) -> bool:
        """C3: 重派前 CAS 认领——仅当仍处 retry_pending 时置 redispatched。
        rowcount=1 表示认领成功（at-most-once，防止与手动重派双跑的基本护栏；
        完整 F7 统一派发入口在批次3）。"""
        with self._conn() as c:
            cur = c.execute(
                "UPDATE tasks SET status='redispatched', next_probe_at=NULL, "
                "finished_at=? WHERE run_id=? AND status='retry_pending'",
                (_now_iso(), run_id),
            )
            return cur.rowcount == 1

    def list_retry_pending(self) -> list[TaskRecord]:
        """C2: 待探测任务（探测调度器按 provider 聚合）。"""
        with self._conn() as c:
            rows = c.execute(
                "SELECT * FROM tasks WHERE status='retry_pending' ORDER BY created_at"
            ).fetchall()
        return [_row_to_record(r) for r in rows]

    def abandon_retry(self, run_id: str, *, error: str) -> None:
        """C4/R-2-5: 探测超时上限 → 放弃（落终态 failed，error 说明人工决策）。"""
        with self._conn() as c:
            c.execute(
                "UPDATE tasks SET status='failed', error=?, finished_at=?, "
                "next_probe_at=NULL WHERE run_id=? AND status='retry_pending'",
                (error, _now_iso(), run_id),
            )

    # ── [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4 租约 / §5.2 F7 ──

    def start_attempt(
        self, run_id: str, *,
        logical_task_id: str,
        attempt_id: str,
        owner_instance_id: str,
        lease_expires_at: str,
    ) -> int:
        """§4: 在 running 任务上写 attempt 元数据 + 初始租约 + 单调 fencing token。

        executor 在 guard reserve（标 running）后调用。返回初始 fencing_token。

        [USER-PATCH: cc-reliability-final-20260822] fencing token 不再重置为 1——
        而是取同一 logical_task_id 下历史 attempt 的 MAX(fencing_token)+1，保证
        attempt N+1 严格大于 attempt N（同一 SQL 语句原子完成，防 ABA：旧 worker
        复活后持旧 fence 写新 attempt 被 CAS 拒）。

        Why rowcount 校验：UPDATE 未命中（任务不在 running——被并发终态化/认领）
        时若仍返回假 fence，调用方会拿假 fence 写结果全部被拒；这里直接抛错，
        executor 捕获后降级为无租约旧路径（不阻断执行）。
        """
        with self._conn() as c:
            cur = c.execute(
                "UPDATE tasks SET attempt_id=?, logical_task_id=?, "
                "owner_instance_id=?, lease_expires_at=?, attempt_started_at=?, "
                "fencing_token=(SELECT COALESCE(MAX(fencing_token), 0) + 1 "
                "              FROM tasks WHERE logical_task_id=?) "
                "WHERE run_id=? AND status='running'",
                (attempt_id, logical_task_id, owner_instance_id,
                 lease_expires_at, _now_iso(), logical_task_id, run_id),
            )
            if cur.rowcount != 1:
                raise RuntimeError(
                    f"start_attempt 未命中 running 任务 run_id={run_id} "
                    f"(rowcount={cur.rowcount})"
                )
            row = c.execute(
                "SELECT fencing_token FROM tasks WHERE run_id=?", (run_id,),
            ).fetchone()
        return int(row[0]) if row else 1

    def renew_lease(
        self, run_id: str, *, owner_instance_id: str, expected_fence: int,
        new_lease_expires_at: str,
    ) -> int | None:
        """§4: 续租（全 CAS）——仅 owner 且 fence 匹配且 status=running 时续期，
        fencing_token+1。

        旧 worker（fence 已被接管方递增）续租被拒返回 None。终态行（status 非
        running，如 interrupted_by_restart/aborted/expired）同样被拒——[USER-PATCH:
        cc-reliability-a2-20260822] A2-1：旧 worker 不得给已终态的自己续租拿新 fence。
        成功返回新 fence。
        """
        with self._conn() as c:
            cur = c.execute(
                "UPDATE tasks SET lease_expires_at=?, fencing_token=fencing_token+1 "
                "WHERE run_id=? AND owner_instance_id=? AND fencing_token=? AND status='running'",
                (new_lease_expires_at, run_id, owner_instance_id, expected_fence),
            )
            if cur.rowcount != 1:
                return None
            row = c.execute("SELECT fencing_token FROM tasks WHERE run_id=?", (run_id,)).fetchone()
            return int(row[0]) if row else None

    def find_latest_by_logical(self, logical_task_id: str) -> TaskRecord | None:
        """§5.2 F7: 按逻辑任务取最新 attempt（F7 去重检查的基准）。"""
        with self._conn() as c:
            row = c.execute(
                "SELECT * FROM tasks WHERE logical_task_id=? ORDER BY created_at DESC, "
                "rowid DESC LIMIT 1", (logical_task_id,),
            ).fetchone()
        return _row_to_record(row) if row else None

    def has_active_attempt(self, logical_task_id: str) -> bool:
        """§5.2 F7: 该逻辑任务是否存在活跃 attempt（queued/running/retry_pending）。"""
        placeholders = ",".join("?" for _ in ACTIVE_ATTEMPT_STATUSES)
        with self._conn() as c:
            row = c.execute(
                f"SELECT 1 FROM tasks WHERE logical_task_id=? AND status IN ({placeholders}) "
                "LIMIT 1", (logical_task_id, *ACTIVE_ATTEMPT_STATUSES),
            ).fetchone()
        return row is not None

    # [USER-PATCH: cc-reliability-a2-2-20260822] A2-2 Codex Major-4：F7 去重检查
    # 必须查"任一活跃 attempt"而非只看最新一行——"最新 attempt 已终态、更早
    # attempt 仍活跃"（reconcile/接管竞态窗口）时，只看 latest 会漏判放行重复
    # 派发。返回最新的一条活跃行（拒绝载荷要带 attempt_id/status/started_at）。
    def find_active_by_logical(self, logical_task_id: str) -> TaskRecord | None:
        placeholders = ",".join("?" for _ in ACTIVE_ATTEMPT_STATUSES)
        with self._conn() as c:
            row = c.execute(
                f"SELECT * FROM tasks WHERE logical_task_id=? AND status IN ({placeholders}) "
                "ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (logical_task_id, *ACTIVE_ATTEMPT_STATUSES),
            ).fetchone()
        return _row_to_record(row) if row else None

    def reject_redispatch(
        self, *, logical_task_id: str, source: str, detail: str = "",
    ) -> TaskRecord | None:
        """§5.2 R-F7-2/AC-F7-3: 拒绝重复派发——只记录事件（含活跃 attempt 信息）
        并返回当前活跃 attempt（供调用方通知 Hermes）。不改变任何任务状态。"""
        active = self.find_latest_by_logical(logical_task_id)
        if active is not None:
            self.add_event(active.run_id, "retry_rejected", {
                "trigger": source,
                "attempt_id": active.attempt_id,
                "attempt_status": active.status,
                "attempt_started_at": active.attempt_started_at,
                "detail": detail[:300],
            })
        return active

    def _transition_terminal_cas(
        self, run_id: str, status: str, *,
        error: str | None = None,
        expected_status: str = "running",
        expected_owner: str | None = None,
        expected_fence: int | None = None,
    ) -> bool:
        """[USER-PATCH: cc-reliability-final-20260822] reconciler 专用强 CAS 终态转移。

        仅当 status/owner/fence 全部匹配扫描时刻的值时才落终态；任一不匹配
        （任务被接管 / 被并发终态化 / fence 已被续租递增）则写入失败返回 False，
        调用方据此跳过终态化。expected_owner/expected_fence 为 None 时跳过对应
        守卫（向后兼容旧库无 owner/fence 的行）。

        [USER-PATCH: cc-reliability-a2-20260822] A2-1：终态转换原子失效旧 fence
        ——SET 里 fencing_token+1，旧 worker 复活持扫描时刻的旧 token 写回被拒。
        """
        sets = ["status=?", "error=?", "finished_at=?", "fencing_token=fencing_token+1"]
        args: list[Any] = [status, error or "", _now_iso(), run_id, expected_status]
        where = "run_id=? AND status=?"
        if expected_owner is not None:
            where += " AND owner_instance_id=?"
            args.append(expected_owner)
        if expected_fence is not None:
            where += " AND fencing_token=?"
            args.append(expected_fence)
        with self._conn() as c:
            cur = c.execute(
                f"UPDATE tasks SET {', '.join(sets)} WHERE {where}", args,
            )
            return cur.rowcount > 0

    def mark_expired(
        self, run_id: str, *, detail: str,
        expected_owner: str | None = None,
        expected_fence: int | None = None,
    ) -> bool:
        """§4 reconciler: 租约过期且 worker 进程仍活着 → 标 expired（终态）。
        只标记+通知，不 kill、不改写他人任务。带 owner/fence CAS。"""
        return self._transition_terminal_cas(
            run_id, "expired", error=detail, expected_status="running",
            expected_owner=expected_owner, expected_fence=expected_fence,
        )

    def mark_interrupted_by_restart(
        self, run_id: str, *, detail: str,
        expected_owner: str | None = None,
        expected_fence: int | None = None,
    ) -> bool:
        """§4 重启对账: 不假装无损续跑——running 任务标 interrupted_by_restart 并通知。
        带 owner/fence CAS。"""
        return self._transition_terminal_cas(
            run_id, "interrupted_by_restart", error=detail, expected_status="running",
            expected_owner=expected_owner, expected_fence=expected_fence,
        )

    # ── 事件表（C5/R-2-6：probe_ok/probe_fail/redispatched/abandoned 等）──

    def add_event(self, run_id: str, event_type: str, payload: dict | None = None) -> None:
        import json as _json
        with self._conn() as c:
            c.execute(
                "INSERT INTO task_events(run_id, event_type, payload, created_at) "
                "VALUES(?, ?, ?, ?)",
                (run_id, event_type,
                 _json.dumps(payload, ensure_ascii=False) if payload else None,
                 _now_iso()),
            )

    def list_events(
        self, *, run_id: str | None = None, event_type: str | None = None,
        since: str | None = None, limit: int = 500,
    ) -> list[dict]:
        """C5/AC-2-4: 事件查询（按 run/类型/时间过滤，旧→新）。payload 解析回 dict。"""
        import json as _json
        sql = "SELECT * FROM task_events WHERE 1=1"
        args: list[Any] = []
        if run_id is not None:
            sql += " AND run_id=?"; args.append(run_id)
        if event_type is not None:
            sql += " AND event_type=?"; args.append(event_type)
        if since is not None:
            sql += " AND created_at>=?"; args.append(since)
        sql += " ORDER BY id ASC LIMIT ?"; args.append(limit)
        with self._conn() as c:
            rows = c.execute(sql, args).fetchall()
        out = []
        for r in rows:
            payload = None
            if r["payload"]:
                try:
                    payload = _json.loads(r["payload"])
                except (TypeError, ValueError):
                    payload = None
            out.append({
                "id": r["id"], "run_id": r["run_id"], "event_type": r["event_type"],
                "payload": payload, "created_at": r["created_at"],
            })
        return out

    def find_session(self, *, backend: str, conversation_id: str | None = None,
                     workdir: str | None = None) -> str | None:
        """[P1-1] 双键查上次 session_id：conversation_id 显式优先，否则 workdir。

        [USER-PATCH: cc-sdk-explicit-session-no-workdir-fallback-20260707]
        显式传 conversation_id 时，如果没有命中映射，必须返回 None，不能再用
        workdir 兜底。否则“用户指定 A 会话”会被同项目目录的旧会话 B 污染。
        """
        with self._conn() as c:
            if conversation_id:
                row = c.execute(
                    "SELECT session_id FROM sessions WHERE backend=? AND conversation_id=? "
                    "ORDER BY updated_at DESC LIMIT 1",
                    (backend, conversation_id),
                ).fetchone()
                if row:
                    return row[0]
                return None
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
        now = _now_iso()
        with self._conn() as c:
            c.execute(
                "INSERT INTO sessions(conversation_id, workdir, backend, session_id, updated_at) "
                "VALUES(?, ?, ?, ?, ?) "
                "ON CONFLICT(backend, conversation_id, workdir) DO UPDATE SET "
                "session_id=excluded.session_id, updated_at=excluded.updated_at",
                (cid, wd, backend, session_id, now),
            )
        # [USER-PATCH: ops-pg-dual-write-20260805] PG 镜像
        self._pg_execute(
            "INSERT INTO agent_sessions(conversation_id, workdir, backend, session_id, updated_at) "
            "VALUES(%s, %s, %s, %s, %s) "
            "ON CONFLICT(backend, conversation_id, workdir) DO UPDATE SET "
            "session_id=excluded.session_id, updated_at=excluded.updated_at",
            (cid, wd, backend, session_id, now),
            context=f"save_session backend={backend} session={session_id}",  # [USER-PATCH: codex-review-d234-20260820]
        )


def _row_to_record(row: sqlite3.Row) -> TaskRecord:
    # [USER-PATCH: codex-review-d234-20260820] D-③ 读回追溯三列（旧记录 NULL → None）
    import json as _json

    def _load_json(raw, default):
        if raw is None or raw == "":
            return default
        try:
            return _json.loads(raw)
        except (TypeError, ValueError):
            return default

    def _col(name: str) -> Any:
        # [USER-PATCH: cc-reliability-v2-20260821] 批次2 keys() 防御读新列（与
        # outcome 同模式：幂等迁移保证列必在，防御仅兜底极端场景）。
        return row[name] if name in row.keys() else None

    return TaskRecord(
        run_id=row["run_id"], backend=row["backend"], task=row["task"],
        status=row["status"], workdir=row["workdir"], pid=row["pid"],
        pid_starttime=_col("pid_starttime"),
        exit_code=row["exit_code"], cost_usd=row["cost_usd"],
        input_tokens=row["input_tokens"] or 0,
        output_tokens=row["output_tokens"] or 0,
        cache_read_tokens=row["cache_read_tokens"] or 0,
        num_turns=row["num_turns"], error=row["error"],
        cc_debug_log_path=row["cc_debug_log_path"],
        created_at=row["created_at"], started_at=row["started_at"],
        finished_at=row["finished_at"],
        requirement_refs=_load_json(row["requirement_refs"], None),
        project_canonical=row["project_canonical"],
        trace_context=_load_json(row["trace_context"], None),
        # [USER-PATCH: cc-reliability-v2-20260821] B2 读回 outcome 两列。__init__
        # 的幂等迁移保证列必在；keys() 防御仅兜底极端场景（外部并发降级表结构）。
        outcome=row["outcome"] if "outcome" in row.keys() else None,
        outcome_reason=row["outcome_reason"] if "outcome_reason" in row.keys() else None,
        # [USER-PATCH: cc-reliability-v2-20260821] 批次2 读回预检/观测/重派列
        precheck_result=_load_json(_col("precheck_result"), None),
        last_event_at=_col("last_event_at"),
        last_progress_at=_col("last_progress_at"),
        phase=_col("phase"),
        next_retry_at=_col("next_retry_at"),
        retry_provider=_col("retry_provider"),
        next_probe_at=_col("next_probe_at"),
        # [USER-PATCH: cc-reliability-v2-20260821] 批次3 §4 租约/F7 列
        attempt_id=_col("attempt_id"),
        logical_task_id=_col("logical_task_id"),
        owner_instance_id=_col("owner_instance_id"),
        lease_expires_at=_col("lease_expires_at"),
        attempt_started_at=_col("attempt_started_at"),
        fencing_token=int(_col("fencing_token") or 0),
    )
