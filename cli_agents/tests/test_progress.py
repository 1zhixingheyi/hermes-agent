"""[USER-PATCH: cc-reliability-v2-20260821] 批次2 §3 观测测试（B1-B4）+ 旧库幂等迁移。

声明：全部用临时 sqlite + 注水时间戳（不依赖真实等待 600s）；告警钩子/取消
动作用注入的回调记录，不接真实飞书。
"""

import os
import sqlite3
import tempfile
from datetime import timedelta

import pytest

from cli_agents.progress import (
    PHASE_BACKOFF,
    PHASE_STALLED_RECOVERING,
    PHASE_STALLED_SUSPECTED,
    PHASE_WAITING_PROVIDER,
    StallMonitor,
    fmt_ts,
    parse_ts,
    utc_now,
)
from cli_agents.repository import TaskRepository


@pytest.fixture()
def repo():
    d = tempfile.mkdtemp()
    return TaskRepository(os.path.join(d, "t.db"))


def _insert_running(repo, run_id="cc-x-1", **cols):
    repo.insert(run_id=run_id, task="t", backend="claude_code", workdir="/w")
    repo.update_status(run_id, "running")
    if cols:
        repo.update_progress(run_id, **cols)
    return repo.get(run_id)


# ── parse_ts：显式 offset / Z / naive UTC 统一转 UTC ─────────

def test_parse_ts_z_suffix_is_utc():
    from datetime import timezone
    dt = parse_ts("2026-08-22T10:00:00Z")
    assert dt is not None
    assert dt.tzinfo is not None
    assert dt.hour == 10 and dt.tzinfo.utcoffset(dt).total_seconds() == 0


def test_parse_ts_naive_is_treated_as_utc():
    from datetime import timezone
    dt = parse_ts("2026-08-22 10:00:00")
    assert dt is not None
    assert dt.hour == 10
    assert dt.tzinfo is not None
    assert dt.tzinfo.utcoffset(dt).total_seconds() == 0


def test_parse_ts_explicit_offset_converts_to_utc():
    """+08:00 的 10:00 必须换算为 02:00 UTC（不能贴 UTC 标签保留墙钟）。"""
    from datetime import timezone
    dt = parse_ts("2026-08-22 10:00:00+08:00")
    assert dt is not None
    assert dt.hour == 2  # 10:00+08:00 → 02:00 UTC
    assert dt.tzinfo is not None
    assert dt.tzinfo.utcoffset(dt).total_seconds() == 0


def test_parse_ts_iso_t_with_offset():
    dt = parse_ts("2026-08-22T23:30:00-05:00")
    assert dt is not None
    # 23:30 -05:00 → 次日 04:30 UTC
    assert dt.hour == 4 and dt.minute == 30


def test_parse_ts_invalid_returns_none():
    assert parse_ts(None) is None
    assert parse_ts("") is None
    assert parse_ts("   ") is None
    assert parse_ts("not-a-time") is None


# ── 验收2: 旧库升级幂等迁移（批次1 outcome 模式延续） ────────

_OLD_SCHEMA = """
CREATE TABLE tasks (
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
    finished_at TEXT,
    requirement_refs TEXT,
    project_canonical TEXT,
    trace_context TEXT,
    outcome TEXT,
    outcome_reason TEXT
);
"""


def test_old_db_upgraded_idempotently():
    """旧库（无批次2 七列、无 task_events 表）→ 打开即补齐；重复打开无副作用；
    旧行可读、新字段为 NULL。"""
    d = tempfile.mkdtemp()
    db = os.path.join(d, "old.db")
    with sqlite3.connect(db) as c:
        c.executescript(_OLD_SCHEMA)
        c.execute(
            "INSERT INTO tasks(run_id, backend, task, status, created_at, outcome) "
            "VALUES('old-1', 'claude_code', 'legacy', 'done', '2026-08-01 00:00:00', 'success')",
        )
    # 第一次打开：幂等补列 + 建事件表
    repo = TaskRepository(db)
    rec = repo.get("old-1")
    assert rec is not None and rec.outcome == "success"  # 批次1 字段不破坏
    assert rec.precheck_result is None and rec.phase is None  # 新列默认 NULL
    assert rec.last_event_at is None and rec.retry_provider is None
    repo.add_event("old-1", "probe_ok", {"provider": "p"})
    assert len(repo.list_events(run_id="old-1")) == 1
    # 第二次打开：再跑迁移无副作用（列已存在、事件不丢）
    repo2 = TaskRepository(db)
    rec2 = repo2.get("old-1")
    assert rec2.outcome == "success"
    assert len(repo2.list_events(run_id="old-1")) == 1
    cols = {r[1] for r in sqlite3.connect(db).execute("PRAGMA table_info(tasks)")}
    assert {"precheck_result", "last_event_at", "last_progress_at", "phase",
            "next_retry_at", "retry_provider", "next_probe_at"} <= cols


# ── B1: 观测列写入 ─────────────────────────────────────────

def test_progress_tracker_updates_columns(repo):
    from cli_agents.progress import ProgressTracker
    rid = "cc-x-2"
    _insert_running(repo, run_id=rid)
    t = ProgressTracker(repo, rid)
    t.on_start()
    rec = repo.get(rid)
    assert rec.phase == PHASE_WAITING_PROVIDER and rec.last_event_at
    t.on_event({"phase": "thinking"})
    rec = repo.get(rid)
    assert rec.phase == "thinking" and rec.last_progress_at == rec.last_event_at
    t.on_event({"phase": "tool_running"})
    assert repo.get(rid).phase == "tool_running"
    t.on_finish("done")
    rec = repo.get(rid)
    assert rec.phase == "done"


def test_backoff_records_next_retry_at(repo):
    """B2: 429 退避显式记 next_retry_at。"""
    from cli_agents.progress import ProgressTracker
    rid = "cc-x-3"
    _insert_running(repo, run_id=rid)
    t = ProgressTracker(repo, rid)
    t.on_start()
    t.on_backoff(fmt_ts(utc_now() + timedelta(seconds=90)))
    rec = repo.get(rid)
    assert rec.phase == "rate_limited" and rec.next_retry_at
    assert parse_ts(rec.next_retry_at) > utc_now() - timedelta(seconds=1)


# ── B2/B3: stalled 判定——只告警不取消 ──────────────────────

def _monitor(repo, alerts, cancels, **kw):
    return StallMonitor(
        repo, stall_threshold_s=600, scan_interval_s=0.05,
        notify_fn=alerts.append, cancel_fn=cancels.append, **kw,
    )


def test_stall_marks_suspected_alerts_but_never_cancels(repo):
    """验收3: 模拟 600s 无进展（时间注水）→ stalled_suspected + 告警钩子触发，
    任务未被取消（status 仍 running）。"""
    alerts, cancels = [], []
    _insert_running(repo, run_id="cc-x-4",
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=700)))
    m = _monitor(repo, alerts, cancels)
    stalled, _ = m.scan_once()
    assert stalled == 1
    rec = repo.get("cc-x-4")
    assert rec.phase == PHASE_STALLED_SUSPECTED
    assert rec.status == "running"  # B3: 观测模式，不自动取消
    assert cancels == []            # B4: auto_cancel 默认 OFF
    assert len(alerts) == 1 and "stalled_suspected" in alerts[0]
    evts = repo.list_events(run_id="cc-x-4", event_type="stalled_suspected")
    assert len(evts) == 1 and evts[0]["payload"]["silent_s"] >= 600


def test_stall_no_duplicate_alerts_on_rescan(repo):
    """防风暴：已标 stalled 的任务重复扫描不重复告警。"""
    alerts, cancels = [], []
    _insert_running(repo, run_id="cc-x-5",
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=900)))
    m = _monitor(repo, alerts, cancels)
    m.scan_once(); m.scan_once(); m.scan_once()
    assert len(alerts) == 1
    assert len(repo.list_events(event_type="stalled_suspected")) == 1


def test_backoff_window_blocks_stall_judgment(repo):
    """B2: next_retry_at 未到期（429 退避中）→ 静默再久也不触发无进展判定。"""
    alerts, cancels = [], []
    _insert_running(
        repo, run_id="cc-x-6",
        last_event_at=fmt_ts(utc_now() - timedelta(seconds=5000)),
        next_retry_at=fmt_ts(utc_now() + timedelta(seconds=120)),
    )
    m = _monitor(repo, alerts, cancels)
    stalled, _ = m.scan_once()
    assert stalled == 0 and alerts == []
    assert repo.get("cc-x-6").phase == PHASE_BACKOFF  # 显式 backoff 态
    assert repo.get("cc-x-6").status == "running"


def test_backoff_expired_allows_stall(repo):
    """退避截止已过 + 仍静默 → 恢复无进展判定。"""
    alerts, cancels = [], []
    _insert_running(
        repo, run_id="cc-x-7",
        last_event_at=fmt_ts(utc_now() - timedelta(seconds=800)),
        next_retry_at=fmt_ts(utc_now() - timedelta(seconds=5)),
    )
    m = _monitor(repo, alerts, cancels)
    stalled, _ = m.scan_once()
    assert stalled == 1 and repo.get("cc-x-7").phase == PHASE_STALLED_SUSPECTED


def test_active_task_not_stalled(repo):
    alerts, cancels = [], []
    # 静默 300s（< 阈值 600s，> 阈值/3）→ 不判停滞，标信息态 waiting_provider
    _insert_running(repo, run_id="cc-x-8",
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=300)))
    m = _monitor(repo, alerts, cancels)
    stalled, _ = m.scan_once()
    assert stalled == 0 and alerts == []
    assert repo.get("cc-x-8").phase == PHASE_WAITING_PROVIDER
    assert repo.get("cc-x-8").status == "running"


def test_auto_cancel_branch_calls_cancel_fn(repo):
    """B4 + [USER-PATCH: cc-backend-followup-20260830] 需求B +
    [USER-PATCH: ccsdk-a1fix-20260830] G2/G3：auto_cancel 显式开启 → 两阶段
    恢复——首次 stall（700s 静默 > 阈值 600s）只标 stalled_suspected 不调
    钩子；经独立宽限窗（默认 300s）后仍静默（1000s+）且**防抖通过**（连续
    2 个扫描周期、间隔 ≥ grace/2=150s）才调 cancel_fn。事件四态：requested
    → sent（本用例 cancel_fn 返回 None=旧协议，未抛异常视为 sent）；旧
    stall_recovery_triggered 已移除（假成功源头）。"""
    alerts, cancels = [], []

    class _Clock:
        def __init__(self):
            self.t = utc_now()

        def __call__(self):
            return self.t

        def advance(self, s):
            self.t += timedelta(seconds=s)

    clock = _Clock()
    _insert_running(repo, run_id="cc-x-9",
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=700)))
    m = _monitor(repo, alerts, cancels, auto_cancel=True, now_fn=clock)
    m.scan_once()  # 阶段一：只标记 + 告警
    assert cancels == []
    assert repo.get("cc-x-9").phase == PHASE_STALLED_SUSPECTED

    repo.update_progress("cc-x-9",
                         last_event_at=fmt_ts(utc_now() - timedelta(seconds=1000)))
    m.scan_once()  # 静默 1000s >= 600+300 → G3 防抖第 1 周期（仅 arm）
    assert cancels == []
    assert repo.get("cc-x-9").phase == PHASE_STALLED_SUSPECTED
    clock.advance(150)  # 防抖间隔 ≥ grace/2 = 150s
    m.scan_once()  # 防抖通过 → 阶段二触发
    assert cancels == ["cc-x-9"]
    assert repo.get("cc-x-9").phase == PHASE_STALLED_RECOVERING
    # 四态事件：requested + sent（cancel_fn=None 返回，未抛异常 → sent）
    evts = repo.list_events(run_id="cc-x-9", event_type="stall_recovery_requested")
    assert len(evts) == 1
    evts = repo.list_events(run_id="cc-x-9", event_type="stall_recovery_sent")
    assert len(evts) == 1
    # 旧 triggered 事件（假成功）不得再产生
    evts = repo.list_events(run_id="cc-x-9", event_type="stall_recovery_triggered")
    assert evts == []

    # 每 run 至多一次：再扫描（静默更久）不重复调钩子
    repo.update_progress("cc-x-9",
                         last_event_at=fmt_ts(utc_now() - timedelta(seconds=2000)))
    clock.advance(150)
    m.scan_once()
    assert cancels == ["cc-x-9"]


def test_stall_recovers_on_new_event(repo):
    """停滞后新事件到达 → phase 恢复实际阶段；再次停滞可再次告警。"""
    from cli_agents.progress import ProgressTracker
    alerts, cancels = [], []
    rid = "cc-x-10"
    _insert_running(repo, run_id=rid,
                    last_event_at=fmt_ts(utc_now() - timedelta(seconds=700)))
    m = _monitor(repo, alerts, cancels)
    m.scan_once()
    assert repo.get(rid).phase == PHASE_STALLED_SUSPECTED
    ProgressTracker(repo, rid).on_event({"phase": "thinking"})
    assert repo.get(rid).phase == "thinking"
    # 再注水 700s 静默 → 第二次告警（新一轮停滞）
    repo.update_progress(rid, last_event_at=fmt_ts(utc_now() - timedelta(seconds=700)))
    m.scan_once()
    assert len(alerts) == 2


def test_daemon_start_stop_roundtrip(repo):
    m = StallMonitor(repo, stall_threshold_s=600, scan_interval_s=0.05)
    m.start(); m.start()  # 幂等
    assert m._thread is not None and m._thread.is_alive()
    m.stop()
    assert m._thread is None
