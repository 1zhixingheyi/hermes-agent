"""[USER-PATCH: p5-trace-context-20260819] P2-6/P8(CC 派发侧) 测试。

SCHEMA-20260819-001 §4：cc_agent_task 派发时自动组装 trace_context 写入
PG agent_tasks 新列；requirement_refs 必须存在于 requirement_index.json。
"""

import json
from unittest.mock import MagicMock, patch

import pytest

from cli_agents.base import SpawnOutput


@pytest.fixture(autouse=True)
def _reset_module_state():
    """每个测试前重置 cc_agent_tool 的模块级 infra 缓存（同 test_cc_agent_tool.py）。"""
    import tools.cc_agent_tool as t
    saved = (t._config, t._repo, t._guard, t._trace, t._backend_registry, dict(t._executors))
    t._config = t._repo = t._guard = t._trace = t._backend_registry = None
    t._executors.clear()
    yield
    (t._config, t._repo, t._guard, t._trace, t._backend_registry, t._executors) = (
        saved[0], saved[1], saved[2], saved[3], saved[4], dict(saved[5])
    )


# ── _derive_project_canonical（D-④ 注册表优先，未命中写 NULL 不猜测） ──


def _write_registry(monkeypatch, tmp_path, projects: dict) -> None:
    """把 tmp 注册表 patch 到模块常量（测试自包含，不依赖真实注册表内容）。"""
    import json
    import tools.cc_agent_tool as t
    reg = tmp_path / "project_registry.json"
    reg.write_text(json.dumps({"projects": projects}), encoding="utf-8")
    monkeypatch.setattr(t, "_PROJECT_REGISTRY", reg)


def test_canonical_registry_hit_and_subpath(monkeypatch, tmp_path):
    import tools.cc_agent_tool as t
    _write_registry(monkeypatch, tmp_path, {
        "task-system": "/home/liuyan/projects_wsl/mine/task-system",
    })
    assert t._derive_project_canonical("/home/liuyan/projects_wsl/mine/task-system") == "task-system"
    assert t._derive_project_canonical("/home/liuyan/projects_wsl/mine/task-system/sub/deep") == "task-system"
    assert t._derive_project_canonical("/home/liuyan/projects_wsl/mine/task-system/") == "task-system"  # 尾斜杠归一


def test_canonical_registry_miss_writes_null(monkeypatch, tmp_path):
    """D-④：未命中注册表写 NULL 不猜测（旧启发式已废弃）——.hermes / /agent/
    /tmp 路径在注册表无条目时一律 None。"""
    import tools.cc_agent_tool as t
    _write_registry(monkeypatch, tmp_path, {
        "task-system": "/home/liuyan/projects_wsl/mine/task-system",
    })
    assert t._derive_project_canonical("/home/liuyan/.hermes/hermes-agent") is None
    assert t._derive_project_canonical("/home/liuyan/agent/dashboard") is None
    assert t._derive_project_canonical("/tmp/whatever") is None
    # 前缀相似但非子路径：task-system-2 不是 task-system 的子路径
    assert t._derive_project_canonical("/home/liuyan/projects_wsl/mine/task-system-2") is None
    assert t._derive_project_canonical(None) is None
    assert t._derive_project_canonical("") is None


def test_canonical_registry_missing_file_fails_open(monkeypatch, tmp_path, caplog):
    """注册表文件不存在 → fail-open 返回 None（不抛、不猜测）+ warning 留痕。"""
    import logging
    import tools.cc_agent_tool as t
    monkeypatch.setattr(t, "_PROJECT_REGISTRY", tmp_path / "nope.json")
    with caplog.at_level(logging.WARNING, logger="tools.cc_agent_tool"):
        assert t._derive_project_canonical("/any/path") is None
    assert any("project_registry" in r.getMessage() for r in caplog.records)


def test_real_project_registry_file_shipped():
    """D-④：注册表文件随仓库提交在 cli_agents/ 下，且结构可解析（含 projects）。"""
    import json
    from pathlib import Path
    import tools.cc_agent_tool as t
    reg = Path(t._PROJECT_REGISTRY)
    assert reg.exists(), f"注册表缺失: {reg}"
    data = json.loads(reg.read_text(encoding="utf-8"))
    assert isinstance(data.get("projects"), dict) and data["projects"]
    # 注册表里每个路径值是字符串
    assert all(isinstance(v, str) for v in data["projects"].values())


# ── _validate_requirement_refs（P8 拦截） ─────────────────────

def test_validate_refs_rejects_unknown_id(monkeypatch, tmp_path):
    import tools.cc_agent_tool as t
    idx = tmp_path / "requirement_index.json"
    idx.write_text(json.dumps({"requirements": [{"requirement_id": "R-20260724-003"}]}), encoding="utf-8")
    monkeypatch.setattr(t, "_REQUIREMENT_INDEX", str(idx))
    assert t._validate_requirement_refs(["R-20260724-003"]) is None
    err = t._validate_requirement_refs(["R-99999999-001"])
    assert err is not None and "R-99999999-001" in err


def test_validate_refs_degrades_when_index_missing(monkeypatch):
    """索引文件不可读 → 降级放行（None），不阻塞派发。"""
    import tools.cc_agent_tool as t
    monkeypatch.setattr(t, "_REQUIREMENT_INDEX", "/nonexistent/requirement_index.json")
    assert t._validate_requirement_refs(["R-99999999-001"]) is None


# ── _extract_trace_ids（D-② 自动提取：正则正向/负向） ─────────


def test_extract_trace_ids_positive():
    """正向：格式完全匹配的 R-/D-/N-YYYYMMDD-NNN 全提取，去重保序，
    中文字符紧邻 ID（非 ASCII 词字符 → 仍构成词边界）也能提取。"""
    import tools.cc_agent_tool as t
    text = (
        "实现规约R-20260820-001，由 D-20260819-002 触发；"
        "关联 N-20260710-003。重复出现 R-20260820-001 只保留一次。"
        "多个 D：D-20260819-002 与 D-20260101-999。"
    )
    got = t._extract_trace_ids(text)
    assert got["R"] == ["R-20260820-001"]
    assert got["D"] == ["D-20260819-002", "D-20260101-999"]
    assert got["N"] == ["N-20260710-003"]


def test_extract_trace_ids_negative_format_mismatches():
    """负向（D-② 验收①）：格式不完全匹配的一律不提取。"""
    import tools.cc_agent_tool as t
    text = (
        "R-20260820-01 "          # 序号 2 位
        "R-20260820-0001 "        # 序号 4 位
        "XR-20260820-001 "        # 前缀粘连（XR- 不是 R-）
        "R-2026082-001 "          # 日期 7 位
        "R-202608200-001 "        # 日期 9 位
        "r-20260820-001 "         # 小写前缀
        "D-20260820-1 "           # D 序号 1 位
        "N-20260820-0011 "        # N 序号 4 位
        "R_20260820_001 "         # 下划线分隔
        "R-20260820-001abc "      # 尾部粘连字母
        "R-abcdefgh-001 "         # 日期非数字
        "REQ-20260820-001 "       # 多字母前缀
        "no ids here at all"
    )
    got = t._extract_trace_ids(text)
    assert got == {"R": [], "D": [], "N": []}, got


def test_extract_trace_ids_empty_and_none_safe():
    import tools.cc_agent_tool as t
    assert t._extract_trace_ids("") == {"R": [], "D": [], "N": []}
    assert t._extract_trace_ids(None) == {"R": [], "D": [], "N": []}


# ── _build_trace_context 自动提取（D-②：显式优先，缺省提取） ──


def _write_requirement_index(monkeypatch, tmp_path, ids):
    """写 tmp requirement 索引并 patch 到模块常量。"""
    idx = tmp_path / "requirement_index.json"
    idx.write_text(json.dumps({"requirements": [{"requirement_id": i} for i in ids]}), encoding="utf-8")
    import tools.cc_agent_tool as t
    monkeypatch.setattr(t, "_REQUIREMENT_INDEX", str(idx))
    return idx


def test_build_trace_context_auto_extracts_when_not_explicit(monkeypatch, tmp_path):
    """未显式传 *_refs → 从 task 文本自动提取三类 ID。
    提取的 R-ID 经索引软过滤（在索引中 → 保留）。"""
    import tools.cc_agent_tool as t
    _write_registry(monkeypatch, tmp_path, {"task-system": "/p/task-system"})
    _write_requirement_index(monkeypatch, tmp_path, ["R-20260820-001"])
    req, canonical, ctx = t._build_trace_context(
        {"task": "实现 R-20260820-001，由 D-20260819-001 触发，关联 N-20260710-001"},
        "/p/task-system",
    )
    assert req == ["R-20260820-001"]
    assert canonical == "task-system"
    assert ctx["requirement_refs"] == ["R-20260820-001"]
    assert ctx["decision_refs"] == ["D-20260819-001"]
    assert ctx["need_refs"] == ["N-20260710-001"]


def test_build_trace_context_explicit_takes_precedence(monkeypatch, tmp_path):
    """显式传参优先：requirement 用显式值（不从文本合并）；未显式传的
    decision/need 仍从文本提取。"""
    import tools.cc_agent_tool as t
    _write_registry(monkeypatch, tmp_path, {})
    _write_requirement_index(monkeypatch, tmp_path, ["R-20260820-099"])
    req, _, ctx = t._build_trace_context(
        {
            "task": "文本里有 R-20260820-001 和 D-20260819-001",
            "requirement_refs": ["R-20260820-099"],
        },
        None,
    )
    assert req == ["R-20260820-099"]
    assert ctx["requirement_refs"] == ["R-20260820-099"]
    assert ctx["decision_refs"] == ["D-20260819-001"]  # 未显式传 → 提取


def test_build_trace_context_drops_extracted_unknown_requirements(monkeypatch, tmp_path, caplog):
    """自动提取的 R-ID 不在索引 → 剔除 + warning 留痕（软过滤，不拒绝派发）；
    显式传的不存在才会被 _validate_requirement_refs 硬拒绝。"""
    import logging
    import tools.cc_agent_tool as t
    _write_registry(monkeypatch, tmp_path, {})
    _write_requirement_index(monkeypatch, tmp_path, ["R-20260820-001"])
    with caplog.at_level(logging.WARNING, logger="tools.cc_agent_tool"):
        req, _, ctx = t._build_trace_context(
            {"task": "文本提到 R-99999999-001 和 R-20260820-001"}, None,
        )
    assert req == ["R-20260820-001"]  # 未知的剔除，已知保留
    assert ctx["requirement_refs"] == ["R-20260820-001"]
    assert any("R-99999999-001" in r.getMessage() and "剔除" in r.getMessage()
               for r in caplog.records)


def test_build_trace_context_no_ids_no_extraction(monkeypatch, tmp_path):
    """task 文本无任何格式匹配 ID → 三字段空列表（不猜测）。"""
    import tools.cc_agent_tool as t
    _write_registry(monkeypatch, tmp_path, {})
    _write_requirement_index(monkeypatch, tmp_path, [])
    req, canonical, ctx = t._build_trace_context({"task": "普通任务描述，没有 ID"}, "/unregistered")
    assert req == [] and ctx["decision_refs"] == [] and ctx["need_refs"] == []
    assert canonical is None  # 注册表未命中 → NULL


# ── fail-open 留痕（D-② 验收③：不静默） ────────────────────


def test_fail_open_index_unreadable_logs_warning(monkeypatch, caplog):
    """索引不可读 → 放行（None）但必须留 WARNING 日志（不静默跳过校验）。"""
    import logging
    import tools.cc_agent_tool as t
    monkeypatch.setattr(t, "_REQUIREMENT_INDEX", "/nonexistent/requirement_index.json")
    with caplog.at_level(logging.WARNING, logger="tools.cc_agent_tool"):
        assert t._validate_requirement_refs(["R-20260819-001"]) is None
        known = t._load_requirement_known()
    assert known is None
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert any("不可读" in r.getMessage() and "fail-open" in r.getMessage()
               for r in warnings), [r.getMessage() for r in warnings]


# ── handler 组装与透传 ───────────────────────────────────────

def _patch_handler_env(monkeypatch, fake_ex, tmp_path):
    import tools.cc_agent_tool as t
    monkeypatch.setattr(t, "_get_executor", lambda backend=None, workdir=None, conversation_id=None: fake_ex)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_code"))
    monkeypatch.setattr(t, "_backend_registry", MagicMock())
    _write_registry(monkeypatch, tmp_path, {"task-system": "/home/liuyan/projects_wsl/mine/task-system"})


def test_handler_builds_trace_context_and_passes_through(monkeypatch, tmp_path):
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    fake_ex.execute.return_value = SpawnOutput(run_id="r1", exit_code=0, stdout="ok", artifacts=[])
    _patch_handler_env(monkeypatch, fake_ex, tmp_path)
    idx_patch = patch.object(t, "_REQUIREMENT_INDEX", "/nonexistent/idx.json")  # 降级放行路径
    with idx_patch:
        raw = t._handle_cc_agent_task({
            "task": "hi", "background": False,
            "workdir": "/home/liuyan/projects_wsl/mine/task-system",
            "decision_refs": ["D-20260819-001"], "need_refs": ["N-20260710-001"],
        })
    assert json.loads(raw).get("error") is None
    _, kwargs = fake_ex.execute.call_args
    assert kwargs["project_canonical"] == "task-system"
    assert kwargs["trace_context"]["decision_refs"] == ["D-20260819-001"]
    assert kwargs["trace_context"]["need_refs"] == ["N-20260710-001"]
    assert kwargs["trace_context"]["dispatched_by"] == "hermes"
    assert "dispatched_at" in kwargs["trace_context"]


def test_handler_auto_extracts_from_task_text_end_to_end(monkeypatch, tmp_path):
    """D-② 端到端：不传任何 *_refs，task 文本含三类 ID → trace_context 自动填充，
    且提取的 R-ID 通过硬校验（在索引中）不阻塞派发。"""
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    fake_ex.execute.return_value = SpawnOutput(run_id="r2", exit_code=0, stdout="ok", artifacts=[])
    _patch_handler_env(monkeypatch, fake_ex, tmp_path)
    _write_requirement_index(monkeypatch, tmp_path, ["R-20260820-001"])
    raw = t._handle_cc_agent_task({
        "task": "实现 R-20260820-001；由 D-20260819-001 触发，关联 N-20260710-001",
        "background": False,
        "workdir": "/home/liuyan/projects_wsl/mine/task-system",
    })
    assert json.loads(raw).get("error") is None
    _, kwargs = fake_ex.execute.call_args
    assert kwargs["requirement_refs"] == ["R-20260820-001"]
    assert kwargs["project_canonical"] == "task-system"
    assert kwargs["trace_context"]["decision_refs"] == ["D-20260819-001"]
    assert kwargs["trace_context"]["need_refs"] == ["N-20260710-001"]


def test_handler_extracted_unknown_requirement_does_not_block(monkeypatch, tmp_path, caplog):
    """D-② 软过滤语义：文本提到索引外的 R-ID → 剔除后放行派发（不拒绝）；
    对比显式传同一 ID 会被硬拒绝（test_handler_rejects_unknown_requirement_ref）。"""
    import logging
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    fake_ex.execute.return_value = SpawnOutput(run_id="r3", exit_code=0, stdout="ok", artifacts=[])
    _patch_handler_env(monkeypatch, fake_ex, tmp_path)
    _write_requirement_index(monkeypatch, tmp_path, [])
    with caplog.at_level(logging.WARNING, logger="tools.cc_agent_tool"):
        raw = t._handle_cc_agent_task({
            "task": "顺手看下 R-99999999-001 相关代码", "background": False,
        })
    assert json.loads(raw).get("error") is None  # 不拒绝
    _, kwargs = fake_ex.execute.call_args
    assert kwargs["requirement_refs"] == []      # 未知 R-ID 已剔除
    assert any("R-99999999-001" in r.getMessage() for r in caplog.records)


def test_handler_rejects_unknown_requirement_ref(monkeypatch, tmp_path):
    """P8：requirement_refs 不存在于索引 → 拒绝派发，不调 executor。"""
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    _patch_handler_env(monkeypatch, fake_ex, tmp_path)
    idx = tmp_path / "requirement_index.json"
    idx.write_text(json.dumps({"requirements": []}), encoding="utf-8")
    monkeypatch.setattr(t, "_REQUIREMENT_INDEX", str(idx))
    raw = t._handle_cc_agent_task({
        "task": "hi", "background": False,
        "requirement_refs": ["R-99999999-001"],
    })
    assert "error" in json.loads(raw)
    fake_ex.execute.assert_not_called()


# ── repository.insert PG 双写新列 ───────────────────────────

def test_repo_insert_writes_trace_columns_to_pg(tmp_path, monkeypatch):
    """insert 带 trace 参数 → PG INSERT 含三新列（捕获 SQL+参数验证）。"""
    from cli_agents.repository import TaskRepository
    repo = TaskRepository(tmp_path / "t.db")  # 不传 pg_dsn → _pg=None，需注入
    captured = []
    monkeypatch.setattr(repo, "_pg", "fake-dsn")
    monkeypatch.setattr(repo, "_pg_execute",
                        lambda sql, args=(), context="": captured.append((sql, args)))
    repo.insert(
        run_id="run-x", task="t", backend="claude_sdk",
        workdir="/home/liuyan/projects_wsl/mine/task-system",
        requirement_refs=["R-20260724-003"],
        project_canonical="task-system",
        trace_context={"requirement_refs": ["R-20260724-003"], "dispatched_by": "hermes"},
    )
    sql, args = captured[0]
    assert "requirement_refs" in sql and "project_canonical" in sql and "trace_context" in sql
    assert "%s::jsonb" in sql
    assert args[5] == ["R-20260724-003"]          # requirement_refs text[]
    assert args[6] == "task-system"               # project_canonical
    assert json.loads(args[7])["dispatched_by"] == "hermes"  # trace_context jsonb
    # SQLite 权威源照常有记录
    assert repo.get("run-x") is not None


def test_repo_insert_without_trace_defaults(tmp_path, monkeypatch):
    """不传 trace 参数 → PG 仍写入（空默认值），SQLite 正常。"""
    from cli_agents.repository import TaskRepository
    repo = TaskRepository(tmp_path / "t.db")
    captured = []
    monkeypatch.setattr(repo, "_pg", "fake-dsn")
    monkeypatch.setattr(repo, "_pg_execute",
                        lambda sql, args=(), context="": captured.append((sql, args)))
    repo.insert(run_id="run-y", task="t", backend="claude_sdk", workdir="/tmp/x")
    _, args = captured[0]
    assert args[5] == [] and args[6] is None and json.loads(args[7]) == {}


# ── D-③ SQLite 权威源三列（Codex 审查 D-③ 验收②） ───────────


def test_sqlite_trace_columns_exist_and_written(tmp_path):
    """新库：tasks 表含三列；insert 后三列真实写入且可读回（权威源保底）。"""
    import sqlite3
    from cli_agents.repository import TaskRepository
    db = tmp_path / "t.db"
    repo = TaskRepository(db)
    cols = {r[1] for r in sqlite3.connect(db).execute("PRAGMA table_info(tasks)")}
    assert {"requirement_refs", "project_canonical", "trace_context"} <= cols, cols

    repo.insert(
        run_id="run-sql", task="t", backend="claude_sdk", workdir="/p/task-system",
        requirement_refs=["R-20260820-001"], project_canonical="task-system",
        trace_context={"requirement_refs": ["R-20260820-001"], "dispatched_by": "hermes"},
    )
    # 直接查 SQLite（不经 repo 读回路径），验证权威源落值
    row = sqlite3.connect(db).execute(
        "SELECT requirement_refs, project_canonical, trace_context FROM tasks WHERE run_id='run-sql'"
    ).fetchone()
    assert json.loads(row[0]) == ["R-20260820-001"]
    assert row[1] == "task-system"
    assert json.loads(row[2])["dispatched_by"] == "hermes"
    # repo.get 读回 dataclass 字段
    rec = repo.get("run-sql")
    assert rec.requirement_refs == ["R-20260820-001"]
    assert rec.project_canonical == "task-system"
    assert rec.trace_context["dispatched_by"] == "hermes"


def test_sqlite_old_schema_idempotent_alter(tmp_path):
    """旧库（tasks 表无三列）→ TaskRepository 构造幂等 ALTER 补列；
    旧行读回三列为 None 不炸；重复构造无副作用。"""
    import sqlite3
    from cli_agents.repository import TaskRepository
    db = tmp_path / "old.db"
    old = sqlite3.connect(db)
    old.execute(
        "CREATE TABLE tasks (run_id TEXT PRIMARY KEY, backend TEXT NOT NULL, "
        "task TEXT NOT NULL, workdir TEXT, status TEXT NOT NULL, pid INTEGER, "
        "exit_code INTEGER, cost_usd REAL, input_tokens INTEGER DEFAULT 0, "
        "output_tokens INTEGER DEFAULT 0, cache_read_tokens INTEGER DEFAULT 0, "
        "num_turns INTEGER, error TEXT, cc_debug_log_path TEXT, "
        "created_at TEXT NOT NULL, started_at TEXT, finished_at TEXT)"
    )
    old.execute(
        "INSERT INTO tasks(run_id, backend, task, workdir, status, created_at) "
        "VALUES('old1', 'cc', 'x', '/w', 'done', '2026-01-01 00:00:00')"
    )
    old.commit()
    old.close()

    repo = TaskRepository(db)  # 构造时补列
    cols = {r[1] for r in sqlite3.connect(db).execute("PRAGMA table_info(tasks)")}
    assert {"requirement_refs", "project_canonical", "trace_context"} <= cols, cols
    rec_old = repo.get("old1")
    assert rec_old is not None
    assert rec_old.requirement_refs is None and rec_old.project_canonical is None
    assert rec_old.trace_context is None
    TaskRepository(db)  # 再次构造：幂等，不抛
    # 补列后新写入正常
    repo.insert(run_id="new1", task="t", backend="cc",
                requirement_refs=["R-20260820-002"])
    assert repo.get("new1").requirement_refs == ["R-20260820-002"]


def test_pg_failure_logs_warning_with_run_id(tmp_path, monkeypatch, caplog):
    """D-③ 验收：PG 配置了但连接失败 → 不阻塞（SQLite 已写）+ WARNING 日志
    含 run_id（不静默）。"""
    import logging
    from cli_agents.repository import TaskRepository
    repo = TaskRepository(tmp_path / "t.db")
    monkeypatch.setattr(repo, "_pg", "host=unreachable port=1 dbname=x")  # 已配置 PG
    monkeypatch.setattr(repo, "_pg_conn", lambda: None)                    # 连接失败
    with caplog.at_level(logging.WARNING, logger="cli_agents.repository"):
        repo.insert(
            run_id="run-pgfail", task="t", backend="claude_sdk",
            requirement_refs=["R-20260820-001"],
        )
    assert repo.get("run-pgfail") is not None  # SQLite 权威源保底
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any("run-pgfail" in m for m in warnings), warnings
    # update_status / update_result 同样留痕
    caplog.clear()
    repo.update_status("run-pgfail", "running", pid=1)
    repo.update_result("run-pgfail", exit_code=0)
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert sum("run-pgfail" in m for m in warnings) >= 2


def test_pg_not_configured_stays_silent(tmp_path, caplog):
    """未配置 PG（_pg=None）不算失败：静默跳过，无 warning（区分降级与未启用）。"""
    import logging
    from cli_agents.repository import TaskRepository
    repo = TaskRepository(tmp_path / "t.db")  # 不传 pg_dsn
    with caplog.at_level(logging.WARNING, logger="cli_agents.repository"):
        repo.insert(run_id="run-nopg", task="t", backend="claude_sdk")
    assert repo.get("run-nopg") is not None
    assert not [r for r in caplog.records if r.levelno == logging.WARNING]
