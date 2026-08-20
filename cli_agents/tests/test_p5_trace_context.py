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


# ── _derive_project_canonical ───────────────────────────────

def test_canonical_mine_project():
    import tools.cc_agent_tool as t
    assert t._derive_project_canonical("/home/liuyan/projects_wsl/mine/task-system") == "task-system"
    assert t._derive_project_canonical("/home/liuyan/projects_wsl/mine/task-system/sub") == "task-system"


def test_canonical_hermes_dir():
    import tools.cc_agent_tool as t
    assert t._derive_project_canonical("/home/liuyan/.hermes/hermes-agent") == "infra-hermes"
    assert t._derive_project_canonical("/home/liuyan/.hermes") == "infra-hermes"


def test_canonical_agent_dir():
    import tools.cc_agent_tool as t
    assert t._derive_project_canonical("/home/liuyan/agent/dashboard") == "dashboard"


def test_canonical_unknown_returns_none():
    import tools.cc_agent_tool as t
    assert t._derive_project_canonical("/tmp/whatever") is None
    assert t._derive_project_canonical(None) is None
    assert t._derive_project_canonical("") is None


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


# ── handler 组装与透传 ───────────────────────────────────────

def _patch_handler_env(monkeypatch, fake_ex):
    import tools.cc_agent_tool as t
    monkeypatch.setattr(t, "_get_executor", lambda backend=None, workdir=None, conversation_id=None: fake_ex)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_code"))
    monkeypatch.setattr(t, "_backend_registry", MagicMock())


def test_handler_builds_trace_context_and_passes_through(monkeypatch):
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    fake_ex.execute.return_value = SpawnOutput(run_id="r1", exit_code=0, stdout="ok", artifacts=[])
    _patch_handler_env(monkeypatch, fake_ex)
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


def test_handler_rejects_unknown_requirement_ref(monkeypatch, tmp_path):
    """P8：requirement_refs 不存在于索引 → 拒绝派发，不调 executor。"""
    import tools.cc_agent_tool as t
    fake_ex = MagicMock()
    _patch_handler_env(monkeypatch, fake_ex)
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
                        lambda sql, args=(): captured.append((sql, args)))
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
                        lambda sql, args=(): captured.append((sql, args)))
    repo.insert(run_id="run-y", task="t", backend="claude_sdk", workdir="/tmp/x")
    _, args = captured[0]
    assert args[5] == [] and args[6] is None and json.loads(args[7]) == {}
