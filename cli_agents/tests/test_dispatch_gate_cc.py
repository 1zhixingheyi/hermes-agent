"""CC 派发入口门禁集成 + 交付模板注入修复测试（D-20260831-003 / R-20260831-001）。

Mock 声明（按任务规约逐项声明）：
- 唯一 Mock 是 Executor（MagicMock，沿用 test_cc_agent_tool.py 的既有约定）——
  门禁测的是 executor 启动**之前**的逻辑，executor 本身是重基础设施（PG/常驻
  后端），不在本测试的爆炸半径内。
- 派发单/注册表/requirement 索引/交付模板全部是**真实文件**（tmp_path 落盘 +
  环境变量注入路径），无任何 Mock 冒充文件系统。
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import yaml

from cli_agents.base import SpawnOutput
from cli_agents.dispatch_brief import (
    _SHA_LINE_RE,
    compute_brief_sha256,
)


@pytest.fixture(autouse=True)
def _reset_module_state():
    """每个测试前重置 cc_agent_tool 模块级 infra 缓存（同 test_cc_agent_tool.py）。"""
    import tools.cc_agent_tool as t
    saved = (t._config, t._repo, t._guard, t._trace, t._backend_registry, dict(t._executors))
    t._config = t._repo = t._guard = t._trace = t._backend_registry = None
    t._executors.clear()
    yield
    (t._config, t._repo, t._guard, t._trace, t._backend_registry, t._executors) = (
        saved[0], saved[1], saved[2], saved[3], saved[4], dict(saved[5])
    )


# ---------------------------------------------------------------------------
# 真实 fixture：项目注册表 + requirement 索引 + 派发单（env 注入路径）
# ---------------------------------------------------------------------------


@pytest.fixture
def real_env(tmp_path: Path, monkeypatch):
    """真实文件环境：注册表/索引/项目树落在 tmp_path，经 env 注入校验器。"""
    proj = tmp_path / "proj-agentops"
    tasks_dir = proj / ".taskmaster" / "tasks"
    tasks_dir.mkdir(parents=True)
    (tasks_dir / "tasks.json").write_text(
        json.dumps({"master": {"tasks": [{"id": "28", "title": "t", "status": "in-progress"}]}}),
        encoding="utf-8",
    )
    registry = tmp_path / "project_registry.json"
    registry.write_text(json.dumps({"projects": {"agent-ops": str(proj)}}), encoding="utf-8")
    index = tmp_path / "requirement_index.json"
    index.write_text(
        json.dumps({"requirements": [{"requirement_id": "R-20260831-001"}]}),
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_PROJECT_REGISTRY", str(registry))
    monkeypatch.setenv("HERMES_REQUIREMENT_INDEX", str(index))
    return tmp_path


VALID_FM = {
    "dispatch_id": "DB-20260831-001-agentops28-r1",
    "mode": "paired-cc-build",
    "implementer": "cc",
    "reviewer": "codex",
    "final_verifier": "hermes",
    "allowed_phases": ["build", "review", "fix"],
    "upstream": {
        "need_refs": ["N-20260831-001"],
        "decision_refs": ["D-20260831-003"],
        "requirement_refs": ["R-20260831-001"],
        "task_ref": "agent-ops:28",
    },
    "scope": ["tools/cc_agent_tool.py 派发门禁"],
    "prohibitions": ["禁止 merge/push"],
    "inputs": ["派发单自身"],
    "handoffs": ["测试报告"],
    "acceptance": [{"command": "pytest -q", "pass_when": "全部通过"}],
    "release_blocking": {
        "definition": "破坏现有调用且无兼容路径",
        "criteria": [{"id": "RB-1", "class": "correctness", "statement": "门禁可被绕过"}],
    },
    "targeted_fix": {"rule": "只修被点名项"},
    "stop_conditions": ["需要破坏性迁移时停"],
}


def _write_brief(path: Path, fm: dict | None = None) -> str:
    fm = fm if fm is not None else VALID_FM
    fm_text = yaml.safe_dump(fm, allow_unicode=True, sort_keys=False).rstrip("\n")
    final = f"---\n{fm_text}\ncontent_sha256: PLACEHOLDER\n---\n\n正文\n"
    sha = compute_brief_sha256(_SHA_LINE_RE.sub("", final))
    path.write_text(f"---\n{fm_text}\ncontent_sha256: {sha}\n---\n\n正文\n", encoding="utf-8")
    return sha


def _fake_executor() -> MagicMock:
    ex = MagicMock()
    ex.execute.return_value = SpawnOutput(
        run_id="r1", exit_code=0, stdout="done", artifacts=[{"type": "cost"}],
    )
    return ex


def _patch_executor(monkeypatch, ex: MagicMock):
    import tools.cc_agent_tool as t
    monkeypatch.setattr(t, "_get_executor", lambda backend=None, workdir=None, conversation_id=None: ex)
    monkeypatch.setattr(t, "_config", MagicMock(default_backend="claude_code"))
    monkeypatch.setattr(t, "_backend_registry", MagicMock())


# ---------------------------------------------------------------------------
# 门禁：通过 / 拒绝 / 兼容
# ---------------------------------------------------------------------------


def test_gate_pass_prepends_provenance_and_uses_brief_refs(real_env, tmp_path, monkeypatch):
    """门禁通过：派发单路径 → 注入 provenance 头 + refs 取自派发单（唯一事实源）。"""
    import tools.cc_agent_tool as t

    brief = tmp_path / "brief.md"
    sha = _write_brief(brief)
    ex = _fake_executor()
    _patch_executor(monkeypatch, ex)

    raw = t._handle_cc_agent_task({
        "task": "干活",
        "workdir": "/tmp",
        "background": False,
        "dispatch_brief": str(brief),
        "dispatch_role": "cc:implementer",
        "dispatch_phase": "build",
        "expected_sha256": sha,
        # 显式传了与派发单不同的 refs —— 必须被派发单覆盖（防双事实源）
        "requirement_refs": ["R-19990101-001"],
    })
    data = json.loads(raw)
    assert data["exit_code"] == 0, raw

    call_kwargs = ex.execute.call_args
    sent_task = call_kwargs.args[0] if call_kwargs.args else call_kwargs.kwargs.get("task")
    assert "【派发执行单】" in sent_task
    assert str(brief) in sent_task
    assert "cc:implementer" in sent_task
    # 显式 requirement_refs（不存在于索引，若生效会被 P8 拒绝）被派发单覆盖：
    # 请求能跑通本身就是派发单 refs 生效的证据
    assert call_kwargs.kwargs["requirement_refs"] == ["R-20260831-001"]
    tc = call_kwargs.kwargs["trace_context"]
    assert tc["dispatch_id"] == "DB-20260831-001-agentops28-r1"
    assert tc["dispatch_sha256"] == sha
    assert tc["requirement_refs"] == ["R-20260831-001"]


def test_gate_rejects_before_executor_started(real_env, tmp_path, monkeypatch, caplog):
    """门禁拒绝：final_verifier 非 Hermes → 不初始化 executor（省 token/连接）。"""
    import tools.cc_agent_tool as t

    fm = dict(VALID_FM)
    fm["final_verifier"] = "codex"
    brief = tmp_path / "brief.md"
    sha = _write_brief(brief, fm)

    def _must_not_init(*a, **kw):
        raise AssertionError("门禁拒绝后不得初始化 executor")

    monkeypatch.setattr(t, "_get_executor", _must_not_init)
    with caplog.at_level(logging.WARNING):
        raw = t._handle_cc_agent_task({
            "task": "干活",
            "dispatch_brief": str(brief),
            "dispatch_role": "cc:implementer",
            "dispatch_phase": "build",
            "expected_sha256": sha,
        })
    data = json.loads(raw)
    assert "error" in data
    assert "派发执行单门禁拒绝" in data["error"]
    assert "Final Verifier 固定为 Hermes" in data["error"]


def test_gate_rejects_hash_mismatch(real_env, tmp_path, monkeypatch):
    """hash 不匹配 → 停止执行（不碰 executor）。"""
    import tools.cc_agent_tool as t

    brief = tmp_path / "brief.md"
    _write_brief(brief)
    monkeypatch.setattr(t, "_get_executor", lambda *a, **kw: pytest.fail("不得初始化"))
    raw = t._handle_cc_agent_task({
        "task": "干活",
        "dispatch_brief": str(brief),
        "dispatch_role": "cc:implementer",
        "dispatch_phase": "build",
        "expected_sha256": "f" * 64,
    })
    data = json.loads(raw)
    assert "error" in data
    assert "expected_sha256 不匹配" in data["error"]


def test_gate_rejects_missing_hash(real_env, tmp_path, monkeypatch):
    """带新字段的调用不得绕过校验：只传派发单不传 hash → 拒绝。"""
    import tools.cc_agent_tool as t

    brief = tmp_path / "brief.md"
    _write_brief(brief)
    monkeypatch.setattr(t, "_get_executor", lambda *a, **kw: pytest.fail("不得初始化"))
    raw = t._handle_cc_agent_task({
        "task": "干活",
        "dispatch_brief": str(brief),
        "dispatch_role": "cc:implementer",
        "dispatch_phase": "build",
    })
    data = json.loads(raw)
    assert "error" in data
    assert "expected_sha256 缺失" in data["error"]


def test_gate_rejects_wrong_role(real_env, tmp_path, monkeypatch):
    """派错人：codex:implementer 但派发单 implementer=cc → 拒绝。"""
    import tools.cc_agent_tool as t

    brief = tmp_path / "brief.md"
    sha = _write_brief(brief)
    monkeypatch.setattr(t, "_get_executor", lambda *a, **kw: pytest.fail("不得初始化"))
    raw = t._handle_cc_agent_task({
        "task": "干活",
        "dispatch_brief": str(brief),
        "dispatch_role": "codex:implementer",
        "dispatch_phase": "build",
        "expected_sha256": sha,
    })
    data = json.loads(raw)
    assert "error" in data
    assert "派错人" in data["error"]


def test_without_brief_backward_compatible(real_env, monkeypatch):
    """兼容：不传 dispatch_brief 的旧调用路径完全不变。"""
    import tools.cc_agent_tool as t

    ex = _fake_executor()
    _patch_executor(monkeypatch, ex)
    raw = t._handle_cc_agent_task({"task": "旧式调用", "background": False})
    data = json.loads(raw)
    assert data["exit_code"] == 0
    sent = ex.execute.call_args.args[0]
    assert "【派发执行单】" not in sent
    # 无派发单时 trace_context 仍带 delivery 状态（可观测）
    tc = ex.execute.call_args.kwargs["trace_context"]
    assert "delivery_template_status" in tc


def test_handler_records_delivery_status(real_env, tmp_path, monkeypatch):
    """delivery 注入状态进 trace_context（运行台账可观测）。"""
    import tools.cc_agent_tool as t

    brief = tmp_path / "brief.md"
    sha = _write_brief(brief)
    ex = _fake_executor()
    _patch_executor(monkeypatch, ex)
    t._handle_cc_agent_task({
        "task": "干活", "background": False,
        "dispatch_brief": str(brief),
        "dispatch_role": "cc:implementer", "dispatch_phase": "build",
        "expected_sha256": sha,
    })
    tc = ex.execute.call_args.kwargs["trace_context"]
    assert tc["delivery_template_status"] in (
        "injected", "already-injected", "missing-template-file",
        "empty-template", "read-error",
    )


# ---------------------------------------------------------------------------
# 交付模板注入修复：稳定标记去重 + 缺失/读取失败可观测
# ---------------------------------------------------------------------------


@pytest.fixture
def fake_home(tmp_path: Path, monkeypatch):
    """真实 home 目录（含真实 .hermes/cli_agents/），无 Mock。"""
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    (tmp_path / ".hermes" / "cli_agents").mkdir(parents=True, exist_ok=True)
    return tmp_path


TPL = "# 后端交付标准\n\n## 必须输出\n- 改了什么\n"


def _tpl_path(home: Path) -> Path:
    return home / ".hermes" / "cli_agents" / "delivery_template.md"


def test_inject_missing_template_observable(fake_home, caplog):
    """缺文件：不静默——status=missing + warning 留痕。"""
    import tools.cc_agent_tool as t

    with caplog.at_level(logging.WARNING):
        task, status = t._inject_delivery_template("做任务")
    assert status == "missing-template-file"
    assert task == "做任务"
    assert any("缺失" in r.message for r in caplog.records)


def test_inject_read_error_observable(fake_home, caplog):
    """读取失败（权限拒绝）：status=read-error + warning 留痕，不抛异常。"""
    import tools.cc_agent_tool as t

    _tpl_path(fake_home).write_text(TPL, encoding="utf-8")
    _tpl_path(fake_home).chmod(0o000)
    try:
        with caplog.at_level(logging.WARNING):
            task, status = t._inject_delivery_template("做任务")
    finally:
        _tpl_path(fake_home).chmod(0o644)
    assert status == "read-error"
    assert task == "做任务"
    assert any("读取失败" in r.message for r in caplog.records)


def test_inject_empty_template_observable(fake_home, caplog):
    import tools.cc_agent_tool as t

    _tpl_path(fake_home).write_text("   \n", encoding="utf-8")
    with caplog.at_level(logging.WARNING):
        _, status = t._inject_delivery_template("做任务")
    assert status == "empty-template"


def test_inject_plain_hr_not_misdetected(fake_home):
    """普通 Markdown --- 不再误判"已注入"：正文带分隔线仍正常注入。

    （旧实现 `"---" not in task[-200:]` 会把这类任务误判为已注入而静默跳过。）
    """
    import tools.cc_agent_tool as t

    _tpl_path(fake_home).write_text(TPL, encoding="utf-8")
    task = "任务正文\n\n---\n\n| 表格 |\n|---|\n| 1 |"
    out, status = t._inject_delivery_template(task)
    assert status == "injected"
    assert t._DELIVERY_TEMPLATE_MARKER in out
    assert "后端交付标准" in out
    # 原正文完整保留
    assert "| 表格 |" in out


def test_inject_dedup_by_stable_marker(fake_home):
    """已注入（含稳定标记）→ 不重复注入。"""
    import tools.cc_agent_tool as t

    _tpl_path(fake_home).write_text(TPL, encoding="utf-8")
    once, status1 = t._inject_delivery_template("做任务")
    assert status1 == "injected"
    twice, status2 = t._inject_delivery_template(once)
    assert status2 == "already-injected"
    assert twice == once
    assert twice.count(t._DELIVERY_TEMPLATE_MARKER) == 1
    assert twice.count("后端交付标准") == 1


def test_inject_marker_is_html_comment_not_rendered(fake_home):
    """标记是 HTML 注释：不会污染后端读到的任务语义。"""
    import tools.cc_agent_tool as t

    _tpl_path(fake_home).write_text(TPL, encoding="utf-8")
    out, _ = t._inject_delivery_template("做任务")
    assert out.count(t._DELIVERY_TEMPLATE_MARKER) == 1
    assert out.startswith("做任务")  # 头部不动，模板只追加在尾部
