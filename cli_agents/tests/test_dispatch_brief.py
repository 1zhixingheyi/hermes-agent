"""统一派发执行单 fail-closed 校验器测试（D-20260831-003 / R-20260831-001）。

全部用真实文件（tmp_path 下真实 JSON/YAML/Markdown），不用 Mock 冒充文件系统。
路径注入经 validate_dispatch_brief 的 *_path 参数完成。
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from cli_agents.dispatch_brief import (
    BLOCKING_CLASSES,
    MODE_ROLES,
    BriefError,
    compute_brief_sha256,
    main,
    parse_brief,
    validate_dispatch_brief,
)

# ---------------------------------------------------------------------------
# 真实 fixture 基础设施
# ---------------------------------------------------------------------------

TASK_ID = "28"


def _make_taskmaster_project(root: Path, task_id: str = TASK_ID) -> Path:
    """真实项目树：.taskmaster/tasks/tasks.json 含指定任务（master tag）。"""
    proj = root / "proj-agentops"
    tasks_dir = proj / ".taskmaster" / "tasks"
    tasks_dir.mkdir(parents=True)
    (tasks_dir / "tasks.json").write_text(
        json.dumps(
            {"master": {"tasks": [{"id": task_id, "title": "t", "status": "in-progress"}],
                        "metadata": {}}}
        ),
        encoding="utf-8",
    )
    return proj


def _make_registry(root: Path, proj: Path) -> Path:
    reg = root / "project_registry.json"
    reg.write_text(json.dumps({"projects": {"agent-ops": str(proj)}}), encoding="utf-8")
    return reg


def _make_requirement_index(root: Path, ids: list[str]) -> Path:
    idx = root / "requirement_index.json"
    idx.write_text(
        json.dumps({"requirements": [{"requirement_id": i} for i in ids]}),
        encoding="utf-8",
    )
    return idx


def _fm(**overrides) -> dict:
    """合法的 paired-cc-build 基线 frontmatter（可按用例覆盖字段）。"""
    fm = {
        "dispatch_id": "DB-20260831-001-agentops28-r1",
        "mode": "paired-cc-build",
        "implementer": "cc",
        "reviewer": "codex",
        "final_verifier": "hermes",
        "allowed_phases": ["build", "review", "fix"],
        "upstream": {
            "source_refs": ["S-20260831-001"],
            "need_refs": ["N-20260831-001"],
            "decision_refs": ["D-20260831-003"],
            "requirement_refs": ["R-20260831-001"],
            "task_ref": f"agent-ops:{TASK_ID}",
        },
        "scope": ["tools/cc_agent_tool.py 派发门禁"],
        "prohibitions": ["禁止 merge/push"],
        "inputs": ["派发单自身"],
        "handoffs": ["测试报告路径"],
        "acceptance": [{"command": "scripts/run_tests.sh cli_agents/tests/test_dispatch_brief.py -q",
                        "pass_when": "全部通过"}],
        "release_blocking": {
            "definition": "破坏现有调用且无兼容路径/数据丢失/安全红线",
            "criteria": [
                {"id": "RB-1", "class": "correctness", "statement": "门禁可被绕过"},
            ],
        },
        "targeted_fix": {"rule": "只修被点名的项，复验只跑相关测试"},
        "stop_conditions": ["需要破坏性迁移时停下交 Hermes"],
    }
    for k, v in overrides.items():
        if v is None:
            fm.pop(k, None)
        else:
            fm[k] = v
    return fm


def _write_brief(path: Path, fm: dict, *, declared_sha: str | None = None) -> str:
    """写真实派发单文件：frontmatter（含 content_sha256 行）+ 正文。

    默认按契约口径（对最终落盘文本剔除 sha 行后实算）回填正确 hash；
    declared_sha 显式传错值用于负向用例。返回实算 hash（供调用方当 expected）。
    """
    from cli_agents.dispatch_brief import _SHA_LINE_RE

    body = "\n# 派发单正文（示例）\n\n只描述本轮分工，不复制业务正文。\n"
    fm_text = yaml.safe_dump(fm, allow_unicode=True, sort_keys=False).rstrip("\n")
    final_text = f"---\n{fm_text}\ncontent_sha256: PLACEHOLDER\n---\n{body}"
    actual = compute_brief_sha256(_SHA_LINE_RE.sub("", final_text))
    sha_line = declared_sha if declared_sha is not None else actual
    path.write_text(
        f"---\n{fm_text}\ncontent_sha256: {sha_line}\n---\n{body}",
        encoding="utf-8",
    )
    return actual


@pytest.fixture
def env_paths(tmp_path: Path):
    """真实注册表 + 真实 requirement 索引 + 真实派发单文件所在目录。"""
    proj = _make_taskmaster_project(tmp_path)
    return {
        "project_registry_path": _make_registry(tmp_path, proj),
        "requirement_index_path": _make_requirement_index(
            tmp_path, ["R-20260831-001"]
        ),
        "brief_dir": tmp_path,
    }


def _validate(
    brief: Path,
    env_paths: dict,
    *,
    role: str | None = "cc:implementer",
    phase: str | None = "build",
    expected_sha256: str | None = ...,
):
    """默认三要素齐全（role/phase/hash），负向用例按需覆盖。

    expected_sha256 缺省时按契约口径对落盘文件实算（文件不存在则传 None，
    让校验器自行以"读取失败"拒绝——测试不预判结论）。
    """
    sha = None
    if expected_sha256 is ... and brief.exists():
        from cli_agents.dispatch_brief import _SHA_LINE_RE

        try:
            sha = compute_brief_sha256(
                _SHA_LINE_RE.sub("", brief.read_text(encoding="utf-8"))
            )
        except OSError:
            sha = None  # 不可读文件：交给校验器以"读取失败"拒绝，测试不预判
    return validate_dispatch_brief(
        str(brief),
        role=role,
        phase=phase,
        expected_sha256=sha if expected_sha256 is ... else expected_sha256,
        project_registry_path=env_paths["project_registry_path"],
        requirement_index_path=env_paths["requirement_index_path"],
    )


# ---------------------------------------------------------------------------
# 正向：四种协作模式全部合法
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("mode", "implementer", "reviewer", "role"),
    [
        ("solo-cc", "cc", "none", "cc:implementer"),
        ("solo-codex", "codex", "none", "codex:implementer"),
        ("paired-cc-build", "cc", "codex", "cc:implementer"),
        ("paired-codex-build", "codex", "cc", "codex:implementer"),
    ],
)
def test_four_modes_valid(tmp_path, env_paths, mode, implementer, reviewer, role):
    """AC-2：solo-cc/solo-codex/paired-cc-build/paired-codex-build 全部放行。

    角色跟本轮分工走：paired-codex-build 下 Codex 是 Implementer、CC 是 Reviewer。
    """
    brief = tmp_path / "brief.md"
    _write_brief(
        brief,
        _fm(
            mode=mode,
            implementer=implementer,
            reviewer=reviewer,
        ),
    )
    result = _validate(brief, env_paths, role=role)
    assert result.ok, result.errors
    assert result.brief["mode"] == mode
    assert MODE_ROLES[mode] == (
        implementer,
        None if reviewer == "none" else reviewer,
    )


def test_paired_codex_build_cc_reviewer_role(tmp_path, env_paths):
    """角色扩展：CC 作为 Reviewer（paired-codex-build）合法。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(mode="paired-codex-build", implementer="codex", reviewer="cc"))
    result = _validate(brief, env_paths, role="cc:reviewer", phase="review")
    assert result.ok, result.errors


def test_blocking_classes_cover_expected_semantics():
    """阻断级 class 词汇表覆盖正确性/安全/数据丢失/契约/回归。"""
    assert set(BLOCKING_CLASSES) >= {
        "correctness",
        "security",
        "data-loss",
        "contract",
        "regression",
    }


# ---------------------------------------------------------------------------
# 负向：读取失败 / hash / 追溯引用
# ---------------------------------------------------------------------------


def test_missing_file_rejected(tmp_path, env_paths):
    """AC-5：读取失败（文件不存在）必须拒绝。"""
    result = _validate(tmp_path / "nope.md", env_paths)
    assert not result.ok
    assert any("不存在" in e for e in result.errors)


def test_unreadable_file_rejected(tmp_path, env_paths):
    """AC-5：读取失败（权限拒绝）必须拒绝，不静默。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    brief.chmod(0o000)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("读取失败" in e for e in result.errors)
    brief.chmod(0o644)


def test_no_frontmatter_rejected(tmp_path, env_paths):
    brief = tmp_path / "brief.md"
    brief.write_text("# 只有正文没有 frontmatter\n", encoding="utf-8")
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("frontmatter" in e for e in result.errors)


def test_bad_yaml_rejected(tmp_path, env_paths):
    brief = tmp_path / "brief.md"
    brief.write_text(
        "---\nmode: [unbalanced\n  bad yaml: ::: }\n---\n正文\n", encoding="utf-8"
    )
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("YAML" in e for e in result.errors)


def test_declared_sha_mismatch_rejected(tmp_path, env_paths):
    """AC-5：派发单声明 hash 与实算不一致 → 拒绝。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(), declared_sha="f" * 64)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("content_sha256 不匹配" in e for e in result.errors)


def test_declared_sha_non_hex_rejected(tmp_path, env_paths):
    """声明值非 64 位 hex（如被 YAML 吃成整数）→ 拒绝并给出加引号指引。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(), declared_sha="0" * 64)  # YAML 解析为 int 0
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("格式非法" in e for e in result.errors)


def test_expected_sha_mismatch_rejected(tmp_path, env_paths):
    """AC-5：调用方 hash 与派发单不一致 → 停止执行。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    result = _validate(brief, env_paths, expected_sha256="f" * 64)
    assert not result.ok
    assert any("expected_sha256 不匹配" in e for e in result.errors)


def test_expected_sha_missing_rejected(tmp_path, env_paths):
    """带新字段的调用不得绕过校验：不传 hash 直接拒绝。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    result = _validate(brief, env_paths, expected_sha256=None)
    assert not result.ok
    assert any("expected_sha256 缺失" in e for e in result.errors)


def test_missing_task_ref_rejected(tmp_path, env_paths):
    """AC-6：缺失 Task 引用 → 门禁拒绝。"""
    fm = _fm()
    fm["upstream"].pop("task_ref")
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("task_ref" in e for e in result.errors)


def test_task_ref_unknown_project_rejected(tmp_path, env_paths):
    fm = _fm()
    fm["upstream"]["task_ref"] = "no-such-proj:1"
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("不在项目注册表" in e for e in result.errors)


def test_task_ref_nonexistent_task_rejected(tmp_path, env_paths):
    """Task 引用必须真实存在：ID 不在 TaskMaster → 拒绝（防凭空引用）。"""
    fm = _fm()
    fm["upstream"]["task_ref"] = f"agent-ops:{int(TASK_ID) + 99}"
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("不存在" in e for e in result.errors)


def test_requirement_ref_not_in_index_rejected(tmp_path, env_paths):
    fm = _fm()
    fm["upstream"]["requirement_refs"] = ["R-19990101-999"]
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("requirement_index" in e for e in result.errors)


def test_requirement_index_unreadable_fail_open_with_warning(tmp_path, env_paths):
    """索引不可读 → 降级放行但必须 warning 留痕（与 P8 语义一致，不静默）。"""
    (tmp_path / "requirement_index.json").unlink()
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    result = _validate(brief, env_paths)
    assert result.ok, result.errors
    assert any("降级放行" in w for w in result.warnings)


# ---------------------------------------------------------------------------
# 负向：角色冲突 / final_verifier
# ---------------------------------------------------------------------------


def test_dual_implementer_rejected(tmp_path, env_paths):
    """AC-6：双 Implementer → 拒绝。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(implementer=["cc", "codex"]))
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("恰好一个" in e for e in result.errors)


def test_self_review_rejected(tmp_path, env_paths):
    """AC-6：同一方既开发又独立审查 → 拒绝。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(implementer="cc", reviewer="cc"))
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("自审" in e or "既开发又" in e for e in result.errors)


def test_mode_role_mismatch_rejected(tmp_path, env_paths):
    """mode 与 implementer 不一致 → 拒绝（角色跟模式走，不写死后端）。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(mode="paired-cc-build", implementer="codex", reviewer="cc"))
    result = _validate(brief, env_paths, role="codex:implementer")
    assert not result.ok
    assert any("与 mode=" in e for e in result.errors)


def test_final_verifier_not_hermes_rejected(tmp_path, env_paths):
    """final_verifier 非 Hermes → 拒绝。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(final_verifier="codex"))
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("Final Verifier 固定为 Hermes" in e for e in result.errors)


def test_role_cross_check_wrong_backend_rejected(tmp_path, env_paths):
    """调用角色与派发单分配不符 → 拒绝（防派错人）。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())  # implementer=cc reviewer=codex
    result = _validate(brief, env_paths, role="codex:implementer")
    assert not result.ok
    assert any("派错人" in e for e in result.errors)


def test_role_format_invalid_rejected(tmp_path, env_paths):
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    result = _validate(brief, env_paths, role="claude")
    assert not result.ok
    assert any("role 格式非法" in e for e in result.errors)


def test_solo_mode_reviewer_role_rejected(tmp_path, env_paths):
    """solo 模式无独立 Reviewer：以 reviewer 角色调用 → 拒绝。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(mode="solo-cc", implementer="cc", reviewer="none"))
    result = _validate(brief, env_paths, role="codex:reviewer", phase="review")
    assert not result.ok
    assert any("solo" in e for e in result.errors)


def test_phase_not_allowed_rejected(tmp_path, env_paths):
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    result = _validate(brief, env_paths, phase="deploy")
    assert not result.ok
    assert any("allowed_phases" in e for e in result.errors)


# ---------------------------------------------------------------------------
# 负向：停止条件 / scope / 验收 / release-blocking / 定向修复
# ---------------------------------------------------------------------------


def test_missing_stop_conditions_rejected(tmp_path, env_paths):
    """AC-6：缺失停止条件 → 门禁拒绝。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(stop_conditions=None))
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("stop_conditions" in e for e in result.errors)


def test_missing_scope_rejected(tmp_path, env_paths):
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(scope=None))
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("scope" in e for e in result.errors)


def test_missing_acceptance_rejected(tmp_path, env_paths):
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(acceptance=None))
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("acceptance" in e for e in result.errors)


def test_acceptance_without_pass_when_rejected(tmp_path, env_paths):
    """验收证据缺失（无 PASS 判据）→ 拒绝。"""
    fm = _fm()
    fm["acceptance"] = [{"command": "pytest -q"}]
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("pass_when" in e for e in result.errors)


def test_advisory_as_release_blocking_rejected(tmp_path, env_paths):
    """AC-6：普通建议被设为 release-blocking → 门禁拒绝。"""
    fm = _fm()
    fm["release_blocking"]["criteria"].append(
        {"id": "RB-9", "class": "advisory", "statement": "命名可以更好看"}
    )
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("建议级" in e for e in result.errors)


def test_release_blocking_missing_definition_rejected(tmp_path, env_paths):
    fm = _fm()
    fm["release_blocking"].pop("definition")
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("definition" in e for e in result.errors)


def test_missing_targeted_fix_rule_rejected(tmp_path, env_paths):
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(targeted_fix=None))
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("targeted_fix" in e for e in result.errors)


def test_missing_prohibitions_rejected(tmp_path, env_paths):
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(prohibitions=None))
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("prohibitions" in e for e in result.errors)


def test_missing_handoffs_rejected(tmp_path, env_paths):
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(handoffs=None))
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("handoffs" in e for e in result.errors)


def test_error_messages_are_actionable(tmp_path, env_paths):
    """错误信息能让 Hermes 修任务书：含字段名 + 修复指引。"""
    fm = _fm()
    fm["upstream"].pop("task_ref")
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    joined = "\n".join(result.errors)
    assert "task_ref" in joined
    assert "——" in joined  # 每条错误带修复指引分隔符


# ---------------------------------------------------------------------------
# 契约口径：hash 计算
# ---------------------------------------------------------------------------


def test_sha_scope_excludes_hash_line_itself():
    """hash 口径：剔除 content_sha256 行——同内容不同位置回填不改变实算值。"""
    base = "---\nmode: solo-cc\n---\nbody"
    v1 = compute_brief_sha256(f"---\nmode: solo-cc\ncontent_sha256: {'a' * 64}\n---\nbody")
    assert v1 == compute_brief_sha256(base)


def test_sha_changes_when_content_changes():
    assert compute_brief_sha256("---\na: 1\n---\n") != compute_brief_sha256("---\na: 2\n---\n")


def test_parse_brief_returns_body(tmp_path):
    p = tmp_path / "b.md"
    p.write_text("---\nmode: solo-cc\n---\n\n正文段落\n", encoding="utf-8")
    data, body = parse_brief(p)
    assert data["mode"] == "solo-cc"
    assert "正文段落" in body


def test_parse_brief_missing_raises(tmp_path):
    with pytest.raises(BriefError):
        parse_brief(tmp_path / "missing.md")


# ---------------------------------------------------------------------------
# CLI 入口（Codex/人工复验共用）
# ---------------------------------------------------------------------------


def test_cli_ok_exit_zero(tmp_path, env_paths, capsys):
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    sha = _SHA_LINE(brief)
    code = main(
        [
            str(brief),
            "--role", "cc:implementer",
            "--phase", "build",
            "--expected-sha256", sha,
            "--project-registry", str(env_paths["project_registry_path"]),
            "--requirement-index", str(env_paths["requirement_index_path"]),
        ]
    )
    assert code == 0
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is True
    assert out["dispatch_id"].startswith("DB-")


def test_cli_rejected_exit_two(tmp_path, env_paths, capsys):
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(final_verifier="codex"))
    sha = _SHA_LINE(brief)
    code = main(
        [
            str(brief),
            "--role", "cc:implementer",
            "--phase", "build",
            "--expected-sha256", sha,
            "--project-registry", str(env_paths["project_registry_path"]),
            "--requirement-index", str(env_paths["requirement_index_path"]),
        ]
    )
    assert code == 2
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is False
    assert out["errors"]


def _SHA_LINE(brief: Path) -> str:
    """实算派发单口径 hash（供 CLI 用例取 expected）。"""
    from cli_agents.dispatch_brief import _SHA_LINE_RE

    return compute_brief_sha256(_SHA_LINE_RE.sub("", brief.read_text(encoding="utf-8")))
