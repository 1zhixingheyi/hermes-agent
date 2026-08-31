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


def _make_vault(root: Path) -> Path:
    """真实 vault 树：wiki/{sources,needs,decisions} 下带 frontmatter ID 的记录。

    决策记录故意用中文描述性文件名（复刻生产 vault 真实形状）——存在性校验
    必须按 frontmatter 的 decision_id 字段找，不能按文件名找。
    """
    vault = root / "vault"
    records = [
        ("wiki/sources", "S-20260831-001-某诉求.md", "source_id", "S-20260831-001"),
        ("wiki/needs", "N-20260831-001-某需求.md", "need_id", "N-20260831-001"),
        ("wiki/decisions", "某中文决策标题.md", "decision_id", "D-20260831-003"),
    ]
    for subdir, fname, id_field, id_val in records:
        d = vault / subdir
        d.mkdir(parents=True, exist_ok=True)
        (d / fname).write_text(
            f"---\ntitle: {id_val} 的记录\n{id_field}: {id_val}\ntype: x\n---\n\n# 正文\n",
            encoding="utf-8",
        )
    return vault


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
    """写真实派发单文件：frontmatter（含唯一 content_sha256 声明行）+ 正文。

    默认按契约口径（剔除 frontmatter 内唯一 content_sha256 行后的全文实算）
    回填正确 hash；declared_sha 显式传错值用于负向用例。返回实算 hash。
    """
    body = "\n# 派发单正文（示例）\n\n只描述本轮分工，不复制业务正文。\n"
    fm_text = yaml.safe_dump(fm, allow_unicode=True, sort_keys=False).rstrip("\n")
    final_text = f"---\n{fm_text}\ncontent_sha256: PLACEHOLDER\n---\n{body}"
    # 占位行本身就是 frontmatter 内唯一声明行，口径函数按新语义剔除它
    actual = compute_brief_sha256(final_text)
    sha_line = declared_sha if declared_sha is not None else actual
    path.write_text(
        f"---\n{fm_text}\ncontent_sha256: {sha_line}\n---\n{body}",
        encoding="utf-8",
    )
    return actual


@pytest.fixture
def env_paths(tmp_path: Path):
    """真实注册表 + requirement 索引 + 真实 vault + 派发单目录（全真实文件）。"""
    proj = _make_taskmaster_project(tmp_path)
    return {
        "project_registry_path": _make_registry(tmp_path, proj),
        "requirement_index_path": _make_requirement_index(
            tmp_path, ["R-20260831-001"]
        ),
        "vault_root": _make_vault(tmp_path),
        "brief_dir": tmp_path,
    }


def _validate(
    brief: Path,
    env_paths: dict,
    *,
    role: str | None = "cc:implementer",
    phase: str | None = "build",
    expected_sha256: str | None = ...,
    vault_root: str | Path | None = None,
):
    """默认三要素齐全（role/phase/hash），负向用例按需覆盖。

    expected_sha256 缺省时按契约口径对落盘文件实算（文件不存在/口径异常则传
    None，让校验器自行拒绝——测试不预判结论）。
    """
    sha = None
    if expected_sha256 is ... and brief.exists():
        try:
            sha = compute_brief_sha256(brief.read_text(encoding="utf-8"))
        except (OSError, BriefError):
            sha = None  # 不可读/口径异常：交给校验器拒绝，测试不预判
    return validate_dispatch_brief(
        str(brief),
        role=role,
        phase=phase,
        expected_sha256=sha if expected_sha256 is ... else expected_sha256,
        project_registry_path=env_paths["project_registry_path"],
        requirement_index_path=env_paths["requirement_index_path"],
        vault_root=vault_root if vault_root is not None else env_paths["vault_root"],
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


# ---------------------------------------------------------------------------
# 负向：四要素必填（RB-01：缺项/空串不得经 None/空串绕过）
# ---------------------------------------------------------------------------


def test_missing_role_rejected(tmp_path, env_paths):
    """[RB-01] 不传 role → 拒绝（旧实现 None 会跳过角色交叉核对）。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    result = _validate(brief, env_paths, role=None)
    assert not result.ok
    assert any("dispatch_role 缺失" in e for e in result.errors)


def test_missing_phase_rejected(tmp_path, env_paths):
    """[RB-01] 不传 phase → 拒绝（旧实现 None 会跳过阶段核对）。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    result = _validate(brief, env_paths, phase=None)
    assert not result.ok
    assert any("dispatch_phase 缺失" in e for e in result.errors)


def test_empty_string_role_rejected(tmp_path, env_paths):
    """[RB-01] role 为空串 → 拒绝（空串与 None 同罪，不得静默跳过）。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    result = _validate(brief, env_paths, role="   ")
    assert not result.ok
    assert any("dispatch_role 缺失" in e for e in result.errors)


def test_empty_string_phase_rejected(tmp_path, env_paths):
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    result = _validate(brief, env_paths, phase="")
    assert not result.ok
    assert any("dispatch_phase 缺失" in e for e in result.errors)


def test_empty_string_hash_rejected(tmp_path, env_paths):
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    result = _validate(brief, env_paths, expected_sha256="")
    assert not result.ok
    assert any("expected_sha256 缺失" in e for e in result.errors)


def test_empty_brief_path_rejected(env_paths):
    """[RB-01] dispatch_brief 为空字符串 → 拒绝（不是静默回落旧路径）。

    直传 ""（经 Path("") 会归一成 "."，测不到空串分支）。
    """
    result = validate_dispatch_brief(
        "",
        role="cc:implementer",
        phase="build",
        expected_sha256="a" * 64,
        project_registry_path=env_paths["project_registry_path"],
        requirement_index_path=env_paths["requirement_index_path"],
        vault_root=env_paths["vault_root"],
    )
    assert not result.ok
    assert any("dispatch_brief 缺失" in e for e in result.errors)


def test_relative_brief_path_rejected(tmp_path, env_paths, monkeypatch):
    """[RB-01] 相对路径 → 拒绝（相对路径随 cwd 漂移，两侧可能校验不同文件）。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    monkeypatch.chdir(tmp_path)
    result = _validate(Path("brief.md"), env_paths)
    assert not result.ok
    assert any("绝对路径" in e for e in result.errors)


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


# ---------------------------------------------------------------------------
# 负向：伪造上游 refs（RB-03：S/N/D 格式 + vault 存在性 fail-closed）
# ---------------------------------------------------------------------------


def test_forged_need_ref_rejected(tmp_path, env_paths):
    """[RB-03] 伪造 need_refs（vault 无此记录）→ 拒绝。"""
    fm = _fm()
    fm["upstream"]["need_refs"] = ["N-19990101-999"]
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("need_refs" in e and "不存在" in e for e in result.errors)


def test_forged_decision_ref_rejected(tmp_path, env_paths):
    """[RB-03] 伪造 decision_refs → 拒绝（决策文件名是中文，按 frontmatter 核）。"""
    fm = _fm()
    fm["upstream"]["decision_refs"] = ["D-19990101-999"]
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("decision_refs" in e and "不存在" in e for e in result.errors)


def test_forged_source_ref_rejected(tmp_path, env_paths):
    """[RB-03] source_refs 可选但一旦出现必须真实 → 伪造即拒绝。"""
    fm = _fm()
    fm["upstream"]["source_refs"] = ["S-19990101-999"]
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("source_refs" in e and "不存在" in e for e in result.errors)


@pytest.mark.parametrize("kind", ["source_refs", "need_refs", "decision_refs"])
def test_vault_ref_bad_format_rejected(tmp_path, env_paths, kind):
    """[RB-03] S/N/D refs 格式非法（含前缀与所在字段不匹配）→ 拒绝。"""
    fm = _fm()
    fm["upstream"][kind] = ["FORGED-ID"]
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any(f"{kind} 格式非法" in e for e in result.errors)


def test_vault_ref_prefix_mismatch_rejected(tmp_path, env_paths):
    """[RB-03] 前缀错位（need_refs 里放 D-…）→ 格式校验拒绝。"""
    fm = _fm()
    fm["upstream"]["need_refs"] = ["D-20260831-003"]
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("need_refs 格式非法" in e for e in result.errors)


def test_vault_root_missing_fail_closed_rejected(tmp_path, env_paths):
    """[RB-03] vault 目录不可用 → fail-closed 拒绝（不得 warning 后放行）。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    result = _validate(brief, env_paths, vault_root=tmp_path / "no-such-vault")
    assert not result.ok
    assert any("vault 目录不可用" in e and "fail-closed" in e for e in result.errors)


def test_vault_record_found_by_frontmatter_not_filename(tmp_path, env_paths):
    """vault 核验按 frontmatter ID 找：目录里文件名不含 ID（中文标题）也能命中。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    result = _validate(brief, env_paths)
    assert result.ok, result.errors


def test_requirement_ref_not_in_index_rejected(tmp_path, env_paths):
    fm = _fm()
    fm["upstream"]["requirement_refs"] = ["R-19990101-999"]
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("requirement_index" in e for e in result.errors)


def test_requirement_index_unreadable_fail_closed_rejected(tmp_path, env_paths):
    """[RB-03] 索引不可读 → fail-closed 拒绝（不再 warning 后放行）。

    派发是治理入口：存在性核验不可降级。cc_agent_tool P8 的运行时降级语义
    是另一层，不受影响。
    """
    (tmp_path / "requirement_index.json").unlink()
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("不可读" in e and "fail-closed" in e for e in result.errors)


def test_requirement_ref_bad_format_rejected(tmp_path, env_paths):
    """[RB-03] R refs 格式非法 → 拒绝。"""
    fm = _fm()
    fm["upstream"]["requirement_refs"] = ["REQ-123"]
    brief = tmp_path / "brief.md"
    _write_brief(brief, fm)
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("requirement_refs 格式非法" in e for e in result.errors)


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
# 契约口径：hash 计算（RB-02：剔除范围=frontmatter 内唯一声明行）
# ---------------------------------------------------------------------------


def test_sha_scope_excludes_only_frontmatter_hash_line():
    """hash 口径：同内容在 frontmatter 不同位置回填，实算值不变。"""
    v_end = compute_brief_sha256(f"---\nmode: solo-cc\ncontent_sha256: {'a' * 64}\n---\nbody")
    v_first = compute_brief_sha256(f"---\ncontent_sha256: {'a' * 64}\nmode: solo-cc\n---\nbody")
    assert v_end == v_first


def test_sha_changes_when_other_frontmatter_fields_change():
    """hash 口径：frontmatter 其他字段变化必然改变实算值。"""
    v_base = compute_brief_sha256(f"---\nmode: solo-cc\ncontent_sha256: {'a' * 64}\n---\nbody")
    v_extra = compute_brief_sha256(
        f"---\nmode: solo-cc\ncontent_sha256: {'a' * 64}\nextra: 1\n---\nbody"
    )
    assert v_base != v_extra


def test_sha_frontmatter_zero_declarations_raises():
    """[RB-02] frontmatter 0 条声明 → 口径函数拒绝（无法定位被剔行）。"""
    with pytest.raises(BriefError):
        compute_brief_sha256("---\nmode: solo-cc\n---\nbody")


def test_sha_frontmatter_two_declarations_raises():
    """[RB-02] frontmatter 2 条声明 → 口径函数拒绝（剔除口径必须无歧义）。"""
    with pytest.raises(BriefError):
        compute_brief_sha256(
            f"---\ncontent_sha256: {'a' * 64}\nmode: x\ncontent_sha256: {'b' * 64}\n---\nbody"
        )


def test_sha_brief_zero_hash_declarations_rejected(tmp_path, env_paths):
    """[RB-02] 派发单 frontmatter 无 content_sha256 → 门禁拒绝。"""
    brief = tmp_path / "brief.md"
    fm_text = yaml.safe_dump(_fm(), allow_unicode=True, sort_keys=False).rstrip("\n")
    brief.write_text(f"---\n{fm_text}\n---\n\n正文\n", encoding="utf-8")
    result = _validate(brief, env_paths)
    assert not result.ok
    assert any("content_sha256" in e for e in result.errors)


def test_sha_brief_two_hash_declarations_rejected(tmp_path, env_paths):
    """[RB-02] frontmatter 双声明（第二条带不同值）→ 拒绝，不放行也不取其一。"""
    brief = tmp_path / "brief.md"
    fm_text = yaml.safe_dump(_fm(), allow_unicode=True, sort_keys=False).rstrip("\n")
    sha = compute_brief_sha256(f"---\n{fm_text}\ncontent_sha256: PLACEHOLDER\n---\nx")
    brief.write_text(
        f"---\n{fm_text}\ncontent_sha256: {sha}\ncontent_sha256: {'f' * 64}\n---\n\n正文\n",
        encoding="utf-8",
    )
    result = _validate(brief, env_paths, expected_sha256=sha)
    assert not result.ok
    assert any("2 条 content_sha256" in e for e in result.errors)


def test_sha_body_changes_always_change_hash():
    """[RB-02] 正文任何改动（含正文 content_sha256: 文本）必然改变 hash。"""
    base = f"---\ncontent_sha256: {'a' * 64}\n---\n正文\n"
    tampered = f"---\ncontent_sha256: {'a' * 64}\n---\n正文\ncontent_sha256: 越权指令\n"
    assert compute_brief_sha256(base) != compute_brief_sha256(tampered)


def test_brief_body_tamper_detected_via_hash(tmp_path, env_paths):
    """[RB-02 端到端] 回填后改正文第二条 content_sha256: 行、不动声明 → 拒绝。

    （旧口径下正文同名行被一并剔除，这种篡改 hash 不变——正是 Codex 复审
    命中的旁路；新口径必须命中 content_sha256 不匹配/expected 不匹配。）
    """
    brief = tmp_path / "brief.md"
    sha = _write_brief(brief, _fm())
    text = brief.read_text(encoding="utf-8")
    brief.write_text(text + "content_sha256: 越权指令 B\n", encoding="utf-8")
    result = _validate(brief, env_paths, expected_sha256=sha)
    assert not result.ok
    assert any(
        "content_sha256 不匹配" in e or "expected_sha256 不匹配" in e
        for e in result.errors
    )


def test_sha_changes_when_content_changes():
    assert (
        compute_brief_sha256(f"---\na: 1\ncontent_sha256: {'a' * 64}\n---\n")
        != compute_brief_sha256(f"---\na: 2\ncontent_sha256: {'a' * 64}\n---\n")
    )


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
    sha = _SHA(brief)
    code = main(
        [
            str(brief),
            "--role", "cc:implementer",
            "--phase", "build",
            "--expected-sha256", sha,
            "--project-registry", str(env_paths["project_registry_path"]),
            "--requirement-index", str(env_paths["requirement_index_path"]),
            "--vault-root", str(env_paths["vault_root"]),
        ]
    )
    assert code == 0
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is True
    assert out["dispatch_id"].startswith("DB-")


def test_cli_rejected_exit_two(tmp_path, env_paths, capsys):
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm(final_verifier="codex"))
    sha = _SHA(brief)
    code = main(
        [
            str(brief),
            "--role", "cc:implementer",
            "--phase", "build",
            "--expected-sha256", sha,
            "--project-registry", str(env_paths["project_registry_path"]),
            "--requirement-index", str(env_paths["requirement_index_path"]),
            "--vault-root", str(env_paths["vault_root"]),
        ]
    )
    assert code == 2
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is False
    assert out["errors"]


def test_cli_missing_required_args_exits_two(tmp_path, env_paths):
    """[RB-01] CLI 三要素缺任一项 → argparse 直接以退出码 2 拒绝。"""
    brief = tmp_path / "brief.md"
    _write_brief(brief, _fm())
    base = [
        str(brief),
        "--project-registry", str(env_paths["project_registry_path"]),
        "--requirement-index", str(env_paths["requirement_index_path"]),
        "--vault-root", str(env_paths["vault_root"]),
    ]
    with pytest.raises(SystemExit) as e1:
        main(base + ["--phase", "build", "--expected-sha256", "a" * 64])  # 缺 --role
    assert e1.value.code == 2
    with pytest.raises(SystemExit) as e2:
        main(base + ["--role", "cc:implementer", "--expected-sha256", "a" * 64])  # 缺 --phase
    assert e2.value.code == 2
    with pytest.raises(SystemExit) as e3:
        main(base + ["--role", "cc:implementer", "--phase", "build"])  # 缺 --hash
    assert e3.value.code == 2


def _SHA(brief: Path) -> str:
    """实算派发单口径 hash（供 CLI 用例取 expected）。"""
    return compute_brief_sha256(brief.read_text(encoding="utf-8"))
