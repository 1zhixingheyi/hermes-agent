"""统一派发执行单（Dispatch Brief）公共契约 + fail-closed 派发前校验器。

[USER-PATCH: backend-dispatch-brief-20260831] D-20260831-003 / R-20260831-001：
三层分工——追溯链（vault 的 S/N/D/R + 项目 TaskMaster Task）管"为什么做、做什么、
最终完成没有"；派发执行单（本模块校验的 Markdown 文件）管某一轮"谁做、范围、
交接、做到哪里停止"；tasks.db / PG agent_tasks 只管运行态。派发单只引用上游
refs，不复制业务目标、优先级和任务状态（不得形成平行任务账本）。

CC 与 Codex 共用本模块（Codex 经包装脚本 python3 -m cli_agents.dispatch_brief
调用），禁止任何一方另写一套验证逻辑。

fail-closed 原则：文件缺失/不可读、frontmatter 不可解析、content_sha256 不匹配、
缺 Task 引用、角色冲突（双 Implementer / 自审 / 模式与角色不一致）、
final_verifier 非 hermes、缺停止条件、缺 scope/验收证据、普通建议被设为
release-blocking——一律拒绝执行，错误信息必须可让 Hermes 修任务书。

唯一的 fail-open 点（与 cc_agent_tool P8 语义对齐并留痕）：requirement_index.json
不可读时 requirement_refs 存在性校验降级放行（跨系统文件依赖不阻塞派发），
warning 留痕；索引可读而 ID 不存在时仍拒绝。
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# 契约常量（单一事实源：模板与校验器都以此为准）
# ---------------------------------------------------------------------------

# 四种协作模式 → (implementer, reviewer)。角色跟本轮分工走，不写死
# "CC=开发、Codex=质检"：paired-codex-build 下 Codex 是 Implementer、CC 是 Reviewer。
# reviewer 为 None 表示该轮无独立 Reviewer（solo 模式，最终验收仍归 Hermes）。
MODE_ROLES: dict[str, tuple[str, str | None]] = {
    "solo-cc": ("cc", None),
    "solo-codex": ("codex", None),
    "paired-cc-build": ("cc", "codex"),
    "paired-codex-build": ("codex", "cc"),
}

VALID_BACKENDS = ("cc", "codex")
VALID_DUTIES = ("implementer", "reviewer")

# release_blocking.criteria[].class 只允许阻断级语义；建议级语义出现即拒绝
# （R-20260831-001 AC-6："普通建议被设为 release-blocking 时，派发前门禁必须拒绝"）。
BLOCKING_CLASSES = ("correctness", "security", "data-loss", "contract", "regression")
ADVISORY_CLASSES = ("advisory", "style", "naming", "preference")

# 派发单必填的上游 refs（只引用，不复制正文）。source_refs 可选。
REQUIRED_UPSTREAM_REFS = ("need_refs", "decision_refs", "requirement_refs", "task_ref")

# content_sha256 的规范口径：整个文件文本，剔除以 content_sha256: 开头的整行
# （含行尾换行；frontmatter 内自引用字段不参与 hash）。CC/Codex/校验器按同一
# 口径复算——写盘时先留空该行、按最终文本实算回填，两侧必然一致。
_SHA_LINE_RE = re.compile(r"^[ \t]*content_sha256:[^\n]*\n?", re.MULTILINE)
_TASK_REF_RE = re.compile(r"^([A-Za-z0-9._-]+):([0-9]+)$")
_ROLE_RE = re.compile(r"^(cc|codex):(implementer|reviewer)$")

# 生产默认路径（可用参数或环境变量覆盖——测试与 worktree 场景用真实文件注入，
# 不用 Mock 冒充文件系统）。env 覆盖同时服务 cc_agent_tool 门禁路径：handler
# 不方便传参，但进程 env 对 CC/Codex 两侧一致。
_PROJECT_REGISTRY_ENV = "HERMES_PROJECT_REGISTRY"
_DEFAULT_PROJECT_REGISTRY = Path(__file__).resolve().parents[1] / "cli_agents" / "project_registry.json"
_REQUIREMENT_INDEX_ENV = "HERMES_REQUIREMENT_INDEX"
_DEFAULT_REQUIREMENT_INDEX = (
    "/home/liuyan/projects_wsl/mine/task-system/.taskmaster/requirement_index.json"
)


def _resolve_registry_path() -> Path:
    import os

    return Path(os.environ.get(_PROJECT_REGISTRY_ENV, str(_DEFAULT_PROJECT_REGISTRY)))


class BriefError(Exception):
    """fail-closed 拒绝时抛出；message 面向 Hermes，可直接照着修任务书。"""


@dataclass
class BriefValidationResult:
    """校验结果。ok=False 时 errors 逐条给出修复指引。"""

    ok: bool = False
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    sha256: str | None = None
    brief: dict[str, Any] | None = None

    def error(self, msg: str) -> None:
        self.errors.append(msg)
        self.ok = False


def compute_brief_sha256(text: str) -> str:
    """按契约口径计算派发单内容 hash：剔除 content_sha256 行后的全文 sha256。"""
    normalized = _SHA_LINE_RE.sub("", text)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def _as_str_list(raw: Any) -> list[str]:
    """标量→单元素列表；列表→剔除空白保序；其他类型返回空（由必填校验兜底）。"""
    if raw is None:
        return []
    if isinstance(raw, str):
        return [raw.strip()] if raw.strip() else []
    if isinstance(raw, (list, tuple)):
        out = []
        for item in raw:
            s = str(item).strip()
            if s and s not in out:
                out.append(s)
        return out
    return []


def parse_brief(path: str | Path) -> tuple[dict[str, Any], str]:
    """读取并解析派发单：YAML frontmatter + 正文。

    Raises:
        BriefError: 文件缺失/不可读/无 frontmatter/YAML 解析失败（fail-closed）。
    """
    p = Path(path)
    if not p.exists():
        raise BriefError(
            f"派发单文件不存在: {p}（Hermes 先落盘派发单再派发；检查绝对路径拼写）"
        )
    if not p.is_file():
        raise BriefError(f"派发单不是常规文件: {p}")
    try:
        text = p.read_text(encoding="utf-8")
    except OSError as exc:
        raise BriefError(
            f"派发单读取失败: {p} ({type(exc).__name__}: {exc})——"
            "检查权限/编码；读取失败一律拒绝执行"
        ) from exc

    m = re.match(r"^---\s*\n(.*?)\n---\s*\n?", text, re.DOTALL)
    if not m:
        raise BriefError(
            f"派发单缺少 YAML frontmatter（--- 包裹的元数据块）: {p}——"
            "从 dispatch-brief-template.md 复制模板重写"
        )
    try:
        import yaml  # 延迟导入：仅解析派发单时需要

        data = yaml.safe_load(m.group(1))
    except yaml.YAMLError as exc:
        raise BriefError(
            f"派发单 frontmatter YAML 解析失败: {p} ({exc})——检查缩进/引号/列表语法"
        ) from exc
    if not isinstance(data, dict):
        raise BriefError(
            f"派发单 frontmatter 必须是键值映射: {p}（当前解析为 {type(data).__name__}）"
        )
    body = text[m.end():]
    return data, body


def _load_project_registry(path: Path) -> dict[str, str]:
    """读项目注册表 {canonical: abs_path}。不可读返回 {}（由调用侧决定拒绝或降级）。"""
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    projects = data.get("projects") if isinstance(data, dict) else data
    if not isinstance(projects, dict):
        return {}
    return {str(k): str(v) for k, v in projects.items() if isinstance(v, str)}


def _task_exists_in_taskmaster(project_root: str | Path, task_id: str) -> bool:
    """在项目 .taskmaster/tasks/tasks.json（含全部 tag）中查任务 ID 是否存在。

    兼容三种真实形状：{"tags": {<tag>: {tasks:[]}}}、{<tag>: {tasks:[]}}
    （单 tag 简写，如 agent-ops 的 {"master": {...}}）、顶层 {"tasks": []}。
    """
    tasks_json = Path(project_root) / ".taskmaster" / "tasks" / "tasks.json"
    try:
        data = json.loads(tasks_json.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return False
    if not isinstance(data, dict):
        return False

    def _has(tasks: Any) -> bool:
        return any(
            isinstance(t, dict) and str(t.get("id")) == task_id for t in (tasks or [])
        )

    if isinstance(data.get("tags"), dict):
        return any(
            isinstance(td, dict) and _has(td.get("tasks")) for td in data["tags"].values()
        )
    if isinstance(data.get("tasks"), list):
        return _has(data["tasks"])
    # {<tag>: {"tasks": [...]}} 单 tag 简写
    return any(
        isinstance(td, dict) and _has(td.get("tasks")) for td in data.values()
    )


def _validate_task_ref(
    task_ref: str,
    result: BriefValidationResult,
    *,
    project_registry_path: Path | None = None,
) -> None:
    """task_ref 必须存在：格式 <project>:<id>，且能在项目 TaskMaster 中找到。

    fail-closed：项目不在注册表、tasks.json 缺失或 ID 不存在均拒绝
    （追溯链断链的派发单不允许派发）。
    """
    m = _TASK_REF_RE.match(task_ref)
    if not m:
        result.error(
            f"upstream.task_ref 格式非法: {task_ref!r}——应为 '<project>:<id>'"
            "（如 'agent-ops:28'）"
        )
        return
    project, task_id = m.group(1), m.group(2)
    registry_path = project_registry_path or _resolve_registry_path()
    registry = _load_project_registry(registry_path)
    root = registry.get(project)
    if not root:
        result.error(
            f"upstream.task_ref 项目 {project!r} 不在项目注册表 "
            f"({registry_path})——先登记项目，或修正 task_ref 中的项目名"
        )
        return
    if not _task_exists_in_taskmaster(root, task_id):
        result.error(
            f"upstream.task_ref {task_ref!r} 在 {root}/.taskmaster/tasks/tasks.json "
            "中不存在——先在追溯链建 Task 再派发（派发单不得凭空引用）"
        )


def _validate_requirement_refs(
    refs: list[str],
    result: BriefValidationResult,
    *,
    requirement_index_path: Path | None = None,
) -> None:
    """requirement_refs 必须真实存在于 requirement_index.json。

    索引不可读→warning + 放行（与 cc_agent_tool P8 语义一致，跨系统依赖不阻塞）；
    索引可读而 ID 缺失→拒绝（治理声明必须真实）。
    """
    import os

    path = requirement_index_path or Path(
        os.environ.get(_REQUIREMENT_INDEX_ENV, _DEFAULT_REQUIREMENT_INDEX)
    )
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        known = {
            str(r.get("requirement_id") or r.get("id"))
            for r in data.get("requirements", [])
            if isinstance(r, dict)
        }
    except (OSError, json.JSONDecodeError, AttributeError) as exc:
        result.warnings.append(
            f"requirement_index.json 不可读({path}, {type(exc).__name__})，"
            "requirement_refs 存在性校验降级放行（fail-open 留痕）"
        )
        return
    missing = [r for r in refs if r not in known]
    if missing:
        result.error(
            f"upstream.requirement_refs 不存在于 requirement_index.json: {missing}"
            "——先创建规约再派发"
        )


def _validate_role_consistency(
    data: dict[str, Any], mode: str, result: BriefValidationResult
) -> None:
    """模式↔角色一致性 + 每轮恰好一个 Implementer + 禁止自审。"""
    for field_name in ("implementer", "reviewer"):
        raw = data.get(field_name)
        if isinstance(raw, (list, tuple)):
            n = len(raw)
            result.error(
                f"{field_name} 必须是单个后端名（'cc' 或 'codex'），当前是 {n} 个值的"
                f"列表 {raw!r}——每轮恰好一个 Implementer/Reviewer，双份分配直接拒绝"
            )
            return

    want_impl, want_rev = MODE_ROLES[mode]
    impl = str(data.get("implementer") or "").strip().lower()
    if impl != want_impl:
        result.error(
            f"implementer={impl!r} 与 mode={mode!r} 不符——该模式下 Implementer "
            f"应为 {want_impl!r}（角色跟本轮分工走，不写死后端）"
        )
    rev_raw = data.get("reviewer")
    rev = "none" if rev_raw in (None, "", "none", "None") else str(rev_raw).strip().lower()
    want_rev_key = want_rev or "none"
    if rev != want_rev_key:
        result.error(
            f"reviewer={rev!r} 与 mode={mode!r} 不符——该模式下 Reviewer "
            f"应为 {want_rev_key!r}（solo 模式无独立 Reviewer，写 none）"
        )
    if rev != "none" and rev == impl:
        # 模式矩阵已排除，防御性兜底：同一方既开发又"独立"审查直接拒绝
        result.error(
            f"implementer 与 reviewer 同为 {impl!r}——同一轮禁止一方既开发又作为"
            "独立 Reviewer（自审无效），改用另一后端或 solo 模式"
        )


def _validate_release_blocking(
    data: dict[str, Any], result: BriefValidationResult
) -> None:
    """release_blocking 必须有定义 + 至少一条阻断级判据；建议级语义出现即拒绝。"""
    rb = data.get("release_blocking")
    if not isinstance(rb, dict):
        result.error(
            "release_blocking 必须是映射（含 definition 与 criteria），"
            f"当前为 {type(rb).__name__}——从模板复制该节"
        )
        return
    definition = str(rb.get("definition") or "").strip()
    if not definition:
        result.error(
            "release_blocking.definition 为空——必须写明什么才算 release-blocking"
            "（如：破坏现有调用且无兼容路径/数据丢失/安全红线）"
        )
    criteria = rb.get("criteria")
    if not isinstance(criteria, list) or not criteria:
        result.error(
            "release_blocking.criteria 为空——至少一条可判定的阻断判据"
            "（每条含 id/class/statement）"
        )
        return
    for i, c in enumerate(criteria, 1):
        if not isinstance(c, dict) or not str(c.get("id") or "").strip():
            result.error(f"release_blocking.criteria[{i}] 缺 id")
            continue
        cls = str(c.get("class") or "").strip().lower()
        if cls in ADVISORY_CLASSES:
            result.error(
                f"release_blocking.criteria[{i}] ({c.get('id')}) class={cls!r} "
                f"属于建议级（{ '/'.join(ADVISORY_CLASSES) }）——普通建议不得设为 "
                "release-blocking，移到 advisory 或删掉"
            )
        elif cls not in BLOCKING_CLASSES:
            result.error(
                f"release_blocking.criteria[{i}] ({c.get('id')}) class={cls!r} 非法"
                f"——必须是阻断级 { '/'.join(BLOCKING_CLASSES) } 之一"
            )
        if not str(c.get("statement") or "").strip():
            result.error(
                f"release_blocking.criteria[{i}] ({c.get('id')}) 缺 statement"
                "（可判定的阻断条件描述）"
            )


def validate_dispatch_brief(
    brief_path: str | Path,
    *,
    role: str | None = None,
    phase: str | None = None,
    expected_sha256: str | None = None,
    project_registry_path: str | Path | None = None,
    requirement_index_path: str | Path | None = None,
) -> BriefValidationResult:
    """派发前硬门禁（fail-closed）。CC 派发入口与 Codex 包装脚本共用本函数。

    Args:
        brief_path: 派发单绝对路径。
        role: 调用方本轮角色，格式 '<backend>:<duty>'（如 'cc:implementer'、
            'codex:reviewer'）。用于和派发单的角色分配交叉核对，防派错人。
        phase: 调用方本轮阶段（如 build/review/fix），必须在派发单 allowed_phases 内。
        expected_sha256: 调用方持有的内容 hash；与派发单实算值不一致即拒绝
            （派发单被改动/版本错位时立即停止）。
        project_registry_path / requirement_index_path: 路径注入（测试与
            worktree 用真实文件，不用 Mock）。缺省用生产路径。
    """
    result = BriefValidationResult()

    # ── 1. 读取与解析（缺失/不可读/解析失败 → 拒绝，不静默） ──
    try:
        data, _body = parse_brief(brief_path)
    except BriefError as exc:
        result.error(str(exc))
        return result
    result.brief = data

    # ── 2. 内容 hash（调用方必须传；不匹配即拒绝） ──
    text = Path(brief_path).read_text(encoding="utf-8")
    actual_sha = compute_brief_sha256(text)
    result.sha256 = actual_sha
    raw_declared = data.get("content_sha256")
    # 注意：全数字 hash 会被 YAML 解析成 int（如 64 个 0 → 0），必须先判 None 再
    # str()，不能用 `or ""`（会把 int 0 吞成缺失）。
    declared = str(raw_declared).strip().lower() if raw_declared is not None else ""
    if not declared:
        result.error(
            "content_sha256 缺失——派发单落盘后按口径（剔除 content_sha256 行的全文"
            " sha256）计算并回填"
        )
    elif not re.fullmatch(r"[0-9a-f]{64}", declared):
        result.error(
            f"content_sha256 格式非法: {declared!r}——必须是 64 位十六进制"
            "（YAML 会把全数字串解析成整数，回填时给值加引号）"
        )
    elif declared != actual_sha:
        result.error(
            f"content_sha256 不匹配: 派发单声明 {declared}，实算 {actual_sha}"
            "——派发单在声明后被改动/回填错版本，重新计算并同步调用方"
        )
    expected = str(expected_sha256).strip().lower() if expected_sha256 is not None else ""
    if not expected:
        result.error(
            "expected_sha256 缺失——调用必须传内容 hash（派发单路径+角色+阶段+hash"
            " 四要素齐全才放行，防止无 hash 调用绕过完整性校验）"
        )
    elif expected != actual_sha:
        result.error(
            f"expected_sha256 不匹配: 调用方传 {expected}，"
            f"派发单实算 {actual_sha}——派发单版本与调用方预期错位，停止执行"
        )

    # ── 3. 基本字段 ──
    dispatch_id = str(data.get("dispatch_id") or "").strip()
    if not dispatch_id.startswith("DB-"):
        result.error(
            f"dispatch_id 非法: {dispatch_id!r}——应以 'DB-' 开头"
            "（如 DB-20260831-001-agentops28-r1）"
        )

    # ── 4. 模式与角色 ──
    mode = str(data.get("mode") or "").strip()
    if mode not in MODE_ROLES:
        result.error(
            f"mode 非法: {mode!r}——必须是 {'/'.join(MODE_ROLES)} 之一"
        )
    else:
        _validate_role_consistency(data, mode, result)

    final_verifier = str(data.get("final_verifier") or "").strip().lower()
    if final_verifier != "hermes":
        result.error(
            f"final_verifier={final_verifier!r} 非法——Final Verifier 固定为 Hermes"
            "（CC/Codex 只提供执行结果与证据分级，是否完成由 Hermes 裁决）"
        )

    # ── 5. 上游追溯 refs（只引用不复制；Task 引用必须存在） ──
    upstream = data.get("upstream") if isinstance(data.get("upstream"), dict) else {}
    if not upstream:
        result.error(
            "upstream 缺失——派发单必须引用追溯链"
            f"（{', '.join(REQUIRED_UPSTREAM_REFS)}），不得脱离 Task 独立派发"
        )
    for key in REQUIRED_UPSTREAM_REFS:
        vals = _as_str_list(upstream.get(key))
        if not vals:
            result.error(f"upstream.{key} 缺失——补齐追溯链引用（只放 ID，不复制正文）")
    task_ref = _as_str_list(upstream.get("task_ref"))
    if task_ref:
        _validate_task_ref(
            task_ref[0], result, project_registry_path=project_registry_path
        )
    req_refs = _as_str_list(upstream.get("requirement_refs"))
    if req_refs:
        _validate_requirement_refs(
            req_refs, result, requirement_index_path=requirement_index_path
        )

    # ── 6. 阶段 ──
    allowed_phases = _as_str_list(data.get("allowed_phases"))
    if not allowed_phases:
        result.error(
            "allowed_phases 缺失——派发单必须声明本轮允许的阶段"
            "（如 [build, review, fix]），未声明即不允许"
        )
    if phase is not None:
        phase = str(phase).strip()
        if allowed_phases and phase not in allowed_phases:
            result.error(
                f"phase={phase!r} 不在派发单 allowed_phases={allowed_phases} 内"
                "——修正派发阶段或更新派发单"
            )

    # ── 7. 调用方角色交叉核对 ──
    if role is not None:
        m = _ROLE_RE.match(str(role).strip())
        if not m:
            result.error(
                f"role 格式非法: {role!r}——应为 '<backend>:<duty>'，如 "
                "'cc:implementer' / 'codex:reviewer'"
            )
        else:
            backend, duty = m.group(1), m.group(2)
            impl_raw = str(data.get("implementer") or "").strip().lower()
            rev_raw = data.get("reviewer")
            rev = (
                "none"
                if rev_raw in (None, "", "none", "None")
                else str(rev_raw).strip().lower()
            )
            if duty == "implementer" and backend != impl_raw:
                result.error(
                    f"role={role!r} 与派发单 implementer={impl_raw!r} 不符"
                    "——派错人了：该轮 Implementer 不是本后端"
                )
            if duty == "reviewer":
                if rev == "none":
                    result.error(
                        f"role={role!r} 但派发单是 solo 模式（reviewer=none），"
                        "本轮无独立 Reviewer 角色"
                    )
                elif backend != rev:
                    result.error(
                        f"role={role!r} 与派发单 reviewer={rev!r} 不符"
                        "——派错人了：该轮 Reviewer 不是本后端"
                    )

    # ── 8. 范围 / 禁止事项 / 输入 / 交接物 / 验收 / 定向修复 / 停止条件 ──
    for key, hint in (
        ("scope", "本轮做什么（文件/模块/仓库边界）"),
        ("prohibitions", "明确不许做的事（越界即停）"),
        ("inputs", "本轮输入（权威记录路径/上游产物）"),
        ("handoffs", "交接物（给下一轮/Reviewer 的产物清单）"),
        ("stop_conditions", "遇到什么必须停下交回 Hermes 裁决"),
    ):
        if not _as_str_list(data.get(key)):
            result.error(f"{key} 缺失——补齐：{hint}")

    acceptance = data.get("acceptance")
    if not isinstance(acceptance, list) or not acceptance:
        result.error(
            "acceptance 缺失——至少一条验收命令及 PASS 判据"
            "（每条含 command 与 pass_when）"
        )
    else:
        for i, a in enumerate(acceptance, 1):
            if not isinstance(a, dict):
                result.error(f"acceptance[{i}] 必须是映射（command + pass_when）")
                continue
            if not str(a.get("command") or "").strip():
                result.error(f"acceptance[{i}] 缺 command（可复现的验收命令）")
            if not str(a.get("pass_when") or "").strip():
                result.error(f"acceptance[{i}] 缺 pass_when（PASS 判据）")

    targeted_fix = data.get("targeted_fix")
    tf_rule = ""
    if isinstance(targeted_fix, dict):
        tf_rule = str(targeted_fix.get("rule") or "").strip()
    elif isinstance(targeted_fix, str):
        tf_rule = targeted_fix.strip()
    if not tf_rule:
        result.error(
            "targeted_fix.rule 缺失——必须写明定向修复规则"
            "（Reviewer 只修/只复验被点名的项，不做顺手重构）"
        )

    _validate_release_blocking(data, result)

    # fail-closed 汇总：只有零错误才算通过（warnings 不阻断，但已留痕）。
    result.ok = not result.errors
    return result


# ---------------------------------------------------------------------------
# CLI 入口（Codex 与人工复验共用；CC 派发入口在 cc_agent_tool 内直接调函数）
# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        prog="cli_agents.dispatch_brief",
        description=(
            "统一派发执行单 fail-closed 校验器（D-20260831-003）。"
            "CC/Codex 共用；校验失败输出可执行的修复指引并以退出码 2 结束。"
        ),
    )
    parser.add_argument("brief", help="派发单绝对路径")
    parser.add_argument("--role", help="调用方本轮角色，如 cc:implementer / codex:reviewer")
    parser.add_argument("--phase", help="调用方本轮阶段，如 build / review / fix")
    parser.add_argument("--expected-sha256", dest="expected_sha256", help="调用方持有的内容 hash")
    parser.add_argument(
        "--project-registry",
        dest="project_registry_path",
        default=None,
        help="项目注册表路径覆盖（默认 cli_agents/project_registry.json）",
    )
    parser.add_argument(
        "--requirement-index",
        dest="requirement_index_path",
        default=None,
        help="requirement_index.json 路径覆盖（默认 task-system 生产路径）",
    )
    args = parser.parse_args(argv)

    result = validate_dispatch_brief(
        args.brief,
        role=args.role,
        phase=args.phase,
        expected_sha256=args.expected_sha256,
        project_registry_path=args.project_registry_path,
        requirement_index_path=args.requirement_index_path,
    )
    payload: dict[str, Any] = {
        "ok": result.ok,
        "sha256": result.sha256,
        "errors": result.errors,
        "warnings": result.warnings,
    }
    if result.ok and isinstance(result.brief, dict):
        payload["dispatch_id"] = result.brief.get("dispatch_id")
        payload["mode"] = result.brief.get("mode")
        payload["implementer"] = result.brief.get("implementer")
        payload["reviewer"] = result.brief.get("reviewer")
        payload["task_ref"] = (
            result.brief.get("upstream", {}).get("task_ref")
            if isinstance(result.brief.get("upstream"), dict)
            else None
        )
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0 if result.ok else 2


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
