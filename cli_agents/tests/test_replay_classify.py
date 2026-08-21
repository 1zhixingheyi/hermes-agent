"""§1 终态分类回放测试：classify_outcome 纯函数 + 生产数据回放（G2 门禁）。

[USER-PATCH: cc-reliability-v2-20260821] SPEC-CC-SDK-RELIABILITY-V2 §3.2（修正移植
自 83736a5559 test_replay_classify.py，期望按 v2 语义更新）。两类测试：

1. 生产回放（G2 / AC-1-1）：fixtures/replay_cases.json 由
   scripts/extract_replay_fixtures.py 从生产 ~/.hermes/cli_agents/tasks.db 只读
   提取的 15 条真实记录（7 thinking_tokens + 1 error_max_turns + 7 个 401 假
   success）+ 2 条 hook_response 构造回归样本（复审修复：生产 DB 无该 subtype
   记录，实测形态出现在 test_spawn_real_ok 真实 API 路径），驱动
   classify_outcome，断言判定符合 v2 §3.2 期望，17/17。

2. 分类纯函数单测（AC-1-2 + R-1-3/R-1-4/R-1-5 边界）：未知 error 保留原文判
   失败、thinking_tokens 无产出 → cancelled、error_max_turns 无产出 → failed、
   401/403/400 覆盖、常量成员、hook_response 良性终态二分（复审修复）。
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from cli_agents.outcome import (
    BENIGN_TERMINAL_SUBTYPES,
    INTERMEDIATE_SUBTYPES,
    TERMINAL_SUBTYPES,
    classify_outcome,
)

FIXTURES = Path(__file__).parent / "fixtures" / "replay_cases.json"


def _load_cases() -> list[dict]:
    data = json.loads(FIXTURES.read_text(encoding="utf-8"))
    return data["cases"]


_CASES = _load_cases()


def _classify(case: dict, *, result_text: str | None = None, actions: list | None = None):
    return classify_outcome(
        subtype=case["subtype"],
        is_error=case["is_error"],
        api_error_status=case["api_error_status"],
        errors=case["errors"],
        stop_reason=case["stop_reason"],
        result_text=(
            "CC 真实产出正文" if result_text is None
            else result_text
        ) if case["has_result_text"] or result_text else "",
        actions=["读 /a", "改 /b"] if case["has_actions"] else (actions or []),
        num_turns=case["num_turns"] or 0,
        cost=0.0,
    )


# ── G2: 生产数据回放（15 条真实记录，AC-1-1）──────────────

@pytest.mark.parametrize("case", _CASES, ids=[c["replay_id"] for c in _CASES])
def test_replay_classify_matches_v2_expectation(case):
    """G2/AC-1-1: 生产 tasks.db 真实记录 → classify_outcome 判定 == v2 §3.2 期望。"""
    outcome = _classify(case)
    exp = case["expected"]
    assert outcome.exit_code == exp["exit_code"], (
        f"{case['replay_id']}: exit_code 期望 {exp['exit_code']} 实得 {outcome.exit_code}"
    )
    assert outcome.outcome == exp["outcome"], (
        f"{case['replay_id']}: outcome 期望 {exp['outcome']} 实得 {outcome.outcome}"
    )
    assert outcome.error_category == exp["error_category"], (
        f"{case['replay_id']}: error_category 期望 {exp['error_category']} "
        f"实得 {outcome.error_category}"
    )


def test_replay_17_of_17_and_category_coverage():
    """G2 完备性：恰好 17 条（15 真实 + 2 构造），覆盖 v2 §3.2 全部期望 + main 曾 8/15 误判的样本。"""
    assert len(_CASES) == 17
    outcomes = {c["expected"]["outcome"] for c in _CASES}
    assert outcomes == {"success", "done_max_turns", "failed"}
    # 7 thinking_tokens + 1 error_max_turns + 7 auth_401 + 2 hook_response（构造）
    kinds = {
        "thinking_tokens": 0, "error_max_turns": 0, "auth_401": 0,
        "hook_response": 0,
    }
    for c in _CASES:
        if c["subtype"] == "thinking_tokens":
            kinds["thinking_tokens"] += 1
        elif c["subtype"] == "error_max_turns":
            kinds["error_max_turns"] += 1
        elif c["subtype"] == "hook_response":
            kinds["hook_response"] += 1
        elif c["api_error_status"] == 401:
            kinds["auth_401"] += 1
    assert kinds == {
        "thinking_tokens": 7, "error_max_turns": 1, "auth_401": 7,
        "hook_response": 2,
    }
    # 全部误判样本（source_status=failed / source_exit_code=1）修复后 exit_code 正确
    for c in _CASES:
        if c["source_exit_code"] == 1 and c["expected"]["exit_code"] == 0:
            assert c["source_status"] == "failed"  # main 曾误判失败的证据


def test_no_false_positive_failure_in_replay():
    """G2 核心：0 误报失败——thinking_tokens（CC 有真实产出）不能被判 failed。"""
    for c in _CASES:
        if c["subtype"] == "thinking_tokens":
            outcome = _classify(c)
            assert outcome.exit_code == 0 and outcome.outcome == "success", (
                f"{c['replay_id']}: thinking_tokens 误报失败（main 曾 7 条全误判，必须修复）"
            )


def test_no_false_success_in_replay():
    """G2 核心：0 假成功——401（subtype=success 但 api=401）必须判 failed+auth_error。"""
    for c in _CASES:
        if c["api_error_status"] == 401:
            outcome = _classify(c)
            assert outcome.exit_code == 1
            assert outcome.error_category == "auth_error"


# ── §1.2 分类常量成员校验 ─────────────────────────────────

def test_thinking_tokens_is_intermediate_not_terminal():
    """§1.2: thinking_tokens 是中间事件，不参与终态判定。"""
    assert "thinking_tokens" in INTERMEDIATE_SUBTYPES
    assert "thinking_tokens" not in TERMINAL_SUBTYPES


def test_terminal_subtypes_contains_core_four():
    """§1.2: 终态集合含 success/error/error_max_turns/error_during_execution。"""
    for s in ("success", "error", "error_max_turns", "error_during_execution"):
        assert s in TERMINAL_SUBTYPES


def test_intermediate_and_terminal_disjoint():
    """中间事件与终态集合不可重叠（否则判定歧义）。"""
    assert INTERMEDIATE_SUBTYPES.isdisjoint(TERMINAL_SUBTYPES)


def test_hook_response_is_benign_terminal_disjoint_from_others():
    """复审修复: hook_response ∈ BENIGN_TERMINAL_SUBTYPES，且与中间/终态集合
    不相交（重叠会改变规则命中顺序，判定歧义）。"""
    assert "hook_response" in BENIGN_TERMINAL_SUBTYPES
    assert BENIGN_TERMINAL_SUBTYPES.isdisjoint(INTERMEDIATE_SUBTYPES)
    assert BENIGN_TERMINAL_SUBTYPES.isdisjoint(TERMINAL_SUBTYPES)


# ── R-1-3 未知 error：fail-safe 判失败 + 原始 error 保留（AC-1-2）──

def test_unknown_error_subtype_fails_and_preserves_original_error():
    """AC-1-2: 未知 error 类型不得判成功——默认失败 + 保留原始 error 供人工判定。"""
    o = classify_outcome(
        subtype="error_something_new", is_error=False, api_error_status=None,
        errors=["原始错误正文 X9Y8"], stop_reason=None,
        result_text="", actions=[], num_turns=2, cost=0.1,
    )
    assert o.exit_code == 1 and o.outcome == "failed"
    assert o.error_category == "unknown_subtype"
    assert "error_something_new" in o.error_msg
    assert "原始错误正文 X9Y8" in o.error_msg  # 原始 error 保留
    assert "未知 subtype" in o.reason


def test_unknown_benign_subtype_also_fails_safe():
    """R-1-3 fail-safe 边界：非 error 前缀的未知 subtype 同样不判成功。"""
    o = classify_outcome(
        subtype="brand_new_event", is_error=False, api_error_status=None,
        errors=[], stop_reason=None, result_text="有正文", actions=[],
        num_turns=3, cost=0.1,
    )
    assert o.exit_code == 1 and o.outcome == "failed"
    assert o.error_category == "unknown_subtype"


# ── R-1-4 thinking_tokens：有产出 → success；无产出 → cancelled ──

def test_intermediate_subtype_with_output_is_success():
    """R-1-4: 中间事件 + 有产出 → success（main 修复点：曾误判 failed）。"""
    o = classify_outcome(
        subtype="thinking_tokens", is_error=False, api_error_status=None,
        errors=[], stop_reason=None,
        result_text="我读了文件", actions=["读 /a"], num_turns=5, cost=0.1,
    )
    assert o.exit_code == 0 and o.outcome == "success"
    assert o.error_category is None and o.error_msg is None


def test_intermediate_subtype_no_output_is_cancelled():
    """R-1-4: 中间事件收尾且无产出 → cancelled，不得误判 failed。"""
    o = classify_outcome(
        subtype="thinking_tokens", is_error=False, api_error_status=None,
        errors=[], stop_reason=None,
        result_text="", actions=[], num_turns=4, cost=0.1,
    )
    assert o.outcome == "cancelled"
    assert o.error_msg is None  # cancelled 非错误，不污染 SpawnOutput.error
    assert "cancelled" in o.reason


# ── R-1-5 error_max_turns 二义语义 ───────────────────────

def test_error_max_turns_with_output_is_done_max_turns():
    """R-1-5: 有实质产出 → done_max_turns（警告级，exit_code=0 输出保留）。"""
    o = classify_outcome(
        subtype="error_max_turns", is_error=False, api_error_status=None,
        errors=[], stop_reason=None,
        result_text="部分成果", actions=["读 /a"], num_turns=11, cost=0.5,
    )
    assert o.exit_code == 0
    assert o.outcome == "done_max_turns"
    assert o.error_category == "max_turns_reached"
    assert o.error_msg is None  # 警告级不得进 SpawnOutput.error（防 status=error 误标）
    assert "done_max_turns" in o.reason


def test_error_max_turns_turns_only_still_substantive():
    """R-1-5: 无正文无动作但 num_turns>1（多轮工具迭代）→ done_max_turns。

    回放样本 bc3a7bea16af 即此形态（num_turns=11，正文未捕获）。
    """
    o = classify_outcome(
        subtype="error_max_turns", is_error=False, api_error_status=None,
        errors=[], stop_reason=None,
        result_text="", actions=[], num_turns=11, cost=0.5,
    )
    assert o.exit_code == 0 and o.outcome == "done_max_turns"


def test_error_max_turns_no_output_fails():
    """R-1-5: 无产出（num_turns<=1 且无正文无动作）→ failed。"""
    o = classify_outcome(
        subtype="error_max_turns", is_error=False, api_error_status=None,
        errors=[], stop_reason=None,
        result_text="", actions=[], num_turns=1, cost=0.0,
    )
    assert o.exit_code == 1 and o.outcome == "failed"
    assert o.error_category == "max_turns_no_output"


# ── 复审修复：hook_response 良性终态（Stop hook 回调）─────

def test_hook_response_with_output_is_success():
    """复审修复: Stop hook 回调终态 + 有正文 → success。

    生产实测 subtype=hook_response + stdout='OK' 曾被未知-subtype fail-safe
    误判 failed（test_spawn_real_ok 全量跑偶发失败根因）。回归样本见
    fixtures/replay_cases.json synthetic_hook_response_with_output。
    """
    o = classify_outcome(
        subtype="hook_response", is_error=False, api_error_status=None,
        errors=[], stop_reason=None,
        result_text="OK", actions=[], num_turns=3, cost=0.1,
    )
    assert o.exit_code == 0 and o.outcome == "success"
    assert o.error_category is None and o.error_msg is None
    assert "hook_response" in o.reason


def test_hook_response_no_output_fails_with_dedicated_category():
    """复审修复: hook_response 终态零产出 → failed + hook_response_no_output。

    与中间事件（thinking_tokens）无产出 → cancelled 的区别：hook_response 是
    真终点信号，零产出属空返回防御语义（failed），不是"流被覆盖、终态未到"
    的未完成态（cancelled）。回归样本见 synthetic_hook_response_no_output。
    """
    o = classify_outcome(
        subtype="hook_response", is_error=False, api_error_status=None,
        errors=[], stop_reason=None,
        result_text="", actions=[], num_turns=1, cost=0.0,
    )
    assert o.exit_code == 1 and o.outcome == "failed"
    assert o.error_category == "hook_response_no_output"
    assert o.outcome != "cancelled"


# ── §1.2 规则单测（401/403/400/execution/errors 提取）──────

def test_error_during_execution_extracts_errors():
    """§1.2 规则4: error_during_execution 提取 errors[] 正文，不丢上下文。"""
    o = classify_outcome(
        subtype="error_during_execution", is_error=False, api_error_status=None,
        errors=["tool X failed", "traceback Y"], stop_reason=None,
        result_text="", actions=[], num_turns=3, cost=0.1,
    )
    assert o.exit_code == 1 and o.error_category == "execution_error"
    assert "tool X failed" in o.error_msg
    assert "traceback Y" in o.error_msg


def test_api_error_status_overrides_subtype():
    """§1.2 规则3: subtype=success 但 api=401 → failed+auth_error（生产 7 条假 success）。"""
    o = classify_outcome(
        subtype="success", is_error=True, api_error_status=401, errors=[],
        stop_reason=None, result_text="", actions=[], num_turns=1, cost=0.0,
    )
    assert o.exit_code == 1 and o.error_category == "auth_error"


def test_403_classified_as_auth_exhausted():
    """§2.3: 403 配额耗尽 → auth_exhausted（不重试）。"""
    o = classify_outcome(
        subtype="success", is_error=True, api_error_status=403, errors=[],
        stop_reason=None, result_text="", actions=[], num_turns=1, cost=0.0,
    )
    assert o.exit_code == 1 and o.error_category == "auth_exhausted"


def test_400_classified_as_model_incompatible():
    """§2.3: 400 模型不兼容 → model_incompatible（不重试）。"""
    o = classify_outcome(
        subtype="error", is_error=True, api_error_status=400,
        errors=["model glm-5.2 not supported on this endpoint"],
        stop_reason=None, result_text="", actions=[], num_turns=0, cost=0.0,
    )
    assert o.exit_code == 1 and o.error_category == "model_incompatible"


def test_plain_success_is_success():
    """正常 success 终态 + 有正文 → success。"""
    o = classify_outcome(
        subtype="success", is_error=False, api_error_status=None, errors=[],
        stop_reason="end_turn", result_text="完成了", actions=[],
        num_turns=3, cost=0.2,
    )
    assert o.exit_code == 0 and o.outcome == "success"


def test_budget_exceeded_category():
    """budget_exceeded → 专属 outcome。"""
    o = classify_outcome(
        subtype="budget_exceeded", is_error=False, api_error_status=None,
        errors=[], stop_reason=None, result_text="", actions=[],
        num_turns=5, cost=2.0,
    )
    assert o.exit_code == 1 and o.outcome == "budget_exceeded"


def test_empty_success_still_defended():
    """Bug B 假成功防御保留：空成功（无正文无动作 num_turns<=1）→ failed。"""
    o = classify_outcome(
        subtype="success", is_error=False, api_error_status=None, errors=[],
        stop_reason=None, result_text="", actions=[], num_turns=1, cost=0.0,
    )
    assert o.exit_code == 1 and o.error_category == "empty_success"


def test_actions_without_text_fails():
    """R004 保留：有 actions 无正文 → failed。"""
    o = classify_outcome(
        subtype="success", is_error=False, api_error_status=None, errors=[],
        stop_reason=None, result_text="", actions=["读 /a", "改 /b"],
        num_turns=6, cost=0.1,
    )
    assert o.exit_code == 1 and o.error_category == "missing_output"


def test_stop_reason_max_tokens_fails():
    """stop_reason=max_tokens → failed（响应未正常完成）。"""
    o = classify_outcome(
        subtype="success", is_error=False, api_error_status=None, errors=[],
        stop_reason="max_tokens", result_text="", actions=[], num_turns=2,
        cost=0.1,
    )
    assert o.exit_code == 1 and o.error_category == "stop_reason"
