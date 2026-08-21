"""§1 终态分类器：classify_outcome 纯函数。

[USER-PATCH: cc-reliability-v2-20260821] SPEC-CC-SDK-RELIABILITY-V2 §3.2（修正移植）。
从旧分支 feat/cc-sdk-reliability 83736a5559 移植 classify_outcome，按 v2 语义适配：

- 中间事件（thinking_tokens 等）不触发失败——治 main 上 7 条 thinking_tokens
  正常收尾被误判 failed 的误报（旧 main inline 逻辑 `subtype not in ("", "success")`
  一刀切）。
- api_error_status 优先于 subtype：401/403/400 即便 subtype=success 也判失败
  （治生产 7 条 401 假 success）。
- error_max_turns 二义语义（v2 R-1-5，与旧分支不同）：有实质产出 →
  outcome=done_max_turns（警告级，exit_code=0 保留输出）；无产出 → failed。
- 未知 subtype 一律 fail-safe 判失败并保留原始 error（v2 R-1-3：未知 error
  类型不得判成功）。
- thinking_tokens 中间事件收尾（v2 R-1-4）：有产出 → success；无产出 →
  cancelled（非 failed）。
- hook_response 良性终态（复审修复 20260821）：Stop hook 回调产生的合法终态
  subtype——CC 任务实际已完成且可携带正常正文（生产实测 subtype=hook_response +
  stdout='OK' 曾被未知-subtype fail-safe 误判 failed）。有产出 → success；
  无产出 → failed（保留 error 信息）。

纯函数、无 IO：claude_sdk.py 与 claude_code.py 两个后端共用（回放 fixture 里
error_max_turns 误判样本来自 claude_code 后端——default_backend 就是它）。
分类依据摘要（reason）随 Outcome 返回，由 executor 写入 tasks.db outcome_reason。
"""

from __future__ import annotations

from dataclasses import dataclass

# [USER-PATCH: cc-reliability-v2-20260821] §1.2 中间事件 subtype：不参与终态判定。
# SDK 消息流里 ResultMessage 的 subtype 可能被中间事件（thinking_tokens 等）覆盖，
# main 实测 7 条 thinking_tokens 正常收尾任务因此被误判 failed。
INTERMEDIATE_SUBTYPES = frozenset({
    "thinking_tokens",
    "progress",
    "system",
    "session_state_changed",
    "task_started",
    "task_updated",
    "task_progress",
    "task_notification",
    "api_retry",
})

# [USER-PATCH: cc-reliability-v2-20260821] §1.2 终态 subtype（参与 outcome 判定）。
TERMINAL_SUBTYPES = frozenset({
    "success",
    "error",
    "error_max_turns",
    "error_during_execution",
    "error_max_budget_usd",
    "budget_exceeded",
})

# [USER-PATCH: cc-reliability-v2-20260821] 良性终态 subtype（复审修复）：
# 合法的非常规终态——CC 任务已真实完成，但 ResultMessage.subtype 不是 success。
# hook_response：Stop hook 回调（notify-stop.sh 等）产生的终态 subtype，主循环
# 已结束、正文可正常携带（生产实测 stdout='OK' 曾被未知-subtype fail-safe 误判
# failed）。与 INTERMEDIATE_SUBTYPES 的区别：它是真终点信号（非中间事件覆盖流），
# 无产出时判 failed 而非 cancelled——到达终点却零产出属空返回防御语义，
# 不是"未完成"。与 TERMINAL_SUBTYPES 的区别：成员不映射到固定 outcome，
# 按有无产出二分（有 → success；无 → failed）。
BENIGN_TERMINAL_SUBTYPES = frozenset({"hook_response"})

# [USER-PATCH: cc-reliability-v2-20260821] §2.3 认证/模型类错误一律不重试、不判成功。
# api_error_status 优先于 subtype：401/403/400 即便 subtype=success 也判失败并归类
# （生产 7 条 401 任务 subtype 居然是 success，只有 api_error_status 能正确归类）。
_AUTH_FAILURE_STATUSES = frozenset({401, 403})
_MODEL_INCOMPATIBLE_STATUSES = frozenset({400})

# outcome 词汇表（v2）：
#   success        正常完成（含中间事件正常收尾且有产出）
#   failed         失败（含未知 subtype fail-safe）
#   done_max_turns 到达 max_turns 上限但有实质产出（警告级，输出保留）
#   cancelled      中间事件收尾且无任何产出（未完成但非错误）
#   budget_exceeded 预算护栏触发
OUTCOME_SUCCESS = "success"
OUTCOME_FAILED = "failed"
OUTCOME_DONE_MAX_TURNS = "done_max_turns"
OUTCOME_CANCELLED = "cancelled"
OUTCOME_BUDGET_EXCEEDED = "budget_exceeded"


@dataclass
class Outcome:
    """[USER-PATCH: cc-reliability-v2-20260821] classify_outcome 的终态分类结果。

    exit_code: 0=成功/输出保留路径；1=失败路径（cancelled 也走 1——无可用产出，
      但 outcome 字段区分 cancelled 与 failed，不让二者混同）。
    outcome: OUTCOME_* 词汇表之一，持久化到 tasks.outcome。
    error_category: 细分归类（auth_error / max_turns_reached / unknown_subtype /
      hook_response_no_output / empty_success / missing_output / stop_reason /
      execution_error / None）。
    error_msg: 失败时的错误正文（成功/警告路径为 None，警告文案进 reason——
      SpawnOutput.error 必须只在 exit_code!=0 时非空，否则 cc_agent_tool 的
      is_success=(exit_code==0 and not error) 会把警告级误标为 error）。
    reason: 分类依据摘要，入库 tasks.outcome_reason 供人工审计。
    """

    exit_code: int
    outcome: str
    error_category: str | None
    error_msg: str | None
    reason: str


def classify_outcome(
    *,
    subtype: str,
    is_error: bool,
    api_error_status: int | None,
    errors: list[str],
    stop_reason: str | None,
    result_text: str,
    actions: list,
    num_turns: int,
    cost: float,
) -> Outcome:
    """[USER-PATCH: cc-reliability-v2-20260821] §1 终态判定纯函数（v2 修正移植）。

    规则优先级（高 → 低）：
    1. api_error_status 优先：401→auth_error，403→auth_exhausted，400→
       model_incompatible（即便 subtype=success）。
    2. budget_exceeded → budget_exceeded。
    3. error_max_turns 二义语义（R-1-5）：有实质产出（正文/动作/轮次>1）→
       done_max_turns 警告级保留输出；无产出 → failed。
    4. error_during_execution → failed（提取 errors[] 正文）。
    5. subtype=error / is_error → failed（保留原始 errors）。
    6. 良性终态 subtype（hook_response 等，复审修复）：有实质产出（result_text
       或 actions）→ success；无产出 → failed 并保留原始 error。
    7. 未知 subtype（非空、非 success、不在中间/良性/终态已知集合）→ fail-safe
       failed + 保留原始 subtype/errors（R-1-3：未知 error 不得判成功）。
    8. 中间事件收尾（thinking_tokens 等，R-1-4）：有产出 → success；无产出 →
       cancelled（不误判 failed）。
    9. stop_reason in (max_tokens, error) → failed。
    10. 秒级空成功兜底（无正文无动作 num_turns<=1）→ failed（假成功防御）。
    11. 有 actions 无正文 → failed（R004）。
    12. 默认 success。
    """
    subtype = subtype or ""
    errors = errors or []
    has_text = bool(result_text)
    has_actions = bool(actions)
    turns = num_turns or 0
    detail = "; ".join(errors)

    # 规则1: [USER-PATCH: cc-reliability-v2-20260821] §1.2 规则3 + §2.3
    if api_error_status in _AUTH_FAILURE_STATUSES:
        cat = "auth_error" if api_error_status == 401 else "auth_exhausted"
        return Outcome(
            1, OUTCOME_FAILED, cat,
            f"ClaudeSDK subtype={subtype or 'unknown'} api_status={api_error_status}: {detail[:2000]}",
            f"api_error_status={api_error_status} 优先于 subtype={subtype or 'unknown'} → {cat}",
        )
    if api_error_status in _MODEL_INCOMPATIBLE_STATUSES:
        return Outcome(
            1, OUTCOME_FAILED, "model_incompatible",
            f"ClaudeSDK subtype={subtype or 'unknown'} api_status={api_error_status} (model_incompatible): {detail[:2000]}",
            f"api_error_status=400 优先于 subtype={subtype or 'unknown'} → model_incompatible",
        )

    # 规则2: budget_exceeded（沿自 sdk-error-detection-20260706）
    if subtype == "budget_exceeded":
        return Outcome(
            1, OUTCOME_BUDGET_EXCEEDED, "budget_exceeded",
            f"budget exceeded (total_cost_usd={cost})",
            f"subtype=budget_exceeded (total_cost_usd={cost})",
        )

    # 规则3: [USER-PATCH: cc-reliability-v2-20260821] R-1-5 error_max_turns 二义语义。
    # 与旧分支（一律 done_with_limit）不同：v2 要求无产出判 failed——到达上限且
    # 什么都没做出来不是"完成"。num_turns>1 视为实质产出证据（跑过多轮工具迭代）。
    if subtype == "error_max_turns":
        if has_text or has_actions or turns > 1:
            return Outcome(
                0, OUTCOME_DONE_MAX_TURNS, "max_turns_reached",
                None,
                f"error_max_turns 且有实质产出(num_turns={turns}) → done_max_turns（警告级，输出保留）",
            )
        return Outcome(
            1, OUTCOME_FAILED, "max_turns_no_output",
            f"ClaudeSDK subtype=error_max_turns: 到达 max_turns 上限且无任何产出 (num_turns={turns})",
            f"error_max_turns 且无正文无动作 num_turns={turns} → failed",
        )

    # 规则4: error_during_execution 提取 errors[] 正文
    if subtype == "error_during_execution":
        return Outcome(
            1, OUTCOME_FAILED, "execution_error",
            f"ClaudeSDK subtype=error_during_execution: {detail[:2000]}",
            "subtype=error_during_execution，errors[] 已保留 → failed",
        )

    # 规则5: subtype=error / is_error（沿自 sdk-error-detection-20260706 R001）
    if subtype == "error" or is_error:
        return Outcome(
            1, OUTCOME_FAILED, "error",
            f"ClaudeSDK subtype={subtype or 'unknown'} api_status={api_error_status}: {detail[:2000]}",
            f"subtype={subtype or 'unknown'}/is_error={is_error}，原始 errors 已保留 → failed",
        )

    # 规则6: [USER-PATCH: cc-reliability-v2-20260821] 良性终态 subtype（复审修复）。
    # hook_response 是 Stop hook 回调产生的合法终态 subtype：CC 主循环已结束、任务
    # 实际完成，正文可正常携带（生产实测 subtype=hook_response + stdout='OK' 曾被
    # 下方未知-subtype fail-safe 误判 failed——test_spawn_real_ok 全量跑偶发失败根因）。
    # 有实质产出（result_text 或 actions）→ success；无产出 → failed 并保留原始
    # error（不判 cancelled：hook_response 是终点信号，零产出属空返回防御语义，
    # 而非"流被中间事件覆盖、终态未到"的未完成态）。
    if subtype in BENIGN_TERMINAL_SUBTYPES:
        if has_text or has_actions:
            return Outcome(
                0, OUTCOME_SUCCESS, None, None,
                f"subtype={subtype}（Stop hook 回调良性终态）且有产出 → success",
            )
        return Outcome(
            1, OUTCOME_FAILED, "hook_response_no_output",
            f"ClaudeSDK subtype={subtype} api_status={api_error_status}: {detail[:2000]}",
            f"subtype={subtype}（Stop hook 回调终态）无正文无动作 → failed，原始 error 保留",
        )

    # 规则7: [USER-PATCH: cc-reliability-v2-20260821] R-1-3 未知 subtype fail-safe。
    # 非空、非 success、不在已知中间/良性/终态集合 → 一律判失败并保留原始信息供人工判定。
    # 权衡：CC 未来新增良性 subtype 会被保守判失败（误报）——但假成功的代价
    # （Hermes 把失败任务当完成收敛）高于误报，SPEC 明确选择 fail-safe。
    if subtype and subtype != "success" and subtype not in INTERMEDIATE_SUBTYPES:
        return Outcome(
            1, OUTCOME_FAILED, "unknown_subtype",
            f"ClaudeSDK subtype={subtype} api_status={api_error_status}: {detail[:2000]}",
            f"未知 subtype={subtype}（不在已知中间/良性/终态集合）→ fail-safe 判失败，原始 error 保留",
        )

    # 规则8: [USER-PATCH: cc-reliability-v2-20260821] R-1-4 中间事件收尾。
    # thinking_tokens 等中间事件作为最终 subtype（SDK 流被中间事件覆盖）：
    # 有产出 → success（main 曾全部误判 failed）；无产出 → cancelled（非 failed）。
    if subtype in INTERMEDIATE_SUBTYPES:
        if has_text or has_actions:
            return Outcome(
                0, OUTCOME_SUCCESS, None, None,
                f"中间事件 subtype={subtype} 正常收尾且有产出 → success",
            )
        return Outcome(
            1, OUTCOME_CANCELLED, None, None,
            f"中间事件 subtype={subtype} 收尾且无正文无动作 → cancelled（非失败）",
        )

    # 规则9: stop_reason max_tokens/error（沿自 sdk-error-detection-20260706）
    if stop_reason in ("max_tokens", "error"):
        return Outcome(
            1, OUTCOME_FAILED, "stop_reason",
            f"ClaudeSDK stop_reason={stop_reason}: 响应未正常完成",
            f"stop_reason={stop_reason} → 响应未正常完成，判失败",
        )

    # 规则10: 秒级空成功兜底（沿自 cc-sdk-empty-success-retry-20260707 Bug B）
    if not has_text and not has_actions and turns <= 1 and subtype in ("", "success"):
        return Outcome(
            1, OUTCOME_FAILED, "empty_success",
            (
                f"ClaudeSDK 秒级空返回: num_turns={num_turns} 无正文无动作 (subtype={subtype})"
            ),
            "空成功(无正文无动作 num_turns<=1) → 假成功防御判失败",
        )

    # 规则11: 有 actions 无正文（沿自 sdk-error-detection-20260706 R004）
    if not has_text and has_actions:
        return Outcome(
            1, OUTCOME_FAILED, "missing_output",
            f"SDK 正文回传失败: actions={len(actions)} 但 stdout 为空 (subtype={subtype})",
            f"有 actions({len(actions)}) 无正文 → 判失败",
        )

    # 规则12: 默认成功
    return Outcome(0, OUTCOME_SUCCESS, None, None, "subtype=success 正常完成")
