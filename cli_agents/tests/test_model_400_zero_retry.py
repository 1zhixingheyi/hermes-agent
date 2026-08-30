"""[USER-PATCH: cc-backend-followup-20260830] 需求A 回归：确定性模型 400 零重连。

施工单 cc-backend-reliability-followup-20260830 需求 A：
- 明确的模型不兼容/模型不存在 400（结构化 status/code 优先，文本仅守旧回退）
  不得进入连接重试、auth 重试、429 退避或 retry_pending；一次失败直接进入
  现有 outcome 终态。
- 边界：401/403 保持 0ac57d6462 语义（最多 1 次立即重建）；429/1302/1308
  保持 30/60/90 ×3；`14003` 等数字不得被 `400` 子串误判；网络断连仍只重连一次。

测试全部用假异常/假 result 注入（无真实 API 调用）。
"""

from unittest.mock import patch

import pytest

from cli_agents.backends.claude_sdk import ClaudeSDKBackend

# ── 测试 helper（与 test_claude_sdk.py 同款，保持本文件自包含）──

_GOOD_RESULT = {
    "result_text": "ok", "session_id": "s1", "usage": {},
    "cost": 0.0, "num_turns": 2, "actions": ["读 /tmp/x"],
    "is_error": False, "subtype": "success", "errors": [],
    "api_error_status": None, "stop_reason": None,
}


def _fake_success(api_error_status=None, subtype="success", errors=None):
    """构造一次 query 的假返回（假 success 形态可带 api_error_status）。"""
    return {
        "result_text": "", "session_id": "s1", "usage": {},
        "cost": 0.0, "num_turns": 1, "actions": [],
        "is_error": False, "subtype": subtype, "errors": errors or [],
        "api_error_status": api_error_status, "stop_reason": None,
    }


def _seq_query(values):
    """按序列驱动 _async_query：BaseException → 抛出，dict → 返回。"""
    it = iter(values)

    async def _call(task, sid, **kw):
        v = next(it)
        if isinstance(v, BaseException):
            raise v
        return v

    return _call


class _HTTP400Error(RuntimeError):
    """模拟带结构化 status_code 的异常（如 httpx 包装的 API 应答异常）。"""

    status_code = 400


class _HTTP429Error(RuntimeError):
    status_code = 429


# ── 异常形态：结构化 status/code 优先 ──────────────────────

def test_model_400_structured_code_zero_reconnect():
    """结构化 status_code=400 → 零重连：query 只发起 1 次、不重建 client、
    不 invalidate（连接没断，400 是 API 确定性应答），直接终态失败。"""
    b = ClaudeSDKBackend()
    boom = _seq_query([_HTTP400Error("API Error: 400")])
    with patch.object(b, "_ensure_client") as mock_ensure, \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=boom) as mock_q:
        out = b.spawn("t", timeout=5)

    assert out.exit_code == -1
    assert "model 错误" in (out.error or "") and "零重连" in (out.error or "")
    assert mock_q.call_count == 1          # 0 次重试
    assert mock_ensure.call_count == 1     # 只有 spawn 头部那次，无重建
    mock_inv.assert_not_called()           # 连接没断，不 invalidate


def test_model_400_structured_via_response_attr():
    """结构化状态码在 exc.response.status_code（httpx.HTTPStatusError 形态）。"""

    class _Resp:
        status_code = 400

    class _Wrapped(RuntimeError):
        response = _Resp()

    b = ClaudeSDKBackend()
    boom = _seq_query([_Wrapped("request failed")])
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=boom) as mock_q:
        out = b.spawn("t", timeout=5)

    assert out.exit_code == -1 and "零重连" in (out.error or "")
    assert mock_q.call_count == 1
    mock_inv.assert_not_called()


def test_model_400_string_code_attribute():
    """code 为数字 str（"400"）同样按结构化命中。"""

    class _StrCode(RuntimeError):
        code = "400"

    b = ClaudeSDKBackend()
    boom = _seq_query([_StrCode("bad request")])
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client"), \
         patch.object(b, "_async_query", side_effect=boom) as mock_q:
        out = b.spawn("t", timeout=5)
    assert out.exit_code == -1 and "零重连" in (out.error or "")
    assert mock_q.call_count == 1


# ── 异常形态：文本守旧回退 ─────────────────────────────────

def test_model_400_text_fallback_zero_reconnect():
    """无结构化属性 + 文本含模型关键词 → 零重连（word-boundary 由关键词表保证，
    不裸匹配 "400" 子串）。"""
    b = ClaudeSDKBackend()
    boom = _seq_query([RuntimeError(
        'API Error: 400 {"type":"error","message":"model not found"}'
    )])
    with patch.object(b, "_ensure_client") as mock_ensure, \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=boom) as mock_q:
        out = b.spawn("t", timeout=5)

    assert out.exit_code == -1 and "零重连" in (out.error or "")
    assert mock_q.call_count == 1
    assert mock_ensure.call_count == 1
    mock_inv.assert_not_called()


def test_model_incompatible_keyword_without_400_number():
    """文本只含模型关键词、无 400 数字（如 404 形态的 no such model）→ 同样
    确定性模型错误，零重连。"""
    b = ClaudeSDKBackend()
    boom = _seq_query([RuntimeError("no such model: glm-x.9-not-exist")])
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client"), \
         patch.object(b, "_async_query", side_effect=boom) as mock_q:
        out = b.spawn("t", timeout=5)
    assert out.exit_code == -1 and "零重连" in (out.error or "")
    assert mock_q.call_count == 1


# ── 边界：不误判 ──────────────────────────────────────────

def test_14003_not_misjudged_as_model_400():
    """施工单点名边界：`14003` 等数字不得被 `400` 子串误判——14003 无模型
    关键词、无结构化 code → 落回 reconnect 语义（重连 1 次后成功）。"""
    b = ClaudeSDKBackend()
    seq = _seq_query([
        RuntimeError("some 14003 error occurred"),  # 不命中模型 400
        _GOOD_RESULT,                               # 重连 1 次后成功
    ])
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client"), \
         patch.object(b, "_async_query", side_effect=seq) as mock_q, \
         patch.object(b, "_is_reconnectable", return_value=True):
        out = b.spawn("t", timeout=5)

    assert out.exit_code == 0
    assert mock_q.call_count == 2  # 首次 + 重连 1 次（现状语义保持）


def test_plain_400_text_without_model_marker_still_reconnects():
    """裸 "400" 文本但无模型关键词（非明确模型错误）→ 保守走 reconnect 1 次
    （文本回退只认模型关键词，防误伤其他 400 语义）。"""
    b = ClaudeSDKBackend()
    seq = _seq_query([
        RuntimeError("API Error: 400 bad request"),
        _GOOD_RESULT,
    ])
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client"), \
         patch.object(b, "_async_query", side_effect=seq) as mock_q, \
         patch.object(b, "_is_reconnectable", return_value=True):
        out = b.spawn("t", timeout=5)

    assert out.exit_code == 0
    assert mock_q.call_count == 2


def test_structured_429_code_does_not_hit_model_branch(monkeypatch):
    """结构化 status_code=429 + 限流文本 → 走 429 退避（模型判定只认 400）。"""
    b = ClaudeSDKBackend()
    monkeypatch.setattr(b, "_rate_limit_sleep", lambda attempt: None)
    boom = _seq_query([_HTTP429Error("too many requests")] * 4)
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client"), \
         patch.object(b, "_async_query", side_effect=boom) as mock_q:
        out = b.spawn("t", timeout=5)

    assert out.exit_code == -1 and "429" in (out.error or "")
    assert mock_q.call_count == 4  # 1 + 3 次退避（429 语义不变）


def test_rate_limit_text_beats_model_branch_when_both_markers():
    """顺序保证：状态码 400 + 消息含 "1302"（智谱限流码双口径形态）→ 429 判定
    先于模型 400 判定执行，仍走退避（施工单：429/1302 保持 30/60/90 ×3）。"""
    b = ClaudeSDKBackend()
    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr(b, "_rate_limit_sleep", lambda attempt: None)
    try:
        boom = _seq_query([_HTTP400Error(
            'request failed: {"error":{"code":"1302","message":"rate limited"}}'
        )] * 4)
        with patch.object(b, "_ensure_client"), \
             patch.object(b, "_invalidate_client"), \
             patch.object(b, "_async_query", side_effect=boom) as mock_q:
            out = b.spawn("t", timeout=5)
        assert out.exit_code == -1 and "429" in (out.error or "")
        assert mock_q.call_count == 4
    finally:
        monkeypatch.undo()


# ── 与 0ac 语义（401/403）不冲突 ──────────────────────────

def test_auth_401_semantics_unchanged_with_model_branch_present():
    """复核：新增模型 400 分支后，401/403 的 invalidate + 立即重建 1 次语义
    （0ac57d6462）原样保留。"""
    b = ClaudeSDKBackend()
    seq = _seq_query([
        RuntimeError("HTTP 401 Unauthorized"),  # 旧 key 凭证失效
        _GOOD_RESULT,                           # 重建后走新 key 成功
    ])
    with patch.object(b, "_ensure_client") as mock_ensure, \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=seq) as mock_q:
        out = b.spawn("t", timeout=5)

    assert out.exit_code == 0
    assert mock_q.call_count == 2
    assert mock_ensure.call_count == 2  # spawn 头部 + auth 重连重建
    mock_inv.assert_called_once()       # auth 路径 invalidate 保持


# ── result 形态：400 假 success 不进空返回重试 ─────────────

def test_result_model_400_fake_success_skips_empty_retry():
    """result 带 api_error_status=400 的假 success（空正文/num_turns<=1/
    subtype=success）→ 不得掉进 _is_empty_success 的 3 次重试，一次即 break
    进入 classify_outcome：outcome=failed/model_incompatible。"""
    b = ClaudeSDKBackend()
    fake = _fake_success(api_error_status=400)
    single = _seq_query([fake])
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client") as mock_inv, \
         patch.object(b, "_async_query", side_effect=single) as mock_q:
        out = b.spawn("t", timeout=5)

    assert mock_q.call_count == 1  # 零重试（不含空返回重试）
    mock_inv.assert_not_called()   # 非凭证问题，不 invalidate
    outcome_arts = [a for a in out.artifacts
                    if isinstance(a, dict) and a.get("type") == "outcome"]
    assert outcome_arts, "应有 outcome artifact"
    assert outcome_arts[0]["outcome"] == "failed"
    assert outcome_arts[0]["error_category"] == "model_incompatible"
    assert out.exit_code != 0


def test_result_model_400_real_error_terminates_once():
    """result 真错误形态（subtype=error_during_execution + api_error_status=400
    + errors 带模型信息）→ 同样 1 次、终态 failed/model_incompatible。"""
    b = ClaudeSDKBackend()
    fake = _fake_success(api_error_status=400, subtype="error_during_execution",
                         errors=["model not found: glm-x.9"])
    single = _seq_query([fake])
    with patch.object(b, "_ensure_client"), \
         patch.object(b, "_invalidate_client"), \
         patch.object(b, "_async_query", side_effect=single) as mock_q:
        out = b.spawn("t", timeout=5)

    assert mock_q.call_count == 1
    outcome_arts = [a for a in out.artifacts
                    if isinstance(a, dict) and a.get("type") == "outcome"]
    assert outcome_arts[0]["outcome"] == "failed"
    assert outcome_arts[0]["error_category"] == "model_incompatible"


# ── executor 层：模型 400 失败不进 retry_pending ───────────

def test_model_400_failure_not_rate_limit_for_retry_pending():
    """executor 的 should_retry_pending 入口判定 is_rate_limit_failure：
    模型 400 终态的 error/outcome 文本不含限流标记 → False，不进
    retry_pending/探测重派（防 backend 内零重试 + 探测重派双重"重试所有者"）。"""
    from cli_agents.base import SpawnOutput
    from cli_agents.retry_probe import is_rate_limit_failure

    out = SpawnOutput(
        run_id="r1", exit_code=-1,
        error="ClaudeSDKBackend model 错误(零重连): RuntimeError: "
              'API Error: 400 {"message":"model not found"}',
        artifacts=[{
            "type": "outcome", "outcome": "failed",
            "error_category": "model_incompatible",
            "reason": "api_error_status=400 model_incompatible",
        }],
    )
    assert is_rate_limit_failure(out) is False

    # 对照：真限流失败仍判 True（429 语义不变）
    out_429 = SpawnOutput(
        run_id="r2", exit_code=-1,
        error="ClaudeSDKBackend 429 rate limit: 重试 3 次后仍被限流",
        artifacts=[],
    )
    assert is_rate_limit_failure(out_429) is True
