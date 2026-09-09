"""H7 结果投影回归测试（SPEC-CC-SDK-RELIABILITY-V2 §3.1，AC-H7-1..4）。

[USER-PATCH: cc-reliability-v2-20260821] 复现"最终报告 + Stop-hook 自检文本并存"
的真实生产 JSONL 结构（证据：~/.claude/projects/.../012fe007-….jsonl 行
211/212/215——报告在前、isMeta Stop-hook feedback 在后、自检确认垫底），断言：

- AC-H7-1: 修复后通知正文 = 最终报告；同时用 naive last-text 对照证明
  修复前会取错（对照组 = ResultMessage.result 的等价选择）。
- AC-H7-2: 载荷含 session_id + result_ref，fetch_full_body 可从 JSONL 取回全文。
- AC-H7-3: 40KB+ 正文截断带显式标注 + result_ref。
- AC-H7-4: 同一任务重复投递只投递一次（event_id/delegation_id 去重）。

JSONL 结构按生产样本 1:1 构造（含 attachment/queue-operation 噪声条目）。
"""

from __future__ import annotations

import json
import queue as _queue_mod
import threading
import uuid as _uuid
from pathlib import Path

import pytest

from cli_agents.result_projection import (
    REPORT_BODY_LIMIT_BYTES,
    assemble_notification_result,
    fetch_full_body,
    select_report_text,
    session_jsonl_path,
)


@pytest.fixture(autouse=True)
def _isolate_hermes_home(tmp_path_factory, monkeypatch):
    """隔离 HERMES_HOME：防止 import tools.process_registry 时（ProcessRegistry
    __init__ 会 restore_undelivered_completions）把生产 state.db 的真实补投
    事件灌进本测试进程的 completion_queue（cli_agents/tests 无全局隔离，
    实测会混入生产 deleg 事件）。"""
    monkeypatch.setenv(
        "HERMES_HOME", str(tmp_path_factory.mktemp("h7_hermes_home") / "hermes"),
    )

# ── 生产 JSONL 结构构造（1:1 映射真实样本）─────────────────

REPORT_TEXT = (
    "# 任务交付报告\n\n改了什么：修复 X；\n为什么：根因 Y；\n"
    "怎么验证：pytest 全过；\n末尾含交付标准 5 项。"
)
SELF_CHECK_TEXT = "📋 自检确认（只读审计，无代码改动）：1. 不适用；2. 不适用；✅ 任务全部完成"
STOP_HOOK_FEEDBACK = (
    "Stop hook feedback:\n📋 交付前自检：\n1. 代码改动是否已通过语法检查？\n"
    "2. 是否跑了相关测试？\n…\n如果以上都确认，可以结束。"
)


def _assistant_entry(text: str, *, is_meta: bool = False, uuid: str | None = None) -> dict:
    entry = {
        "type": "assistant",
        "uuid": uuid or str(_uuid.uuid4()),
        "message": {"role": "assistant", "content": [{"type": "text", "text": text}]},
        "timestamp": "2026-08-21T10:00:00.000Z",
    }
    if is_meta:
        entry["isMeta"] = True
    return entry


def _user_entry(content, *, is_meta: bool = False) -> dict:
    entry = {
        "type": "user",
        "uuid": str(_uuid.uuid4()),
        "message": {"role": "user", "content": content},
        "timestamp": "2026-08-21T10:00:00.000Z",
    }
    if is_meta:
        entry["isMeta"] = True
    return entry


def _noise_entry(kind: str = "attachment") -> dict:
    return {"type": kind, "uuid": str(_uuid.uuid4())}


def _production_shaped_entries() -> list[dict]:
    """生产样本 012fe007 的 1:1 结构：报告在前、isMeta feedback 在后、自检垫底。"""
    return [
        _user_entry("执行审计任务\n\n---\n\n# 后端交付标准…"),
        _assistant_entry("过程文本：先读文件…"),
        _assistant_entry(REPORT_TEXT),                      # ← 行211：完整报告
        _user_entry(STOP_HOOK_FEEDBACK, is_meta=True),      # ← 行212：isMeta feedback
        _assistant_entry(SELF_CHECK_TEXT),                  # ← 行215：自检（曾被误选）
        _noise_entry("attachment"),
        _noise_entry("last-prompt"),
    ]


def _naive_last_assistant_text(entries: list[dict]) -> str:
    """修复前行为对照：取最后一条非 meta assistant text（ResultMessage.result
    在 Stop-hook 循环后的等价投影——生产故障正是它选中了自检文本）。"""
    for entry in reversed(entries):
        if entry.get("type") == "assistant" and not entry.get("isMeta"):
            content = (entry.get("message") or {}).get("content")
            if isinstance(content, list):
                for block in content:
                    if (
                        isinstance(block, dict)
                        and block.get("type") == "text"
                        and block.get("text")
                    ):
                        return block["text"]
    return ""


# ── AC-H7-1: 报告 + Stop-hook 自检并存 → 通知正文 = 最终报告 ──

def test_select_report_text_picks_report_not_self_check():
    """AC-H7-1 核心回归：选择器取完整报告，排除 Stop-hook 响应。"""
    entries = _production_shaped_entries()
    selection = select_report_text(entries)

    # 修复前取错（对照组必须红：naive last-text = 自检文本）
    assert _naive_last_assistant_text(entries) == SELF_CHECK_TEXT
    # 修复后取对（正文 = 报告生成段拼接，含过程文本 + 报告）
    assert REPORT_TEXT in selection.text
    assert SELF_CHECK_TEXT not in selection.text
    assert selection.skipped_stop_hook_texts == 1
    assert selection.source == "jsonl"


def test_select_report_text_uuid_is_last_report_entry():
    """result_ref.report_uuid = 末条贡献报告的 assistant 条目 uuid。"""
    entries = _production_shaped_entries()
    report_uuid = entries[2]["uuid"]
    selection = select_report_text(entries)
    assert selection.uuid == report_uuid


def test_select_report_text_multiple_stophook_rounds():
    """多轮 Stop-hook（自检→追问→再报告→再自检）只排除自检，不误伤报告。"""
    entries = [
        _user_entry("任务A"),
        _assistant_entry("报告1"),
        _user_entry(STOP_HOOK_FEEDBACK, is_meta=True),
        _assistant_entry("📋 自检确认1"),
        _user_entry("请把报告压缩重发"),
        _assistant_entry("报告2（压缩版）"),
        _user_entry(STOP_HOOK_FEEDBACK, is_meta=True),
        _assistant_entry("📋 自检确认2"),
    ]
    selection = select_report_text(entries)
    assert selection.text == "报告2（压缩版）"
    assert selection.skipped_stop_hook_texts == 2


def test_select_report_text_tool_result_keeps_generation():
    """tool_result 不切段：报告拆两段（工具调用间隔）拼接不丢。"""
    entries = [
        _user_entry("任务"),
        _assistant_entry("报告上半"),
        _user_entry([{"type": "tool_result", "tool_use_id": "t1", "content": "ok"}]),
        _assistant_entry("报告下半"),
        _user_entry(STOP_HOOK_FEEDBACK, is_meta=True),
        _assistant_entry("📋 自检"),
    ]
    selection = select_report_text(entries)
    assert selection.text == "报告上半\n\n报告下半"


def test_select_report_text_meta_assistant_excluded():
    """isMeta=true 的 assistant 条目（meta 旁路文本）不进候选。"""
    entries = [
        _user_entry("任务"),
        _assistant_entry("meta 旁路", is_meta=True),
        _assistant_entry("真实报告"),
    ]
    assert select_report_text(entries).text == "真实报告"


def test_select_report_text_all_stophook_yields_empty():
    """只有 Stop-hook 响应、无任何报告 → 空选择（组装层退回 stdout）。"""
    entries = [
        _user_entry("任务"),
        _user_entry(STOP_HOOK_FEEDBACK, is_meta=True),
        _assistant_entry("📋 自检"),
    ]
    selection = select_report_text(entries)
    assert selection.text == ""


# ── session JSONL 定位 ────────────────────────────────────

def test_session_jsonl_path_munges_workdir(tmp_path):
    projects = tmp_path / ".claude" / "projects"
    wd = projects / "-home-liuyan-proj-x"
    wd.mkdir(parents=True)
    (wd / "sid-1.jsonl").write_text("{}", encoding="utf-8")
    # CC munge 规则：workdir 的 '/' → '-'（/home/liuyan/proj-x → -home-liuyan-proj-x）
    found = session_jsonl_path(
        "sid-1", workdir="/home/liuyan/proj-x", claude_home=tmp_path / ".claude",
    )
    assert found == wd / "sid-1.jsonl"


def test_session_jsonl_path_glob_fallback(tmp_path):
    projects = tmp_path / ".claude" / "projects"
    other = projects / "-somewhere-else"
    other.mkdir(parents=True)
    (other / "sid-2.jsonl").write_text("{}", encoding="utf-8")
    found = session_jsonl_path("sid-2", workdir=None, claude_home=tmp_path / ".claude")
    assert found == other / "sid-2.jsonl"


def test_session_jsonl_path_missing_returns_none(tmp_path):
    assert session_jsonl_path("nope", workdir="/x", claude_home=tmp_path / ".claude") is None


# ── 组装入口：真实临时 JSONL 文件端到端 ────────────────────

def _write_production_jsonl(claude_home: Path, session_id: str, workdir: str,
                            report: str = REPORT_TEXT) -> Path:
    projects = claude_home / "projects" / workdir.replace("/", "-")
    projects.mkdir(parents=True, exist_ok=True)
    entries = _production_shaped_entries()
    entries[2] = _assistant_entry(report, uuid="report-uuid-0001")
    path = projects / f"{session_id}.jsonl"
    path.write_text(
        "\n".join(json.dumps(e, ensure_ascii=False) for e in entries), encoding="utf-8",
    )
    return path


def test_assemble_notification_body_is_final_report(tmp_path):
    """AC-H7-1 全链路：组装入口从 JSONL 投影，正文=最终报告（非自检）。"""
    claude_home = tmp_path / ".claude"
    path = _write_production_jsonl(claude_home, "sess-e2e", "/wd/proj")

    # 修复前（stdout = SDK ResultMessage.result = 自检文本）
    result = assemble_notification_result(
        stdout=SELF_CHECK_TEXT,  # 模拟被 Stop-hook 循环污染的 result
        artifacts=[{"type": "cc_sdk_result", "session_id": "sess-e2e", "backend": "claude_sdk"}],
        workdir="/wd/proj",
        claude_home=claude_home,
    )
    assert REPORT_TEXT in result["result_text"]
    assert SELF_CHECK_TEXT not in result["result_text"]
    assert result["result_source"] == "jsonl"
    assert result["result_truncated"] is False
    # AC-H7-2: 载荷含 session_id + result_ref（路径 + 末条报告 uuid）
    assert result["cc_session_id"] == "sess-e2e"
    assert result["result_ref"] == {"jsonl_path": str(path), "report_uuid": "report-uuid-0001"}


def test_fetch_full_body_roundtrip(tmp_path):
    """AC-H7-2: Hermes 按 result_ref 从 JSONL 重取完整正文。"""
    claude_home = tmp_path / ".claude"
    _write_production_jsonl(claude_home, "sess-rt", "/wd/rt")

    result = assemble_notification_result(
        stdout=SELF_CHECK_TEXT,
        artifacts=[{"type": "cc_sdk_result", "session_id": "sess-rt"}],
        workdir="/wd/rt",
        claude_home=claude_home,
    )
    full = fetch_full_body(result["result_ref"])
    assert full is not None
    assert REPORT_TEXT in full
    assert SELF_CHECK_TEXT not in full
    # R-H7-5: Stop-hook 自检文本保留在 JSONL（只读投影，不删除）
    raw = Path(result["result_ref"]["jsonl_path"]).read_text(encoding="utf-8")
    assert SELF_CHECK_TEXT in raw


def test_oversize_body_truncated_with_marker(tmp_path):
    """AC-H7-3: 40KB+ 正文 → 截断 + 显式标注 + result_ref 可取全文。"""
    claude_home = tmp_path / ".claude"
    big_report = "# 大报告\n" + "数据行…" * 12000  # ≈ 36KB+ 字符（UTF-8 >40KB）
    assert len(big_report.encode("utf-8")) > REPORT_BODY_LIMIT_BYTES
    _write_production_jsonl(claude_home, "sess-big", "/wd/big", report=big_report)

    result = assemble_notification_result(
        stdout="",
        artifacts=[{"type": "cc_sdk_result", "session_id": "sess-big"}],
        workdir="/wd/big",
        claude_home=claude_home,
    )
    assert result["result_truncated"] is True
    assert "结果超长，已截断至" in result["result_text"]
    assert "完整正文见 result_ref" in result["result_text"]
    kept = int(
        result["result_text"].split("已截断至", 1)[1].split("字节", 1)[0]
    )
    assert kept <= REPORT_BODY_LIMIT_BYTES
    assert result["result_original_bytes"] > REPORT_BODY_LIMIT_BYTES
    # 截断不丢内容：按引用取回完整正文（含同生成段的过程文本前缀）
    full = fetch_full_body(result["result_ref"])
    assert big_report in full
    assert len(full) > REPORT_BODY_LIMIT_BYTES // 3  # 未截断的全文量级


def test_jsonl_missing_falls_back_to_stdout(tmp_path):
    """降级：session_id 有但 JSONL 找不到 → stdout 直传 + session_id 仍带。"""
    result = assemble_notification_result(
        stdout="回退正文",
        artifacts=[{"type": "cc_sdk_result", "session_id": "ghost"}],
        workdir="/wd/ghost",
        claude_home=tmp_path / ".claude",
    )
    assert result["result_text"] == "回退正文"
    assert result["result_source"] == "stdout_fallback"
    assert result["cc_session_id"] == "ghost"
    assert result["result_ref"] == {"jsonl_path": None, "report_uuid": None}


def test_no_session_artifact_falls_back_to_stdout(tmp_path):
    result = assemble_notification_result(
        stdout="普通正文",
        artifacts=[{"type": "cost", "total_cost_usd": 0.1}],
        workdir="/wd/x",
        claude_home=tmp_path / ".claude",
    )
    assert result["result_text"] == "普通正文"
    assert result["result_ref"] is None


def test_assemble_never_raises_on_bad_artifacts(tmp_path):
    """投影失败绝不杀后台结果回传：坏 artifacts 退回 stdout。"""
    result = assemble_notification_result(
        stdout="保底", artifacts=None, workdir=None, claude_home=tmp_path / ".claude",
    )
    assert result["result_text"] == "保底"


# ── cc_agent_tool 后台 _runner 集成（真实组装路径）──────────

def _capture_dispatch(monkeypatch):
    """截获 _dispatch_background 传给 dispatch_async_delegation 的 runner。"""
    captured = {}

    def fake_dispatch(**kw):
        captured.update(kw)
        return {"status": "dispatched", "delegation_id": "deleg-x"}

    monkeypatch.setattr(
        "tools.async_delegation.dispatch_async_delegation", fake_dispatch,
    )
    monkeypatch.setattr(
        "tools.approval.get_current_session_key",
        lambda default="default": "sess-key",
    )
    return captured


def test_background_runner_returns_projected_fields(monkeypatch, tmp_path):
    """H7 全链路：_runner 返回投影正文 + result_ref + session_id，summary 预览
    用投影后正文（不再预览被污染的 stdout）。"""
    import tools.cc_agent_tool as t
    from cli_agents.base import SpawnOutput

    claude_home = tmp_path / ".claude"
    _write_production_jsonl(claude_home, "sess-run", "/wd/run")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    captured = _capture_dispatch(monkeypatch)

    fake_out = SpawnOutput(
        run_id="claude_sdk-abc", exit_code=0,
        stdout=SELF_CHECK_TEXT,  # SDK result 被 Stop-hook 循环污染
        artifacts=[
            {"type": "cc_sdk_result", "session_id": "sess-run", "backend": "claude_sdk"},
            {"type": "trace", "num_turns": 9},
            {"type": "actions", "actions": ["读 /a"]},
        ],
    )
    fake_ex = type("FakeEx", (), {"execute": staticmethod(lambda *a, **kw: fake_out)})()

    raw = t._dispatch_background(
        ex=fake_ex, task="审计任务", workdir="/wd/run",
        name="claude_sdk", lock=threading.Lock(),
    )
    assert json.loads(raw)["status"] == "running"

    runner = captured["runner"]
    result = runner()
    assert result["status"] == "completed"
    assert REPORT_TEXT in result["result_text"]
    assert SELF_CHECK_TEXT not in result["result_text"]
    assert result["cc_session_id"] == "sess-run"
    assert result["result_ref"]["jsonl_path"].endswith("sess-run.jsonl")
    assert result["result_ref"]["report_uuid"] == "report-uuid-0001"
    # summary 预览基于投影正文（首 500 字 = 生成段：过程文本+报告开头），
    # 不再预览被 Stop-hook 污染的自检文本
    assert SELF_CHECK_TEXT not in result["summary"]
    assert result["summary"].startswith("过程文本：先读文件…")


def test_background_runner_projection_failure_falls_back(monkeypatch, tmp_path):
    """投影链路异常（assemble 导入失败等）→ 退回 stdout，不杀结果回传。"""
    import tools.cc_agent_tool as t
    from cli_agents.base import SpawnOutput

    captured = _capture_dispatch(monkeypatch)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)  # 无 .claude/projects

    fake_out = SpawnOutput(
        run_id="cc-1", exit_code=0, stdout="原始 stdout 正文",
        artifacts=[{"type": "cc_sdk_result", "session_id": "no-jsonl"}],
    )
    fake_ex = type("FakeEx", (), {"execute": staticmethod(lambda *a, **kw: fake_out)})()
    t._dispatch_background(
        ex=fake_ex, task="x", workdir="/wd/none",
        name="claude_code", lock=threading.Lock(),
    )
    result = captured["runner"]()
    assert result["result_text"] == "原始 stdout 正文"
    assert result["cc_session_id"] == "no-jsonl"


# ── 通知渲染（gateway 侧格式化器）─────────────────────────

def test_formatter_renders_projected_body_and_ref():
    """gateway 通知：RESULT 段用投影正文，附 CC session + result_ref 行。"""
    from tools.process_registry_notifications import _format_async_delegation  # v0.21.1: renderer moved out of process_registry

    evt = {
        "type": "async_delegation",
        "delegation_id": "deleg-1",
        "event_id": "deleg-1",
        "session_key": "", "goal": "审计", "role": "leaf", "model": "glm",
        "status": "completed", "summary": "预览…", "api_calls": 9,
        "duration_seconds": 30.0, "dispatched_at": 1755700000.0,
        "result_text": REPORT_TEXT,
        "result_ref": {"jsonl_path": "/p/s.jsonl", "report_uuid": "u1"},
        "cc_session_id": "sess-fmt",
    }
    text = _format_async_delegation(evt)
    assert REPORT_TEXT in text
    assert "CC session: sess-fmt" in text
    assert "result_ref" in text and "/p/s.jsonl" in text


def test_formatter_legacy_event_unchanged():
    """老事件（普通 delegate_task，无 result_text）渲染路径不变。"""
    from tools.process_registry_notifications import _format_async_delegation  # v0.21.1: renderer moved out of process_registry

    evt = {
        "type": "async_delegation", "delegation_id": "d2", "session_key": "",
        "goal": "调研", "role": "leaf", "model": "?", "status": "completed",
        "summary": "子代理摘要", "api_calls": 3, "duration_seconds": 5.0,
        "dispatched_at": 1755700000.0,
    }
    text = _format_async_delegation(evt)
    assert "--- RESULT ---" in text
    assert "子代理摘要" in text
    assert "result_ref" not in text


# ── AC-H7-4: 幂等（同一任务重复投递只通知一次）────────────

def test_event_carries_projection_fields_and_event_id(tmp_path, monkeypatch):
    """完成事件透传投影字段 + event_id（=delegation_id，幂等键）。"""
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / "hermes"))
    from tools import async_delegation as ad
    from tools.process_registry import process_registry

    # 排空队列残留（其他测试文件在同进程 import 过 process_registry 时，
    # 其 __init__ 可能已 restore 过补投事件——只认本次 push 的事件）
    while True:
        try:
            process_registry.completion_queue.get_nowait()
        except _queue_mod.Empty:
            break

    record = {
        "delegation_id": "deleg-h7", "session_key": "k", "goal": "CC 后台任务",
        "context": None, "toolsets": None, "role": "leaf",
        "origin_ui_session_id": "", "origin_session_id": "", "parent_session_id": None,
        "dispatched_at": 1755700000.0, "completed_at": 1755700030.0,
    }
    ad._persist_dispatch(record)
    ad._push_completion_event(
        record,
        {
            "status": "completed", "summary": "预览",
            "result_text": REPORT_TEXT,
            "result_ref": {"jsonl_path": "/p/s.jsonl", "report_uuid": "u1"},
            "cc_session_id": "sess-h7", "result_truncated": False,
        },
        "completed",
    )
    evt = process_registry.completion_queue.get_nowait()
    assert evt.get("delegation_id") == "deleg-h7"
    assert evt["event_id"] == "deleg-h7"
    assert evt["delegation_id"] == "deleg-h7"
    assert evt["result_text"] == REPORT_TEXT
    assert evt["cc_session_id"] == "sess-h7"
    assert evt["result_ref"]["report_uuid"] == "u1"


def test_duplicate_delivery_suppressed_by_event_id(tmp_path, monkeypatch):
    """AC-H7-4: 同一 event_id 重复投递 → 第二次 claim 被拒（消费端只记录一次）。

    走 gateway _deliver_completion_notification 实际使用的 durable claim 层。
    """
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / "hermes"))
    from tools import async_delegation as ad

    # 先建 durable 行（claim 幂等的载体）：无行时 claim 对 legacy 事件
    # 直接放行，测不出重复投递被拒
    record = {
        "delegation_id": "deleg-dup", "session_key": "k", "goal": "幂等测试",
        "context": None, "toolsets": None, "role": "leaf",
        "origin_ui_session_id": "", "origin_session_id": "", "parent_session_id": None,
        "dispatched_at": 1755700000.0,
    }
    ad._persist_dispatch(record)

    evt = {"type": "async_delegation", "delegation_id": "deleg-dup",
           "event_id": "deleg-dup"}
    # 第一次投递：claim 成功
    claim1 = ad.claim_event_delivery(evt, "gateway-a")
    assert claim1  # 拿到 claim token
    # 重复投递：同 event_id 再 claim → 被拒（None），不产生重复通知
    assert ad.claim_event_delivery(evt, "gateway-b") is None
    # 正常 ack 后，重放同事件也不能再投
    ad.complete_event_delivery(evt, claim1)
    assert ad.claim_event_delivery(evt, "gateway-c") is None
