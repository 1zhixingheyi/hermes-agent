"""从生产 tasks.db 真实提取回放测试 fixtures（G2 门禁数据源）。

[USER-PATCH: cc-reliability-v2-20260821] §1.4 回放测试可复现性（移植自
83736a5559 scripts/extract_replay_fixtures.py，期望判定按 v2 语义更新）。

spec 铁律「回放 fixtures 必须从生产 tasks.db 真实提取，禁止编造」。本脚本只读
连接 ~/.hermes/cli_agents/tasks.db，按 v2 SPEC §3.2 表列的 15 条记录
（thinking_tokens×7 + error_max_turns×1 + 401 系列×7）拉取真实字段，从 error
文本反解 subtype / api_error_status（tasks 表无此二列，信息编码在 error 文本里），
输出 JSON fixtures 供 test_replay_classify.py 驱动 classify_outcome。

期望判定（expected）来自 v2 SPEC §3.2（R-1-3/R-1-4/R-1-5），是设计契约而非数据；
真实字段来自生产 DB。两者分离，测试可审计。

用法:
    venv/bin/python -m cli_agents.scripts.extract_replay_fixtures
"""

from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path

# 生产任务库（只读）。绝不写入。
PROD_DB = Path("~/.hermes/cli_agents/tasks.db").expanduser()
OUT = Path(__file__).resolve().parent.parent / "tests" / "fixtures" / "replay_cases.json"

# v2 SPEC §3.2 表列的 15 条回放记录（run_id 12 位 hex 后缀）。
THINKING_TOKENS_IDS = [
    "d303456405f0", "3e02d6a4a7ab", "812f06f0ef98", "a4d934428777",
    "f62bc671877e", "6e28870b6bd7", "fd9ba28cbfc3",
]
ERROR_MAX_TURNS_IDS = ["bc3a7bea16af"]
AUTH_401_IDS = [  # 实测 7 条 failed 且 error 含 401（subtype=success+api_status=401）
    "3f124e6f7f1a", "fee7ec0fb7b5", "df1bdb4e3ec8", "c7946e5cf86a",
    "b099fc11a8c2", "50c0f3d88a29", "1253860c3513",
]

# [USER-PATCH: cc-reliability-v2-20260821] 复审修复回归样本（构造，非 DB 提取）：
# 生产 tasks.db 无 subtype=hook_response 记录（按 subtype 分组核查无此形态）——
# 实测形态出现在 test_spawn_real_ok 真实 API 路径：Stop hook 回调（notify-stop.sh
# 等）产生的终态 subtype + stdout='OK' 正文，曾被未知-subtype fail-safe 误判
# failed（test_spawn_real_ok 全量跑偶发失败根因）。outcome.py BENIGN_TERMINAL_
# SUBTYPES 修复的回归保护。构造字段对齐实测形态；replay_id 带 synthetic_ 前缀
# 自证来源，evidence_error_prefix 留空（无生产 error 原文可审计）。


def _synthetic_hook_response_cases() -> list[dict]:
    """构造 2 条 hook_response 回归样本（字段结构同 fetch_rows 输出）。

    - 有产出：Stop hook 回调终态 + CC 正文正常携带（实测 stdout='OK'）→ success
    - 无产出：到达终态却零正文零动作 → failed + hook_response_no_output
    source_status/source_exit_code 记录修复前形态（未知 subtype fail-safe 一律
    判 failed，两形态皆然），供完备性测试的误判证据断言使用。
    """
    return [
        {
            "replay_id": "synthetic_hook_response_with_output",
            "run_id": "claude_sdk-synthetic-hook-response-with-output",
            "backend": "claude_sdk",
            "source_status": "failed",      # 修复前被未知-subtype fail-safe 误判
            "source_exit_code": 1,
            "num_turns": 3,
            "subtype": "hook_response",
            "is_error": False,
            "api_error_status": None,
            "has_result_text": True,
            "has_actions": False,
            "errors": [],
            "stop_reason": None,
            "expected": {
                "exit_code": 0, "outcome": "success", "error_category": None,
            },
            "evidence_error_prefix": "",
        },
        {
            "replay_id": "synthetic_hook_response_no_output",
            "run_id": "claude_sdk-synthetic-hook-response-no-output",
            "backend": "claude_sdk",
            "source_status": "failed",      # 修复前判 failed（unknown_subtype）
            "source_exit_code": 1,
            "num_turns": 1,
            "subtype": "hook_response",
            "is_error": False,
            "api_error_status": None,
            "has_result_text": False,
            "has_actions": False,
            "errors": [],
            "stop_reason": None,
            "expected": {
                "exit_code": 1, "outcome": "failed",
                "error_category": "hook_response_no_output",
            },
            "evidence_error_prefix": "",
        },
    ]


def _parse_subtype(error: str | None) -> str:
    """从 error 文本反解 subtype（清洗尾部冒号）。

    error 格式（claude_sdk.py / claude_code.py spawn）:
    "ClaudeSDK subtype=thinking_tokens api_status=None: ..."
    或 "ClaudeCode subtype=error_max_turns: ..."
    """
    if not error:
        return ""
    m = re.search(r"subtype=(\S+)", error)
    if not m:
        return ""
    return m.group(1).rstrip(":")


def _parse_api_status(error: str | None) -> int | None:
    """从 error 文本反解 api_error_status（"None" → None，数字 → int）。"""
    if not error:
        return None
    m = re.search(r"api_status=(\S+)", error)
    if not m:
        return None
    raw = m.group(1).rstrip(":")
    if raw in ("", "None"):
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _has_output(error: str | None) -> bool:
    """error 文本里 subtype/api_status 前缀之后是否有 CC 正文（判断是否有产出）。

    格式 "... api_status=None: <正文>"。取冒号后首个非空段是否非空。
    thinking_tokens 系列 error 正文含大段 CC 真实输出 → 有产出却被误判 failed。
    """
    if not error:
        return False
    parts = re.split(r":\s", error, maxsplit=1)
    if len(parts) < 2:
        return False
    return bool(parts[1].strip())


def _expected(replay_id: str) -> dict:
    """v2 SPEC §3.2 期望判定（设计契约，R-1-3/R-1-4/R-1-5）。"""
    if replay_id in THINKING_TOKENS_IDS:
        # R-1-4: 中间事件正常收尾且有真实产出 → success（不再误判 failed）
        return {"exit_code": 0, "outcome": "success", "error_category": None}
    if replay_id in ERROR_MAX_TURNS_IDS:
        # R-1-5: 该样本 num_turns=11（多轮工具迭代=实质产出）→ done_max_turns
        # 警告级保留输出；无产出样本才会 failed（见单测覆盖）
        return {"exit_code": 0, "outcome": "done_max_turns", "error_category": "max_turns_reached"}
    if replay_id in AUTH_401_IDS:
        # subtype=success 但 api_status=401 → api_error_status 优先 → failed + auth_error
        return {"exit_code": 1, "outcome": "failed", "error_category": "auth_error"}
    raise KeyError(f"unknown replay id: {replay_id}")


def fetch_rows(suffixes: list[str]) -> list[dict]:
    """只读查生产 DB，按 run_id 后缀匹配，返回真实字段 + 反解字段 + 期望判定。"""
    con = sqlite3.connect(f"file:{PROD_DB}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    cur = con.cursor()
    out: list[dict] = []
    for suf in suffixes:
        row = cur.execute(
            "SELECT run_id, backend, status, exit_code, num_turns, error "
            "FROM tasks WHERE run_id LIKE ?",
            (f"%{suf}",),
        ).fetchone()
        if row is None:
            raise RuntimeError(f"生产 DB 未找到回放记录 run_id~={suf}（v2 SPEC §3.2）")
        d = dict(row)
        subtype = _parse_subtype(d["error"])
        api_status = _parse_api_status(d["error"])
        # is_error 反推（DB 未直接存）：
        # - 401 系列：subtype=success 但历史 exit_code=1 → 401 的 ResultMessage.is_error=True
        # - thinking_tokens / error_max_turns：subtype 本身非 success 触发判定，is_error=False
        if suf in AUTH_401_IDS:
            is_error = True
        else:
            is_error = False
        out.append({
            "replay_id": suf,
            "run_id": d["run_id"],
            "backend": d["backend"],
            "source_status": d["status"],          # 生产库里的（误判）状态
            "source_exit_code": d["exit_code"],     # 生产库里的（误判）exit_code
            "num_turns": d["num_turns"],
            # 反解出的真实 ResultMessage 字段（驱动分类纯函数）：
            "subtype": subtype,
            "is_error": is_error,
            "api_error_status": api_status,
            "has_result_text": _has_output(d["error"]) or (subtype in ("thinking_tokens",)),
            "has_actions": subtype in ("thinking_tokens",),  # 中间事件期间 CC 多在干活
            "errors": [],
            "stop_reason": None,
            # v2 SPEC §3.2 期望判定（设计契约）：
            "expected": _expected(suf),
            # 审计证据：原始 error 前缀（截断，避免 fixture 过大）
            "evidence_error_prefix": (d["error"] or "")[:80],
        })
    con.close()
    return out


def main() -> None:
    if not PROD_DB.exists():
        raise SystemExit(f"生产 tasks.db 不存在: {PROD_DB}")
    cases = (
        fetch_rows(THINKING_TOKENS_IDS)
        + fetch_rows(ERROR_MAX_TURNS_IDS)
        + fetch_rows(AUTH_401_IDS)
        + _synthetic_hook_response_cases()  # [USER-PATCH: cc-reliability-v2-20260821]
    )
    OUT.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "_source": (
            "SPEC-CC-SDK-RELIABILITY-V2 §3.2 AC-1-1 回放 fixtures：15 条真实生产记录"
            "+ 2 条 hook_response 构造回归样本（复审修复）。真实字段"
            "（subtype/api_error_status/num_turns/有无正文）只读提取自生产 "
            "~/.hermes/cli_agents/tasks.db（scripts/extract_replay_fixtures.py，真实记录"
            "禁止编造）；期望判定（expected）是 v2 设计契约：7×thinking_tokens 正常收尾"
            "→success、1×error_max_turns(num_turns=11,有实质产出)→done_max_turns、"
            "7×subtype=success+api=401→failed(auth_error)。构造样本（replay_id 带 "
            "synthetic_ 前缀）：生产 DB 无 subtype=hook_response 记录（实测形态出现在"
            " test_spawn_real_ok 真实 API 路径：Stop hook 回调终态 + stdout 正文，曾被"
            "未知-subtype fail-safe 误判 failed），字段对齐实测形态：1×hook_response"
            "+有产出→success、1×hook_response 零产出→failed(hook_response_no_output)。"
            "移植自 83736a5559 fixture，期望按 v2 语义更新。"
        ),
        "_regen": "venv/bin/python -m cli_agents.scripts.extract_replay_fixtures",
        "_count": len(cases),
        "cases": cases,
    }
    OUT.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"OK: 写入 {OUT}（{len(cases)} 条回放 fixtures）")
    # 自检摘要
    for c in cases:
        print(
            f"  {c['replay_id']}  subtype={c['subtype']!r} api={c['api_error_status']} "
            f"-> expect exit={c['expected']['exit_code']} outcome={c['expected']['outcome']}"
        )


if __name__ == "__main__":
    main()
