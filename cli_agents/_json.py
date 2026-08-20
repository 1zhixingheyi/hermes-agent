"""JSON 解析辅助（内联自 hma_utils.json_utils，避免依赖 multi-agent 插件）。

从 Claude Code 的 stdout（--output-format json）解析 JSON。
正常路径直接 json.loads；LLM 偶尔输出被 markdown code block 包裹，留 fallback。
"""

from __future__ import annotations

import json
import re


def safe_json_parse(raw: str) -> dict | list:
    """解析 JSON。

    Raises:
        json.JSONDecodeError: 无法解析
    """
    raw = raw.strip()
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        pass

    # fallback: LLM 输出可能被 markdown code block 包裹
    m = re.search(r"```(?:json)?\s*\n?(.*?)\n?\s*```", raw, re.DOTALL)
    if m:
        return json.loads(m.group(1).strip())

    raise json.JSONDecodeError("无法解析为 JSON", raw, 0)
