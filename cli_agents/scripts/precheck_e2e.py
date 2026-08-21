#!/usr/bin/env python
"""[USER-PATCH: cc-reliability-v2-20260821] 批次2 §2 预检 E2E（真实 GLM 路径）。

用法: venv/bin/python cli_agents/scripts/precheck_e2e.py [--timeout 30]

对 ~/.claude/settings.json（或进程 env）解析出的真实 CC 路由发一次
"What is 2+2?" 轻量对话探测，打印分类结果。用于交付报告验收（不进 pytest，
避免每轮测试消耗真实配额）。
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from cli_agents.precheck import ProviderPrechecker, resolve_provider_config  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--timeout", type=float, default=30.0)
    args = parser.parse_args()

    cfg = resolve_provider_config()
    masked = dict(cfg)
    if masked.get("api_key"):
        masked["api_key"] = masked["api_key"][:8] + "..." + masked["api_key"][-4:]
    print("[route] " + json.dumps(masked, ensure_ascii=False))

    pc = ProviderPrechecker(timeout_s=args.timeout, cache_ttl_s=0)
    r = pc.check()
    print("[result] " + json.dumps(r.to_dict(), ensure_ascii=False, indent=2))
    print("[verdict] " + ("PASS: 真实对话预检成功" if r.ok else f"FAIL: {r.category}"))
    return 0 if r.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
