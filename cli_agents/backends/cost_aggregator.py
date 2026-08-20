"""[USER-PATCH: cost-aggregator-20260709] CC 后端调用成本聚合统计（O8）。

记录每次 cc_agent_task 调用的成本，按 workdir/天维度聚合。
数据写入 ~/.hermes/cc_cost_stats/ 目录下的 JSONL 文件。
"""
import json
import logging
import time
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_STATS_DIR = Path.home() / ".hermes" / "cc_cost_stats"


def _ensure_stats_dir() -> Path:
    _STATS_DIR.mkdir(parents=True, exist_ok=True)
    return _STATS_DIR


def _workdir_to_safe(wd: str) -> str:
    """workdir 转安全文件名片段。"""
    return wd.replace("/", "_").replace("\\", "_").strip("_") or "default"


def record_cost(
    workdir: str,
    cost_usd: float,
    input_tokens: int = 0,
    output_tokens: int = 0,
    cache_read_tokens: int = 0,
    run_id: str = "",
) -> None:
    """记录单次调用的成本。追加写入 JSONL。

    Args:
        workdir: 工作目录
        cost_usd: 本次调用花费（美元）
        input_tokens: 输入 token 数
        output_tokens: 输出 token 数
        cache_read_tokens: 缓存读取 token 数
        run_id: 运行 ID
    """
    _ensure_stats_dir()
    today = time.strftime("%Y-%m-%d")
    wd_safe = _workdir_to_safe(workdir)
    stats_file = _STATS_DIR / f"{today}_{wd_safe}.jsonl"

    entry = {
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "workdir": workdir,
        "cost_usd": round(cost_usd, 6),
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_read_tokens": cache_read_tokens,
        "run_id": run_id,
    }

    try:
        with open(stats_file, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry) + "\n")
    except Exception as exc:
        logger.warning("cost_aggregator: 记录失败: %s", exc)


def get_daily_summary(date_str: str = "") -> dict[str, Any]:
    """获取某天的成本汇总。默认今天。

    Returns:
        {
            "date": str,
            "total_cost": float,
            "calls": int,
            "by_workdir": {wd_safe: {"cost": float, "calls": int}},
        }
    """
    if not date_str:
        date_str = time.strftime("%Y-%m-%d")

    summary: dict[str, Any] = {
        "date": date_str,
        "total_cost": 0.0,
        "calls": 0,
        "by_workdir": {},
    }

    if not _STATS_DIR.exists():
        return summary

    for f in _STATS_DIR.glob(f"{date_str}_*.jsonl"):
        wd = f.stem.replace(f"{date_str}_", "")
        cost = 0.0
        calls = 0
        try:
            with open(f, "r") as fh:
                for line in fh:
                    if line.strip():
                        entry = json.loads(line)
                        cost += entry.get("cost_usd", 0)
                        calls += 1
        except Exception:
            continue

        summary["total_cost"] += cost
        summary["calls"] += calls
        summary["by_workdir"][wd] = {"cost": round(cost, 4), "calls": calls}

    summary["total_cost"] = round(summary["total_cost"], 4)
    return summary


def get_recent_summary(days: int = 7) -> list[dict[str, Any]]:
    """获取最近 N 天的成本汇总。

    Returns:
        [{"date": "2026-07-09", "total_cost": 0.5, "calls": 10, ...}, ...]
    """
    results = []
    for i in range(days):
        t = time.time() - (i * 86400)
        date_str = time.strftime("%Y-%m-%d", time.localtime(t))
        summary = get_daily_summary(date_str)
        if summary["calls"] > 0:
            results.append(summary)
    return results
