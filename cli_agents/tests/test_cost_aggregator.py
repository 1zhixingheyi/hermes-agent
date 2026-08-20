"""[USER-PATCH: cost-aggregator-test-20260709] O8 Cost Aggregator 测试。

验证成本记录和聚合逻辑。
"""
import json
import os
import tempfile
from pathlib import Path
from unittest.mock import patch

import pytest

from cli_agents.backends import cost_aggregator


class TestRecordCost:
    def test_creates_jsonl_file(self):
        with patch.object(cost_aggregator, "_STATS_DIR") as mock_dir:
            with tempfile.TemporaryDirectory() as td:
                mock_dir.__truediv__ = lambda self, x: Path(td) / x
                mock_dir.mkdir = lambda *a, **k: Path(td).mkdir(exist_ok=True)

                with patch.object(cost_aggregator, "_ensure_stats_dir"):
                    cost_aggregator.record_cost(
                        workdir="/project/test",
                        cost_usd=0.05,
                        input_tokens=1000,
                        output_tokens=500,
                    )

    def test_appends_to_existing(self):
        """多次调用追加到同一文件。"""
        with tempfile.TemporaryDirectory() as td:
            stats_dir = Path(td)
            with patch.object(cost_aggregator, "_STATS_DIR", stats_dir):
                with patch.object(cost_aggregator, "_ensure_stats_dir"):
                    cost_aggregator.record_cost("/wd1", 0.01)
                    cost_aggregator.record_cost("/wd1", 0.02)

                # 验证追加
                today = cost_aggregator.time.strftime("%Y-%m-%d")
                wd_safe = cost_aggregator._workdir_to_safe("/wd1")
                f = stats_dir / f"{today}_{wd_safe}.jsonl"
                assert f.exists()
                lines = f.read_text().strip().split("\n")
                assert len(lines) == 2


class TestGetDailySummary:
    def test_empty_returns_zeros(self):
        with tempfile.TemporaryDirectory() as td:
            with patch.object(cost_aggregator, "_STATS_DIR", Path(td)):
                summary = cost_aggregator.get_daily_summary("2026-07-09")
                assert summary["total_cost"] == 0.0
                assert summary["calls"] == 0


class TestWorkdirSafe:
    def test_slash_replaced(self):
        assert "_" in cost_aggregator._workdir_to_safe("/a/b/c")

    def test_empty_returns_default(self):
        assert cost_aggregator._workdir_to_safe("") == "default"
