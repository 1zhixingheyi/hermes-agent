"""Task 7 测试：TraceWriter（jsonl）。"""

import json
import tempfile

from cli_agents.trace import TraceWriter


def test_write_appends_jsonl_lines():
    with tempfile.TemporaryDirectory() as d:
        tw = TraceWriter(d)
        tw.write({"run_id": "r1", "backend": "cc", "exit_code": 0})
        tw.write({"run_id": "r2", "backend": "cc", "exit_code": 1})
        lines = tw.path.read_text(encoding="utf-8").strip().split("\n")
        assert len(lines) == 2
        e1 = json.loads(lines[0])
        assert e1["run_id"] == "r1" and "ts" in e1


def test_unicode_preserved():
    with tempfile.TemporaryDirectory() as d:
        tw = TraceWriter(d)
        tw.write({"run_id": "r1", "task": "中文任务"})
        e = json.loads(tw.path.read_text(encoding="utf-8").strip())
        assert e["task"] == "中文任务"


def test_read_all_roundtrip():
    with tempfile.TemporaryDirectory() as d:
        tw = TraceWriter(d)
        tw.write({"run_id": "a", "exit_code": 0})
        tw.write({"run_id": "b", "exit_code": 1})
        entries = tw.read_all()
        assert len(entries) == 2
        assert entries[0]["run_id"] == "a" and entries[1]["run_id"] == "b"


def test_read_all_empty_when_no_file():
    with tempfile.TemporaryDirectory() as d:
        tw = TraceWriter(d)
        assert tw.read_all() == []
