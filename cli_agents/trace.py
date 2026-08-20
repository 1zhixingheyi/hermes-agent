"""jsonl 全链路 trace（红线②：防静默失败）。

每任务一行 {ts, run_id, backend, cmd, exit_code, cost, tokens, duration_ms, error}。
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class TraceWriter:
    """追加写 trace.jsonl。"""

    def __init__(self, trace_dir: str | Path):
        self._dir = Path(trace_dir)
        self._dir.mkdir(parents=True, exist_ok=True)
        self._path = self._dir / "trace.jsonl"

    def write(self, entry: dict[str, Any]) -> None:
        """写一行（自动补 ts）。"""
        full = {"ts": _now_iso(), **entry}
        with self._path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(full, ensure_ascii=False) + "\n")

    def read_all(self) -> list[dict[str, Any]]:
        """读全部条目（测试/查询用）。"""
        if not self._path.exists():
            return []
        out = []
        for line in self._path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                out.append(json.loads(line))
        return out

    @property
    def path(self) -> Path:
        return self._path
