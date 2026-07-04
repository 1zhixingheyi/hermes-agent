"""Task 8 测试：Executor（mock backend，验证全流程 + 状态映射）。"""

import os
import tempfile
from unittest.mock import MagicMock

from cli_agents.base import SpawnOutput
from cli_agents.executor import Executor
from cli_agents.repository import TaskRepository
from cli_agents.trace import TraceWriter


def _make(*, allow=True, out=None):
    d = tempfile.mkdtemp()
    repo = TaskRepository(os.path.join(d, "t.db"))
    guard = MagicMock()
    guard.check_and_reserve.return_value = allow
    trace = TraceWriter(os.path.join(d, "traces"))

    backend = MagicMock()
    backend.backend_name = "claude_code"

    def _spawn(task, *, run_id, **kw):
        if out is not None:
            return SpawnOutput(
                run_id=run_id, exit_code=out.exit_code, stdout=out.stdout,
                stderr=out.stderr, error=out.error, artifacts=out.artifacts,
            )
        return SpawnOutput(
            run_id=run_id, exit_code=0, stdout="OK",
            artifacts=[
                {"type": "cost", "total_cost_usd": 0.2},
                {"type": "tokens", "input": 100, "output": 5, "cache_read": 10},
                {"type": "trace", "num_turns": 2},
            ],
        )

    backend.spawn.side_effect = _spawn
    ex = Executor(backend=backend, repo=repo, guard=guard, trace=trace, default_timeout=60)
    return ex, repo, trace, backend


def test_execute_happy_path_done():
    ex, repo, trace, _ = _make()
    out = ex.execute("hi")
    assert out.exit_code == 0
    rec = repo.list(limit=1)[0]
    assert rec.status == "done" and rec.cost_usd == 0.2
    assert rec.input_tokens == 100 and rec.cache_read_tokens == 10 and rec.num_turns == 2
    assert len(trace.read_all()) == 1


def test_execute_timeout_status():
    out = SpawnOutput(run_id="x", exit_code=-1, error="timeout after 5s")
    ex, repo, _, _ = _make(out=out)
    ex.execute("hi")
    assert repo.list(limit=1)[0].status == "timeout"


def test_execute_failed_status():
    out = SpawnOutput(run_id="x", exit_code=1, error="boom")
    ex, repo, _, _ = _make(out=out)
    ex.execute("hi")
    assert repo.list(limit=1)[0].status == "failed"


def test_execute_guard_rejects_no_spawn():
    ex, repo, _, backend = _make(allow=False)
    out = ex.execute("hi")
    assert out.exit_code == -1 and "rate limit" in (out.error or "")
    backend.spawn.assert_not_called()
    assert repo.list(limit=1)[0].status == "budget_exceeded"


def test_status_returns_record():
    ex, _, _, _ = _make()
    out = ex.execute("hi")
    rec = ex.status(out.run_id)
    assert rec is not None and rec.task == "hi"


def test_reap_on_start_noop_when_empty():
    ex, _, _, _ = _make()
    assert ex.reap_on_start() == 0


def test_execute_passes_timeout_to_backend():
    ex, _, _, backend = _make()
    ex.execute("hi", timeout=42)
    kw = backend.spawn.call_args.kwargs
    assert kw["timeout"] == 42
