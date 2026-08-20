"""Task 4 测试：TaskRepository（sqlite CRUD + 窗口聚合）。"""

import os
import tempfile

from cli_agents.repository import TaskRepository


def _new_repo():
    d = tempfile.mkdtemp()
    return TaskRepository(os.path.join(d, "t.db"))


def test_insert_get_queued():
    repo = _new_repo()
    rid = repo.insert(run_id="r1", task="hi", backend="claude_code", workdir="/tmp")
    rec = repo.get(rid)
    assert rec is not None
    assert rec.status == "queued"
    assert rec.task == "hi" and rec.backend == "claude_code" and rec.workdir == "/tmp"


def test_update_status_running_sets_pid_and_started():
    repo = _new_repo()
    rid = repo.insert(run_id="r2", task="x", backend="claude_code")
    repo.update_status(rid, "running", pid=123)
    rec = repo.get(rid)
    assert rec.status == "running" and rec.pid == 123 and rec.started_at


def test_update_status_terminal_sets_finished():
    repo = _new_repo()
    rid = repo.insert(run_id="r3", task="x", backend="claude_code")
    repo.update_status(rid, "running", pid=1)
    repo.update_status(rid, "done")
    rec = repo.get(rid)
    assert rec.status == "done" and rec.finished_at


def test_update_result_tokens_and_cost():
    repo = _new_repo()
    rid = repo.insert(run_id="r4", task="x", backend="claude_code")
    repo.update_result(
        rid, exit_code=0, cost_usd=0.2,
        input_tokens=100, output_tokens=5, cache_read_tokens=10, num_turns=2,
    )
    rec = repo.get(rid)
    assert rec.exit_code == 0 and rec.cost_usd == 0.2
    assert rec.input_tokens == 100 and rec.cache_read_tokens == 10 and rec.num_turns == 2


def test_list_running_only_running():
    repo = _new_repo()
    repo.insert(run_id="a", task="1", backend="claude_code")
    repo.insert(run_id="b", task="2", backend="claude_code")
    repo.update_status("a", "running", pid=1)
    repo.update_status("b", "done")
    running = repo.list_running()
    assert len(running) == 1 and running[0].run_id == "a"


def test_window_sum_cnt_counts_spawned_only():
    repo = _new_repo()
    repo.insert(run_id="x", task="1", backend="claude_code")
    repo.update_status("x", "running", pid=1)
    repo.update_status("x", "done")
    repo.insert(run_id="y", task="2", backend="claude_code")  # 留 queued，不计入
    cnt = repo.window_sum(field="cnt", since="1970-01-01 00:00:00")
    assert cnt == 1  # 只有 x 真正 spawn 过


def test_window_sum_cost_and_tokens():
    repo = _new_repo()
    repo.insert(run_id="x", task="1", backend="claude_code")
    repo.update_status("x", "running", pid=1)
    repo.update_result("x", exit_code=0, cost_usd=0.5, input_tokens=1000)
    cost = repo.window_sum(field="cost_usd", since="1970-01-01 00:00:00")
    tokens = repo.window_sum(field="input_tokens", since="1970-01-01 00:00:00")
    assert cost == 0.5 and tokens == 1000


def test_window_sum_unsupported_field_raises():
    repo = _new_repo()
    import pytest

    with pytest.raises(ValueError):
        repo.window_sum(field="pid", since="1970-01-01 00:00:00")


# ── P1-1: session 双键恢复 ───────────────────────────────
def test_save_and_find_session_by_conversation_id():
    repo = _new_repo()
    repo.save_session(backend="cc", session_id="s1", conversation_id="conv-1")
    assert repo.find_session(backend="cc", conversation_id="conv-1") == "s1"


def test_find_session_by_workdir():
    repo = _new_repo()
    repo.save_session(backend="cc", session_id="s2", workdir="/tmp/proj")
    assert repo.find_session(backend="cc", workdir="/tmp/proj") == "s2"


def test_find_session_conversation_id_takes_priority():
    repo = _new_repo()
    repo.save_session(backend="cc", session_id="by-wd", workdir="/p")
    repo.save_session(backend="cc", session_id="by-conv", conversation_id="c1", workdir="/p")
    assert repo.find_session(backend="cc", conversation_id="c1", workdir="/p") == "by-conv"


def test_find_session_explicit_conversation_miss_does_not_fallback_to_workdir():
    """显式 conversation_id 未命中时，不能回退到 workdir 旧会话。"""
    repo = _new_repo()
    repo.save_session(backend="cc", session_id="by-wd", workdir="/p")
    assert repo.find_session(backend="cc", conversation_id="missing", workdir="/p") is None



def test_save_session_upserts():
    repo = _new_repo()
    repo.save_session(backend="cc", session_id="old", conversation_id="c1")
    repo.save_session(backend="cc", session_id="new", conversation_id="c1")
    assert repo.find_session(backend="cc", conversation_id="c1") == "new"


def test_find_session_returns_none_when_no_match():
    repo = _new_repo()
    assert repo.find_session(backend="cc", conversation_id="x") is None
    assert repo.find_session(backend="cc", workdir="/y") is None
