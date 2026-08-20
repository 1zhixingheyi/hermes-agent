"""Task 5 测试：CostGuard（频率护栏，用真 repo）。"""

import os
import tempfile

from cli_agents.cost_guard import CostGuard
from cli_agents.repository import TaskRepository


def _new_repo():
    return TaskRepository(os.path.join(tempfile.mkdtemp(), "t.db"))


def _spawn_done(repo, n):
    for i in range(n):
        rid = repo.insert(run_id=f"r{i}", task="x", backend="cc")
        repo.update_status(rid, "running", pid=1)
        repo.update_status(rid, "done")


def test_allows_under_limit():
    repo = _new_repo()
    g = CostGuard(repo, max_calls_per_hour=60, max_calls_per_day=300)
    _spawn_done(repo, 10)
    assert g.check_and_reserve() is True


def test_blocks_when_hour_exceeded():
    repo = _new_repo()
    g = CostGuard(repo, max_calls_per_hour=5, max_calls_per_day=300)
    _spawn_done(repo, 5)
    assert g.check_and_reserve() is False


def test_blocks_when_day_exceeded():
    repo = _new_repo()
    g = CostGuard(repo, max_calls_per_hour=100, max_calls_per_day=3)
    _spawn_done(repo, 3)
    assert g.check_and_reserve() is False


def test_queued_not_counted():
    """queued 任务未真正 spawn，不计入频率窗。"""
    repo = _new_repo()
    g = CostGuard(repo, max_calls_per_hour=2, max_calls_per_day=2)
    for i in range(5):
        repo.insert(run_id=f"r{i}", task="x", backend="cc")  # 全留 queued
    assert g.check_and_reserve() is True


def test_window_usage_aggregates():
    repo = _new_repo()
    rid = repo.insert(run_id="r", task="x", backend="cc")
    repo.update_status(rid, "running", pid=1)
    repo.update_result(rid, exit_code=0, cost_usd=0.5, input_tokens=1000, output_tokens=200)
    u = CostGuard(repo).window_usage()
    assert u.calls_day >= 1
    assert u.cost_day == 0.5
    assert u.tokens_day == 1200


def test_token_day_limit_blocks():
    repo = _new_repo()
    g = CostGuard(repo, max_tokens_per_day=500)
    rid = repo.insert(run_id="r", task="x", backend="cc")
    repo.update_status(rid, "running", pid=1)
    repo.update_result(rid, exit_code=0, input_tokens=600, output_tokens=0)
    assert g.check_and_reserve() is False


def test_check_task_tokens_default_unlimited():
    repo = _new_repo()
    g = CostGuard(repo)
    assert g.check_task_tokens(999999, 999999) is True
