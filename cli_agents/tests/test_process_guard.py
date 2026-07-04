"""Task 6 测试：process_guard（kill_process_tree + is_pid_alive + reap）。"""

import os
import tempfile
from unittest.mock import MagicMock, patch

from cli_agents.process_guard import kill_process_tree, is_pid_alive, reap
from cli_agents.repository import TaskRepository


def _new_repo():
    return TaskRepository(os.path.join(tempfile.mkdtemp(), "t.db"))


# ── kill_process_tree ─────────────────────────────────────
def test_kill_process_tree_calls_taskkill_with_tree_flags():
    with patch("subprocess.run") as mock_run:
        kill_process_tree(12345)
    args = mock_run.call_args[0][0]
    assert args[0] == "taskkill.exe"
    assert "/PID" in args and "12345" in args
    assert "/T" in args and "/F" in args


def test_kill_process_tree_fallback_os_kill_when_no_taskkill():
    with patch("subprocess.run", side_effect=FileNotFoundError), patch("os.kill") as mock_kill:
        kill_process_tree(12345)
    mock_kill.assert_called_once_with(12345, 9)


def test_kill_process_tree_swallows_timeout():
    import subprocess as sp

    with patch("subprocess.run", side_effect=sp.TimeoutExpired(cmd="taskkill", timeout=10)):
        kill_process_tree(12345)  # 不应抛


# ── is_pid_alive ──────────────────────────────────────────
def test_is_pid_alive_true_when_tasklist_shows_pid():
    with patch("subprocess.run") as mock_run:
        mock_run.return_value = MagicMock(stdout='"claude.exe","12345","Console"')
        assert is_pid_alive(12345) is True


def test_is_pid_alive_false_when_pid_absent():
    with patch("subprocess.run") as mock_run:
        mock_run.return_value = MagicMock(stdout="信息: 没有运行的任务匹配指定标准。")
        assert is_pid_alive(99999) is False


def test_is_pid_alive_false_when_tasklist_missing():
    with patch("subprocess.run", side_effect=FileNotFoundError):
        assert is_pid_alive(123) is False


# ── reap ──────────────────────────────────────────────────
def test_reap_aborts_running_and_kills_live_orphan():
    repo = _new_repo()
    rid = repo.insert(run_id="r1", task="x", backend="cc")
    repo.update_status(rid, "running", pid=999)
    with patch("cli_agents.process_guard.is_pid_alive", return_value=True), \
         patch("cli_agents.process_guard.kill_process_tree") as mock_kill:
        n = reap(repo)
    assert n == 1
    assert repo.get(rid).status == "aborted"
    mock_kill.assert_called_once_with(999)


def test_reap_no_kill_when_pid_already_dead():
    repo = _new_repo()
    rid = repo.insert(run_id="r1", task="x", backend="cc")
    repo.update_status(rid, "running", pid=999)
    with patch("cli_agents.process_guard.is_pid_alive", return_value=False), \
         patch("cli_agents.process_guard.kill_process_tree") as mock_kill:
        reap(repo)
    assert repo.get(rid).status == "aborted"
    mock_kill.assert_not_called()


def test_reap_noop_when_no_running():
    repo = _new_repo()
    with patch("cli_agents.process_guard.is_pid_alive") as mock_alive:
        assert reap(repo) == 0
    mock_alive.assert_not_called()


def test_reap_aborts_multiple_running():
    repo = _new_repo()
    for i in range(3):
        rid = repo.insert(run_id=f"r{i}", task="x", backend="cc")
        repo.update_status(rid, "running", pid=100 + i)
    with patch("cli_agents.process_guard.is_pid_alive", return_value=False):
        assert reap(repo) == 3
