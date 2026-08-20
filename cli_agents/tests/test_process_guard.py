"""process_guard 测试：全平台 kill/is_pid_alive/reap。

[P0-1: cross-platform-kill-20260704] 原测试假设 pid 是 Windows pid（taskkill）。
CC 迁 WSL 原生后 pid 是 POSIX pid，kill 走 os.killpg。测试覆盖两条路径。
"""

import os
import tempfile
from unittest.mock import MagicMock, patch

from cli_agents.process_guard import (
    kill_process_tree, is_pid_alive, reap, is_posix_pid,
)
from cli_agents.repository import TaskRepository


def _new_repo():
    return TaskRepository(os.path.join(tempfile.mkdtemp(), "t.db"))


# ── is_posix_pid ─────────────────────────────────────────
def test_is_posix_pid_true_when_proc_entry_exists():
    with patch("cli_agents.process_guard._has_proc", return_value=True), \
         patch("os.path.isdir", return_value=True):
        assert is_posix_pid(12345) is True


def test_is_posix_pid_false_when_no_proc_entry():
    with patch("cli_agents.process_guard._has_proc", return_value=True), \
         patch("os.path.isdir", return_value=False):
        assert is_posix_pid(12345) is False


def test_is_posix_pid_false_when_no_proc_fs():
    with patch("cli_agents.process_guard._has_proc", return_value=False):
        assert is_posix_pid(12345) is False


# ── kill_process_tree: POSIX 路径 ────────────────────────
def test_kill_posix_uses_killpg_on_process_group():
    with patch("cli_agents.process_guard.is_posix_pid", return_value=True), \
         patch("os.getpgid", return_value=999), \
         patch("os.killpg") as mock_killpg:
        kill_process_tree(12345)
    mock_killpg.assert_called_once_with(999, 9)


def test_kill_posix_fallback_os_kill_when_killpg_fails():
    with patch("cli_agents.process_guard.is_posix_pid", return_value=True), \
         patch("os.getpgid", side_effect=OSError("no session")), \
         patch("os.kill") as mock_kill:
        kill_process_tree(12345)
    mock_kill.assert_called_once_with(12345, 9)


def test_kill_posix_swallows_processlookup():
    with patch("cli_agents.process_guard.is_posix_pid", return_value=True), \
         patch("os.getpgid", side_effect=ProcessLookupError):
        kill_process_tree(12345)  # 不抛


# ── kill_process_tree: Windows 路径 ──────────────────────
def test_kill_windows_uses_taskkill_with_tree_flags():
    with patch("cli_agents.process_guard.is_posix_pid", return_value=False), \
         patch("subprocess.run") as mock_run:
        kill_process_tree(12345)
    args = mock_run.call_args[0][0]
    assert args[0] == "taskkill.exe"
    assert "/PID" in args and "12345" in args
    assert "/T" in args and "/F" in args


def test_kill_windows_fallback_os_kill_when_no_taskkill():
    with patch("cli_agents.process_guard.is_posix_pid", return_value=False), \
         patch("subprocess.run", side_effect=FileNotFoundError), \
         patch("os.kill") as mock_kill:
        kill_process_tree(12345)
    mock_kill.assert_called_once_with(12345, 9)


def test_kill_windows_swallows_timeout():
    import subprocess as sp
    with patch("cli_agents.process_guard.is_posix_pid", return_value=False), \
         patch("subprocess.run", side_effect=sp.TimeoutExpired(cmd="taskkill", timeout=10)):
        kill_process_tree(12345)  # 不抛


# ── is_pid_alive ──────────────────────────────────────────
def test_is_pid_alive_true_when_posix_proc_exists():
    with patch("cli_agents.process_guard.is_posix_pid", return_value=True):
        assert is_pid_alive(12345) is True


def test_is_pid_alive_windows_true_when_tasklist_shows_pid():
    with patch("cli_agents.process_guard.is_posix_pid", return_value=False), \
         patch("subprocess.run") as mock_run:
        mock_run.return_value = MagicMock(stdout='"claude.exe","12345","Console"')
        assert is_pid_alive(12345) is True


def test_is_pid_alive_windows_false_when_absent():
    with patch("cli_agents.process_guard.is_posix_pid", return_value=False), \
         patch("subprocess.run") as mock_run:
        mock_run.return_value = MagicMock(stdout="信息: 没有运行的任务匹配指定标准。")
        assert is_pid_alive(99999) is False


def test_is_pid_alive_false_when_tasklist_missing():
    with patch("cli_agents.process_guard.is_posix_pid", return_value=False), \
         patch("subprocess.run", side_effect=FileNotFoundError):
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
