"""进程生命周期管理（红线①：进程卡死/僵尸，用户排序最重）。

职责：
- kill_process_tree(pid)：WSL interop 下 CC 是 Windows 进程，用 taskkill.exe /T /F
                          杀整树（proc.kill() 只杀直接子，留 CC 的 node/ripgrep 子进程孤儿）
- is_pid_alive(pid)：用 tasklist.exe 查（os.kill(windows_pid,0) 对 Windows pid 不可靠）
- reap(repo)：启动时扫 running 任务，pid 活→kill（孤儿），全部标 aborted（红线④，不续跑）

关键背景：hermes 崩溃重启时，CC 是 Windows 进程不归 Linux cgroup 管，
systemd KillMode 杀不到它 → 留孤儿继续烧 BigModel 配额。reaper 按 repo 里的
pid 精确 kill 这些孤儿。pid 由 backend.spawn(Popen) 写入 SpawnOutput.artifacts，
executor 存进 repo。
"""

from __future__ import annotations

import logging
import os
import subprocess

from cli_agents.repository import TaskRepository

logger = logging.getLogger(__name__)


def kill_process_tree(pid: int) -> None:
    """杀进程树（含子进程）。

    WSL interop：pid 是 Windows pid（Popen 直接返回）。taskkill /T 杀整树，
    /F 强制。非 WSL 环境回退 os.kill。
    """
    try:
        subprocess.run(
            ["taskkill.exe", "/PID", str(pid), "/T", "/F"],
            capture_output=True, text=True, timeout=10, stdin=subprocess.DEVNULL,
        )
    except FileNotFoundError:
        # 非 WSL/无 taskkill → 回退 os.kill（POSIX）
        try:
            os.kill(pid, 9)
        except ProcessLookupError:
            pass
        except PermissionError:
            logger.warning("kill_process_tree pid=%s permission denied", pid)
    except subprocess.TimeoutExpired:
        logger.warning("kill_process_tree pid=%s taskkill timed out", pid)


def is_pid_alive(pid: int) -> bool:
    """查 pid 是否存活。

    用 tasklist.exe（Windows pid 不在 Linux /proc，os.kill(pid,0) 不可靠）。
    """
    try:
        r = subprocess.run(
            ["tasklist.exe", "/FI", f"PID eq {pid}", "/NH", "/FO", "CSV"],
            capture_output=True, text=True, timeout=5, stdin=subprocess.DEVNULL,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return False
    # tasklist 命中时输出含 pid 字符串；未命中输出"没有运行的任务..."（中文）/ "no tasks"
    return str(pid) in r.stdout


def reap(repo: TaskRepository) -> int:
    """启动时回收孤儿：running 任务的 pid 若活→kill，全部标 aborted。返回回收数。

    红线④：重启安全。用户接受重启丢 in-flight（不续跑），所以标 aborted 而非 resume。
    但活的孤儿进程必须 kill（否则继续烧 quota）。
    """
    count = 0
    for rec in repo.list_running():
        if rec.pid and is_pid_alive(rec.pid):
            logger.warning("reap: orphan pid=%s still alive, killing", rec.pid)
            kill_process_tree(rec.pid)
        repo.update_status(
            rec.run_id, "aborted",
            error="orphaned on restart (pid={} alive={})".format(
                rec.pid, bool(rec.pid and is_pid_alive(rec.pid))),
        )
        count += 1
    return count
