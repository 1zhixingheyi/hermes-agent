"""进程生命周期管理（红线①：进程卡死/僵尸，用户排序最重）。

全平台支持（Linux / Windows / WSL）——[P0-1: cross-platform-kill-20260704]
CC 现在跑 WSL 原生（Linux ELF 二进制，pid 是 POSIX pid），不再通过 Windows interop。
旧版假设 pid 是 Windows pid 用 taskkill.exe → 对 Linux pid 静默失效，孤儿 CC 继续烧配额。

职责：
- kill_process_tree(pid)：先检测 pid 语义
    · POSIX pid（/proc/<pid> 存在，Linux/WSL 原生）→ os.killpg 杀进程组
      （backend.spawn 须用 start_new_session=True 拿独立进程组）
    · Windows pid（interop 或纯 Windows）→ taskkill.exe /T /F
- is_pid_alive(pid)：POSIX → /proc/<pid> 存在；Windows → tasklist.exe
- reap(repo)：启动时扫 running 任务，pid 活→kill（孤儿），全部标 aborted（红线④，不续跑）

关键背景：hermes 崩溃重启时，孤儿 CC 进程不归 Linux cgroup 管（WSL 限制），
reaper 按 repo 里的 pid 精确 kill。pid 由 backend.spawn(Popen) 写入
SpawnOutput.artifacts，executor 存进 repo（P0-2）。
"""

from __future__ import annotations

import logging
import os
import subprocess

from cli_agents.repository import TaskRepository

logger = logging.getLogger(__name__)


# [USER-PATCH: cross-platform-kill-20260704] 全平台进程 kill：检测 pid 语义（/proc/<pid> 存在=POSIX→os.killpg 杀进程组；否则 Windows→taskkill.exe /T /F）。CC 改跑 WSL 原生后，旧版假定 pid 是 Windows pid 用 taskkill → 对 Linux pid 静默失效、孤儿 CC 继续烧配额。含 _has_proc/is_wsl/is_posix_pid/_kill_posix/_kill_windows 及 kill_process_tree/is_pid_alive/reap 改写（docstring [P0-1] 同属本补丁）
def _has_proc() -> bool:
    """环境是否有 /proc 文件系统（Linux/WSL 有，纯 Windows 无）。"""
    return os.path.isdir("/proc")


def is_wsl() -> bool:
    """是否运行在 WSL（/proc/version 含 microsoft）。"""
    try:
        with open("/proc/version", encoding="utf-8") as f:
            return "microsoft" in f.read().lower()
    except OSError:
        return False


def is_posix_pid(pid: int) -> bool:
    """pid 是否为 POSIX（Linux/WSL）进程：/proc/<pid> 存在。

    WSL interop 启动的 Windows 进程，pid 不在 /proc → 返回 False（走 taskkill 路径）。
    """
    return _has_proc() and os.path.isdir(f"/proc/{pid}")


def _kill_posix(pid: int) -> bool:
    """杀 POSIX 进程树（进程组）。spawn 须用 start_new_session=True。返回是否成功。"""
    try:
        pgid = os.getpgid(pid)
        os.killpg(pgid, 9)  # SIGKILL 杀整组（CC + 它 fork 的 ripgrep 等子进程）
        return True
    except ProcessLookupError:
        return True  # 进程已死，视为成功
    except PermissionError:
        logger.warning("kill_process_tree pid=%s permission denied", pid)
        return False
    except OSError as exc:
        # getpgid 失败（如不是 session leader）→ 回退直接杀 pid
        logger.debug("killpg pid=%s failed (%s), fallback os.kill", pid, exc)
        try:
            os.kill(pid, 9)
            return True
        except ProcessLookupError:
            return True
        except (PermissionError, OSError) as exc2:
            logger.warning("kill_process_tree pid=%s failed: %s", pid, exc2)
            return False


def _kill_windows(pid: int) -> bool:
    """杀 Windows 进程树：taskkill.exe /T /F。"""
    try:
        subprocess.run(
            ["taskkill.exe", "/PID", str(pid), "/T", "/F"],
            capture_output=True, text=True, timeout=10, stdin=subprocess.DEVNULL,
        )
        return True
    except FileNotFoundError:
        # 既不是 POSIX pid 又没有 taskkill（极端环境）→ 尽力 os.kill
        try:
            os.kill(pid, 9)
            return True
        except (ProcessLookupError, PermissionError, OSError):
            return False
    except subprocess.TimeoutExpired:
        logger.warning("kill_process_tree pid=%s taskkill timed out", pid)
        return False


def kill_process_tree(pid: int) -> None:
    """杀进程树（含子进程），全平台分发。

    POSIX pid（/proc/<pid> 存在）→ os.killpg（需 spawn 用 start_new_session=True）；
    否则 → Windows taskkill.exe /T /F。
    """
    if is_posix_pid(pid):
        _kill_posix(pid)
    else:
        _kill_windows(pid)


def is_pid_alive(pid: int) -> bool:
    """查 pid 是否存活，全平台。

    POSIX pid → /proc/<pid> 存在即活；
    Windows pid → tasklist.exe 查（Windows pid 不在 Linux /proc）。
    """
    if is_posix_pid(pid):
        return True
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
        alive = bool(rec.pid) and is_pid_alive(rec.pid)
        if alive:
            logger.warning("reap: orphan pid=%s still alive, killing", rec.pid)
            kill_process_tree(rec.pid)
        repo.update_status(
            rec.run_id, "aborted",
            error="orphaned on restart (pid={} alive={})".format(rec.pid, alive),
        )
        count += 1
    return count
