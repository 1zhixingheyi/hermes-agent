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


# [USER-PATCH: cc-reliability-a2-20260822] PID 复用防护：仅查 PID 存在会被复用
# 的无关进程误判为"原 worker 仍存活"，导致记录长期 running 阻塞 redispatch。
# 用 /proc/<pid>/stat 的 starttime（进程身份：同一 PID 复用后 starttime 必变）
# 做等强 identity 校验。非 Linux / 读取失败返回 None（退化回"仅 PID 存在"）。
def _parse_stat_starttime(data: bytes) -> int | None:
    """解析 /proc/<pid>/stat 原始字节 → 第 22 字段 starttime（clock ticks since boot）。

    comm 字段（第 2 字段）可能含空格/括号，故取最后一个 ')' 之后的部分再按空白
    切分；rest[0]=字段 3（state），starttime=字段 22 → rest[19]。解析失败返回 None。
    """
    try:
        text = data.decode("ascii", errors="replace")
    except Exception:  # noqa: BLE001 — 解码失败按不可读处理
        return None
    rp = text.rfind(")")
    if rp == -1:
        return None
    rest = text[rp + 1:].split()
    if len(rest) < 20:
        return None
    try:
        return int(rest[19])
    except ValueError:
        return None


def read_pid_starttime(pid: int) -> int | None:
    """读 Linux /proc/<pid>/stat 第 22 字段 starttime（clock ticks since boot）。

    返回 None 表示不可读（非 POSIX / 进程已死 / 解析失败）。
    """
    if not _has_proc():
        return None
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            data = f.read()
    except OSError:
        return None
    return _parse_stat_starttime(data)


def pid_identity_matches(pid: int, expected_starttime: int | None) -> bool:
    """进程身份校验：PID 存在且 starttime 匹配（等强 identity）。

    expected_starttime 为 None 时退化为 is_pid_alive（仅存在性）。starttime 不同
    （PID 被无关进程复用）→ False，即使 PID 仍存在。
    """
    if expected_starttime is None:
        return is_pid_alive(pid)
    try:
        expected = int(expected_starttime)
    except (TypeError, ValueError):
        return is_pid_alive(pid)
    actual = read_pid_starttime(pid)
    return actual is not None and actual == expected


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
