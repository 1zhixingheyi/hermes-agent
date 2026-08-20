"""[USER-PATCH: session-gc-test-20260709] O6 Session GC 测试。

验证清理逻辑：
- 7 天内的文件不删（包括短对话）
- 3 天以上短对话优先删
- 保留最新 100 个
- 扫描 0 个文件时安全返回
"""
import os
import time
import tempfile
from pathlib import Path
from unittest.mock import patch

import pytest

from cli_agents.backends.session_gc import (
    clean_sessions,
    _count_jsonl_messages,
    _get_session_files,
    SESSION_MAX_AGE_DAYS,
    SESSION_RETAIN_COUNT,
    SHORT_SESSION_THRESHOLD,
)


class TestCountJsonlMessages:
    def test_counts_non_empty_lines(self):
        with tempfile.NamedTemporaryFile(mode="w", suffix=".jsonl", delete=False) as f:
            f.write('{"msg": "hello"}\n')
            f.write('{"msg": "world"}\n')
            f.write('\n')  # 空行不算
            f.write('{"msg": "foo"}\n')
            path = f.name
        try:
            assert _count_jsonl_messages(path) == 3
        finally:
            os.unlink(path)

    def test_returns_zero_on_unreadable(self):
        assert _count_jsonl_messages("/nonexistent/path/file.jsonl") == 0


class TestCleanSessions:
    def test_empty_workdir_returns_zeros(self):
        with tempfile.TemporaryDirectory() as wd:
            # mock 掉全局 session 扫描路径，避免扫描真实 ~/.claude
            with patch("cli_agents.backends.session_gc.Path.home") as mock_home:
                mock_home.return_value = Path(wd)
                result = clean_sessions(wd)
            assert result["scanned"] == 0
            assert result["deleted"] == 0

    def test_recent_files_not_deleted(self):
        """7 天内的文件不删，包括短对话。"""
        with tempfile.TemporaryDirectory() as wd:
            # 创建一个 1 天前的 debug log
            log_path = Path(wd) / "cc_debug_sdk_recent.log"
            log_path.write_text("debug")
            old_time = time.time() - (1 * 86400)  # 1 天前
            os.utime(log_path, (old_time, old_time))

            with patch("cli_agents.backends.session_gc.Path.home") as mock_home:
                mock_home.return_value = Path(wd)
                result = clean_sessions(wd)
            assert result["deleted"] == 0
            assert result["retained"] == 1
            assert log_path.exists()  # 没被删

    def test_old_short_session_deleted_first(self):
        """3 天以上的短对话优先删。"""
        with tempfile.TemporaryDirectory() as wd:
            # 创建 .claude/sessions/ 目录
            session_dir = Path(wd) / ".claude" / "sessions"
            session_dir.mkdir(parents=True)

            # 创建一个 8 天前的短对话（2 条消息 < 5 条阈值）
            # 必须 >7 天（突破保护期）+ >3 天（满足短对话清理条件）
            short_session = session_dir / "old_short.jsonl"
            short_session.write_text('{"msg": 1}\n{"msg": 2}\n')
            old_time = time.time() - (8 * 86400)  # 8 天前
            os.utime(short_session, (old_time, old_time))

            # 加 101 个更新的 debug log 让短对话超过 100 个阈值之外
            for i in range(101):
                p = Path(wd) / f"cc_debug_sdk_fill_{i:03d}.log"
                p.write_text("x")
                t = old_time + i + 86400  # 比 short_session 新 1 天+
                os.utime(p, (t, t))

            with patch("cli_agents.backends.session_gc.Path.home") as mock_home:
                mock_home.return_value = Path(wd)
                result = clean_sessions(wd)
            assert result["deleted"] >= 1
            assert result["deleted_short"] >= 1
            assert not short_session.exists()  # 被删了

    def test_retain_count_protection(self):
        """超过 100 个的从最老的开始删。"""
        with tempfile.TemporaryDirectory() as wd:
            # 创建 105 个 debug log，全部超过 7 天
            old_time = time.time() - (10 * 86400)  # 10 天前
            for i in range(105):
                p = Path(wd) / f"cc_debug_sdk_{i:03d}.log"
                p.write_text("x")
                # 越后面越新（mtime 差 1 秒）
                t = old_time + i
                os.utime(p, (t, t))

            with patch("cli_agents.backends.session_gc.Path.home") as mock_home:
                mock_home.return_value = Path(wd)
                result = clean_sessions(wd)
            # 应删除 5 个（105 - 100）
            assert result["deleted"] == 5
            assert result["retained"] == 100
