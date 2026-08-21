"""[USER-PATCH: cc-reliability-v2-20260821] 批次2 §4.3 探测重派测试（C1-C5）。

声明：本地可控 HTTP 桩模拟 GLM 429→200（AC-2-1 要求"真实 GLM 场景或本地可控
HTTP 桩"——取桩路径，真实 GLM 留交付报告 E2E）；redispatch_fn 用记录器注入，
不接真实 dispatch_async_delegation；时间用小间隔配置压缩（探测 0.2s 一轮）。
"""

import json
import os
import tempfile
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import MagicMock

import pytest

from cli_agents.base import SpawnOutput
from cli_agents.executor import Executor
from cli_agents.precheck import ProviderPrechecker
from cli_agents.repository import TaskRepository
from cli_agents.retry_probe import (
    RetryPolicy,
    RetryProbeScheduler,
    is_rate_limit_failure,
)
from cli_agents.trace import TraceWriter


class _FlipStub:
    """可控 /v1/messages 桩：modes 队列依次出队决定每轮响应码。"""

    def __init__(self, modes):
        self.modes = list(modes)
        self.lock = threading.Lock()
        self.hits = 0
        self.served = []

    def next_mode(self):
        with self.lock:
            m = self.modes.pop(0) if len(self.modes) > 1 else (self.modes[0] if self.modes else 200)
            return m

    def handler(self):
        state = self

        class _H(BaseHTTPRequestHandler):
            def do_POST(self):
                state.hits += 1
                code = state.next_mode()
                with state.lock:
                    state.served.append(code)
                body = json.dumps({
                    "content": [{"type": "text", "text": "4"}],
                    "error": {"code": 1302 if code == 429 else code},
                }).encode()
                self.send_response(code)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *a):
                pass

        return _H


@pytest.fixture()
def stub_429_then_ok():
    """AC-2-1: 先 429（限流中），翻 200（恢复）。"""
    s = _FlipStub([429])
    server = ThreadingHTTPServer(("127.0.0.1", 0), s.handler())
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield s, f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown(); server.server_close()


@pytest.fixture()
def stub_always_429():
    """AC-2-2: 持续 429。"""
    s = _FlipStub([429])
    server = ThreadingHTTPServer(("127.0.0.1", 0), s.handler())
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield s, f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown(); server.server_close()


def _prechecker(base):
    return ProviderPrechecker(
        settings_path="/nonexistent/settings.json",
        timeout_s=5, cache_ttl_s=0,  # 探测不走成功缓存
        env={"ANTHROPIC_BASE_URL": base, "ANTHROPIC_AUTH_TOKEN": "k",
             "ANTHROPIC_MODEL": "stub-model"},
    )


def _make_env(base, stub=None):
    """executor + repo + 429 失败的假 backend（真 HTTP 桩只服务预检/探测）。"""
    d = tempfile.mkdtemp()
    repo = TaskRepository(os.path.join(d, "t.db"))
    guard = MagicMock(); guard.check_and_reserve.return_value = True
    trace = TraceWriter(os.path.join(d, "traces"))
    backend = MagicMock(); backend.backend_name = "claude_code"
    backend.spawn.side_effect = lambda task, *, run_id, **kw: SpawnOutput(
        run_id=run_id, exit_code=-1,
        error="ClaudeSDKBackend 429 rate limit: 重试 3 次后仍被限流")
    retry = RetryPolicy(provider_fn=lambda: "127.0.0.1", probe_interval_s=0.05)
    ex = Executor(backend=backend, repo=repo, guard=guard, trace=trace,
                  default_timeout=60, precheck=None, retry=retry)
    return ex, repo, backend, retry


# ── C1: 429 → retry_pending ────────────────────────────────

def test_rate_limit_failure_detection():
    assert is_rate_limit_failure(SpawnOutput(
        run_id="x", exit_code=-1, error="ClaudeSDKBackend 429 rate limit: 重试 3 次后仍被限流"))
    assert is_rate_limit_failure(SpawnOutput(run_id="x", exit_code=-1, error="code 1302 quota"))
    assert not is_rate_limit_failure(SpawnOutput(run_id="x", exit_code=1, error="boom"))
    assert not is_rate_limit_failure(SpawnOutput(run_id="x", exit_code=0, stdout="ok"))


def test_executor_429_failure_flips_to_retry_pending():
    ex, repo, _, _ = _make_env("http://unused")
    out = ex.execute("重要任务", workdir="/proj")
    assert out.exit_code == -1 and "429" in out.error
    rec = repo.list(limit=1)[0]
    assert rec.status == "retry_pending"          # C1: 不落 failed
    assert rec.retry_provider == "127.0.0.1"
    assert rec.next_probe_at                      # C1: 记录首次探测时刻
    assert rec.finished_at is None                # 非终态
    evts = repo.list_events(run_id=rec.run_id, event_type="retry_pending")
    assert len(evts) == 1 and evts[0]["payload"]["provider"] == "127.0.0.1"


def test_executor_non_429_failure_stays_failed():
    """非限流失败（普通 boom）不进 retry_pending——语义不漂移。"""
    d = tempfile.mkdtemp()
    repo = TaskRepository(os.path.join(d, "t.db"))
    guard = MagicMock(); guard.check_and_reserve.return_value = True
    backend = MagicMock(); backend.backend_name = "claude_code"
    backend.spawn.side_effect = lambda task, *, run_id, **kw: SpawnOutput(
        run_id=run_id, exit_code=1, error="boom")
    ex = Executor(backend=backend, repo=repo, guard=guard,
                  trace=TraceWriter(os.path.join(d, "traces")),
                  retry=RetryPolicy(provider_fn=lambda: "p", probe_interval_s=1))
    ex.execute("t")
    assert repo.list(limit=1)[0].status == "failed"


def test_executor_without_retry_policy_keeps_old_behavior():
    """旧部署（无 retry 策略）：429 失败仍落 failed（向后兼容）。"""
    d = tempfile.mkdtemp()
    repo = TaskRepository(os.path.join(d, "t.db"))
    guard = MagicMock(); guard.check_and_reserve.return_value = True
    backend = MagicMock(); backend.backend_name = "claude_code"
    backend.spawn.side_effect = lambda task, *, run_id, **kw: SpawnOutput(
        run_id=run_id, exit_code=-1, error="429 rate limit")
    ex = Executor(backend=backend, repo=repo, guard=guard,
                  trace=TraceWriter(os.path.join(d, "traces")))
    ex.execute("t")
    assert repo.list(limit=1)[0].status == "failed"


# ── C2/C3/AC-2-1: 探测恢复 → ≤60s 重派 ─────────────────────

def test_probe_recovery_redispatches_within_60s(stub_429_then_ok):
    """AC-2-1: 429→retry_pending→探测恢复→重派。
    重派延迟从事件表计算（AC-2-4 同源）：redispatched.created_at - probe_ok.created_at。
    """
    stub, base = stub_429_then_ok
    ex, repo, _, _ = _make_env(base)
    ex.execute("限流牺牲任务", workdir="/proj")
    rec = repo.list(limit=1)[0]
    assert rec.status == "retry_pending"

    time.sleep(0.1)  # 等 next_probe_at（0.05s）到期
    dispatched = []
    sched = RetryProbeScheduler(
        repo, _prechecker(base), probe_interval_s=0.05,
        notify_fn=lambda t: None,
        redispatch_fn=lambda r: dispatched.append((r, time.monotonic())),
    )
    stub.modes = [200]  # 桩翻恢复
    summary = sched.scan_once()
    sched.stop()

    assert summary["providers"]["127.0.0.1"]["redispatched"] == 1
    assert len(dispatched) == 1
    record = dispatched[0][0]
    assert record.run_id == rec.run_id
    assert record.task == "限流牺牲任务"      # 原任务文本
    assert record.workdir == "/proj"
    assert repo.get(rec.run_id).status == "redispatched"  # CAS 认领成功

    # AC-2-4: 事件落库 + 重派延迟可计算
    ok_evt = repo.list_events(run_id=rec.run_id, event_type="probe_ok")
    rd_evt = repo.list_events(run_id=rec.run_id, event_type="redispatched")
    assert len(ok_evt) == 1 and len(rd_evt) == 1
    fmt = "%Y-%m-%d %H:%M:%S"
    t_ok = datetime.strptime(ok_evt[0]["created_at"], fmt).replace(tzinfo=timezone.utc)
    t_rd = datetime.strptime(rd_evt[0]["created_at"], fmt).replace(tzinfo=timezone.utc)
    latency_s = (t_rd - t_ok).total_seconds()
    assert 0 <= latency_s <= 60  # C3: 恢复→重派 ≤60s


def test_claim_prevents_double_redispatch(stub_429_then_ok):
    """CAS at-most-once：同一 retry_pending 任务第二次扫描不再重派。"""
    stub, base = stub_429_then_ok
    ex, repo, _, _ = _make_env(base)
    ex.execute("t", workdir="/p")
    rec = repo.list(limit=1)[0]
    time.sleep(0.1)
    dispatched = []
    sched = RetryProbeScheduler(
        repo, _prechecker(base), probe_interval_s=0.05,
        notify_fn=lambda t: None, redispatch_fn=lambda r: dispatched.append(r),
    )
    stub.modes = [200]
    sched.scan_once()
    sched.scan_once()  # 第二轮：任务已 redispatched，不应再派
    sched.stop()
    assert len(dispatched) == 1


def test_success_required_two_needs_two_oks(stub_429_then_ok):
    """R-2-3 可配：success_required=2 → 第一次 probe_ok 不重派，第二次才派。"""
    stub, base = stub_429_then_ok
    ex, repo, _, _ = _make_env(base)
    ex.execute("t", workdir="/p")
    rec = repo.list(limit=1)[0]
    dispatched = []
    sched = RetryProbeScheduler(
        repo, _prechecker(base), probe_interval_s=0.05, success_required=2,
        notify_fn=lambda t: None, redispatch_fn=lambda r: dispatched.append(r),
    )
    stub.modes = [200]
    sched.scan_once()
    assert dispatched == [] and rec.status == "retry_pending"
    sched.scan_once()
    sched.stop()
    assert len(dispatched) == 1


# ── C4/AC-2-2: 探测风暴防护 + 超时放弃 ──────────────────────

def test_persistent_429_single_escalation_then_abandon(stub_always_429):
    """AC-2-2: 持续 429——升级告警只发一次（防风暴）；探测超时上限 → 放弃 +
    人工决策通知；任务落终态 failed。"""
    stub, base = stub_always_429
    ex, repo, _, _ = _make_env(base)
    ex.execute("t", workdir="/p")
    rec = repo.list(limit=1)[0]
    alerts = []
    # 时间轴压缩说明：事件 created_at 为秒级分辨率（与生产 _now_iso 一致），
    # 亚秒阈值会被截断误差误触发——max_probe_duration_s 取 1.5s（解析后
    # duration ≥1.5 需真实流逝 ≈1.5-2.5s），生产 7200s 下该误差可忽略。
    sched = RetryProbeScheduler(
        repo, _prechecker(base), probe_interval_s=0.05,
        max_consecutive_failures=3, max_probe_duration_s=1.5,
        notify_fn=alerts.append, redispatch_fn=lambda r: pytest.fail("不应重派"),
    )
    deadline = time.monotonic() + 6.0
    while time.monotonic() < deadline:
        sched.scan_once()
        time.sleep(0.15)
        if repo.get(rec.run_id).status == "failed":
            break
    sched.stop()

    escalations = [a for a in alerts if "持续不可用" in a]
    abandons = [a for a in alerts if "abandoned" in a or "放弃" in a]
    assert len(escalations) == 1     # 单次升级告警，无风暴
    assert len(abandons) == 1        # 放弃通知一次
    assert repo.get(rec.run_id).status == "failed"
    assert "abandoned" in (repo.get(rec.run_id).error or "")
    assert repo.list_events(run_id=rec.run_id, event_type="abandoned")
    assert len(repo.list_events(run_id=rec.run_id, event_type="probe_fail")) >= 3


def test_single_probe_fail_silent(stub_always_429):
    """R-2-4: 单次探测失败静默（不告警）。"""
    stub, base = stub_always_429
    ex, repo, _, _ = _make_env(base)
    ex.execute("t", workdir="/p")
    alerts = []
    sched = RetryProbeScheduler(
        repo, _prechecker(base), probe_interval_s=0.05,
        notify_fn=alerts.append, redispatch_fn=lambda r: None,
    )
    sched.scan_once()
    sched.stop()
    assert alerts == []
    assert repo.list(limit=1)[0].status == "retry_pending"  # 仍待探测


# ── C5/AC-2-4: 事件可查、统计可算 ──────────────────────────

def test_events_queryable_and_counts(stub_429_then_ok):
    stub, base = stub_429_then_ok
    ex, repo, _, _ = _make_env(base)
    ex.execute("t", workdir="/p")
    rec = repo.list(limit=1)[0]
    time.sleep(0.1)
    sched = RetryProbeScheduler(
        repo, _prechecker(base), probe_interval_s=0.05,
        notify_fn=lambda t: None, redispatch_fn=lambda r: None,
    )
    stub.modes = [200]
    sched.scan_once()
    sched.stop()
    # AC-2-4: probe_ok 次数可查、payload 带延迟计算所需字段
    oks = repo.list_events(event_type="probe_ok")
    assert len(oks) == 1
    assert oks[0]["payload"]["provider"] == "127.0.0.1"
    assert "probe_ok_at" in oks[0]["payload"]
    rds = repo.list_events(event_type="redispatched")
    assert rds[0]["payload"]["trigger"] == "probe_scheduler"


def test_probe_does_not_occupy_cc_slots(stub_always_429):
    """C2: 探测是纯 HTTP（不占 CC 任务槽）——探测轮次不触发 backend.spawn，
    也不新增 running 任务行。"""
    stub, base = stub_always_429
    ex, repo, backend, _ = _make_env(base)
    ex.execute("t", workdir="/p")
    spawn_calls_after_execute = backend.spawn.call_count
    sched = RetryProbeScheduler(
        repo, _prechecker(base), probe_interval_s=0.05,
        notify_fn=lambda t: None, redispatch_fn=lambda r: None,
    )
    for _ in range(3):
        sched.scan_once()
    sched.stop()
    assert backend.spawn.call_count == spawn_calls_after_execute  # 探测不 spawn CC
    assert repo.list_running() == []                              # 无伪 running 行
