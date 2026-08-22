"""[USER-PATCH: cc-reliability-v2-20260821] 批次2 §2 预检测试（A1-A4）。

本地可控 HTTP 桩（http.server，声明：非真实外部 API——四类失败分类 +
缓存行为用桩验证；真实 GLM 成功路径在交付报告的 E2E 命令里单独跑）。
"""

import json
import os
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from cli_agents.precheck import (
    CATEGORY_AUTH_401,
    CATEGORY_MODEL_MISMATCH_400,
    CATEGORY_NETWORK_ERROR,
    CATEGORY_RATE_LIMITED_429,
    PRECHECK_OK,
    PrecheckResult,
    ProviderPrechecker,
    resolve_provider_config,
    run_precheck,
)


class _StubState:
    """桩状态：mode 控制响应，hits 计数收到的真实 POST。"""

    def __init__(self):
        self.mode = "ok"
        self.hits = 0
        self.bodies = []
        self.paths = []

    def handler(self):
        state = self

        class _H(BaseHTTPRequestHandler):
            def do_POST(self):
                state.hits += 1
                state.paths.append(self.path)
                length = int(self.headers.get("content-length") or 0)
                state.bodies.append(self.rfile.read(length).decode("utf-8", "replace"))
                mode = state.mode
                if mode == "ok":
                    payload = json.dumps({
                        "id": "msg_stub", "type": "message",
                        "content": [{"type": "text", "text": "4"}],
                    }).encode()
                    self.send_response(200)
                    self.send_header("content-type", "application/json")
                    self.send_header("content-length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                elif mode == "slow":
                    time.sleep(2.0)  # 超时路径：接受连接但不回包
                    self.send_response(200); self.end_headers()
                else:
                    code = int(mode)
                    body = json.dumps({"error": {"code": 1302 if code == 429 else code,
                                                "message": f"stub {code}"}}).encode()
                    self.send_response(code)
                    self.send_header("content-type", "application/json")
                    self.send_header("content-length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

            def log_message(self, *a):  # 静音桩日志
                pass

        return _H


@pytest.fixture()
def stub():
    """起一个本地 /v1/messages 桩服务器，返回 (state, base_url)。"""
    state = _StubState()
    server = ThreadingHTTPServer(("127.0.0.1", 0), state.handler())
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield state, f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()


def _run(base_url, **kw):
    args = dict(base_url=base_url, api_key="stub-key", model="stub-model", timeout_s=5)
    args.update(kw)
    return run_precheck(**args)


# ── A1/A2: 四类失败分类 + 成功 ──────────────────────────────

def test_precheck_ok_on_200(stub):
    state, base = stub
    r = _run(base)
    assert r.ok and r.category == PRECHECK_OK and r.status_code == 200
    assert r.provider == "127.0.0.1"  # host 聚合名
    # A1: 真实轻量对话而非 /v1/models——路径是 /v1/messages，body 是对话请求
    assert state.paths[-1] == "/v1/messages"
    body = json.loads(state.bodies[-1])
    assert body["messages"][0]["role"] == "user"
    assert body["max_tokens"] <= 16


def test_precheck_auth_401(stub):
    _, base = stub
    stub[0].mode = "401"
    r = _run(base)
    assert not r.ok and r.category == CATEGORY_AUTH_401 and r.status_code == 401


def test_precheck_model_mismatch_400(stub):
    _, base = stub
    stub[0].mode = "400"
    r = _run(base)
    assert not r.ok and r.category == CATEGORY_MODEL_MISMATCH_400 and r.status_code == 400


def test_precheck_rate_limited_429(stub):
    _, base = stub
    stub[0].mode = "429"
    r = _run(base)
    assert not r.ok and r.category == CATEGORY_RATE_LIMITED_429 and r.status_code == 429


def test_precheck_network_error_on_refused(stub):
    _, base = stub
    # 指向一个已关闭的端口：起一个 server 再立刻关掉
    dead = ThreadingHTTPServer(("127.0.0.1", 0), stub[0].handler())
    port = dead.server_address[1]
    dead.server_close()
    r = _run(f"http://127.0.0.1:{port}")
    assert not r.ok and r.category == CATEGORY_NETWORK_ERROR
    assert r.status_code is None


def test_precheck_network_error_on_timeout(stub):
    state, base = stub
    state.mode = "slow"
    r = _run(base, timeout_s=0.3)  # A3: 独立超时预算生效
    assert not r.ok and r.category == CATEGORY_NETWORK_ERROR


def test_precheck_network_error_on_5xx(stub):
    _, base = stub
    stub[0].mode = "503"
    r = _run(base)
    assert not r.ok and r.category == CATEGORY_NETWORK_ERROR and r.status_code == 503


def test_precheck_incomplete_config_classified_not_crash():
    r = run_precheck(base_url="", api_key="", model="")
    assert not r.ok and r.category == CATEGORY_NETWORK_ERROR


# ── A4: 成功缓存 60s；失败不缓存 ────────────────────────────

def _prechecker(base, ttl=60.0, clock=None):
    return ProviderPrechecker(
        settings_path="/nonexistent/settings.json",
        timeout_s=5, cache_ttl_s=ttl,
        env={"ANTHROPIC_BASE_URL": base, "ANTHROPIC_AUTH_TOKEN": "k",
             "ANTHROPIC_MODEL": "stub-model"},
        **({"now_fn": clock} if clock else {}),
    )


def test_precheck_cache_skips_success_within_ttl(stub):
    state, base = stub
    pc = _prechecker(base, ttl=60.0)
    assert pc.check().ok
    assert pc.check().ok
    assert state.hits == 1  # 第二次走缓存，零 HTTP


def test_precheck_cache_expires_after_ttl(stub):
    state, base = stub
    t = {"v": 0.0}
    pc = _prechecker(base, ttl=60.0, clock=lambda: t["v"])
    assert pc.check().ok
    t["v"] += 61.0  # 时间注水越过 TTL
    assert pc.check().ok
    assert state.hits == 2


def test_precheck_failure_not_cached(stub):
    state, base = stub
    state.mode = "429"
    pc = _prechecker(base)
    assert pc.check().category == CATEGORY_RATE_LIMITED_429
    assert pc.check().category == CATEGORY_RATE_LIMITED_429
    assert state.hits == 2  # 失败每次都重探


# ── 路由解析：settings.json + env 优先级 ────────────────────

def test_resolve_provider_config_env_overrides_settings(tmp_path, monkeypatch):
    # 隔离真实进程 env（CI/本机可能带 ANTHROPIC_* 注入）
    for k in ("ANTHROPIC_BASE_URL", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_API_KEY",
              "ANTHROPIC_MODEL"):
        monkeypatch.delenv(k, raising=False)
    settings = tmp_path / "settings.json"
    settings.write_text(json.dumps({"env": {
        "ANTHROPIC_BASE_URL": "https://from-settings.example",
        "ANTHROPIC_AUTH_TOKEN": "sk-settings",
        "ANTHROPIC_MODEL": "m-settings",
    }}), encoding="utf-8")
    cfg = resolve_provider_config(settings, env={})
    assert cfg["base_url"] == "https://from-settings.example"
    assert cfg["api_key"] == "sk-settings"
    assert cfg["model"] == "m-settings"

    cfg2 = resolve_provider_config(settings, env={
        "ANTHROPIC_BASE_URL": "https://from-env.example",
    })
    assert cfg2["base_url"] == "https://from-env.example"  # env 优先
    assert cfg2["api_key"] == "sk-settings"  # 未覆盖项回落 settings


def test_resolve_provider_config_missing_file(tmp_path, monkeypatch):
    for k in ("ANTHROPIC_BASE_URL", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_API_KEY",
              "ANTHROPIC_MODEL"):
        monkeypatch.delenv(k, raising=False)
    cfg = resolve_provider_config(tmp_path / "nope.json", env={})
    assert cfg["base_url"] == ""


# ── [USER-PATCH: cc-reliability-final-20260822] R6 配置指纹 ──

def test_runtime_fingerprint_detects_provider_model_key_change():
    """R6: base_url / model / api_key 任一变化都改变指纹（Provider 切换检测依据）。"""
    from cli_agents.precheck import runtime_fingerprint
    base = {"base_url": "https://openrouter.ai/api/v1",
            "api_key": "sk-openrouter", "model": "openrouter-model"}
    f_base = runtime_fingerprint(base)
    assert runtime_fingerprint(dict(base)) == f_base  # 相同输入 → 相同指纹
    # base_url 变化（openrouter → deepseek）
    assert runtime_fingerprint({**base, "base_url": "https://api.deepseek.com/anthropic"}) != f_base
    # model 变化
    assert runtime_fingerprint({**base, "model": "deepseek-v4-pro[1m]"}) != f_base
    # api_key 变化
    assert runtime_fingerprint({**base, "api_key": "sk-deepseek"}) != f_base


def test_runtime_fingerprint_does_not_leak_api_key():
    """R6: 指纹只哈希 api_key，不落明文（日志/内存中不暴露真实 key）。"""
    from cli_agents.precheck import runtime_fingerprint
    fp = runtime_fingerprint({"base_url": "https://x", "api_key": "sk-SUPER-SECRET", "model": "m"})
    assert "sk-SUPER-SECRET" not in fp


# ── executor 集成：预检失败不启动主任务（A3） ────────────────

class _FakePrecheck:
    def __init__(self, result):
        self._r = result
        self.calls = 0

    def check(self, model=None):
        self.calls += 1
        return self._r


def _make_executor(precheck, retry=None):
    from unittest.mock import MagicMock
    from cli_agents.executor import Executor
    from cli_agents.repository import TaskRepository
    from cli_agents.trace import TraceWriter
    d = tempfile.mkdtemp()
    repo = TaskRepository(os.path.join(d, "t.db"))
    guard = MagicMock()
    guard.check_and_reserve.return_value = True
    trace = TraceWriter(os.path.join(d, "traces"))
    backend = MagicMock()
    backend.backend_name = "claude_code"
    backend.spawn.side_effect = lambda task, *, run_id, **kw: __import__(
        "cli_agents.base", fromlist=["SpawnOutput"]).SpawnOutput(
        run_id=run_id, exit_code=0, stdout="OK")
    ex = Executor(backend=backend, repo=repo, guard=guard, trace=trace,
                  default_timeout=60, precheck=precheck, retry=retry)
    return ex, repo, backend


def test_executor_precheck_fail_blocks_spawn():
    pre = _FakePrecheck(PrecheckResult(
        ok=False, category=CATEGORY_AUTH_401, detail="HTTP 401: bad key",
        status_code=401, model="m", base_url="https://x", provider="x"))
    ex, repo, backend = _make_executor(pre)
    out = ex.execute("hi")
    assert out.exit_code == -1
    assert "precheck_failed:auth_401" in out.error
    backend.spawn.assert_not_called()  # A3: 预检失败不启动 CC 主任务（省 token）
    rec = repo.list(limit=1)[0]
    assert rec.status == "failed"
    assert rec.precheck_result["category"] == CATEGORY_AUTH_401  # A2 落库
    evts = repo.list_events(event_type="precheck_failed")
    assert len(evts) == 1 and evts[0]["run_id"] == rec.run_id


def test_executor_precheck_ok_proceeds():
    pre = _FakePrecheck(PrecheckResult(
        ok=True, category=PRECHECK_OK, status_code=200,
        model="m", base_url="https://x", provider="x"))
    ex, repo, backend = _make_executor(pre)
    out = ex.execute("hi")
    assert out.exit_code == 0
    backend.spawn.assert_called_once()
    rec = repo.list(limit=1)[0]
    assert rec.status == "done" and rec.precheck_result["ok"] is True


def test_executor_precheck_crash_maps_network_error():
    class _Boom:
        def check(self, model=None):
            raise RuntimeError("boom")

    ex, repo, backend = _make_executor(_Boom())
    out = ex.execute("hi")
    assert out.exit_code == -1
    assert "precheck_failed:network_error" in out.error  # A3: 预检异常不拖垮启动
    backend.spawn.assert_not_called()
