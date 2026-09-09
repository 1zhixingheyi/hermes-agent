"""Regression tests for the ccr-probe-fix-20260817 patch.

Covers the two halves of the fix:
- A1: detect_local_server_type memoizes NEGATIVE verdicts with a short TTL
      (memory only, never on disk) so an unknown OpenAI-compatible local
      endpoint (e.g. a router on 127.0.0.1:3456/v1) stops re-running the
      whole 4-protocol waterfall on every metadata resolution.
- A2: local-endpoint gating —
      * _query_ollama_api_show skips the /api/show POST when the local
        endpoint was not identified as Ollama (loopback /api/tags verdict
        is decisive: no /api/tags → no /api/show, same native API);
      * _query_local_context_length skips the /v1/models/{model} detail GET
        when server_type is unknown, while the bare /v1/models list GET
        (a legitimate OpenAI-compat probe) is preserved.

All network calls are mocked — no real requests are issued.
"""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest


@pytest.fixture(autouse=True)
def _clear_probe_caches():
    """Module-level caches must not leak between tests."""
    from agent import model_metadata
    model_metadata._LOCAL_CTX_PROBE_CACHE.clear()
    model_metadata._endpoint_probe_path_cache.clear()
    model_metadata._endpoint_blackhole_cache.clear()
    yield
    model_metadata._LOCAL_CTX_PROBE_CACHE.clear()
    model_metadata._endpoint_probe_path_cache.clear()
    model_metadata._endpoint_blackhole_cache.clear()


def _resp(status_code=200, body=None):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = body or {}
    resp.text = ""
    return resp


def _client(get_router=None, post_resp=None):
    """httpx.Client mock. ``get_router(url)`` picks the GET response."""
    client = MagicMock()
    client.__enter__ = lambda s: client
    client.__exit__ = MagicMock(return_value=False)
    if get_router is not None:
        client.get.side_effect = get_router
    if post_resp is not None:
        client.post.return_value = post_resp
    return client


# ---------------------------------------------------------------------------
# A1 — negative verdict memoization
# ---------------------------------------------------------------------------

class TestNegativeProbeCaching:
    """detect_local_server_type: None verdicts are memoized, short-TTL,
    memory-only."""

    @staticmethod
    def _waterfall_client():
        """All waterfall legs 404 → verdict None (an unknown local router)."""
        return _client(get_router=lambda url, **k: _resp(404))

    def test_negative_verdict_served_from_cache(self):
        """Second call within the short TTL must not re-run the waterfall."""
        from agent.model_metadata import detect_local_server_type

        client = self._waterfall_client()
        with patch("httpx.Client", return_value=client):
            assert detect_local_server_type("http://127.0.0.1:3456/v1") is None
            calls = client.get.call_count  # full waterfall: 5 legs
            assert calls >= 1
            assert detect_local_server_type("http://127.0.0.1:3456/v1") is None

        assert client.get.call_count == calls  # cached — no new HTTP traffic

    def test_negative_verdict_uses_short_ttl(self):
        """A negative entry must expire at _ENDPOINT_PROBE_FAILURE_TTL_SECONDS (upstream name since v0.21.1), NOT
        at the (hour-long) positive TTL."""
        from agent import model_metadata
        from agent.model_metadata import detect_local_server_type
        import time as _time

        client = self._waterfall_client()
        with patch("httpx.Client", return_value=client):
            detect_local_server_type("http://127.0.0.1:3456/v1")

        ((key, (verdict, _ts)),) = list(model_metadata._endpoint_probe_path_cache.items())
        assert verdict is None

        # Age past the SHORT ttl — the next call must re-probe.
        model_metadata._endpoint_probe_path_cache[key] = (
            verdict,
            _time.monotonic() - model_metadata._ENDPOINT_PROBE_FAILURE_TTL_SECONDS - 1,
        )
        client2 = self._waterfall_client()
        with patch("httpx.Client", return_value=client2):
            assert detect_local_server_type("http://127.0.0.1:3456/v1") is None
        assert client2.get.call_count >= 1  # waterfall re-ran

    def test_negative_ttl_is_shorter_than_positive_ttl(self):
        """The whole point: negatives must age out much faster than 1h."""
        from agent.model_metadata import (
            _ENDPOINT_PROBE_FAILURE_TTL_SECONDS,
            _ENDPOINT_PROBE_TTL_SECONDS,
        )
        assert _ENDPOINT_PROBE_FAILURE_TTL_SECONDS < _ENDPOINT_PROBE_TTL_SECONDS
        assert _ENDPOINT_PROBE_FAILURE_TTL_SECONDS == 300.0  # aligned with disk L2 TTL

    def test_negative_verdict_not_persisted_to_disk(self):
        """Failures must never reach the cross-process disk L2 (existing
        design: a down server is not pinned across restarts)."""
        from agent import model_metadata
        from agent.model_metadata import detect_local_server_type

        with patch("httpx.Client", return_value=self._waterfall_client()):
            assert detect_local_server_type("http://127.0.0.1:3456/v1") is None

        assert (
            model_metadata._local_probe_disk_get(
                "server_type", "http://127.0.0.1:3456"
            )
            is None
        )

    def test_positive_verdict_still_cached_long_and_persisted(self):
        """A successful detection keeps the old behaviour: long in-proc TTL
        plus a disk L2 write."""
        from agent import model_metadata
        from agent.model_metadata import detect_local_server_type

        def router(url, **k):
            if url.endswith("/api/tags"):
                return _resp(200, {"models": []})
            return _resp(404)

        with patch("httpx.Client", return_value=_client(get_router=router)):
            assert detect_local_server_type("http://127.0.0.1:3456/v1") == "ollama"

        assert (
            model_metadata._endpoint_probe_path_cache["http://127.0.0.1:3456"][0]
            == "ollama"
        )
        assert (
            model_metadata._local_probe_disk_get(
                "server_type", "http://127.0.0.1:3456"
            )
            == "ollama"
        )


# ---------------------------------------------------------------------------
# A2 — _query_ollama_api_show local gating
# ---------------------------------------------------------------------------

class TestOllamaApiShowLocalGating:

    def test_non_ollama_local_endpoint_skips_post(self):
        """Local endpoint the waterfall does NOT identify as Ollama → the
        /api/show POST must never be issued (this was the 499 source)."""
        from agent.model_metadata import _query_ollama_api_show

        with patch("agent.model_metadata.detect_local_server_type", return_value=None), \
             patch("agent.model_metadata.is_local_endpoint", return_value=True), \
             patch("httpx.Client") as client_cls:
            assert _query_ollama_api_show("m", "http://127.0.0.1:3456/v1") is None

        client_cls.assert_not_called()

    def test_ollama_local_endpoint_still_posts(self):
        """A local endpoint the waterfall identifies as Ollama keeps probing."""
        from agent.model_metadata import _query_ollama_api_show

        show = _resp(200, {"model_info": {"llama.context_length": 131072}})
        with patch("agent.model_metadata.detect_local_server_type", return_value="ollama"), \
             patch("agent.model_metadata.is_local_endpoint", return_value=True), \
             patch("httpx.Client", return_value=_client(post_resp=show)) as client_cls:
            assert _query_ollama_api_show("m", "http://127.0.0.1:11434") == 131072

        client_cls.assert_called_once()

    def test_remote_endpoint_not_gated(self):
        """Hosted Ollama (public hostname) is NOT local → gate does not fire,
        behaviour unchanged for ollama.com / reverse-proxied deployments."""
        from agent.model_metadata import _query_ollama_api_show

        show = _resp(200, {"model_info": {"llama.context_length": 40960}})
        with patch("agent.model_metadata.detect_local_server_type", return_value="ollama"), \
             patch("agent.model_metadata.is_local_endpoint", return_value=False), \
             patch("httpx.Client", return_value=_client(post_resp=show)):
            assert _query_ollama_api_show("m", "https://my-ollama.example.com") == 40960

    def test_gate_covers_uncached_choke_point(self):
        """The gate lives in _query_ollama_api_show_uncached — the single
        choke point both get_model_context_length call sites (2b, 5e) route
        through the cached wrapper into."""
        from agent.model_metadata import _query_ollama_api_show_uncached

        with patch("agent.model_metadata.detect_local_server_type", return_value=None), \
             patch("agent.model_metadata.is_local_endpoint", return_value=True), \
             patch("httpx.Client") as client_cls:
            assert _query_ollama_api_show_uncached("m", "http://127.0.0.1:3456/v1") is None

        client_cls.assert_not_called()

    def test_end_to_end_local_router_one_waterfall_no_post(self):
        """Integration shape of the fix: one resolution round against a local
        unknown OpenAI-compat endpoint = one waterfall (5 GETs, then cached),
        zero /api/show POSTs, and /v1/models list still probed."""
        from agent.model_metadata import detect_local_server_type

        # Build a router that 404s every native leg but 200s the bare
        # OpenAI-compat /v1/models list — the shape of the CCR endpoint
        # observed in production. NOTE: must not match the LM Studio leg
        # .../api/v1/models, which also ends with "/v1/models".
        def router(url, **k):
            if url.endswith("/v1/models") and "/api/" not in url:
                return _resp(200, {"data": [{"id": "m"}]})
            return _resp(404)

        client = _client(get_router=router, post_resp=_resp(404))
        with patch("httpx.Client", return_value=client):
            assert detect_local_server_type("http://127.0.0.1:3456/v1") is None
            assert detect_local_server_type("http://127.0.0.1:3456/v1") is None
            calls_after_two = client.get.call_count

        assert client.post.call_count == 0  # no /api/show at all
        assert client.get.call_count == calls_after_two
        # First call ran the full waterfall once (5 legs).
        assert calls_after_two == 5


# ---------------------------------------------------------------------------
# A2 — _query_local_context_length detail-GET gating
# ---------------------------------------------------------------------------

class TestLocalContextLengthDetailGating:
    # [xfail 20260909] detail-GET 门禁语义已被 2026-08-24 上游修复推翻
    # (Anthropic 代理依赖 detail GET；max_tokens 误读在载荷解析层解决)。
    # 保留测试作历史记录，不再期望门禁行为。

    @pytest.mark.xfail(reason="detail-GET gate superseded by upstream 394f0f0902 (Aug 2026); see class note", strict=True)
    def test_unknown_server_type_skips_detail_get(self):
        """server_type None → no /v1/models/{model} GET (was a guaranteed
        404 on unknown local routers)."""
        from agent.model_metadata import _query_local_context_length

        def router(url, **k):
            if url.endswith("/v1/models"):
                return _resp(200, {"data": [{"id": "m", "max_model_len": 8192}]})
            raise AssertionError(f"unexpected GET: {url}")

        with patch("agent.model_metadata.detect_local_server_type", return_value=None), \
             patch("httpx.Client", return_value=_client(get_router=router)) as client_cls:
            result = _query_local_context_length("m", "http://127.0.0.1:3456/v1")

        assert result == 8192  # list fallback still resolves
        client_cls.return_value.get.assert_called_once()
        assert client_cls.return_value.get.call_args[0][0].endswith("/v1/models")

    def test_known_server_type_still_uses_detail_get(self):
        """Recognised servers (vLLM et al.) keep the detail GET — it carries
        max_model_len on vLLM."""
        from agent.model_metadata import _query_local_context_length

        def router(url, **k):
            if url.endswith("/v1/models/m"):
                return _resp(200, {"max_model_len": 100000})
            return _resp(404)

        with patch("agent.model_metadata.detect_local_server_type", return_value="vllm"), \
             patch("httpx.Client", return_value=_client(get_router=router)):
            assert _query_local_context_length("m", "http://127.0.0.1:8000/v1") == 100000

    @pytest.mark.xfail(reason="detail-GET gate superseded by upstream 394f0f0902 (Aug 2026); see class note", strict=True)
    def test_list_endpoint_always_probed_for_unknown_type(self):
        """The bare /v1/models list GET stays unconditional — it is the
        legitimate OpenAI-compat probe (CCR serves it 200)."""
        from agent.model_metadata import _query_local_context_length

        seen = []

        def router(url, **k):
            seen.append(url)
            return _resp(200, {"data": [{"id": "m", "max_model_len": 16384}]})

        with patch("agent.model_metadata.detect_local_server_type", return_value=None), \
             patch("httpx.Client", return_value=_client(get_router=router)):
            assert _query_local_context_length("m", "http://127.0.0.1:3456/v1") == 16384

        assert seen == [u for u in seen if u.endswith("/v1/models")]
        assert len(seen) == 1
