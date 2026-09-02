"""[USER-PATCH: cc-reliability-v2-20260821] §2 启动前真实预检（批次2 A）。

SPEC-CC-SDK-RELIABILITY-V2 §4.1：预检不止 /v1/models——发真实轻量对话
（"What is 2+2?" 级别，max_tokens=16）验证 端点+模型+凭证 三者同时可用。

- 失败四分类（R-2/A2）：auth_401 / model_mismatch_400 / rate_limited_429 /
  network_error，结果写入 tasks.precheck_result（JSON），Hermes 拿到分类
  可直接决策重试 / 切 Provider。
- 独立超时预算 ≤30s（A3），不得拖慢正常启动；预检失败不启动 CC 主任务。
- 轻量缓存（A4）：60s 内同 Provider 成功则跳过探测（只缓存成功——失败
  必须重探，不能把 429 缓存成"不用检查"）。
- 探测请求同时是 §4.3 限流恢复的健康探测（retry_probe 复用本模块，
  不额外发明第二套请求）。

实现约束：只用标准库（urllib），不引入新依赖；CC 的真实路由经
~/.claude/settings.json 的 env（ANTHROPIC_BASE_URL/AUTH_TOKEN/MODEL），
预检必须解析同一来源，探测的才是 CC 将要走的路。
"""

from __future__ import annotations

import hashlib
import json
import logging
import socket
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

logger = logging.getLogger(__name__)

# 失败分类词汇表（A2，固定四类；成功为 "ok"）
PRECHECK_OK = "ok"
CATEGORY_AUTH_401 = "auth_401"
CATEGORY_MODEL_MISMATCH_400 = "model_mismatch_400"
CATEGORY_RATE_LIMITED_429 = "rate_limited_429"
CATEGORY_NETWORK_ERROR = "network_error"
FAILURE_CATEGORIES = frozenset({
    CATEGORY_AUTH_401, CATEGORY_MODEL_MISMATCH_400,
    CATEGORY_RATE_LIMITED_429, CATEGORY_NETWORK_ERROR,
})

# GLM 限流在 anthropic 兼容层表现为 HTTP 429 + body code 1302；
# 非标准网关可能只给 200/5xx + body 1302，双路识别。
_RATE_LIMIT_BODY_MARKERS = ("1302", "usage_limit", "rate limit", "rate_limit", "too many requests")

PRECHECK_PROMPT = "What is 2+2? Answer with just the number."
PRECHECK_MAX_TOKENS = 16
DEFAULT_PRECHECK_TIMEOUT_S = 30  # A3: 独立预算上限 30s
DEFAULT_CACHE_TTL_S = 60  # A4: 60s 内同 Provider 成功则跳过


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


@dataclass
class PrecheckResult:
    """一次预检的结果。to_dict() 后落 tasks.precheck_result 列。"""

    ok: bool
    category: str  # PRECHECK_OK 或 FAILURE_CATEGORIES 之一
    detail: str = ""
    status_code: int | None = None
    model: str = ""
    base_url: str = ""
    provider: str = ""  # base_url 的 host（如 open.bigmodel.cn），retry 探测按它聚合
    latency_ms: int = 0
    checked_at: str = field(default_factory=_now_iso)

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok, "category": self.category, "detail": self.detail[:500],
            "status_code": self.status_code, "model": self.model,
            "base_url": self.base_url, "provider": self.provider,
            "latency_ms": self.latency_ms, "checked_at": self.checked_at,
        }


def resolve_provider_config(
    settings_path: str | Path = "~/.claude/settings.json",
    *,
    env: dict[str, str] | None = None,
) -> dict[str, str]:
    """解析 CC 真实路由（端点+凭证+模型）。

    来源优先级：进程 env > ~/.claude/settings.json 的 env 段 > 空缺。
    SDK/subprocess 后端最终都由 CC CLI 读这份 settings.json 起路由，
    预检解析同一来源才能"探测的即 CC 将要走的"。

    Returns: {"base_url", "api_key", "model"}（缺失项为 ""）。
    """
    merged: dict[str, str] = {}
    p = Path(settings_path).expanduser()
    if p.exists():
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
            senv = data.get("env") or {}
            if isinstance(senv, dict):
                for k in ("ANTHROPIC_BASE_URL", "ANTHROPIC_AUTH_TOKEN",
                          "ANTHROPIC_API_KEY", "ANTHROPIC_MODEL"):
                    v = senv.get(k)
                    if isinstance(v, str) and v:
                        merged[k] = v
        except (OSError, ValueError) as exc:
            logger.warning("precheck: 读 settings.json 失败（忽略，继续用 env）: %s", exc)
    import os as _os
    for k in ("ANTHROPIC_BASE_URL", "ANTHROPIC_AUTH_TOKEN",
              "ANTHROPIC_API_KEY", "ANTHROPIC_MODEL"):
        v = (env or {}).get(k) or _os.environ.get(k)
        if isinstance(v, str) and v:
            merged[k] = v
    return {
        "base_url": merged.get("ANTHROPIC_BASE_URL", ""),
        "api_key": merged.get("ANTHROPIC_AUTH_TOKEN") or merged.get("ANTHROPIC_API_KEY", ""),
        "model": merged.get("ANTHROPIC_MODEL", ""),
    }


def provider_name(base_url: str) -> str:
    """base_url → 聚合用的 provider 名（host；解析失败原样返回）。"""
    try:
        return urlparse(base_url).hostname or base_url
    except ValueError:
        return base_url


def runtime_fingerprint(cfg: dict[str, str]) -> str:
    """[USER-PATCH: cc-reliability-final-20260822] R6：CC 运行配置指纹。

    后端注册表据此检测 Provider/模型变化（A6）。只哈希 api_key、不落明文；
    base_url / model / sha256(api_key) 任一变化都改变指纹 → 触发受影响
    backend 重建（不重启 Gateway）。cfg 缺项按 "" 处理。
    """
    key_digest = hashlib.sha256(
        (cfg.get("api_key") or "").encode("utf-8")
    ).hexdigest()[:16]
    return f"{cfg.get('base_url', '')}|{cfg.get('model', '')}|{key_digest}"


def _classify_error_body(body: str) -> str | None:
    low = body.lower()
    for marker in _RATE_LIMIT_BODY_MARKERS:
        if marker in low:
            return CATEGORY_RATE_LIMITED_429
    return None


def run_precheck(
    *,
    base_url: str,
    api_key: str,
    model: str,
    timeout_s: float = DEFAULT_PRECHECK_TIMEOUT_S,
    prompt: str = PRECHECK_PROMPT,
    max_tokens: int = PRECHECK_MAX_TOKENS,
) -> PrecheckResult:
    """发真实轻量对话探测（A1），返回分类结果（A2）。

    纯函数、无缓存——缓存由 ProviderPrechecker 管。网络栈用 urllib
    （标准库，无新依赖）。任何意外异常都归入 network_error，绝不向上抛
    （A3：预检不得拖垮/阻塞正常启动路径）。
    """
    provider = provider_name(base_url)
    t0 = time.monotonic()

    def _result(ok: bool, category: str, detail: str, code: int | None) -> PrecheckResult:
        return PrecheckResult(
            ok=ok, category=category, detail=detail, status_code=code,
            model=model, base_url=base_url, provider=provider,
            latency_ms=int((time.monotonic() - t0) * 1000),
        )

    if not base_url or not api_key or not model:
        return _result(
            False, CATEGORY_NETWORK_ERROR,
            f"provider config 不完整（base_url/api_key/model 有空缺），无法预检",
            None,
        )

    url = base_url.rstrip("/") + "/v1/messages"
    # [USER-PATCH: cc-precheck-gov1-20260823] 双格式适配(opencode.ai zen/go 端点):
    # 1) content 用 anthropic 标准块数组——Go 端点对纯字符串 content 报 400
    #    "Input cannot be empty"(上游 GLM 1214),块数组对所有 anthropic 兼容端点通用;
    # 2) 加 user-agent——Cloudflare 1010 拦 Python urllib 默认 UA,探活须模拟
    #    CC 真实请求形状(claude-cli 风格 UA)。
    payload = json.dumps({
        "model": model,
        "max_tokens": max_tokens,
        "messages": [{"role": "user",
                      "content": [{"type": "text", "text": prompt}]}],
    }).encode("utf-8")
    # Anthropic 兼容层双凭证头：x-api-key（官方）+ Authorization Bearer（GLM 中转）
    headers = {
        "content-type": "application/json",
        "anthropic-version": "2023-06-01",
        "x-api-key": api_key,
        "authorization": f"Bearer {api_key}",
        "user-agent": "claude-cli/2.0.0 (external, cli)",
    }
    req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            body = resp.read(4096).decode("utf-8", errors="replace")
            return _result(True, PRECHECK_OK, f"HTTP {resp.status}, body[:120]={body[:120]!r}", resp.status)
    except urllib.error.HTTPError as exc:
        try:
            body = exc.read(4096).decode("utf-8", errors="replace")
        except Exception:  # noqa: BLE001 — 读错误体失败不应吞掉分类
            body = ""
        detail = f"HTTP {exc.code}: {body[:300]}"
        if exc.code in (401, 403):
            return _result(False, CATEGORY_AUTH_401, detail, exc.code)
        if exc.code == 429:
            return _result(False, CATEGORY_RATE_LIMITED_429, detail, exc.code)
        if exc.code == 400:
            # 轻量请求唯一自由变量是 model——400 几乎必然是模型名/凭证格式问题
            return _result(False, CATEGORY_MODEL_MISMATCH_400, detail, exc.code)
        body_cat = _classify_error_body(body)
        if body_cat:
            return _result(False, body_cat, detail, exc.code)
        # 5xx 等：端点可达但服务端异常，归 network_error（Provider 当前不可服务）
        return _result(False, CATEGORY_NETWORK_ERROR, detail, exc.code)
    except (urllib.error.URLError, socket.timeout, TimeoutError, ConnectionError, OSError) as exc:
        reason = getattr(exc, "reason", exc)
        return _result(False, CATEGORY_NETWORK_ERROR, f"{type(exc).__name__}: {reason}", None)
    except Exception as exc:  # noqa: BLE001 — 预检绝不向上抛（A3）
        return _result(False, CATEGORY_NETWORK_ERROR, f"{type(exc).__name__}: {exc}", None)


class ProviderPrechecker:
    """预检门面：解析路由 + 缓存成功结果（A4）。

    check(model=None) → PrecheckResult。model 缺省用 settings 解析值
    （CC subprocess 后端实际生效的模型），SDK 后端可显式传 config 的
    sdk_model 让探测模型与执行模型一致。
    """

    def __init__(
        self,
        *,
        settings_path: str | Path = "~/.claude/settings.json",
        timeout_s: float = DEFAULT_PRECHECK_TIMEOUT_S,
        cache_ttl_s: float = DEFAULT_CACHE_TTL_S,
        env: dict[str, str] | None = None,
        now_fn=time.monotonic,
    ) -> None:
        self._settings_path = settings_path
        self._timeout_s = timeout_s
        self._cache_ttl_s = cache_ttl_s
        self._env = env
        self._now_fn = now_fn
        self._lock = threading.Lock()
        self._cache: dict[str, tuple[float, PrecheckResult]] = {}

    def provider_config(self) -> dict[str, str]:
        return resolve_provider_config(self._settings_path, env=self._env)

    def provider_label(self) -> str:
        cfg = self.provider_config()
        return provider_name(cfg["base_url"]) or "unknown"

    @staticmethod
    def _cache_key(base_url: str, model: str, api_key: str) -> str:
        digest = hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:12]
        return f"{base_url}|{model}|{digest}"

    def check(self, model: str | None = None) -> PrecheckResult:
        cfg = self.provider_config()
        use_model = model or cfg["model"] or "glm-5.2"
        key = self._cache_key(cfg["base_url"], use_model, cfg["api_key"])
        with self._lock:
            hit = self._cache.get(key)
            if hit is not None and (self._now_fn() - hit[0]) < self._cache_ttl_s:
                return hit[1]
        result = run_precheck(
            base_url=cfg["base_url"], api_key=cfg["api_key"], model=use_model,
            timeout_s=self._timeout_s,
        )
        if result.ok:  # A4：只缓存成功；失败必须重探
            with self._lock:
                self._cache[key] = (self._now_fn(), result)
        return result
