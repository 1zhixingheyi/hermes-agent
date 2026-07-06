"""Tavily web search + content extraction — plugin form.

Subclasses :class:`agent.web_search_provider.WebSearchProvider`. Two
capabilities advertised:

- ``supports_search()``  -> True (Tavily ``/search``)
- ``supports_extract()`` -> True (Tavily ``/extract``)

Both are sync — the underlying call is ``httpx.post(...)``.

Config keys this provider responds to::

    web:
      search_backend: "tavily"     # explicit per-capability
      extract_backend: "tavily"    # explicit per-capability
      backend: "tavily"            # shared fallback for both

Env vars::

    TAVILY_API_KEY=...           # https://app.tavily.com/home (required)
    TAVILY_API_KEY_2=...         # optional additional key for pool rotation
    TAVILY_API_KEY_3=...         # optional additional key for pool rotation
    TAVILY_BASE_URL=...          # optional override of https://api.tavily.com

Credential Pool
~~~~~~~~~~~~~~~
When multiple ``TAVILY_API_KEY*`` env vars are set, the provider creates
a lightweight credential pool and rotates through keys on exhaustion
(429/432/402).  Pool state is persisted in ``auth.json`` alongside
model-provider pools so cooldowns survive across sessions.

ADR-002: Usage-Aware 432 Disambiguation (2026-06-11)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
HTTP 432 "Plan Limit Exceeded" can mean two very different things:

1. **True quota exhaustion**: the key has used ≥ plan_limit credits.
   Recovery only happens at the next billing cycle (month reset).
   Cooldown should extend to month-end to avoid wasted retries.

2. **Transient server-side 432**: Tavily returns 432 during outages
   even for keys with ample quota. Recovery is rapid (minutes).
   Cooldown should be short (2 min) to restore service quickly.

The pool disambiguates by calling ``/usage`` on 432 to read the actual
``plan_usage`` vs ``plan_limit``.  This replaces the previous blind
exponential backoff which penalized healthy keys during Tavily outages.
"""

from __future__ import annotations

import calendar
import logging
import os
import random as _random
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import httpx

from agent.web_search_provider import WebSearchProvider

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Pool key constants
# ---------------------------------------------------------------------------

_POOL_PROVIDER = "tavily"
_TAVILY_KEY_ENVS = [
    "TAVILY_API_KEY",
    "TAVILY_API_KEY_2",
    "TAVILY_API_KEY_3",
    "TAVILY_API_KEY_4",
    "TAVILY_API_KEY_5",
]

# Status codes that trigger key rotation
_EXHAUSTION_CODES = {429, 432, 402, 401}

# Cooldown defaults (used for non-432 codes and as fallback)
_BASE_COOLDOWNS: Dict[int, int] = {
    429: 5 * 60,       # rate limit → 5min
    432: 5 * 60,       # fallback (normally overridden by usage check)
    402: 60 * 60,      # payment required → 1h
    401: 60 * 60,      # unauthorized → 1h
}
_MAX_COOLDOWNS: Dict[int, int] = {
    429: 1 * 60 * 60,       # 1h
    432: 8 * 60 * 60,       # 8h (fallback cap)
    402: 24 * 60 * 60,      # 24h
    401: 24 * 60 * 60,      # 24h
}

# ADR-002: 432 disambiguation constants
_TRANSIENT_432_COOLDOWN = 2 * 60       # 2 min for server-side transient 432


def _seconds_until_month_end() -> int:
    """Return seconds remaining until the end of the current UTC month."""
    now = datetime.now(timezone.utc)
    year, month = now.year, now.month
    last_day = calendar.monthrange(year, month)[1]
    month_end = datetime(year, month, last_day, 23, 59, 59, tzinfo=timezone.utc)
    delta = int((month_end - now).total_seconds())
    return max(delta, 3600)  # floor at 1h


def _check_key_usage(api_key: str) -> Optional[Dict[str, Any]]:
    """Call Tavily /usage endpoint for a single key.

    Returns parsed JSON on success, None on any failure.
    """
    base_url = os.getenv("TAVILY_BASE_URL", "https://api.tavily.com")
    url = f"{base_url}/usage"
    try:
        resp = httpx.get(
            url,
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {api_key}",
            },
            timeout=10,
            trust_env=False,
        )
        resp.raise_for_status()
        return resp.json()
    except Exception as exc:
        logger.debug("Tavily /usage check failed for key ...%s: %s",
                      api_key[-6:] if len(api_key) > 6 else api_key, exc)
        return None


def _is_truly_exhausted(usage_data: Dict[str, Any]) -> bool:
    """Return True if the key's account plan quota is genuinely exhausted."""
    acct = usage_data.get("account", {})
    plan_usage = acct.get("plan_usage", 0)
    plan_limit = acct.get("plan_limit", 0)
    if plan_limit and plan_limit > 0:
        return plan_usage >= plan_limit
    # If limit is None (unlimited/paygo), never consider truly exhausted
    return False


# ---------------------------------------------------------------------------
# Lightweight in-memory key pool (avoids heavy CredentialPool dependency)
# ---------------------------------------------------------------------------

class _TavilyKeyPool:
    """Minimal key pool for Tavily API keys with round-robin and cooldown.

    ADR-002: On 432, calls /usage to distinguish true quota exhaustion
    from transient server-side errors.  True exhaustion → cooldown to
    month end; transient → short 2-min cooldown.
    """

    def __init__(self) -> None:
        self._keys: List[str] = []
        self._current_idx: int = 0
        # {key_suffix: (exhausted_at, status_code)}
        self._exhausted: Dict[str, Tuple[float, int]] = {}
        # {key_suffix: consecutive_failure_count}
        self._fail_counts: Dict[str, int] = {}
        # {key_suffix: "transient" | "quota_exhausted"} — ADR-002
        self._exhaustion_type: Dict[str, str] = {}
        self._load_keys()

    def _load_keys(self) -> None:
        """Load keys from env vars, deduplicating empty values."""
        seen = set()
        for env_name in _TAVILY_KEY_ENVS:
            val = os.getenv(env_name, "").strip()
            if val and val not in seen:
                self._keys.append(val)
                seen.add(val)
        if self._keys:
            logger.info(
                "Tavily key pool: %d key(s) loaded", len(self._keys)
            )
        # Try to restore pool state from auth.json
        self._restore_state()

    def _key_suffix(self, key: str) -> str:
        return key[-6:] if len(key) > 6 else key

    def _cooldown_for(self, suffix: str, status_code: int) -> int:
        """Adaptive cooldown: base × 2^(fails-1) + ±20% jitter, capped.

        ADR-002: For 432 with known exhaustion type, overrides the default
        escalation formula:
        - quota_exhausted → seconds until month end
        - transient → fixed 2 min (no escalation — server issues resolve fast)
        """
        # ADR-002: Check if we already know the exhaustion type
        etype = self._exhaustion_type.get(suffix)
        if status_code == 432 and etype == "quota_exhausted":
            return _seconds_until_month_end()
        if status_code == 432 and etype == "transient":
            return _TRANSIENT_432_COOLDOWN

        # Default escalation (ADR-001) for other codes or unknown types
        base = _BASE_COOLDOWNS.get(status_code, 60 * 60)
        cap = _MAX_COOLDOWNS.get(status_code, 24 * 60 * 60)
        fails = self._fail_counts.get(suffix, 1)
        scaled = min(base * (2 ** (fails - 1)), cap)
        jitter = _random.uniform(0.8, 1.2)
        return int(scaled * jitter)

    def mark_success(self, key: str) -> None:
        """Clear consecutive failure count for *key* after a successful request."""
        suffix = self._key_suffix(key)
        if suffix in self._fail_counts:
            logger.debug(
                "Tavily key pool: key %s succeeded, clearing %d failure(s)",
                suffix, self._fail_counts[suffix],
            )
            del self._fail_counts[suffix]
        self._exhaustion_type.pop(suffix, None)

    def _restore_state(self) -> None:
        """Restore exhaustion state from auth.json so cooldowns persist."""
        try:
            from hermes_cli.auth import read_credential_pool
            entries = read_credential_pool(_POOL_PROVIDER)
            if not isinstance(entries, list):
                return
            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                suffix = entry.get("label", "")
                status = entry.get("last_status")
                status_at = entry.get("last_status_at")
                code = entry.get("last_error_code") or 0
                etype = entry.get("exhaustion_type")
                if status == "exhausted" and suffix and isinstance(status_at, (int, float)):
                    self._exhausted[suffix] = (float(status_at), int(code))
                    if etype in ("transient", "quota_exhausted"):
                        self._exhaustion_type[suffix] = etype
        except Exception as exc:
            logger.debug("Could not restore Tavily pool state: %s", exc)

    def _persist_state(self) -> None:
        """Persist exhaustion state to auth.json."""
        try:
            from hermes_cli.auth import write_credential_pool
            entries = []
            now = time.time()
            # Clean expired exhaustion entries — adaptive cooldown per key
            expired = []
            for suffix, (exhausted_at, status_code) in self._exhausted.items():
                cooldown = self._cooldown_for(suffix, status_code)
                if now - exhausted_at > cooldown:
                    expired.append(suffix)
            for k in expired:
                del self._exhausted[k]
                self._fail_counts.pop(k, None)
                self._exhaustion_type.pop(k, None)

            for key in self._keys:
                suffix = self._key_suffix(key)
                entry: Dict[str, Any] = {
                    "label": suffix,
                    "auth_type": "api_key",
                    "priority": self._keys.index(key),
                    "source": "env",
                    "access_token": "***",
                }
                if suffix in self._exhausted:
                    at, code = self._exhausted[suffix]
                    entry["last_status"] = "exhausted"
                    entry["last_status_at"] = at
                    entry["last_error_code"] = code
                    etype = self._exhaustion_type.get(suffix)
                    if etype:
                        entry["exhaustion_type"] = etype
                entries.append(entry)
            write_credential_pool(_POOL_PROVIDER, entries)
        except Exception as exc:
            logger.debug("Could not persist Tavily pool state: %s", exc)

    @property
    def size(self) -> int:
        return len(self._keys)

    def current(self) -> Optional[str]:
        """Return the current available key, or None if all exhausted."""
        if not self._keys:
            return None
        now = time.time()
        # Try keys starting from current index
        for _ in range(len(self._keys)):
            key = self._keys[self._current_idx]
            suffix = self._key_suffix(key)
            # Check if this key is in cooldown
            if suffix in self._exhausted:
                exhausted_at, status_code = self._exhausted[suffix]
                cooldown = self._cooldown_for(suffix, status_code)
                if now - exhausted_at < cooldown:
                    # Still cooling down, try next
                    self._current_idx = (self._current_idx + 1) % len(self._keys)
                    continue
                else:
                    # Cooldown expired, clear it
                    del self._exhausted[suffix]
                    self._fail_counts.pop(suffix, None)
                    self._exhaustion_type.pop(suffix, None)
            return key
        # All keys in cooldown
        return None

    def mark_exhausted_and_rotate(self, status_code: int) -> Optional[str]:
        """Mark current key as exhausted and rotate.

        ADR-002: For 432, calls /usage to classify the exhaustion as
        "quota_exhausted" or "transient" before computing cooldown.
        """
        if not self._keys:
            return None
        key = self._keys[self._current_idx]
        suffix = self._key_suffix(key)

        # Track consecutive failures
        self._fail_counts[suffix] = self._fail_counts.get(suffix, 0) + 1

        # ADR-002: Disambiguate 432 via /usage check
        if status_code == 432:
            usage_data = _check_key_usage(key)
            if usage_data and _is_truly_exhausted(usage_data):
                etype = "quota_exhausted"
                acct = usage_data.get("account", {})
                logger.info(
                    "Tavily key pool: key %s GENUINELY exhausted "
                    "(usage=%d/%d), cooldown to month end",
                    suffix,
                    acct.get("plan_usage", "?"),
                    acct.get("plan_limit", "?"),
                )
            elif usage_data:
                etype = "transient"
                acct = usage_data.get("account", {})
                logger.info(
                    "Tavily key pool: key %s TRANSIENT 432 "
                    "(usage=%d/%d), short cooldown %ds",
                    suffix,
                    acct.get("plan_usage", "?"),
                    acct.get("plan_limit", "?"),
                    _TRANSIENT_432_COOLDOWN,
                )
            else:
                # Could not reach /usage — fall back to escalation
                etype = None
                logger.info(
                    "Tavily key pool: key %s 432, /usage unreachable, "
                    "using fallback escalation",
                    suffix,
                )
            if etype:
                self._exhaustion_type[suffix] = etype

        self._exhausted[suffix] = (time.time(), status_code)
        cooldown = self._cooldown_for(suffix, status_code)
        etype_str = self._exhaustion_type.get(suffix, "unknown")
        logger.info(
            "Tavily key pool: key %s exhausted (status=%d, type=%s, "
            "fails=%d, cooldown=%ds), rotating",
            suffix, status_code, etype_str,
            self._fail_counts[suffix], cooldown,
        )
        self._current_idx = (self._current_idx + 1) % len(self._keys)
        self._persist_state()
        return self.current()

    def reset(self) -> None:
        """Reset all exhaustion state (e.g., on fresh startup with no keys)."""
        self._exhausted.clear()
        self._fail_counts.clear()
        self._exhaustion_type.clear()
        self._current_idx = 0


# ---------------------------------------------------------------------------
# Tavily API request
# ---------------------------------------------------------------------------

def _tavily_request(
    endpoint: str,
    payload: Dict[str, Any],
    api_key: Optional[str] = None,
) -> Dict[str, Any]:
    """POST to the Tavily API and return the parsed JSON response.

    Raises ``ValueError`` when no API key is available.
    Raises ``httpx.HTTPStatusError`` on non-2xx responses (caller handles).
    """
    if not api_key:
        api_key = os.getenv("TAVILY_API_KEY")
    if not api_key:
        raise ValueError(
            "TAVILY_API_KEY environment variable not set. "
            "Get your API key at https://app.tavily.com/home"
        )

    base_url = os.getenv("TAVILY_BASE_URL", "https://api.tavily.com")
    payload = dict(payload)  # don't mutate caller's dict
    payload["api_key"] = api_key
    url = f"{base_url}/{endpoint.lstrip('/')}"
    logger.info("Tavily %s request to %s", endpoint, url)

    # Tavily API is not behind GFW — bypass proxy to avoid Clash dependency
    response = httpx.post(url, json=payload, timeout=60, trust_env=False)
    response.raise_for_status()
    return response.json()


def _normalize_tavily_search_results(response: Dict[str, Any]) -> Dict[str, Any]:
    """Map Tavily ``/search`` response to ``{success, data: {web: [...]}}``."""
    web_results = []
    for i, result in enumerate(response.get("results", [])):
        web_results.append(
            {
                "title": result.get("title", ""),
                "url": result.get("url", ""),
                "description": result.get("content", ""),
                "position": i + 1,
            }
        )
    return {"success": True, "data": {"web": web_results}}


def _normalize_tavily_documents(
    response: Dict[str, Any], fallback_url: str = ""
) -> List[Dict[str, Any]]:
    """Map Tavily ``/extract`` response to standard documents.

    Documents follow the legacy LLM post-processing shape::

        {"url", "title", "content", "raw_content", "metadata"}

    Failures (``failed_results``, ``failed_urls``) become result entries
    with an ``error`` field rather than raising.
    """
    documents: List[Dict[str, Any]] = []
    for result in response.get("results", []):
        url = result.get("url", fallback_url)
        raw = result.get("raw_content", "") or result.get("content", "")
        documents.append(
            {
                "url": url,
                "title": result.get("title", ""),
                "content": raw,
                "raw_content": raw,
                "metadata": {"sourceURL": url, "title": result.get("title", "")},
            }
        )
    for fail in response.get("failed_results", []):
        documents.append(
            {
                "url": fail.get("url", fallback_url),
                "title": "",
                "content": "",
                "raw_content": "",
                "error": fail.get("error", "extraction failed"),
                "metadata": {"sourceURL": fail.get("url", fallback_url)},
            }
        )
    for fail_url in response.get("failed_urls", []):
        url_str = fail_url if isinstance(fail_url, str) else str(fail_url)
        documents.append(
            {
                "url": url_str,
                "title": "",
                "content": "",
                "raw_content": "",
                "error": "extraction failed",
                "metadata": {"sourceURL": url_str},
            }
        )
    return documents


# ---------------------------------------------------------------------------
# Provider class
# ---------------------------------------------------------------------------

class TavilyWebSearchProvider(WebSearchProvider):
    """Tavily search + extract provider with multi-key pool rotation."""

    def __init__(self) -> None:
        self._pool = _TavilyKeyPool()

    @property
    def name(self) -> str:
        return "tavily"

    @property
    def display_name(self) -> str:
        return "Tavily"

    def is_available(self) -> bool:
        """Return True when at least one Tavily API key is set and available."""
        if self._pool.size > 0:
            return self._pool.current() is not None
        # Fallback to single key check
        return bool(os.getenv("TAVILY_API_KEY", "").strip())

    def supports_search(self) -> bool:
        return True

    def supports_extract(self) -> bool:
        return True

    def _get_api_key(self) -> Optional[str]:
        """Get current API key from pool, falling back to env var."""
        key = self._pool.current()
        if key:
            return key
        return os.getenv("TAVILY_API_KEY") or None

    def _handle_exhaustion(
        self,
        status_code: int,
        operation: str,
    ) -> Optional[str]:
        """Try to rotate to a new key after exhaustion.

        Returns the new key if rotation succeeded, None otherwise.
        """
        if self._pool.size <= 1:
            logger.warning(
                "Tavily %s failed (status=%d) and no alternative keys available",
                operation, status_code,
            )
            return None

        new_key = self._pool.mark_exhausted_and_rotate(status_code)
        if new_key:
            logger.info(
                "Tavily %s: rotated to new key after status %d",
                operation, status_code,
            )
        else:
            logger.warning(
                "Tavily %s: all keys exhausted (status=%d)", operation, status_code,
            )
        return new_key

    def search(self, query: str, limit: int = 5) -> Dict[str, Any]:
        """Execute a Tavily search with automatic key rotation.

        ADR-001: Uses a single key per call to avoid cascading IP-level
        blocks that would mark all keys exhausted within one invocation.
        The next call will naturally try the rotated key.
        """
        try:
            from tools.interrupt import is_interrupted

            if is_interrupted():
                return {"success": False, "error": "Interrupted"}

            logger.info("Tavily search: '%s' (limit=%d)", query, limit)

            payload = {
                "query": query,
                "max_results": min(limit, 20),
                "include_raw_content": False,
                "include_images": False,
            }

            api_key = self._get_api_key()
            if not api_key:
                return {"success": False, "error": "No Tavily API key available"}

            try:
                raw = _tavily_request("search", payload, api_key=api_key)
                self._pool.mark_success(api_key)
                return _normalize_tavily_search_results(raw)
            except httpx.HTTPStatusError as exc:
                code = exc.response.status_code
                if code in _EXHAUSTION_CODES and self._pool.size > 1:
                    self._handle_exhaustion(code, "search")
                raise

        except ValueError as exc:
            return {"success": False, "error": str(exc)}
        except Exception as exc:  # noqa: BLE001 — including httpx errors
            logger.warning("Tavily search error: %s", exc)
            return {"success": False, "error": f"Tavily search failed: {exc}"}

    def extract(self, urls: List[str], **kwargs: Any) -> List[Dict[str, Any]]:
        """Extract content from one or more URLs via Tavily with key rotation.

        ADR-001: Single key per call — see :meth:`search` for rationale.
        """
        try:
            from tools.interrupt import is_interrupted

            if is_interrupted():
                return [
                    {"url": u, "error": "Interrupted", "title": ""} for u in urls
                ]

            logger.info("Tavily extract: %d URL(s)", len(urls))

            payload = {
                "urls": urls,
                "include_images": False,
            }

            api_key = self._get_api_key()
            if not api_key:
                return [{"url": u, "title": "", "content": "", "error": "No Tavily API key available"} for u in urls]

            try:
                raw = _tavily_request("extract", payload, api_key=api_key)
                self._pool.mark_success(api_key)
                return _normalize_tavily_documents(
                    raw, fallback_url=urls[0] if urls else ""
                )
            except httpx.HTTPStatusError as exc:
                code = exc.response.status_code
                if code in _EXHAUSTION_CODES and self._pool.size > 1:
                    self._handle_exhaustion(code, "extract")
                raise

        except ValueError as exc:
            return [{"url": u, "title": "", "content": "", "error": str(exc)} for u in urls]
        except Exception as exc:  # noqa: BLE001
            logger.warning("Tavily extract error: %s", exc)
            return [
                {"url": u, "title": "", "content": "", "error": f"Tavily extract failed: {exc}"}
                for u in urls
            ]

    def get_setup_schema(self) -> Dict[str, Any]:
        return {
            "name": "Tavily",
            "badge": "paid",
            "tag": "Search + extract in one provider.",
            "env_vars": [
                {
                    "key": "TAVILY_API_KEY",
                    "prompt": "Tavily API key",
                    "url": "https://app.tavily.com/home",
                },
            ],
        }
