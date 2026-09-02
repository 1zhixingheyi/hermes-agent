"""SPEC-002: Codex credential-pool account-identity isolation guard.

``providers.openai-codex.tokens`` is a *singleton* — it holds exactly one
Codex/ChatGPT login — but ``credential_pool.openai-codex`` can hold several
accounts.  Before the fix,
``CredentialPool._sync_codex_entry_from_auth_store`` adopted the singleton's
tokens into EVERY ``device_code`` entry regardless of which account the entry
belonged to, so two independent accounts ended up sharing one token and the
daily health check probed the same account twice.

These tests pin the account-identity gate:

* FR-1 — same ``account_id`` on both sides: entry is synced to the store's
  fresh tokens (existing behavior preserved).
* FR-2 — both identities present but different: the entry's OAuth credential
  fields stay byte-for-byte unchanged and no persistence write-back happens.
* FR-3 — identity missing on either side: conservatively no overwrite, no
  persistence.  Never guessed from label/plan/email/list position.
* FR-4 — non-``device_code`` entries are never touched by the Codex sync.

The auth-store read and the cross-process lock are stubbed (no real
``~/.hermes/auth.json`` access, no real on-disk credential write) so these
are pure local-logic tests — they do NOT mock any external/OAuth API and do
NOT touch real credential files.  Persistence intent is observed through a
spy on the pool's ``_persist`` bound method (the write boundary), satisfying
SPEC §7.
"""

from __future__ import annotations

import base64
import contextlib
import json

import pytest

from agent import credential_pool as CP
from agent.credential_pool import (
    AUTH_TYPE_OAUTH,
    CredentialPool,
    PooledCredential,
    _codex_account_id_from_token,
)


# ---------------------------------------------------------------------------
# JWT / fixture builders — Codex access tokens are JWTs whose account id lives
# under claims["https://api.openai.com/auth"]["chatgpt_account_id"] (the same
# path agent.auxiliary_client._codex_cloudflare_headers reads).
# ---------------------------------------------------------------------------

def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _codex_jwt(account_id: str | None = None, *, sub: str = "user-1") -> str:
    """Build a syntactically valid Codex-style access JWT.

    ``account_id=None`` omits the ``chatgpt_account_id`` claim entirely (used
    to exercise the FR-3 missing-identity path).  ``sub`` varies so two JWTs
    for the same account are still distinct token strings.
    """
    auth_claim: dict = {}
    if account_id is not None:
        auth_claim = {
            "chatgpt_account_id": account_id,
            "chatgpt_plan_type": "plus",
        }
    claims = {"sub": sub, "exp": 9999999999, "https://api.openai.com/auth": auth_claim}
    payload = _b64url(json.dumps(claims).encode("utf-8"))
    header = _b64url(b'{"alg":"RS256","typ":"JWT"}')
    sig = _b64url(b"fake-sig")
    return f"{header}.{payload}.{sig}"


def _entry(
    *,
    access_token: str,
    refresh_token: str = "r-entry",
    source: str = "device_code",
    entry_id: str = "e1",
    last_status: str | None = "exhausted",
    extra: dict | None = None,
) -> PooledCredential:
    """A Codex pool entry.  ``last_status`` is non-None by default so the
    negative tests can prove the gate also suppresses the status-reset that
    the sync path would otherwise perform."""
    return PooledCredential(
        provider="openai-codex",
        id=entry_id,
        label="codex",
        auth_type=AUTH_TYPE_OAUTH,
        priority=0,
        source=source,
        access_token=access_token,
        refresh_token=refresh_token,
        last_status=last_status,
        last_error_code=429,
        last_error_reason="rate_limited",
        extra=dict(extra or {"id_token": "id-orig-value"}),
    )


def _store_with(access_token: str, refresh_token: str = "r-store") -> dict:
    """Fake auth.json store whose openai-codex singleton holds these tokens."""
    return {
        "version": 1,
        "providers": {
            "openai-codex": {
                "tokens": {
                    "access_token": access_token,
                    "refresh_token": refresh_token,
                },
                "last_refresh": "2024-01-01T00:00:00Z",
            }
        },
    }


@pytest.fixture
def isolated_codex_sync(monkeypatch):
    """Isolate ``_sync_codex_entry_from_auth_store`` from real files/locks.

    Returns a callable ``sync(store, entry)`` that wires ``store`` as the
    auth-store read result, runs the sync against ``entry``, and reports
    whether ``_persist`` was invoked.  No real ``~/.hermes/auth.json`` read,
    no real cross-process lock, no real on-disk credential write.
    """

    @contextlib.contextmanager
    def _noop_lock(*_a, **_kw):
        yield

    monkeypatch.setattr(CP, "_auth_store_lock", _noop_lock)

    def run(store: dict, entry: PooledCredential):
        monkeypatch.setattr(CP, "_load_auth_store", lambda: store)
        pool = CredentialPool("openai-codex", [entry])
        persist_seen = {"count": 0}

        def _spy_persist(*_a, **_kw):
            persist_seen["count"] += 1
            # Intentionally do NOT call the real writer — observing the call
            # is enough and we must not touch real credential files (SPEC §8).

        pool._persist = _spy_persist  # type: ignore[assignment]
        returned = pool._sync_codex_entry_from_auth_store(entry)
        return returned, persist_seen["count"]

    return run


def _snapshot(entry: PooledCredential):
    """Identity-bearing OAuth fields of a Codex entry.  Codex carries account
    identity inside the access JWT (no separate id_token column); ``extra``
    holds any auxiliary id_token, so it is snapshotted too."""
    return {
        "access_token": entry.access_token,
        "refresh_token": entry.refresh_token,
        "last_status": entry.last_status,
        "last_error_code": entry.last_error_code,
        "last_error_reason": entry.last_error_reason,
        "extra": dict(entry.extra),
    }


# ---------------------------------------------------------------------------
# _codex_account_id_from_token — the shared identity resolver
# ---------------------------------------------------------------------------

class TestCodexAccountIdFromToken:
    def test_extracts_account_id_from_valid_jwt(self):
        assert _codex_account_id_from_token(_codex_jwt("acct-abc-999")) == "acct-abc-999"

    def test_strips_whitespace(self):
        assert _codex_account_id_from_token(_codex_jwt("  acct-x  ")) == "acct-x"

    def test_missing_claim_returns_none(self):
        assert _codex_account_id_from_token(_codex_jwt(None)) is None

    def test_malformed_token_returns_none(self):
        for bad in ["not-a-jwt", "", "only.one", "...."]:
            assert _codex_account_id_from_token(bad) is None

    def test_non_string_returns_none(self):
        assert _codex_account_id_from_token(None) is None  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# FR-1 — same account_id: sync proceeds
# ---------------------------------------------------------------------------

class TestSameAccountIdSyncs:
    def test_entry_adopts_store_tokens_and_persists(self, isolated_codex_sync):
        entry_token = _codex_jwt("acct-A", sub="entry-side")
        store_token = _codex_jwt("acct-A", sub="store-side")  # same acct, diff str
        entry = _entry(access_token=entry_token, refresh_token="r-entry")

        returned, persist_count = isolated_codex_sync(_store_with(store_token, "r-store"), entry)

        # Synced to the store's fresh tokens.
        assert returned.access_token == store_token
        assert returned.refresh_token == "r-store"
        # Exhaustion state cleared as part of the resync.
        assert returned.last_status is None
        assert returned.last_error_code is None
        # last_refresh carried over from the store.
        assert returned.last_refresh == "2024-01-01T00:00:00Z"
        # Persistence write-back happened exactly once.
        assert persist_count == 1


# ---------------------------------------------------------------------------
# FR-2 — different account_id: entry untouched, no persistence
# ---------------------------------------------------------------------------

class TestDifferentAccountIdIsolated:
    def test_entry_credentials_unchanged_field_by_field_and_not_persisted(
        self, isolated_codex_sync
    ):
        entry_token = _codex_jwt("acct-A")
        store_token = _codex_jwt("acct-B")  # different account
        entry = _entry(access_token=entry_token, refresh_token="r-entry")
        before = _snapshot(entry)

        returned, persist_count = isolated_codex_sync(_store_with(store_token, "r-store"), entry)

        # The singleton belongs to acct-B; this acct-A entry must keep every
        # OAuth credential field exactly as it was.
        assert _snapshot(returned) == before
        assert persist_count == 0


# ---------------------------------------------------------------------------
# FR-3 — identity missing on either side: no overwrite, no persistence
# ---------------------------------------------------------------------------

class TestMissingIdentityConservative:
    @pytest.mark.parametrize("which", ["entry", "store"])
    def test_one_side_missing_account_id_leaves_entry_untouched(
        self, isolated_codex_sync, which
    ):
        good = _codex_jwt("acct-A")
        bare = _codex_jwt(None)  # valid JWT, no chatgpt_account_id claim

        if which == "entry":
            entry = _entry(access_token=bare, refresh_token="r-entry")
            store = _store_with(good, "r-store")
        else:
            entry = _entry(access_token=good, refresh_token="r-entry")
            store = _store_with(bare, "r-store")

        before = _snapshot(entry)
        returned, persist_count = isolated_codex_sync(store, entry)

        assert _snapshot(returned) == before
        assert persist_count == 0

    @pytest.mark.parametrize("which", ["entry", "store"])
    def test_one_side_malformed_token_leaves_entry_untouched(
        self, isolated_codex_sync, which
    ):
        good = _codex_jwt("acct-A")
        malformed = "not-a-jwt"

        if which == "entry":
            entry = _entry(access_token=malformed, refresh_token="r-entry")
            store = _store_with(good, "r-store")
        else:
            entry = _entry(access_token=good, refresh_token="r-entry")
            store = _store_with(malformed, "r-store")

        before = _snapshot(entry)
        returned, persist_count = isolated_codex_sync(store, entry)

        assert _snapshot(returned) == before
        assert persist_count == 0

    def test_both_sides_missing_account_id_leaves_entry_untouched(self, isolated_codex_sync):
        entry = _entry(access_token=_codex_jwt(None), refresh_token="r-entry")
        before = _snapshot(entry)

        returned, persist_count = isolated_codex_sync(_store_with(_codex_jwt(None), "r-store"), entry)

        assert _snapshot(returned) == before
        assert persist_count == 0


# ---------------------------------------------------------------------------
# FR-4 — non device_code entries are never touched by the Codex sync
# ---------------------------------------------------------------------------

class TestNonDeviceCodeUntouched:
    @pytest.mark.parametrize("source", ["manual", "manual:device_code", "env"])
    def test_non_device_code_entry_returned_unchanged(self, isolated_codex_sync, source):
        # Even with a same-account token in the store, a non-device_code entry
        # must short-circuit before any auth-store read or overwrite.
        entry = _entry(
            access_token=_codex_jwt("acct-A", sub="entry-side"),
            refresh_token="r-entry",
            source=source,
        )
        before = _snapshot(entry)

        returned, persist_count = isolated_codex_sync(
            _store_with(_codex_jwt("acct-A", sub="store-side"), "r-store"), entry
        )

        assert returned is entry  # early-return hands back the same object
        assert _snapshot(returned) == before
        assert persist_count == 0
