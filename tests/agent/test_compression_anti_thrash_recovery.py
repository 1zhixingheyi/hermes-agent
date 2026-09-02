"""Anti-thrash recovery: the tripped guard must not be permanent (#14694).

When two consecutive compactions each fail to clear the threshold, the
anti-thrashing breaker blocks automatic compaction. Before this fix the block
was permanent for the life of the session: nothing ever decremented
``_ineffective_compression_count`` (or ``_fallback_compression_streak``)
while blocked, so a session whose middle region was briefly too small to
compact never auto-compacted again — it grew unbounded until the provider's
hard context limit, and only ``/new`` or ``/reset`` recovered it.

The recovery contract pinned here:

* After ``_ANTI_THRASH_RECOVERY_SECONDS`` of continuous block, the gate
  grants exactly ONE probation probe: tripped counters drop to 1 strike
  (persisted) and the gate reports unblocked once.
* An ineffective probe re-trips the guard on the very next verdict, and the
  next recovery waits a FULL fresh window (no immediate re-probe loop).
* An effective probe (or any fitting real-usage reading) fully clears the
  counters through the existing ``update_from_response`` path.
* The recovery deadline is durable: a process restart or a fresh short-lived
  gateway hygiene agent preserves the original window instead of restarting
  it forever. Restarting never disarms the guard; it resumes the remaining
  wall-clock wait.
* The protection itself is preserved: inside the window the gate stays
  blocked exactly as before.
* At the provider's hard input budget, the anti-thrash guard yields to one
  emergency compaction attempt; a summary-failure cooldown never yields.
"""

from types import SimpleNamespace
from unittest.mock import patch

import pytest

from agent.context_compressor import ContextCompressor
from agent.conversation_compression import compress_context
from hermes_state import SessionDB


def _compressor(threshold_tokens: int = 10_000) -> ContextCompressor:
    cc = ContextCompressor(
        model="test-model",
        threshold_percent=0.75,
        protect_first_n=3,
        protect_last_n=20,
        quiet_mode=True,
        config_context_length=40960,
        provider="test",
    )
    cc.threshold_tokens = threshold_tokens
    return cc


def _trip(cc: ContextCompressor) -> None:
    """Arm the breaker exactly as two ineffective real-usage verdicts do."""
    cc._record_ineffective_compression_verdict(2)


class TestRecoveryWindow:


    def test_effective_probe_clears_the_guard_completely(self):
        cc = _compressor()
        _trip(cc)
        base = 1000.0
        with patch("agent.context_compressor.time.monotonic", return_value=base):
            assert cc.should_compress(cc.threshold_tokens + 1) is False
        with patch(
            "agent.context_compressor.time.monotonic",
            return_value=base + cc._ANTI_THRASH_RECOVERY_SECONDS + 1,
        ):
            assert cc.should_compress(cc.threshold_tokens + 1) is True
            cc._verify_compaction_cleared_threshold = True
            cc.update_from_response({"prompt_tokens": cc.threshold_tokens - 500})
        assert cc._ineffective_compression_count == 0
        assert cc._anti_thrash_recovery_deadline == 0.0

    def test_fallback_streak_breaker_recovers_too(self):
        cc = _compressor()
        cc._fallback_compression_streak = 2
        base = 1000.0
        with patch("agent.context_compressor.time.monotonic", return_value=base):
            assert cc.should_compress(cc.threshold_tokens + 1) is False
        with patch(
            "agent.context_compressor.time.monotonic",
            return_value=base + cc._ANTI_THRASH_RECOVERY_SECONDS + 1,
        ):
            assert cc.should_compress(cc.threshold_tokens + 1) is True
        assert cc._fallback_compression_streak == 1




class TestRestartSemantics:
    def test_fresh_agents_share_the_original_recovery_window(self, tmp_path):
        """Short-lived agents must not restart the five-minute clock forever."""
        db = SessionDB(db_path=tmp_path / "state.db")
        db.create_session(session_id="sess-1", source="cli")
        db.set_compression_ineffective_count("sess-1", 2)

        wall_base = 4_000_000_000.0
        first = _compressor()
        first.bind_session_state(session_db=db, session_id="sess-1")
        with patch("agent.context_compressor.time.monotonic", return_value=5000.0), patch(
            "agent.context_compressor.time.time", return_value=wall_base
        ):
            assert first.should_compress(first.threshold_tokens + 1) is False

        stored = db.get_compression_anti_thrash_recovery_until("sess-1")
        assert stored == wall_base + first._ANTI_THRASH_RECOVERY_SECONDS

        # Simulate a brand-new process/agent with an unrelated monotonic epoch.
        # Wall time has crossed the deadline, so this agent grants probation
        # immediately instead of arming another full window.
        second = _compressor()
        second.bind_session_state(session_db=db, session_id="sess-1")
        with patch("agent.context_compressor.time.monotonic", return_value=25.0), patch(
            "agent.context_compressor.time.time",
            return_value=wall_base + first._ANTI_THRASH_RECOVERY_SECONDS + 1,
        ):
            assert second.should_compress(second.threshold_tokens + 1) is True

        # The probation reset and deadline clear are durable, so every sibling
        # agent on the same session row observes the same unblocked state.
        assert db.get_compression_ineffective_count("sess-1") == 1
        assert db.get_compression_anti_thrash_recovery_until("sess-1") is None

    def test_restart_inside_window_preserves_remaining_wait(self, tmp_path):
        db = SessionDB(db_path=tmp_path / "state.db")
        db.create_session(session_id="sess-1", source="cli")
        db.set_compression_fallback_streak("sess-1", 2)
        wall_base = 4_000_000_000.0

        first = _compressor()
        first.bind_session_state(db, "sess-1")
        with patch("agent.context_compressor.time.monotonic", return_value=10.0), patch(
            "agent.context_compressor.time.time", return_value=wall_base
        ):
            assert first.should_compress(first.threshold_tokens + 1) is False

        second = _compressor()
        second.bind_session_state(db, "sess-1")
        with patch("agent.context_compressor.time.monotonic", return_value=900.0), patch(
            "agent.context_compressor.time.time", return_value=wall_base + 100.0
        ):
            assert second.should_compress(second.threshold_tokens + 1) is False
            assert second._anti_thrash_recovery_deadline == 1100.0


class TestEmergencyPressure:
    def test_anti_thrash_yields_at_hard_input_budget(self):
        cc = _compressor()
        cc.max_tokens = 4096
        cc._fallback_compression_streak = 2

        assert cc.should_compress(cc.context_length - cc.max_tokens - 1) is False
        assert cc.should_compress(cc.context_length - cc.max_tokens) is True
        assert cc._fallback_compression_streak == 2

    def test_summary_failure_cooldown_still_blocks_at_hard_limit(self):
        cc = _compressor()
        cc.max_tokens = 4096
        cc._fallback_compression_streak = 2
        with patch("agent.context_compressor.time.monotonic", return_value=1000.0):
            cc._summary_failure_cooldown_until = 1100.0
            decision, reason = cc.should_compress_info(cc.context_length)
        assert decision is False
        assert reason == "cooldown:100"

    def test_wrapper_reaches_compaction_path_at_hard_input_budget(self):
        """The host wrapper has its own early breaker gate; it must yield too."""
        cc = _compressor()
        cc.max_tokens = 4096
        cc._fallback_compression_streak = 2
        agent = SimpleNamespace(
            context_compressor=cc,
            session_id="emergency-session",
            api_mode="",
            _compression_feasibility_checked=False,
            _cached_system_prompt="SYSTEM",
            _build_system_prompt=lambda *_args, **_kwargs: "SYSTEM",
        )
        marker = "emergency gate reached compression feasibility"
        with patch(
            "agent.conversation_compression.check_compression_model_feasibility",
            side_effect=RuntimeError(marker),
        ):
            with pytest.raises(RuntimeError, match=marker):
                compress_context(
                    agent,
                    [{"role": "user", "content": "oversized"}],
                    "SYSTEM",
                    approx_tokens=cc.context_length - cc.max_tokens,
                )

    def test_wrapper_never_bypasses_summary_failure_cooldown(self):
        cc = _compressor()
        cc.max_tokens = 4096
        cc._fallback_compression_streak = 2
        agent = SimpleNamespace(
            context_compressor=cc,
            session_id="cooldown-session",
            api_mode="",
            _compression_feasibility_checked=False,
            _cached_system_prompt="SYSTEM",
            _build_system_prompt=lambda *_args, **_kwargs: "SYSTEM",
        )
        messages = [{"role": "user", "content": "oversized"}]
        with patch("agent.context_compressor.time.monotonic", return_value=1000.0):
            cc._summary_failure_cooldown_until = 1100.0
            with patch(
                "agent.conversation_compression.check_compression_model_feasibility"
            ) as feasibility:
                returned, prompt = compress_context(
                    agent,
                    messages,
                    "SYSTEM",
                    approx_tokens=cc.context_length,
                )
        assert returned is messages
        assert prompt == "SYSTEM"
        feasibility.assert_not_called()

    def test_session_reset_disarms_the_recovery_clock(self):
        cc = _compressor()
        _trip(cc)
        base = 1000.0
        with patch("agent.context_compressor.time.monotonic", return_value=base):
            assert cc.should_compress(cc.threshold_tokens + 1) is False
        assert cc._anti_thrash_recovery_deadline > 0.0
        cc.on_session_reset()
        assert cc._anti_thrash_recovery_deadline == 0.0
        assert cc._ineffective_compression_count == 0
