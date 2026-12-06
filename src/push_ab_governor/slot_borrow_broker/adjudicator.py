"""Pure scope/deadline adjudicator: decides whether a borrow lands now or after settlement.

The decision balances two competing failures the operator cannot resolve by intuition:

* applying the new plan immediately may be the only way to catch the day's send window,
  yet deliveries already queued against the old destination cannot always be reassigned
  and would silently drop;
* waiting for those queued deliveries to settle guarantees no drop, yet settlement may
  land past the window deadline.
"""

from __future__ import annotations

from dataclasses import dataclass

from push_ab_governor.core.mutex_wal_db import BorrowScopeConflictError, BorrowValidationError
from push_ab_governor.slot_borrow_broker.contracts import (
    EFFECTIVE_DEFERRED,
    EFFECTIVE_NOW,
    BorrowApplication,
    BorrowConstraintConfig,
    ReassignScope,
)


@dataclass(frozen=True)
class DeliveryBacklog:
    """Observed count of deliveries still queued under the outgoing routing plan."""

    legacy_pending_deliveries: int
    reassignable_legacy_deliveries: int

    def validate(self) -> None:
        if self.legacy_pending_deliveries < 0:
            raise BorrowValidationError(
                f"legacy_pending_deliveries must be >= 0, got {self.legacy_pending_deliveries}"
            )
        if not (0 <= self.reassignable_legacy_deliveries <= self.legacy_pending_deliveries):
            raise BorrowValidationError(
                "reassignable_legacy_deliveries must lie in "
                f"[0, legacy_pending_deliveries], got {self.reassignable_legacy_deliveries}"
            )


def _lead_clear(handoff_ts: float, window_start_ts: float, min_lead: float) -> bool:
    """A pre-window handoff must leave at least ``min_lead`` seconds of clearance."""
    if handoff_ts >= window_start_ts:
        return True  # window already open: lead time is moot, only the end matters
    return (window_start_ts - handoff_ts) >= min_lead


def adjudicate_scope(
    application: BorrowApplication,
    backlog: DeliveryBacklog,
    config: BorrowConstraintConfig,
    *,
    as_of_ts: float,
) -> ReassignScope:
    """Decide the only safe effective mode, or raise BorrowScopeConflictError if none exists."""
    application.validate()
    backlog.validate()
    config.validate()

    reassignable = backlog.reassignable_legacy_deliveries if config.allow_legacy_reassign else 0
    lost_if_now = backlog.legacy_pending_deliveries - reassignable

    window_start = application.send_window.window_start_ts
    window_end = application.send_window.window_end_ts
    # The moment queued deliveries are guaranteed settled is the caller-declared cutoff.
    settle_ts = application.handoff_cutoff_ts
    min_lead = config.min_handoff_lead_seconds

    reasons: list[str] = []

    # --- Immediate safety ---------------------------------------------------------------
    now_window_reachable = as_of_ts < window_end
    now_lead_ok = _lead_clear(as_of_ts, window_start, min_lead)
    now_safe = lost_if_now == 0 and now_window_reachable and now_lead_ok
    if lost_if_now > 0:
        reasons.append(
            f"applying now would strand {lost_if_now} legacy-queued delivery(ies) that cannot be reassigned"
        )
    if not now_window_reachable:
        reasons.append("send window already closed at adjudication time")
    if not now_lead_ok:
        reasons.append(
            f"immediate handoff keeps less than the required {min_lead:g}s clearance before the window opens"
        )

    # --- Deferred safety ----------------------------------------------------------------
    deferred_window_reachable = settle_ts < window_end
    deferred_lead_ok = _lead_clear(settle_ts, window_start, min_lead)
    deferred_clears_before_cutoff = settle_ts <= window_end
    deferred_safe = deferred_window_reachable and deferred_lead_ok
    if not deferred_window_reachable:
        reasons.append(
            f"settlement at {settle_ts:g} lands after the window end {window_end:g}; deferring misses the window"
        )
    if not deferred_lead_ok:
        reasons.append(
            f"settlement handoff keeps less than the required {min_lead:g}s clearance before the window opens"
        )

    legacy_reassign_forbidden = lost_if_now > 0

    if now_safe and not legacy_reassign_forbidden:
        mode = EFFECTIVE_NOW
        reasons.append("all queued deliveries are reassignable and the window is still reachable")
        return ReassignScope(
            mode=mode,
            safe_to_apply_now=True,
            legacy_pending_deliveries=backlog.legacy_pending_deliveries,
            reassignable_legacy_deliveries=reassignable,
            lost_if_applied_now=lost_if_now,
            clears_before_cutoff=deferred_clears_before_cutoff,
            window_reachable_if_deferred=deferred_window_reachable,
            reasons=tuple(reasons),
            as_of_ts=as_of_ts,
        )

    if deferred_safe and not now_safe:
        mode = EFFECTIVE_DEFERRED
        reasons.append(
            "queued deliveries must settle first; the window is still reachable after settlement"
        )
        return ReassignScope(
            mode=mode,
            safe_to_apply_now=False,
            legacy_pending_deliveries=backlog.legacy_pending_deliveries,
            reassignable_legacy_deliveries=reassignable,
            lost_if_applied_now=lost_if_now,
            clears_before_cutoff=deferred_clears_before_cutoff,
            window_reachable_if_deferred=deferred_window_reachable,
            reasons=tuple(reasons),
            as_of_ts=as_of_ts,
        )

    raise BorrowScopeConflictError(
        "no safe effective mode: immediate apply loses queued deliveries and deferred handoff "
        "misses the send window",
        details={
            "application_id": application.application_id,
            "as_of_ts": as_of_ts,
            "window": [window_start, window_end],
            "settle_ts": settle_ts,
            "legacy_pending_deliveries": backlog.legacy_pending_deliveries,
            "reassignable_legacy_deliveries": reassignable,
            "reasons": list(reasons),
        },
    )
