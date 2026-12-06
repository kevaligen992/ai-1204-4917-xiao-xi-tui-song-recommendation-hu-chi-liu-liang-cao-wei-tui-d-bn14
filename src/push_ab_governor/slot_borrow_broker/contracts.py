"""Public data contracts for slot borrowing applications, adjudication decisions, and receipts."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from push_ab_governor.core.mutex_wal_db import (
    BorrowValidationError,
    canonical_digest,
)

# Effective modes select WHEN the transfer lands relative to the send window.
EFFECTIVE_NOW = "EFFECTIVE_NOW"
EFFECTIVE_DEFERRED = "EFFECTIVE_DEFERRED"
VALID_EFFECTIVE_MODES = frozenset({EFFECTIVE_NOW, EFFECTIVE_DEFERRED})

# Receipt statuses.
STATUS_APPLIED = "APPLIED"
STATUS_UNCHANGED_REPLAY = "UNCHANGED_REPLAY"
STATUS_STALE_REPLAY_IGNORED = "STALE_REPLAY_IGNORED"

# Application statuses persisted in borrow_applications.
APP_STATUS_APPLIED = "APPLIED"
APP_STATUS_DEFERRED_PENDING = "DEFERRED_PENDING"
APP_STATUS_DEFERRED_ACTIVATED = "DEFERRED_ACTIVATED"
APP_STATUS_DEFERRED_EXPIRED = "DEFERRED_EXPIRED"


def _as_epoch(value: float, field_name: str) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise BorrowValidationError(f"{field_name} must be a finite epoch timestamp, got {value!r}")
    if number != number or number in (float("inf"), float("-inf")):
        raise BorrowValidationError(f"{field_name} must be a finite epoch timestamp, got {value!r}")
    return number


@dataclass(frozen=True)
class SendWindow:
    """Send window for the day's make-up volume, evaluated as a half-open time interval."""

    window_start_ts: float
    window_end_ts: float

    def validate(self) -> None:
        start = _as_epoch(self.window_start_ts, "window_start_ts")
        end = _as_epoch(self.window_end_ts, "window_end_ts")
        if end <= start:
            raise BorrowValidationError(
                f"send window must satisfy end > start, got {start}..{end}"
            )

    def contains(self, moment: float) -> bool:
        return self.window_start_ts <= moment < self.window_end_ts


@dataclass(frozen=True)
class BorrowConstraintConfig:
    """Policy envelope controlling reassignment scope and handoff lead time."""

    # How long before the window opens the handoff must be committed, expressed as seconds
    # of clearance required between handoff_cutoff_ts and window_start_ts.
    min_handoff_lead_seconds: float = 0.0
    # Whether old-version queued deliveries may still be reassigned onto the new plan.
    allow_legacy_reassign: bool = True

    def validate(self) -> None:
        if self.min_handoff_lead_seconds < 0:
            raise BorrowValidationError(
                f"min_handoff_lead_seconds must be >= 0, got {self.min_handoff_lead_seconds}"
            )


@dataclass(frozen=True)
class BorrowApplication:
    """A single request to borrow a contiguous donor segment from a lender experiment."""

    domain_id: str
    application_id: str
    requested_base_version: int
    lender_experiment_id: str
    borrower_experiment_id: str
    donor_low: int
    donor_high: int
    send_window: SendWindow
    handoff_cutoff_ts: float
    # Optional lender outer edge disclosure used to validate donor placement before commit.
    lender_low: int | None = None
    lender_high: int | None = None

    def deterministic_digest(self) -> str:
        """Digest of the semantic request payload, excluding volatile submission timing."""
        return canonical_digest(
            {
                "domain_id": self.domain_id,
                "application_id": self.application_id,
                "requested_base_version": self.requested_base_version,
                "lender_experiment_id": self.lender_experiment_id,
                "borrower_experiment_id": self.borrower_experiment_id,
                "donor": [self.donor_low, self.donor_high],
                "send_window": [self.send_window.window_start_ts, self.send_window.window_end_ts],
                "handoff_cutoff_ts": self.handoff_cutoff_ts,
                "lender_outer": (
                    None
                    if self.lender_low is None or self.lender_high is None
                    else [self.lender_low, self.lender_high]
                ),
            }
        )

    def validate(self) -> None:
        if not self.domain_id or not self.domain_id.strip():
            raise BorrowValidationError("domain_id must be non-empty")
        if not self.application_id or not self.application_id.strip():
            raise BorrowValidationError("application_id must be non-empty")
        if self.requested_base_version < 0:
            raise BorrowValidationError(
                f"requested_base_version must be >= 0, got {self.requested_base_version}"
            )
        if not self.lender_experiment_id or not self.lender_experiment_id.strip():
            raise BorrowValidationError("lender_experiment_id must be non-empty")
        if not self.borrower_experiment_id or not self.borrower_experiment_id.strip():
            raise BorrowValidationError("borrower_experiment_id must be non-empty")
        if self.lender_experiment_id == self.borrower_experiment_id:
            raise BorrowValidationError(
                "a single user cohort cannot be both lender and borrower of the same experiment"
            )
        if self.donor_low < 0 or self.donor_high <= self.donor_low:
            raise BorrowValidationError(
                f"donor segment must be a non-empty half-open range, got "
                f"[{self.donor_low}, {self.donor_high})"
            )
        _as_epoch(self.handoff_cutoff_ts, "handoff_cutoff_ts")
        self.send_window.validate()
        if (
            self.lender_low is not None
            and self.lender_high is not None
            and self.lender_high <= self.lender_low
        ):
            raise BorrowValidationError(
                f"lender outer edge must be a non-empty range, got "
                f"[{self.lender_low}, {self.lender_high})"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "application_id": self.application_id,
            "requested_base_version": self.requested_base_version,
            "lender_experiment_id": self.lender_experiment_id,
            "borrower_experiment_id": self.borrower_experiment_id,
            "donor_low": self.donor_low,
            "donor_high": self.donor_high,
            "slot_count": self.donor_high - self.donor_low,
            "handoff_cutoff_ts": self.handoff_cutoff_ts,
            "send_window": {
                "window_start_ts": self.send_window.window_start_ts,
                "window_end_ts": self.send_window.window_end_ts,
            },
            "lender_outer": (
                None
                if self.lender_low is None or self.lender_high is None
                else [self.lender_low, self.lender_high]
            ),
        }


@dataclass(frozen=True)
class ReassignScope:
    """Result of deciding which queued deliveries the new plan can still safely reassign."""

    mode: str
    safe_to_apply_now: bool
    legacy_pending_deliveries: int
    reassignable_legacy_deliveries: int
    lost_if_applied_now: int
    clears_before_cutoff: bool
    window_reachable_if_deferred: bool
    reasons: tuple[str, ...]
    as_of_ts: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "safe_to_apply_now": self.safe_to_apply_now,
            "legacy_pending_deliveries": self.legacy_pending_deliveries,
            "reassignable_legacy_deliveries": self.reassignable_legacy_deliveries,
            "lost_if_applied_now": self.lost_if_applied_now,
            "clears_before_cutoff": self.clears_before_cutoff,
            "window_reachable_if_deferred": self.window_reachable_if_deferred,
            "reasons": list(self.reasons),
            "as_of_ts": self.as_of_ts,
        }


@dataclass(frozen=True)
class BorrowReceipt:
    """Re-read-ready receipt for one adjudicated borrow application."""

    domain_id: str
    application_id: str
    request_digest: str
    status: str
    effective_mode: str
    effective_plan_version: int
    requested_base_version: int
    observed_base_version: int
    base_plan_digest: str
    target_plan_digest: str
    lender_experiment_id: str
    borrower_experiment_id: str
    donor_low: int
    donor_high: int
    moved_slots: int
    transfer_applied: bool
    scope: ReassignScope
    scope_decided_at_ts: float
    handoff_executed_at_ts: float | None
    legacy_reassign_forbidden: bool
    idempotent_replay: bool
    stale_replay_ignored: bool
    checks: tuple[dict[str, Any], ...]
    created_at: float
    activated_at: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "application_id": self.application_id,
            "request_digest": self.request_digest,
            "status": self.status,
            "effective_mode": self.effective_mode,
            "effective_plan_version": self.effective_plan_version,
            "requested_base_version": self.requested_base_version,
            "observed_base_version": self.observed_base_version,
            "base_plan_digest": self.base_plan_digest,
            "target_plan_digest": self.target_plan_digest,
            "lender_experiment_id": self.lender_experiment_id,
            "borrower_experiment_id": self.borrower_experiment_id,
            "donor_low": self.donor_low,
            "donor_high": self.donor_high,
            "moved_slots": self.moved_slots,
            "transfer_applied": self.transfer_applied,
            "scope": self.scope.to_dict(),
            "scope_decided_at_ts": self.scope_decided_at_ts,
            "handoff_executed_at_ts": self.handoff_executed_at_ts,
            "legacy_reassign_forbidden": self.legacy_reassign_forbidden,
            "idempotent_replay": self.idempotent_replay,
            "stale_replay_ignored": self.stale_replay_ignored,
            "checks": list(self.checks),
            "created_at": self.created_at,
            "activated_at": self.activated_at,
        }


@dataclass(frozen=True)
class BorrowReplayRecord:
    """Immutable entry in the borrow replay journal documenting one disposition."""

    event_id: int
    domain_id: str
    application_id: str
    request_digest: str
    disposition: str
    effective_plan_version: int
    observed_base_version: int
    recorded_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "domain_id": self.domain_id,
            "application_id": self.application_id,
            "request_digest": self.request_digest,
            "disposition": self.disposition,
            "effective_plan_version": self.effective_plan_version,
            "observed_base_version": self.observed_base_version,
            "recorded_at": self.recorded_at,
        }


@dataclass(frozen=True)
class BorrowPlanResult:
    """Outcome of adjudicating one application together with the receipt to read back."""

    receipt: BorrowReceipt
    legacy_reassign_forbidden: bool
    pending_activation: bool
    details: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt": self.receipt.to_dict(),
            "legacy_reassign_forbidden": self.legacy_reassign_forbidden,
            "pending_activation": self.pending_activation,
            "details": dict(self.details),
        }
