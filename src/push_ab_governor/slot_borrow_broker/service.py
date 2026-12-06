"""Service facade for window-aware experiment slot borrowing with idempotent, replay-safe commit."""

from __future__ import annotations

import json
from typing import Any

from push_ab_governor.core.mutex_wal_db import (
    BorrowIdempotencyConflictError,
    BorrowInvariantError,
    BorrowValidationError,
    MutexWalStore,
    OptimisticLockError,
    utc_now_epoch,
)
from push_ab_governor.mutex_overlap_auditor.interval_arbiter import half_open_intersection
from push_ab_governor.mutex_overlap_auditor.service import MutexOverlapAuditorService
from push_ab_governor.slot_borrow_broker.adjudicator import (
    DeliveryBacklog,
    adjudicate_scope,
)
from push_ab_governor.slot_borrow_broker.contracts import (
    APP_STATUS_APPLIED,
    APP_STATUS_DEFERRED_ACTIVATED,
    APP_STATUS_DEFERRED_EXPIRED,
    APP_STATUS_DEFERRED_PENDING,
    EFFECTIVE_DEFERRED,
    EFFECTIVE_NOW,
    STATUS_APPLIED,
    STATUS_STALE_REPLAY_IGNORED,
    STATUS_UNCHANGED_REPLAY,
    BorrowApplication,
    BorrowConstraintConfig,
    BorrowPlanResult,
    BorrowReceipt,
    BorrowReplayRecord,
    ReassignScope,
    SendWindow,
)
from push_ab_governor.slot_budget_allocator.contracts import AllocationSnapshot, SlotBand
from push_ab_governor.slot_budget_allocator.service import SlotBudgetAllocatorService


def _scope_from_dict(raw: dict[str, Any]) -> ReassignScope:
    return ReassignScope(
        mode=str(raw["mode"]),
        safe_to_apply_now=bool(raw["safe_to_apply_now"]),
        legacy_pending_deliveries=int(raw["legacy_pending_deliveries"]),
        reassignable_legacy_deliveries=int(raw["reassignable_legacy_deliveries"]),
        lost_if_applied_now=int(raw["lost_if_applied_now"]),
        clears_before_cutoff=bool(raw["clears_before_cutoff"]),
        window_reachable_if_deferred=bool(raw["window_reachable_if_deferred"]),
        reasons=tuple(str(r) for r in raw.get("reasons", [])),
        as_of_ts=float(raw["as_of_ts"]),
    )


def _receipt_from_dict(raw: dict[str, Any]) -> BorrowReceipt:
    return BorrowReceipt(
        domain_id=str(raw["domain_id"]),
        application_id=str(raw["application_id"]),
        request_digest=str(raw["request_digest"]),
        status=str(raw["status"]),
        effective_mode=str(raw["effective_mode"]),
        effective_plan_version=int(raw["effective_plan_version"]),
        requested_base_version=int(raw["requested_base_version"]),
        observed_base_version=int(raw["observed_base_version"]),
        base_plan_digest=str(raw["base_plan_digest"]),
        target_plan_digest=str(raw["target_plan_digest"]),
        lender_experiment_id=str(raw["lender_experiment_id"]),
        borrower_experiment_id=str(raw["borrower_experiment_id"]),
        donor_low=int(raw["donor_low"]),
        donor_high=int(raw["donor_high"]),
        moved_slots=int(raw["moved_slots"]),
        transfer_applied=bool(raw["transfer_applied"]),
        scope=_scope_from_dict(raw["scope"]),
        scope_decided_at_ts=float(raw["scope_decided_at_ts"]),
        handoff_executed_at_ts=(
            None if raw.get("handoff_executed_at_ts") is None else float(raw["handoff_executed_at_ts"])
        ),
        legacy_reassign_forbidden=bool(raw["legacy_reassign_forbidden"]),
        idempotent_replay=bool(raw["idempotent_replay"]),
        stale_replay_ignored=bool(raw["stale_replay_ignored"]),
        checks=tuple(dict(item) for item in raw.get("checks", [])),
        created_at=float(raw["created_at"]),
        activated_at=None if raw.get("activated_at") is None else float(raw["activated_at"]),
    )


def _clone_scope(scope: ReassignScope) -> ReassignScope:
    return ReassignScope(
        mode=scope.mode,
        safe_to_apply_now=scope.safe_to_apply_now,
        legacy_pending_deliveries=scope.legacy_pending_deliveries,
        reassignable_legacy_deliveries=scope.reassignable_legacy_deliveries,
        lost_if_applied_now=scope.lost_if_applied_now,
        clears_before_cutoff=scope.clears_before_cutoff,
        window_reachable_if_deferred=scope.window_reachable_if_deferred,
        reasons=scope.reasons,
        as_of_ts=scope.as_of_ts,
    )


class SlotBorrowBrokerService:
    """Adjudicates and commits lender->borrower slot handoffs against send-window deadlines."""

    def __init__(
        self,
        store: MutexWalStore,
        allocator: SlotBudgetAllocatorService,
        auditor: MutexOverlapAuditorService | None = None,
    ) -> None:
        self._store = store
        self._allocator = allocator
        self._auditor = auditor or MutexOverlapAuditorService()

    # ------------------------------------------------------------------ public API

    def submit_application(
        self,
        application: BorrowApplication,
        *,
        backlog: DeliveryBacklog,
        config: BorrowConstraintConfig | None = None,
        as_of_ts: float | None = None,
    ) -> BorrowPlanResult:
        """Adjudicate a borrowing application and emit a re-readable receipt.

        Guarantees:
        * a replayed application with an identical digest is returned from the persisted
          record without touching the plan and without inserting any new row;
        * a request carrying a stale base version is recorded as ignored and never
          rewrites an already-effective newer plan;
        * the only effective mode is chosen inside the reassignment scope and window
          deadline, otherwise ``BORROW_SCOPE_WINDOW_CONFLICT`` is raised.
        """
        application.validate()
        cfg = config or BorrowConstraintConfig()
        cfg.validate()
        moment = utc_now_epoch() if as_of_ts is None else float(as_of_ts)
        digest = application.deterministic_digest()

        snapshot = self._allocator.load_snapshot(application.domain_id)
        if snapshot is None:
            raise BorrowValidationError(
                f"domain '{application.domain_id}' has no committed slot plan"
            )
        current_version = snapshot.plan_version

        # 1. Idempotent replay of the exact same application --------------------------------
        existing = self._load_application_row(application.domain_id, application.application_id)
        if existing is not None:
            if str(existing["request_digest"]) != digest:
                raise BorrowIdempotencyConflictError(
                    "application_id reused with a different payload digest",
                    details={
                        "application_id": application.application_id,
                        "stored_digest": str(existing["request_digest"]),
                        "incoming_digest": digest,
                    },
                )
            receipt = _receipt_from_dict(json.loads(str(existing["receipt_json"])))
            replayed = self._with_replay_flags(receipt, observed_base_version=current_version)
            return BorrowPlanResult(
                receipt=replayed,
                legacy_reassign_forbidden=replayed.legacy_reassign_forbidden,
                pending_activation=str(existing["status"]) == APP_STATUS_DEFERRED_PENDING,
                details={"replayed": True, "disposition": STATUS_UNCHANGED_REPLAY},
            )

        # 2. Stale base version: a late old-plan borrow record must not rewrite the new plan
        if application.requested_base_version != current_version:
            return self._record_stale_rejection(
                application=application,
                digest=digest,
                snapshot=snapshot,
                backlog=backlog,
                moment=moment,
            )

        # 3. Fresh application at the current base version ----------------------------------
        self._assert_donor_shape(application, snapshot)
        scope = adjudicate_scope(application, backlog, cfg, as_of_ts=moment)

        if scope.mode == EFFECTIVE_NOW:
            return self._apply_now(
                application=application,
                digest=digest,
                scope=scope,
                snapshot=snapshot,
                moment=moment,
            )

        # Deferred: persist intent only, do not touch the plan until settlement is observed.
        receipt = BorrowReceipt(
            domain_id=application.domain_id,
            application_id=application.application_id,
            request_digest=digest,
            status=APP_STATUS_DEFERRED_PENDING,
            effective_mode=EFFECTIVE_DEFERRED,
            effective_plan_version=current_version,
            requested_base_version=application.requested_base_version,
            observed_base_version=current_version,
            base_plan_digest=snapshot.plan_digest,
            target_plan_digest=snapshot.plan_digest,
            lender_experiment_id=application.lender_experiment_id,
            borrower_experiment_id=application.borrower_experiment_id,
            donor_low=application.donor_low,
            donor_high=application.donor_high,
            moved_slots=0,
            transfer_applied=False,
            scope=scope,
            scope_decided_at_ts=moment,
            handoff_executed_at_ts=None,
            legacy_reassign_forbidden=scope.lost_if_applied_now > 0,
            idempotent_replay=False,
            stale_replay_ignored=False,
            checks=self._checks(snapshot=snapshot, transfer=None, planned_mode=EFFECTIVE_DEFERRED),
            created_at=moment,
        )
        self._persist_application(
            application=application,
            digest=digest,
            receipt=receipt,
            status=APP_STATUS_DEFERRED_PENDING,
            target_plan_version=current_version,
            snapshot=snapshot,
            moment=moment,
        )
        self._log_disposition_once(
            domain_id=application.domain_id,
            application_id=application.application_id,
            request_digest=digest,
            disposition=APP_STATUS_DEFERRED_PENDING,
            effective_plan_version=current_version,
            observed_base_version=current_version,
            recorded_at=moment,
        )
        return BorrowPlanResult(
            receipt=receipt,
            legacy_reassign_forbidden=scope.lost_if_applied_now > 0,
            pending_activation=True,
            details={
                "disposition": APP_STATUS_DEFERRED_PENDING,
                "settle_ts": application.handoff_cutoff_ts,
                "window_end_ts": application.send_window.window_end_ts,
            },
        )

    def activate_due_handoffs(
        self,
        domain_id: str,
        *,
        as_of_ts: float | None = None,
        config: BorrowConstraintConfig | None = None,
    ) -> list[BorrowPlanResult]:
        """Apply every pending deferred handoff whose settlement and window are both reachable."""
        moment = utc_now_epoch() if as_of_ts is None else float(as_of_ts)
        cfg = config or BorrowConstraintConfig()
        results: list[BorrowPlanResult] = []
        for row in self._list_applications(domain_id, status=APP_STATUS_DEFERRED_PENDING):
            application = self._application_from_row(row)
            receipt = _receipt_from_dict(json.loads(str(row["receipt_json"])))
            snapshot = self._allocator.load_snapshot(domain_id)
            if snapshot is None:
                raise BorrowValidationError(f"domain '{domain_id}' has no committed slot plan")

            # Settlement is only observed once the declared cutoff has been reached.
            if moment < application.handoff_cutoff_ts:
                results.append(
                    BorrowPlanResult(
                        receipt=receipt,
                        legacy_reassign_forbidden=receipt.legacy_reassign_forbidden,
                        pending_activation=True,
                        details={"disposition": "AWAITING_SETTLEMENT", "as_of_ts": moment},
                    )
                )
                continue

            # The plan may have advanced since intent was recorded; the stored pre-transfer
            # band extents must still hold or the handoff is unsafe to replay.
            prev_lender = (int(row["previous_lender_low"]), int(row["previous_lender_high"]))
            prev_borrower = (int(row["previous_borrower_low"]), int(row["previous_borrower_high"]))
            live_lender = self._band(snapshot, application.lender_experiment_id)
            live_borrower = self._band(snapshot, application.borrower_experiment_id)
            if (
                live_lender is None
                or live_borrower is None
                or (live_lender.low, live_lender.high) != prev_lender
                or (live_borrower.low, live_borrower.high) != prev_borrower
            ):
                results.append(
                    self._mark_deferred_terminal(
                        row=row,
                        receipt=receipt,
                        new_status=APP_STATUS_DEFERRED_EXPIRED,
                        disposition=APP_STATUS_DEFERRED_EXPIRED,
                        details={"reason": "live bands diverged from recorded pre-transfer extents"},
                        moment=moment,
                    )
                )
                continue

            # Once settled, the backlog is gone; the handoff is lossless iff the window is reachable.
            settled_scope = adjudicate_scope(
                application,
                DeliveryBacklog(legacy_pending_deliveries=0, reassignable_legacy_deliveries=0),
                cfg,
                as_of_ts=application.handoff_cutoff_ts,
            )
            if settled_scope.mode != EFFECTIVE_NOW or moment >= application.send_window.window_end_ts:
                results.append(
                    self._mark_deferred_terminal(
                        row=row,
                        receipt=receipt,
                        new_status=APP_STATUS_DEFERRED_EXPIRED,
                        disposition=APP_STATUS_DEFERRED_EXPIRED,
                        details={"reason": "window unreachable after settlement"},
                        moment=moment,
                    )
                )
                continue

            try:
                results.append(
                    self._activate_deferred(
                        application=application,
                        digest=str(row["request_digest"]),
                        scope=settled_scope,
                        snapshot=snapshot,
                        previous_receipt=receipt,
                        row=row,
                        moment=moment,
                    )
                )
            except OptimisticLockError as exc:
                results.append(
                    BorrowPlanResult(
                        receipt=receipt,
                        legacy_reassign_forbidden=receipt.legacy_reassign_forbidden,
                        pending_activation=True,
                        details={"disposition": "VERSION_CONFLICT_RETRYABLE", "error": exc.message},
                    )
                )
        return results

    def read_back(self, domain_id: str, application_id: str) -> dict[str, Any]:
        """Re-read a persisted borrow record against the current plan version.

        The payload always states whether the record is still reflected in the live plan,
        so a reader running under a newer plan can tell an effective transfer from one
        superseded by later re-slotting.  ``application_rows`` and ``replay_events`` expose
        the ledger cardinality, making duplicate-allocation regressions observable.
        """
        row = self._load_application_row(domain_id, application_id)
        if row is None:
            raise BorrowValidationError(
                f"no borrow record for application '{application_id}' in domain '{domain_id}'"
            )
        receipt = _receipt_from_dict(json.loads(str(row["receipt_json"])))
        stored_status = str(row["status"])
        snapshot = self._allocator.load_snapshot(domain_id)
        if snapshot is None:
            raise BorrowValidationError(f"domain '{domain_id}' has no committed slot plan")

        live_band_match = None
        still_effective = False
        if receipt.transfer_applied:
            live_lender = self._band(snapshot, receipt.lender_experiment_id)
            live_borrower = self._band(snapshot, receipt.borrower_experiment_id)
            if live_lender is not None and live_borrower is not None:
                live_band_match = {
                    "lender": [live_lender.low, live_lender.high],
                    "borrower": [live_borrower.low, live_borrower.high],
                }
            still_effective = (
                snapshot.plan_version == receipt.effective_plan_version
                and snapshot.plan_digest == receipt.target_plan_digest
            )

        return {
            "domain_id": domain_id,
            "application_id": application_id,
            "record_status": stored_status,
            "receipt": receipt.to_dict(),
            "current_plan_version": snapshot.plan_version,
            "current_plan_digest": snapshot.plan_digest,
            "still_effective": still_effective,
            "live_bands": live_band_match,
            "application_rows": self._count_applications(domain_id),
            "replay_events": len(self.list_replay_log(domain_id)),
        }

    def list_replay_log(self, domain_id: str) -> list[BorrowReplayRecord]:
        """Return the ordered disposition journal for a domain."""
        with self._store.transaction() as conn:
            rows = conn.execute(
                """
                SELECT event_id, domain_id, application_id, request_digest, disposition,
                       effective_plan_version, observed_base_version, recorded_at
                FROM borrow_replay_log
                WHERE domain_id = ?
                ORDER BY event_id ASC
                """,
                (domain_id,),
            ).fetchall()
        return [
            BorrowReplayRecord(
                event_id=int(r["event_id"]),
                domain_id=str(r["domain_id"]),
                application_id=str(r["application_id"]),
                request_digest=str(r["request_digest"]),
                disposition=str(r["disposition"]),
                effective_plan_version=int(r["effective_plan_version"]),
                observed_base_version=int(r["observed_base_version"]),
                recorded_at=float(r["recorded_at"]),
            )
            for r in rows
        ]

    # ------------------------------------------------------------------ internals

    def _record_stale_rejection(
        self,
        *,
        application: BorrowApplication,
        digest: str,
        snapshot: AllocationSnapshot,
        backlog: DeliveryBacklog,
        moment: float,
    ) -> BorrowPlanResult:
        scope = ReassignScope(
            mode=EFFECTIVE_DEFERRED,
            safe_to_apply_now=False,
            legacy_pending_deliveries=backlog.legacy_pending_deliveries,
            reassignable_legacy_deliveries=backlog.reassignable_legacy_deliveries,
            lost_if_applied_now=0,
            clears_before_cutoff=False,
            window_reachable_if_deferred=False,
            reasons=(
                f"requested base version {application.requested_base_version} is stale; "
                f"current plan version is {snapshot.plan_version}",
            ),
            as_of_ts=moment,
        )
        receipt = BorrowReceipt(
            domain_id=application.domain_id,
            application_id=application.application_id,
            request_digest=digest,
            status=STATUS_STALE_REPLAY_IGNORED,
            effective_mode=EFFECTIVE_DEFERRED,
            effective_plan_version=snapshot.plan_version,
            requested_base_version=application.requested_base_version,
            observed_base_version=snapshot.plan_version,
            base_plan_digest=snapshot.plan_digest,
            target_plan_digest=snapshot.plan_digest,
            lender_experiment_id=application.lender_experiment_id,
            borrower_experiment_id=application.borrower_experiment_id,
            donor_low=application.donor_low,
            donor_high=application.donor_high,
            moved_slots=0,
            transfer_applied=False,
            scope=scope,
            scope_decided_at_ts=moment,
            handoff_executed_at_ts=None,
            legacy_reassign_forbidden=False,
            idempotent_replay=False,
            stale_replay_ignored=True,
            checks=self._checks(snapshot=snapshot, transfer=None, planned_mode=EFFECTIVE_DEFERRED),
            created_at=moment,
        )
        self._persist_application(
            application=application,
            digest=digest,
            receipt=receipt,
            status=STATUS_STALE_REPLAY_IGNORED,
            target_plan_version=snapshot.plan_version,
            snapshot=snapshot,
            moment=moment,
        )
        self._log_disposition_once(
            domain_id=application.domain_id,
            application_id=application.application_id,
            request_digest=digest,
            disposition=STATUS_STALE_REPLAY_IGNORED,
            effective_plan_version=snapshot.plan_version,
            observed_base_version=snapshot.plan_version,
            recorded_at=moment,
        )
        return BorrowPlanResult(
            receipt=receipt,
            legacy_reassign_forbidden=False,
            pending_activation=False,
            details={"disposition": STATUS_STALE_REPLAY_IGNORED, "plan_touched": False},
        )

    def _apply_now(
        self,
        *,
        application: BorrowApplication,
        digest: str,
        scope: ReassignScope,
        snapshot: AllocationSnapshot,
        moment: float,
    ) -> BorrowPlanResult:
        transfer, receipt = self._execute_transfer(
            application=application,
            digest=digest,
            scope=scope,
            snapshot=snapshot,
            moment=moment,
            created_at=moment,
        )
        self._persist_application(
            application=application,
            digest=digest,
            receipt=receipt,
            status=APP_STATUS_APPLIED,
            target_plan_version=receipt.effective_plan_version,
            snapshot=snapshot,
            moment=moment,
        )
        self._log_disposition_once(
            domain_id=application.domain_id,
            application_id=application.application_id,
            request_digest=digest,
            disposition=STATUS_APPLIED,
            effective_plan_version=receipt.effective_plan_version,
            observed_base_version=receipt.observed_base_version,
            recorded_at=moment,
        )
        return BorrowPlanResult(
            receipt=receipt,
            legacy_reassign_forbidden=receipt.legacy_reassign_forbidden,
            pending_activation=False,
            details={"disposition": STATUS_APPLIED},
        )

    def _activate_deferred(
        self,
        *,
        application: BorrowApplication,
        digest: str,
        scope: ReassignScope,
        snapshot: AllocationSnapshot,
        previous_receipt: BorrowReceipt,
        row: Any,
        moment: float,
    ) -> BorrowPlanResult:
        _, receipt = self._execute_transfer(
            application=application,
            digest=digest,
            scope=scope,
            snapshot=snapshot,
            moment=moment,
            created_at=previous_receipt.created_at,
        )
        self._persist_application(
            application=application,
            digest=digest,
            receipt=receipt,
            status=APP_STATUS_DEFERRED_ACTIVATED,
            target_plan_version=receipt.effective_plan_version,
            snapshot=snapshot,
            moment=moment,
            previous_lender=(int(row["previous_lender_low"]), int(row["previous_lender_high"])),
            previous_borrower=(
                int(row["previous_borrower_low"]),
                int(row["previous_borrower_high"]),
            ),
        )
        self._log_disposition_once(
            domain_id=application.domain_id,
            application_id=application.application_id,
            request_digest=digest,
            disposition=APP_STATUS_DEFERRED_ACTIVATED,
            effective_plan_version=receipt.effective_plan_version,
            observed_base_version=receipt.observed_base_version,
            recorded_at=moment,
        )
        return BorrowPlanResult(
            receipt=receipt,
            legacy_reassign_forbidden=receipt.legacy_reassign_forbidden,
            pending_activation=False,
            details={"disposition": APP_STATUS_DEFERRED_ACTIVATED},
        )

    def _execute_transfer(
        self,
        *,
        application: BorrowApplication,
        digest: str,
        scope: ReassignScope,
        snapshot: AllocationSnapshot,
        moment: float,
        created_at: float,
    ) -> tuple[Any, BorrowReceipt]:
        transfer = self._allocator.transfer_slots(
            domain_id=application.domain_id,
            expected_version=snapshot.plan_version,
            lender_experiment_id=application.lender_experiment_id,
            borrower_experiment_id=application.borrower_experiment_id,
            donor_low=application.donor_low,
            donor_high=application.donor_high,
        )
        post_snapshot = self._allocator.load_snapshot(application.domain_id)
        assert post_snapshot is not None

        # Invariant: no user cohort may simultaneously occupy lender and borrower destinations.
        self._assert_exclusive_destinations(post_snapshot, transfer)

        checks = self._checks(snapshot=post_snapshot, transfer=transfer, planned_mode=EFFECTIVE_NOW)
        receipt = BorrowReceipt(
            domain_id=application.domain_id,
            application_id=application.application_id,
            request_digest=digest,
            status=STATUS_APPLIED,
            effective_mode=EFFECTIVE_NOW,
            effective_plan_version=transfer.new_version,
            requested_base_version=application.requested_base_version,
            observed_base_version=snapshot.plan_version,
            base_plan_digest=snapshot.plan_digest,
            target_plan_digest=transfer.new_plan_digest,
            lender_experiment_id=application.lender_experiment_id,
            borrower_experiment_id=application.borrower_experiment_id,
            donor_low=application.donor_low,
            donor_high=application.donor_high,
            moved_slots=transfer.moved_slots,
            transfer_applied=True,
            scope=scope,
            scope_decided_at_ts=moment,
            handoff_executed_at_ts=moment,
            legacy_reassign_forbidden=scope.lost_if_applied_now > 0,
            idempotent_replay=False,
            stale_replay_ignored=False,
            checks=checks,
            created_at=created_at,
            activated_at=moment if created_at != moment else None,
        )
        return transfer, receipt

    def _with_replay_flags(
        self, receipt: BorrowReceipt, *, observed_base_version: int
    ) -> BorrowReceipt:
        return BorrowReceipt(
            domain_id=receipt.domain_id,
            application_id=receipt.application_id,
            request_digest=receipt.request_digest,
            status=receipt.status,
            effective_mode=receipt.effective_mode,
            effective_plan_version=receipt.effective_plan_version,
            requested_base_version=receipt.requested_base_version,
            observed_base_version=observed_base_version,
            base_plan_digest=receipt.base_plan_digest,
            target_plan_digest=receipt.target_plan_digest,
            lender_experiment_id=receipt.lender_experiment_id,
            borrower_experiment_id=receipt.borrower_experiment_id,
            donor_low=receipt.donor_low,
            donor_high=receipt.donor_high,
            moved_slots=receipt.moved_slots,
            transfer_applied=receipt.transfer_applied,
            scope=_clone_scope(receipt.scope),
            scope_decided_at_ts=receipt.scope_decided_at_ts,
            handoff_executed_at_ts=receipt.handoff_executed_at_ts,
            legacy_reassign_forbidden=receipt.legacy_reassign_forbidden,
            idempotent_replay=True,
            stale_replay_ignored=False,
            checks=receipt.checks,
            created_at=receipt.created_at,
            activated_at=receipt.activated_at,
        )

    def _mark_deferred_terminal(
        self,
        *,
        row: Any,
        receipt: BorrowReceipt,
        new_status: str,
        disposition: str,
        details: dict[str, Any],
        moment: float,
    ) -> BorrowPlanResult:
        with self._store.transaction() as conn:
            conn.execute(
                """
                UPDATE borrow_applications
                SET status = ?
                WHERE domain_id = ? AND application_id = ?
                """,
                (new_status, str(row["domain_id"]), str(row["application_id"])),
            )
        self._log_disposition_once(
            domain_id=str(row["domain_id"]),
            application_id=str(row["application_id"]),
            request_digest=str(row["request_digest"]),
            disposition=disposition,
            effective_plan_version=int(row["target_plan_version"]),
            observed_base_version=int(row["requested_base_version"]),
            recorded_at=moment,
        )
        return BorrowPlanResult(
            receipt=receipt,
            legacy_reassign_forbidden=receipt.legacy_reassign_forbidden,
            pending_activation=False,
            details={"disposition": disposition, **details},
        )

    def _assert_donor_shape(
        self, application: BorrowApplication, snapshot: AllocationSnapshot
    ) -> None:
        lender = self._band(snapshot, application.lender_experiment_id)
        borrower = self._band(snapshot, application.borrower_experiment_id)
        if lender is None:
            raise BorrowValidationError(
                f"lender '{application.lender_experiment_id}' has no band in domain "
                f"'{application.domain_id}'"
            )
        if borrower is None:
            raise BorrowValidationError(
                f"borrower '{application.borrower_experiment_id}' has no band in domain "
                f"'{application.domain_id}'"
            )
        if lender.status != "ACTIVE" or borrower.status != "ACTIVE":
            raise BorrowInvariantError(
                "both lender and borrower bands must be ACTIVE before borrowing",
                details={"lender_status": lender.status, "borrower_status": borrower.status},
            )
        if application.lender_low is not None and application.lender_high is not None:
            if (application.lender_low, application.lender_high) != (lender.low, lender.high):
                raise BorrowValidationError(
                    f"declared lender outer edge [{application.lender_low}, "
                    f"{application.lender_high}) does not match live band "
                    f"[{lender.low}, {lender.high})"
                )
        if half_open_intersection(lender.low, lender.high, borrower.low, borrower.high) is not None:
            raise BorrowInvariantError(
                "lender and borrower bands already overlap; refusing ambiguous transfer"
            )
        if not (lender.low <= application.donor_low < application.donor_high <= lender.high):
            raise BorrowValidationError(
                f"donor segment [{application.donor_low}, {application.donor_high}) must sit inside "
                f"lender band [{lender.low}, {lender.high})"
            )

    def _assert_exclusive_destinations(self, snapshot: AllocationSnapshot, transfer: Any) -> None:
        """A donor slot belongs to exactly one destination after the handoff."""
        if half_open_intersection(
            transfer.lender_band.low,
            transfer.lender_band.high,
            transfer.borrower_band.low,
            transfer.borrower_band.high,
        ) is not None:
            raise BorrowInvariantError(
                "post-transfer lender and borrower bands overlap; a user cohort would land in both"
            )
        for slot in (transfer.donor_low, transfer.donor_high - 1):
            in_lender = transfer.lender_band.contains(slot)
            in_borrower = transfer.borrower_band.contains(slot)
            if in_lender and in_borrower:
                raise BorrowInvariantError(
                    f"donor slot {slot} appears in both lender and borrower destinations"
                )
            if not in_borrower:
                raise BorrowInvariantError(
                    f"donor slot {slot} was not moved into the borrower destination"
                )

    def _checks(
        self,
        *,
        snapshot: AllocationSnapshot,
        transfer: Any | None,
        planned_mode: str,
    ) -> tuple[dict[str, Any], ...]:
        audit = self._auditor.audit_snapshot(snapshot, strict_reject=False)
        transferred = transfer is not None
        # Half-open ownership slices make the exclusivity proof O(1) rather than O(n).
        if transfer is None:
            donor_copy_exclusive = True
            moved = 0
        else:
            donor_copy_exclusive = (
                half_open_intersection(
                    transfer.lender_band.low,
                    transfer.lender_band.high,
                    transfer.borrower_band.low,
                    transfer.borrower_band.high,
                )
                is None
                and transfer.borrower_band.contains(transfer.donor_low)
                and not transfer.lender_band.contains(transfer.donor_low)
                and transfer.borrower_band.contains(transfer.donor_high - 1)
                and not transfer.lender_band.contains(transfer.donor_high - 1)
            )
            moved = transfer.moved_slots
        return (
            {
                "check_name": "slot_conservation",
                "passed": bool(snapshot.is_conserved),
                "detail": (
                    f"allocated({snapshot.allocated_slots}) + holdout({snapshot.holdout_slots}) "
                    f"+ free({snapshot.free_slots}) == total({snapshot.total_slots})"
                ),
            },
            {
                "check_name": "mutex_zero_overlap",
                "passed": bool(audit.overlap_free),
                "detail": (
                    "zero interval collisions across active bands and holdout"
                    if audit.overlap_free
                    else f"detected {len(audit.conflicts)} interval conflict(s)"
                ),
            },
            {
                "check_name": "donor_slots_exclusively_owned",
                "passed": donor_copy_exclusive,
                "detail": (
                    f"{moved} donor slot(s) now belong solely to the borrower destination"
                    if transferred
                    else "no transfer executed in this disposition"
                ),
            },
            {
                "check_name": "effective_mode_resolved",
                "passed": planned_mode in {EFFECTIVE_NOW, EFFECTIVE_DEFERRED},
                "detail": f"effective mode = {planned_mode}",
            },
        )

    def _band(self, snapshot: AllocationSnapshot, experiment_id: str) -> SlotBand | None:
        for band in snapshot.bands:
            if band.experiment_id == experiment_id:
                return band
        return None

    def _load_application_row(self, domain_id: str, application_id: str) -> Any:
        with self._store.transaction() as conn:
            return conn.execute(
                """
                SELECT * FROM borrow_applications
                WHERE domain_id = ? AND application_id = ?
                """,
                (domain_id, application_id),
            ).fetchone()

    def _list_applications(self, domain_id: str, *, status: str) -> list[Any]:
        with self._store.transaction() as conn:
            return conn.execute(
                """
                SELECT * FROM borrow_applications
                WHERE domain_id = ? AND status = ?
                ORDER BY created_at ASC, application_id ASC
                """,
                (domain_id, status),
            ).fetchall()

    def _count_applications(self, domain_id: str) -> int:
        with self._store.transaction() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS n FROM borrow_applications WHERE domain_id = ?",
                (domain_id,),
            ).fetchone()
        return int(row["n"]) if row is not None else 0

    def _application_from_row(self, row: Any) -> BorrowApplication:
        return BorrowApplication(
            domain_id=str(row["domain_id"]),
            application_id=str(row["application_id"]),
            requested_base_version=int(row["requested_base_version"]),
            lender_experiment_id=str(row["lender_experiment_id"]),
            borrower_experiment_id=str(row["borrower_experiment_id"]),
            donor_low=int(row["donor_low"]),
            donor_high=int(row["donor_high"]),
            send_window=SendWindow(
                window_start_ts=float(row["send_window_start_ts"]),
                window_end_ts=float(row["send_window_end_ts"]),
            ),
            handoff_cutoff_ts=float(row["handoff_cutoff_ts"]),
        )

    def _persist_application(
        self,
        *,
        application: BorrowApplication,
        digest: str,
        receipt: BorrowReceipt,
        status: str,
        target_plan_version: int,
        snapshot: AllocationSnapshot,
        moment: float,
        previous_lender: tuple[int, int] | None = None,
        previous_borrower: tuple[int, int] | None = None,
    ) -> None:
        lender_band = self._band(snapshot, application.lender_experiment_id)
        borrower_band = self._band(snapshot, application.borrower_experiment_id)
        lender_extent = (
            (lender_band.low, lender_band.high)
            if lender_band is not None
            else (application.donor_low, application.donor_high)
        )
        borrower_extent = (
            (borrower_band.low, borrower_band.high)
            if borrower_band is not None
            else (application.donor_low, application.donor_high)
        )
        prev_lender = previous_lender or lender_extent
        prev_borrower = previous_borrower or borrower_extent
        payload = json.dumps(receipt.to_dict(), sort_keys=True, ensure_ascii=False)
        with self._store.transaction() as conn:
            conn.execute(
                """
                INSERT INTO borrow_applications (
                    domain_id, application_id, request_digest, requested_base_version,
                    lender_experiment_id, borrower_experiment_id,
                    lender_low, lender_high, donor_low, donor_high, slot_count,
                    handoff_cutoff_ts, send_window_start_ts, send_window_end_ts,
                    status, target_plan_version, base_plan_digest,
                    previous_lender_low, previous_lender_high,
                    previous_borrower_low, previous_borrower_high,
                    receipt_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(domain_id, application_id) DO UPDATE SET
                    status = excluded.status,
                    target_plan_version = excluded.target_plan_version,
                    receipt_json = excluded.receipt_json
                """,
                (
                    application.domain_id,
                    application.application_id,
                    digest,
                    application.requested_base_version,
                    application.lender_experiment_id,
                    application.borrower_experiment_id,
                    lender_extent[0],
                    lender_extent[1],
                    application.donor_low,
                    application.donor_high,
                    application.donor_high - application.donor_low,
                    application.handoff_cutoff_ts,
                    application.send_window.window_start_ts,
                    application.send_window.window_end_ts,
                    status,
                    target_plan_version,
                    receipt.base_plan_digest,
                    prev_lender[0],
                    prev_lender[1],
                    prev_borrower[0],
                    prev_borrower[1],
                    payload,
                    moment,
                ),
            )

    def _log_disposition_once(
        self,
        *,
        domain_id: str,
        application_id: str,
        request_digest: str,
        disposition: str,
        effective_plan_version: int,
        observed_base_version: int,
        recorded_at: float,
    ) -> None:
        with self._store.transaction() as conn:
            exists = conn.execute(
                """
                SELECT 1 FROM borrow_replay_log
                WHERE domain_id = ? AND application_id = ? AND request_digest = ?
                  AND disposition = ? AND effective_plan_version = ?
                LIMIT 1
                """,
                (domain_id, application_id, request_digest, disposition, effective_plan_version),
            ).fetchone()
            if exists is not None:
                return
            conn.execute(
                """
                INSERT INTO borrow_replay_log (
                    domain_id, application_id, request_digest, disposition,
                    effective_plan_version, observed_base_version, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    domain_id,
                    application_id,
                    request_digest,
                    disposition,
                    effective_plan_version,
                    observed_base_version,
                    recorded_at,
                ),
            )
