"""Unit and integration tests for M8 slot_borrow_broker (window-aware, replay-safe borrowing)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from push_ab_governor.core.mutex_wal_db import (
    BorrowIdempotencyConflictError,
    BorrowInvariantError,
    BorrowScopeConflictError,
    BorrowValidationError,
    MutexWalStore,
    OptimisticLockError,
)
from push_ab_governor.mutex_overlap_auditor.service import MutexOverlapAuditorService
from push_ab_governor.slot_borrow_broker.adjudicator import DeliveryBacklog, adjudicate_scope
from push_ab_governor.slot_borrow_broker.contracts import (
    EFFECTIVE_DEFERRED,
    EFFECTIVE_NOW,
    STATUS_APPLIED,
    STATUS_STALE_REPLAY_IGNORED,
    STATUS_UNCHANGED_REPLAY,
    BorrowApplication,
    BorrowConstraintConfig,
    SendWindow,
)
from push_ab_governor.slot_borrow_broker.service import SlotBorrowBrokerService
from push_ab_governor.slot_budget_allocator.contracts import SlotDemand
from push_ab_governor.slot_budget_allocator.service import SlotBudgetAllocatorService

DOMAIN = "borrow_dom"
# Borrower exp_recall [500, 5250), lender exp_silent [5250, 10000).
BORROWER = "exp_recall_fresh_rank"
LENDER = "exp_silent_winback_aggressive"
DONOR_LOW = 5250
DONOR_HIGH = 6000

W_START = 1000.0
W_END = 3000.0
SETTLE = 1400.0  # queued deliveries settle here, inside the window


def _make_application(**overrides) -> BorrowApplication:
    base = dict(
        domain_id=DOMAIN,
        application_id="APP-0001",
        requested_base_version=1,
        lender_experiment_id=LENDER,
        borrower_experiment_id=BORROWER,
        donor_low=DONOR_LOW,
        donor_high=DONOR_HIGH,
        send_window=SendWindow(window_start_ts=W_START, window_end_ts=W_END),
        handoff_cutoff_ts=SETTLE,
        lender_low=5250,
        lender_high=10000,
    )
    base.update(overrides)
    return BorrowApplication(**base)


class TestSlotBorrowBroker(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.store = MutexWalStore(Path(self._tmpdir.name) / "borrow.sqlite3")
        self.allocator = SlotBudgetAllocatorService(self.store)
        self.broker = SlotBorrowBrokerService(
            self.store, self.allocator, MutexOverlapAuditorService()
        )
        self.allocator.commit_plan(
            domain_id=DOMAIN,
            demands=[
                SlotDemand(BORROWER, "app_push", weight=2.0, priority_rank=10, min_slots=500),
                SlotDemand(LENDER, "app_push", weight=2.0, priority_rank=20, min_slots=500),
            ],
            expected_version=0,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )

    def tearDown(self) -> None:
        self.store.close()
        self._tmpdir.cleanup()

    # -- scenario A: immediate apply catches the window when everything is reassignable ----

    def test_immediate_apply_catches_window_when_all_deliveries_reassignable(self) -> None:
        app = _make_application()
        result = self.broker.submit_application(
            app,
            backlog=DeliveryBacklog(legacy_pending_deliveries=40, reassignable_legacy_deliveries=40),
            as_of_ts=900.0,
        )
        receipt = result.receipt
        self.assertEqual(receipt.effective_mode, EFFECTIVE_NOW)
        self.assertEqual(receipt.status, STATUS_APPLIED)
        self.assertTrue(receipt.transfer_applied)
        self.assertEqual(receipt.moved_slots, 750)
        self.assertFalse(result.pending_activation)

        snapshot = self.allocator.load_snapshot(DOMAIN)
        assert snapshot is not None
        self.assertEqual(snapshot.plan_version, 2)
        self.assertEqual(snapshot.plan_digest, receipt.target_plan_digest)
        self.assertTrue(snapshot.is_conserved)
        bands = {b.experiment_id: b for b in snapshot.bands}
        self.assertEqual((bands[BORROWER].low, bands[BORROWER].high), (500, 6000))
        self.assertEqual((bands[LENDER].low, bands[LENDER].high), (6000, 10000))
        # A cohort slot is owned by exactly one destination after the handoff.
        self.assertFalse(bands[BORROWER].contains(6000))
        self.assertTrue(bands[LENDER].contains(6000))

    # -- scenario B: non-reassignable backlog must survive; defer instead of dropping -------

    def test_defers_when_backlog_cannot_be_reassigned(self) -> None:
        app = _make_application()
        backlog = DeliveryBacklog(
            legacy_pending_deliveries=25, reassignable_legacy_deliveries=10
        )
        result = self.broker.submit_application(app, backlog=backlog, as_of_ts=900.0)
        receipt = result.receipt
        self.assertEqual(receipt.effective_mode, EFFECTIVE_DEFERRED)
        self.assertFalse(receipt.transfer_applied)
        self.assertTrue(result.pending_activation)
        self.assertTrue(result.legacy_reassign_forbidden)
        self.assertEqual(receipt.scope.lost_if_applied_now, 15)

        snapshot = self.allocator.load_snapshot(DOMAIN)
        assert snapshot is not None
        self.assertEqual(snapshot.plan_version, 1)
        self.assertTrue(snapshot.is_conserved)

    def test_deferred_handoff_activates_after_settlement_without_dropping(self) -> None:
        app = _make_application()
        backlog = DeliveryBacklog(
            legacy_pending_deliveries=25, reassignable_legacy_deliveries=10
        )
        self.broker.submit_application(app, backlog=backlog, as_of_ts=900.0)

        # Before settlement the handoff must stay pending and the plan untouched.
        early = self.broker.activate_due_handoffs(DOMAIN, as_of_ts=SETTLE - 1)
        self.assertEqual(len(early), 1)
        self.assertTrue(early[0].pending_activation)
        self.assertEqual(early[0].details["disposition"], "AWAITING_SETTLEMENT")
        snapshot = self.allocator.load_snapshot(DOMAIN)
        assert snapshot is not None
        self.assertEqual(snapshot.plan_version, 1)

        # After settlement it lands, inside the window.
        late = self.broker.activate_due_handoffs(DOMAIN, as_of_ts=SETTLE)
        self.assertEqual(len(late), 1)
        self.assertEqual(late[0].receipt.status, STATUS_APPLIED)
        self.assertEqual(late[0].details["disposition"], "DEFERRED_ACTIVATED")
        snapshot = self.allocator.load_snapshot(DOMAIN)
        assert snapshot is not None
        self.assertEqual(snapshot.plan_version, 2)
        self.assertTrue(snapshot.is_conserved)

        # Activation is idempotent on re-run.
        again = self.broker.activate_due_handoffs(DOMAIN, as_of_ts=SETTLE + 5)
        self.assertEqual(again, [])

    def test_deferred_handoff_expires_when_window_unreachable_after_settlement(self) -> None:
        # Settlement lands inside the window, so deferral is legal at submission time.
        app = _make_application()
        backlog = DeliveryBacklog(
            legacy_pending_deliveries=25, reassignable_legacy_deliveries=10
        )
        self.broker.submit_application(app, backlog=backlog, as_of_ts=900.0)
        # But the operator only reacts after the window has already closed: the pending
        # handoff can no longer be delivered inside its window and must expire untouched.
        results = self.broker.activate_due_handoffs(DOMAIN, as_of_ts=W_END + 1.0)
        self.assertEqual(len(results), 1)
        self.assertFalse(results[0].receipt.transfer_applied)
        self.assertEqual(results[0].details["disposition"], "DEFERRED_EXPIRED")
        snapshot = self.allocator.load_snapshot(DOMAIN)
        assert snapshot is not None
        self.assertEqual(snapshot.plan_version, 1)

    # -- scenario C: no legal mode ------------------------------------------------------

    def test_scope_conflict_when_immediate_loses_and_deferred_misses_window(self) -> None:
        app = _make_application(
            handoff_cutoff_ts=W_END + 100.0,  # cannot settle before window ends
        )
        backlog = DeliveryBacklog(
            legacy_pending_deliveries=25, reassignable_legacy_deliveries=5
        )
        with self.assertRaises(BorrowScopeConflictError) as ctx:
            self.broker.submit_application(app, backlog=backlog, as_of_ts=900.0)
        self.assertEqual(ctx.exception.error_code, "BORROW_SCOPE_WINDOW_CONFLICT")
        snapshot = self.allocator.load_snapshot(DOMAIN)
        assert snapshot is not None
        self.assertEqual(snapshot.plan_version, 1)

    def test_min_handoff_lead_blocks_too_late_settlement(self) -> None:
        app = _make_application(handoff_cutoff_ts=W_START - 10.0)
        backlog = DeliveryBacklog(
            legacy_pending_deliveries=25, reassignable_legacy_deliveries=10
        )
        config = BorrowConstraintConfig(min_handoff_lead_seconds=60.0)
        # Immediate apply would drop 15 queued deliveries; settlement leaves only 10s of
        # clearance where 60s is required, so deferred is unsafe too -> hard conflict.
        with self.assertRaises(BorrowScopeConflictError):
            self.broker.submit_application(
                app, backlog=backlog, config=config, as_of_ts=W_START - 120.0
            )

    def test_min_handoff_lead_allows_sufficient_clearance(self) -> None:
        app = _make_application(handoff_cutoff_ts=W_START - 600.0)
        backlog = DeliveryBacklog(
            legacy_pending_deliveries=25, reassignable_legacy_deliveries=10
        )
        config = BorrowConstraintConfig(min_handoff_lead_seconds=60.0)
        scope = adjudicate_scope(app, backlog, config, as_of_ts=W_START - 900.0)
        self.assertEqual(scope.mode, EFFECTIVE_DEFERRED)

    # -- idempotency & stale replay -----------------------------------------------------

    def test_identical_retry_does_not_reallocate_or_add_rows(self) -> None:
        app = _make_application()
        backlog = DeliveryBacklog(legacy_pending_deliveries=0, reassignable_legacy_deliveries=0)
        first = self.broker.submit_application(app, backlog=backlog, as_of_ts=900.0)
        before = self.allocator.load_snapshot(DOMAIN)
        assert before is not None
        rows_before = self.broker.read_back(DOMAIN, app.application_id)["application_rows"]
        events_before = len(self.broker.list_replay_log(DOMAIN))

        second = self.broker.submit_application(app, backlog=backlog, as_of_ts=950.0)
        after = self.allocator.load_snapshot(DOMAIN)
        assert after is not None

        self.assertTrue(second.receipt.idempotent_replay)
        self.assertEqual(second.receipt.status, first.receipt.status)
        self.assertEqual(second.receipt.moved_slots, first.receipt.moved_slots)
        self.assertEqual(after.plan_version, before.plan_version)
        self.assertEqual(after.plan_digest, before.plan_digest)
        self.assertEqual(
            self.broker.read_back(DOMAIN, app.application_id)["application_rows"], rows_before
        )
        self.assertEqual(len(self.broker.list_replay_log(DOMAIN)), events_before)
        # Only one replay-log entry exists for the applied application.
        applied_events = [
            e for e in self.broker.list_replay_log(DOMAIN) if e.disposition == STATUS_APPLIED
        ]
        self.assertEqual(len(applied_events), 1)

    def test_same_application_id_with_different_payload_is_rejected(self) -> None:
        app = _make_application()
        backlog = DeliveryBacklog(legacy_pending_deliveries=0, reassignable_legacy_deliveries=0)
        self.broker.submit_application(app, backlog=backlog, as_of_ts=900.0)
        mutated = _make_application(donor_high=6100)
        with self.assertRaises(BorrowIdempotencyConflictError):
            self.broker.submit_application(mutated, backlog=backlog, as_of_ts=950.0)

    def test_stale_base_version_replay_does_not_rewrite_new_plan(self) -> None:
        backlog = DeliveryBacklog(legacy_pending_deliveries=5, reassignable_legacy_deliveries=5)
        # Establish a second plan version so base version 1 becomes stale.
        first = _make_application(application_id="APP-ADVANCE")
        self.broker.submit_application(first, backlog=backlog, as_of_ts=900.0)
        advanced = self.allocator.load_snapshot(DOMAIN)
        assert advanced is not None
        self.assertEqual(advanced.plan_version, 2)

        # A late record from the old plan version arrives after the plan already advanced.
        stale = _make_application(
            application_id="APP-STALE",
            requested_base_version=1,
        )
        result = self.broker.submit_application(stale, backlog=backlog, as_of_ts=950.0)
        self.assertEqual(result.receipt.status, STATUS_STALE_REPLAY_IGNORED)
        self.assertTrue(result.receipt.stale_replay_ignored)
        self.assertFalse(result.receipt.transfer_applied)
        snapshot = self.allocator.load_snapshot(DOMAIN)
        assert snapshot is not None
        self.assertEqual(snapshot.plan_version, 2)
        self.assertEqual(snapshot.plan_digest, advanced.plan_digest)

    def test_stale_replay_after_new_plan_effective_is_ignored(self) -> None:
        backlog = DeliveryBacklog(legacy_pending_deliveries=0, reassignable_legacy_deliveries=0)
        # First borrow establishes a new plan version 2.
        fresh = _make_application(application_id="APP-FRESH")
        self.broker.submit_application(fresh, backlog=backlog, as_of_ts=850.0)
        snapshot_v2 = self.allocator.load_snapshot(DOMAIN)
        assert snapshot_v2 is not None
        self.assertEqual(snapshot_v2.plan_version, 2)

        # A stale record still carrying base version 1 must not touch the effective plan.
        stale = _make_application(
            application_id="APP-LATE", requested_base_version=1, donor_low=6000, donor_high=6500
        )
        result = self.broker.submit_application(stale, backlog=backlog, as_of_ts=900.0)
        self.assertEqual(result.receipt.status, STATUS_STALE_REPLAY_IGNORED)
        snapshot_after = self.allocator.load_snapshot(DOMAIN)
        assert snapshot_after is not None
        self.assertEqual(snapshot_after.plan_version, 2)
        self.assertEqual(snapshot_after.plan_digest, snapshot_v2.plan_digest)

    # -- exclusivity & validity guards ---------------------------------------------------

    def test_donor_outside_lender_band_is_rejected(self) -> None:
        app = _make_application(donor_low=100, donor_high=400)  # inside holdout, not lender
        backlog = DeliveryBacklog(legacy_pending_deliveries=0, reassignable_legacy_deliveries=0)
        with self.assertRaises((BorrowValidationError, BorrowInvariantError)):
            self.broker.submit_application(app, backlog=backlog, as_of_ts=900.0)

    def test_same_experiment_cannot_lend_to_itself(self) -> None:
        app = _make_application(borrower_experiment_id=LENDER)
        with self.assertRaises(BorrowValidationError):
            app.validate()

    def test_readback_marks_record_no_longer_effective_after_later_reslotting(self) -> None:
        backlog = DeliveryBacklog(legacy_pending_deliveries=0, reassignable_legacy_deliveries=0)
        app = _make_application(application_id="APP-RB")
        self.broker.submit_application(app, backlog=backlog, as_of_ts=900.0)
        readback = self.broker.read_back(DOMAIN, "APP-RB")
        self.assertTrue(readback["still_effective"])
        self.assertEqual(readback["current_plan_version"], 2)

        # A later, unrelated re-slotting supersedes the borrow's effective version.
        self.allocator.commit_plan(
            domain_id=DOMAIN,
            demands=[
                SlotDemand(BORROWER, "app_push", weight=3.0, priority_rank=10, min_slots=500),
                SlotDemand(LENDER, "app_push", weight=1.0, priority_rank=20, min_slots=500),
            ],
            expected_version=2,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
        readback2 = self.broker.read_back(DOMAIN, "APP-RB")
        self.assertFalse(readback2["still_effective"])
        self.assertEqual(readback2["current_plan_version"], 3)

    def test_borrow_between_non_adjacent_bands_raises_invariant(self) -> None:
        demands = [
            SlotDemand("exp_a", "app_push", weight=1.0, priority_rank=10, min_slots=2000),
            SlotDemand("exp_b", "app_push", weight=1.0, priority_rank=20, min_slots=2000),
            SlotDemand("exp_c", "app_push", weight=1.0, priority_rank=30, min_slots=2000),
        ]
        self.allocator.commit_plan(
            domain_id="adjacent_dom",
            demands=demands,
            expected_version=0,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
        with self.assertRaises(BorrowInvariantError):
            self.allocator.transfer_slots(
                domain_id="adjacent_dom",
                expected_version=1,
                lender_experiment_id="exp_a",
                borrower_experiment_id="exp_b",
                donor_low=500,
                donor_high=1000,
            )

    def test_transfer_rejects_stale_expected_version(self) -> None:
        with self.assertRaises(OptimisticLockError):
            self.allocator.transfer_slots(
                domain_id=DOMAIN,
                expected_version=0,
                lender_experiment_id=LENDER,
                borrower_experiment_id=BORROWER,
                donor_low=DONOR_LOW,
                donor_high=DONOR_HIGH,
            )


if __name__ == "__main__":
    unittest.main()
