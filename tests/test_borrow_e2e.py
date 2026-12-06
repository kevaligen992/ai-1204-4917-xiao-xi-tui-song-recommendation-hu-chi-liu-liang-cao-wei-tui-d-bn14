"""End-to-end HTTP + CLI coverage for the slot_borrow_broker surface."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from push_ab_governor.api import GovernorApplication, dispatch
from push_ab_governor.cli import main as cli_main

DOMAIN = "push_global_mutex_v1"
BORROWER = "exp_recall_fresh_rank"
LENDER = "exp_silent_winback_aggressive"


def _sample_dir() -> Path:
    return Path(__file__).resolve().parents[1] / "sample_data"


def _plan_body() -> dict:
    doc = json.loads((_sample_dir() / "initial_slot_plan.json").read_text(encoding="utf-8"))
    doc["domain_id"] = DOMAIN
    return doc


def _borrow_body(**overrides) -> dict:
    body = json.loads((_sample_dir() / "borrow_application.json").read_text(encoding="utf-8"))
    body.update(overrides)
    return body


class TestBorrowHttpAndCli(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self._tmpdir.name) / "borrow_e2e.sqlite3")
        self.app = GovernorApplication(db_path=self.db_path)
        status, _ = self.app.dispatch("POST", "/api/v1/slots/allocate", _plan_body())
        self.assertEqual(status, 200)

    def tearDown(self) -> None:
        self.app.close()
        self._tmpdir.cleanup()

    def test_borrow_routes_are_registered(self) -> None:
        _, routes = self.app.dispatch("GET", "/routes", None)
        paths = {item["path"] for item in routes["routes"]}
        self.assertIn("/api/v1/borrow/apply", paths)
        self.assertIn("/api/v1/borrow/activate-due", paths)
        self.assertIn("/api/v1/borrow/readback", paths)

    def test_immediate_borrow_applies_and_reads_back(self) -> None:
        status, result = self.app.dispatch("POST", "/api/v1/borrow/apply", _borrow_body())
        self.assertEqual(status, 200)
        receipt = result["receipt"]
        self.assertEqual(receipt["effective_mode"], "EFFECTIVE_NOW")
        self.assertTrue(receipt["transfer_applied"])
        self.assertEqual(receipt["moved_slots"], 750)
        status2, readback = self.app.dispatch(
            "GET",
            f"/api/v1/borrow/readback?domain_id={DOMAIN}&application_id=BRW-2026-12-06-0001",
        )
        self.assertEqual(status2, 200)
        self.assertTrue(readback["still_effective"])
        self.assertEqual(readback["receipt"]["effective_plan_version"], 2)

    def test_idempotent_http_retry_does_not_change_plan(self) -> None:
        body = _borrow_body(backlog={"legacy_pending_deliveries": 0, "reassignable_legacy_deliveries": 0})
        _, first = self.app.dispatch("POST", "/api/v1/borrow/apply", body)
        _, second = self.app.dispatch("POST", "/api/v1/borrow/apply", body)
        self.assertTrue(second["receipt"]["idempotent_replay"])
        self.assertEqual(
            first["receipt"]["effective_plan_version"], second["receipt"]["effective_plan_version"]
        )
        _, readback = self.app.dispatch(
            "GET",
            f"/api/v1/borrow/readback?domain_id={DOMAIN}&application_id=BRW-2026-12-06-0001",
        )
        self.assertEqual(readback["application_rows"], 1)

    def test_scope_conflict_returns_409(self) -> None:
        body = _borrow_body(
            backlog={"legacy_pending_deliveries": 50, "reassignable_legacy_deliveries": 0},
            handoff_cutoff_ts=1733323000.0,  # settlement after window end
            as_of_ts=1733310000.0,
        )
        status, err = self.app.dispatch("POST", "/api/v1/borrow/apply", body)
        self.assertEqual(status, 409)
        self.assertEqual(err["error"], "BORROW_SCOPE_WINDOW_CONFLICT")

    def test_activate_due_endpoint_applies_deferred(self) -> None:
        body = _borrow_body(
            application_id="BRW-DEFER",
            backlog={"legacy_pending_deliveries": 25, "reassignable_legacy_deliveries": 10},
            as_of_ts=1733310000.0,
        )
        status, result = self.app.dispatch("POST", "/api/v1/borrow/apply", body)
        self.assertEqual(status, 200)
        self.assertEqual(result["receipt"]["effective_mode"], "EFFECTIVE_DEFERRED")
        self.assertTrue(result["pending_activation"])

        status2, activated = self.app.dispatch(
            "POST", "/api/v1/borrow/activate-due", {"domain_id": DOMAIN, "as_of_ts": 1733315000.0}
        )
        self.assertEqual(status2, 200)
        self.assertEqual(activated["count"], 1)
        self.assertEqual(activated["activated"][0]["receipt"]["status"], "APPLIED")

    def test_cli_borrow_subcommand_prints_readback(self) -> None:
        # Prime the plan in the shared DB, then exercise the CLI against it.
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(
                [
                    "borrow",
                    "--db-path",
                    self.db_path,
                    "--application",
                    str(_sample_dir() / "borrow_application.json"),
                ]
            )
        self.assertEqual(rc, 0)
        out = json.loads(buf.getvalue())
        self.assertEqual(out["result"]["receipt"]["effective_mode"], "EFFECTIVE_NOW")
        self.assertTrue(out["readback"]["still_effective"])


if __name__ == "__main__":
    unittest.main()
