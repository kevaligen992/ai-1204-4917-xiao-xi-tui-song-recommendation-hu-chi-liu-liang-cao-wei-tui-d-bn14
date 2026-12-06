"""SQLite WAL persistence layer, canonical digesting, and atomic JSON export."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator


class GovernorError(Exception):
    """Base exception for push traffic governance domain errors."""

    error_code: str = "GOVERNOR_ERROR"

    def __init__(self, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details or {}


class OptimisticLockError(GovernorError):
    """Raised when a stale version attempts to overwrite newer state."""

    error_code = "OPTIMISTIC_LOCK_CONFLICT"


class SlotOverlapError(GovernorError):
    """Raised when slot intervals overlap in a mutually exclusive domain."""

    error_code = "MUTEX_SLOT_OVERLAP"


class InvalidSlotRangeError(GovernorError):
    """Raised when a half-open slot range [low, high) is malformed or out of bounds."""

    error_code = "INVALID_SLOT_RANGE"


class HoldoutViolationError(GovernorError):
    """Raised when an experiment attempts to intrude into the protected holdout band."""

    error_code = "HOLDOUT_BAND_VIOLATION"


class GuardrailValidationError(GovernorError):
    """Raised when guardrail stream inputs violate structural constraints."""

    error_code = "GUARDRAIL_VALIDATION_ERROR"


class FreezeStateError(GovernorError):
    """Raised when an invalid circuit-breaker state transition is requested."""

    error_code = "INVALID_FREEZE_TRANSITION"


class BorrowValidationError(GovernorError):
    """Raised when a slot borrowing application is structurally invalid."""

    error_code = "BORROW_VALIDATION_ERROR"


class BorrowVersionConflictError(GovernorError):
    """Raised when a borrow record targets a base plan version that is no longer current."""

    error_code = "BORROW_VERSION_CONFLICT"


class BorrowIdempotencyConflictError(GovernorError):
    """Raised when the same application_id is reused with a different payload."""

    error_code = "BORROW_IDEMPOTENCY_CONFLICT"


class BorrowScopeConflictError(GovernorError):
    """Raised when neither immediate nor deferred execution is safe inside the send window."""

    error_code = "BORROW_SCOPE_WINDOW_CONFLICT"


class BorrowInvariantError(GovernorError):
    """Raised when a post-transfer slot/routing invariant would be violated."""

    error_code = "BORROW_INVARIANT_VIOLATION"


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS slot_plans (
    domain_id TEXT PRIMARY KEY,
    plan_version INTEGER NOT NULL,
    total_slots INTEGER NOT NULL,
    holdout_low INTEGER NOT NULL,
    holdout_high INTEGER NOT NULL,
    plan_digest TEXT NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS slot_allocations (
    domain_id TEXT NOT NULL,
    experiment_id TEXT NOT NULL,
    channel TEXT NOT NULL,
    priority_rank INTEGER NOT NULL,
    slot_low INTEGER NOT NULL,
    slot_high INTEGER NOT NULL,
    slot_count INTEGER NOT NULL,
    requested_weight REAL NOT NULL,
    status TEXT NOT NULL,
    plan_version INTEGER NOT NULL,
    PRIMARY KEY (domain_id, experiment_id)
);

CREATE TABLE IF NOT EXISTS holdout_policies (
    domain_id TEXT PRIMARY KEY,
    policy_version INTEGER NOT NULL,
    holdout_low INTEGER NOT NULL,
    holdout_high INTEGER NOT NULL,
    salt TEXT NOT NULL,
    baseline_strategy TEXT NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS routing_cache_entries (
    domain_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    bucket_id INTEGER NOT NULL,
    assigned_target TEXT NOT NULL,
    is_holdout INTEGER NOT NULL,
    cache_digest TEXT NOT NULL,
    computed_at REAL NOT NULL,
    PRIMARY KEY (domain_id, user_id)
);

CREATE TABLE IF NOT EXISTS freeze_switches (
    domain_id TEXT NOT NULL,
    experiment_id TEXT NOT NULL,
    state TEXT NOT NULL,
    freeze_version INTEGER NOT NULL,
    reclaimed_slots INTEGER NOT NULL,
    fallback_strategy TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    trigger_metric TEXT NOT NULL,
    p_value REAL NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (domain_id, experiment_id)
);

CREATE TABLE IF NOT EXISTS freeze_audit_log (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    domain_id TEXT NOT NULL,
    experiment_id TEXT NOT NULL,
    from_state TEXT NOT NULL,
    to_state TEXT NOT NULL,
    reclaimed_slots INTEGER NOT NULL,
    reason_code TEXT NOT NULL,
    ticket_id TEXT NOT NULL,
    recorded_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS governance_journals (
    journal_id TEXT PRIMARY KEY,
    domain_id TEXT NOT NULL,
    plan_version INTEGER NOT NULL,
    total_slots INTEGER NOT NULL,
    holdout_slots INTEGER NOT NULL,
    allocated_slots INTEGER NOT NULL,
    free_slots INTEGER NOT NULL,
    conserved INTEGER NOT NULL,
    overlap_free INTEGER NOT NULL,
    cache_aligned INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS borrow_applications (
    domain_id TEXT NOT NULL,
    application_id TEXT NOT NULL,
    request_digest TEXT NOT NULL,
    requested_base_version INTEGER NOT NULL,
    lender_experiment_id TEXT NOT NULL,
    borrower_experiment_id TEXT NOT NULL,
    lender_low INTEGER NOT NULL,
    lender_high INTEGER NOT NULL,
    donor_low INTEGER NOT NULL,
    donor_high INTEGER NOT NULL,
    slot_count INTEGER NOT NULL,
    handoff_cutoff_ts REAL NOT NULL,
    send_window_start_ts REAL NOT NULL,
    send_window_end_ts REAL NOT NULL,
    status TEXT NOT NULL,
    target_plan_version INTEGER NOT NULL,
    base_plan_digest TEXT NOT NULL,
    previous_lender_low INTEGER NOT NULL,
    previous_lender_high INTEGER NOT NULL,
    previous_borrower_low INTEGER NOT NULL,
    previous_borrower_high INTEGER NOT NULL,
    receipt_json TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (domain_id, application_id)
);

CREATE TABLE IF NOT EXISTS borrow_replay_log (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    domain_id TEXT NOT NULL,
    application_id TEXT NOT NULL,
    request_digest TEXT NOT NULL,
    disposition TEXT NOT NULL,
    effective_plan_version INTEGER NOT NULL,
    observed_base_version INTEGER NOT NULL,
    recorded_at REAL NOT NULL
);
"""


def utc_now_epoch() -> float:
    """Return current UTC POSIX timestamp rounded to milliseconds."""
    return round(time.time(), 3)


def canonical_digest(payload: Any) -> str:
    """Compute deterministic SHA-256 hex digest over JSON-canonical payload."""
    encoded = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def atomic_write_json(target_path: str | Path, payload: dict[str, Any]) -> Path:
    """Write JSON atomically via temp file in destination directory plus os.replace."""
    dest = Path(target_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=".tmp_journal_", suffix=".json", dir=str(dest.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return dest


def load_policy_config(policy_path: str | Path | None = None) -> dict[str, Any]:
    """Load default push mutex governance policy from disk."""
    if policy_path is None:
        env_path = os.environ.get("PUSH_GOV_POLICY_PATH")
        if env_path:
            policy_path = Path(env_path)
        else:
            policy_path = Path(__file__).resolve().parents[3] / "configs" / "push_mutex_policy.json"
    path = Path(policy_path)
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


class MutexWalStore:
    """Lightweight SQLite WAL store shared across governance modules."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = str(db_path)
        self._persistent_conn: sqlite3.Connection | None = None
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        else:
            self._persistent_conn = self._open_raw_connection()
        self.bootstrap()

    def _open_raw_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=5.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def bootstrap(self) -> None:
        """Create schema tables idempotently."""
        with self.transaction() as conn:
            conn.executescript(SCHEMA_SQL)

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Yield a transactional SQLite connection with automatic commit/rollback."""
        if self._persistent_conn is not None:
            conn = self._persistent_conn
            try:
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            return

        conn = self._open_raw_connection()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def journal_mode(self) -> str:
        """Inspect active SQLite journal mode (wal for file DB, memory for :memory:)."""
        with self.transaction() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else "unknown"

    def close(self) -> None:
        """Close persistent in-memory connection if held."""
        if self._persistent_conn is not None:
            self._persistent_conn.close()
            self._persistent_conn = None
