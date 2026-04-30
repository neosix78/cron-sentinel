"""
SQLite DAO for job_runs: job-level idempotency, locking, stale-run recovery.

Typical use:

    db = JobRunsDB().init()
    action, existing = db.resolve_action(
        job_name="backup-db",
        scheduled_for="2026-04-30",
        input_hash=h,
        trigger_type="cron",
    )
    if action == "skip":
        return existing.envelope()
    run_id = db.start_run(...)
    envelope = do_work()
    db.finish_run(run_id, envelope=envelope)
"""
from __future__ import annotations

import os
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

from .envelope import ValidationEnvelope
from .hashing import compute_side_effect_hash


def _default_db_path() -> Path:
    env = os.environ.get("CRON_SENTINEL_DB")
    if env:
        return Path(env)
    return Path.cwd() / "job_runs.db"


MIGRATIONS_DIR = Path(__file__).parent / "migrations"

# how long until a 'running' record is considered stale (the process likely died)
STALE_RUNNING_HOURS = 6

Action = Literal["proceed", "skip", "recover"]


@dataclass(frozen=True)
class JobRunRow:
    id: int
    job_name: str
    scheduled_for: str
    input_hash: str
    trigger_type: str
    status: str                   # running|success|failed|skipped
    envelope_status: str | None   # ok|warn|fail|None
    started_at: str
    finished_at: str | None
    side_effect_hash: str | None
    error_code: str | None
    retryable: int | None
    envelope_json: str | None
    created_at: str

    def envelope(self) -> ValidationEnvelope | None:
        if not self.envelope_json:
            return None
        return ValidationEnvelope.from_json(self.envelope_json)


def _now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


class JobRunsDB:
    def __init__(self, db_path: str | Path | None = None):
        self.db_path = Path(db_path) if db_path else _default_db_path()

    # ---------- init / migrations ----------

    def init(self) -> "JobRunsDB":
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._conn() as con:
            for sql_file in sorted(MIGRATIONS_DIR.glob("*.sql")):
                con.executescript(sql_file.read_text(encoding="utf-8"))
        return self

    def _conn(self) -> sqlite3.Connection:
        con = sqlite3.connect(self.db_path, timeout=10, isolation_level=None)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA foreign_keys=ON")
        return con

    # ---------- queries ----------

    def find_existing(self, *, job_name: str, scheduled_for: str,
                      input_hash: str) -> JobRunRow | None:
        with self._conn() as con:
            row = con.execute(
                """
                SELECT * FROM job_runs
                 WHERE job_name = ? AND scheduled_for = ? AND input_hash = ?
                 ORDER BY id DESC LIMIT 1
                """,
                (job_name, scheduled_for, input_hash),
            ).fetchone()
            return JobRunRow(**dict(row)) if row else None

    def list_recent(self, *, job_name: str | None = None,
                    status: str | None = None,
                    limit: int = 50) -> list[JobRunRow]:
        q = "SELECT * FROM job_runs WHERE 1=1"
        params: list[Any] = []
        if job_name:
            q += " AND job_name = ?"
            params.append(job_name)
        if status:
            q += " AND status = ?"
            params.append(status)
        q += " ORDER BY id DESC LIMIT ?"
        params.append(limit)
        with self._conn() as con:
            rows = con.execute(q, params).fetchall()
            return [JobRunRow(**dict(r)) for r in rows]

    def get(self, run_id: int) -> JobRunRow | None:
        with self._conn() as con:
            row = con.execute("SELECT * FROM job_runs WHERE id = ?", (run_id,)).fetchone()
            return JobRunRow(**dict(row)) if row else None

    # ---------- queries used by the digest ----------

    def runs_since(self, hours: int) -> list[JobRunRow]:
        cutoff = (datetime.now(timezone.utc) - timedelta(hours=hours)).replace(microsecond=0).isoformat()
        with self._conn() as con:
            rows = con.execute(
                "SELECT * FROM job_runs WHERE started_at >= ? ORDER BY id ASC",
                (cutoff,),
            ).fetchall()
            return [JobRunRow(**dict(r)) for r in rows]

    def all_error_codes_before(self, cutoff_iso: str) -> set[str]:
        with self._conn() as con:
            rows = con.execute(
                "SELECT DISTINCT error_code FROM job_runs WHERE error_code IS NOT NULL AND started_at < ?",
                (cutoff_iso,),
            ).fetchall()
            return {r["error_code"] for r in rows if r["error_code"]}

    def known_jobs(self) -> list[str]:
        with self._conn() as con:
            rows = con.execute("SELECT DISTINCT job_name FROM job_runs ORDER BY job_name").fetchall()
            return [r["job_name"] for r in rows]

    def last_success_per_job(self) -> dict[str, str]:
        with self._conn() as con:
            rows = con.execute(
                "SELECT job_name, MAX(started_at) AS last_success "
                "FROM job_runs WHERE status = 'success' GROUP BY job_name"
            ).fetchall()
            return {r["job_name"]: r["last_success"] for r in rows}

    # ---------- decision ----------

    def resolve_action(self, *, job_name: str, scheduled_for: str,
                       input_hash: str, trigger_type: str,
                       stale_after_hours: int = STALE_RUNNING_HOURS
                       ) -> tuple[Action, JobRunRow | None]:
        """
        Decide what to do given an execution attempt.

        Rules:
        - no existing run            -> proceed
        - existing 'success'         -> skip (idempotent)
        - existing 'skipped'         -> skip
        - 'running' < stale_hours    -> skip (someone else is working)
        - 'running' >= stale_hours   -> recover (lock expired)
        - 'failed' retryable         -> proceed
        - 'failed' non-retryable     -> skip (don't loop on guaranteed failure)
        - trigger_type='retry' forces proceed (except on 'running')
        """
        existing = self.find_existing(
            job_name=job_name,
            scheduled_for=scheduled_for,
            input_hash=input_hash,
        )
        if not existing:
            return "proceed", None

        if trigger_type == "retry" and existing.status != "running":
            return "proceed", existing

        if existing.status == "success":
            return "skip", existing
        if existing.status == "skipped":
            return "skip", existing

        if existing.status == "running":
            started = datetime.fromisoformat(existing.started_at.replace("Z", "+00:00"))
            if started.tzinfo is None:
                started = started.replace(tzinfo=timezone.utc)
            age = datetime.now(timezone.utc) - started
            if age < timedelta(hours=stale_after_hours):
                return "skip", existing
            return "recover", existing

        # existing.status == 'failed'
        if existing.retryable == 1:
            return "proceed", existing
        return "skip", existing

    # ---------- mutations ----------

    def start_run(self, *, job_name: str, scheduled_for: str,
                  input_hash: str, trigger_type: str) -> int:
        now = _now_iso()
        with self._conn() as con:
            con.execute(
                "DELETE FROM job_runs WHERE job_name=? AND scheduled_for=? AND input_hash=?",
                (job_name, scheduled_for, input_hash),
            )
            cur = con.execute(
                """
                INSERT INTO job_runs
                    (job_name, scheduled_for, input_hash, trigger_type, status,
                     started_at, created_at)
                VALUES (?, ?, ?, ?, 'running', ?, ?)
                """,
                (job_name, scheduled_for, input_hash, trigger_type, now, now),
            )
            return int(cur.lastrowid)

    def finish_run(self, run_id: int, *, envelope: ValidationEnvelope,
                   force_status: str | None = None) -> None:
        """
        Close a run by storing the envelope JSON and the derived job status.
        envelope.status -> job status:
          ok   -> success
          warn -> success (warn = job completed with caveats)
          fail -> failed
        """
        side_hash = compute_side_effect_hash(envelope.side_effects)
        err_code = envelope.primary_error_code()
        retryable = 1 if envelope.is_retryable() else 0

        if force_status:
            job_status = force_status
        elif envelope.status == "fail":
            job_status = "failed"
        else:
            job_status = "success"

        with self._conn() as con:
            con.execute(
                """
                UPDATE job_runs
                   SET status           = ?,
                       envelope_status  = ?,
                       envelope_json    = ?,
                       side_effect_hash = ?,
                       error_code       = ?,
                       retryable        = ?,
                       finished_at      = ?
                 WHERE id = ?
                """,
                (
                    job_status,
                    envelope.status,
                    envelope.to_json(),
                    side_hash,
                    err_code,
                    retryable,
                    _now_iso(),
                    run_id,
                ),
            )

    def mark_skipped(self, *, job_name: str, scheduled_for: str,
                     input_hash: str, trigger_type: str, reason: str) -> int:
        now = _now_iso()
        with self._conn() as con:
            cur = con.execute(
                """
                INSERT INTO job_runs
                    (job_name, scheduled_for, input_hash, trigger_type, status,
                     started_at, finished_at, error_code, created_at)
                VALUES (?, ?, ?, ?, 'skipped', ?, ?, ?, ?)
                ON CONFLICT(job_name, scheduled_for, input_hash) DO UPDATE SET
                    trigger_type = excluded.trigger_type,
                    error_code = excluded.error_code,
                    finished_at = excluded.finished_at
                """,
                (job_name, scheduled_for, input_hash, trigger_type, now, now, reason, now),
            )
            return int(cur.lastrowid or 0)

    def reset(self) -> None:
        """Drop every job_run row (keep schema). Use with care."""
        with self._conn() as con:
            con.execute("DELETE FROM job_runs")
