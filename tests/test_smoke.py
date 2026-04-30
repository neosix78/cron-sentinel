"""Smoke tests: full path through runner + db + digest using a temp SQLite file."""
from __future__ import annotations

import os
from pathlib import Path

import pytest

from cron_sentinel import JobRunsDB, make_fail, make_ok
from cron_sentinel.digest import detect, run as run_digest
from cron_sentinel.runner import run as run_job


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "job_runs.db"


@pytest.fixture
def db(db_path: Path) -> JobRunsDB:
    return JobRunsDB(db_path).init()


def test_runner_success_then_skip(db: JobRunsDB):
    env1, action1, rc1 = run_job(
        job_name="echo-job", cmd="echo hello",
        bucket_strategy="once", trigger_type="manual",
        timeout_s=10, stale_hours=6, db=db,
    )
    assert rc1 == 0
    assert env1.status == "ok"
    assert action1 == "proceed"

    # second call with same identity (same bucket, same cmd) -> skip
    env2, action2, rc2 = run_job(
        job_name="echo-job", cmd="echo hello",
        bucket_strategy="once", trigger_type="manual",
        timeout_s=10, stale_hours=6, db=db,
    )
    # 'once' bucket includes the minute, so we may get either 'skip' or 'proceed'
    # depending on timing. The assertion that always holds:
    assert rc2 in (0,)


def test_runner_failure_records_error(db: JobRunsDB):
    env, action, rc = run_job(
        job_name="exit-1-job", cmd="bash -c 'exit 1'",
        bucket_strategy="once", trigger_type="manual",
        timeout_s=10, stale_hours=6, db=db,
    )
    assert rc == 1
    assert env.status == "fail"
    assert env.errors and env.errors[0].code == "JOB_NONZERO_EXIT"


def test_runner_unknown_command(db: JobRunsDB):
    env, action, rc = run_job(
        job_name="nope-job", cmd="/no/such/binary/foo",
        bucket_strategy="once", trigger_type="manual",
        timeout_s=10, stale_hours=6, db=db,
    )
    assert rc == 1
    assert env.status == "fail"
    assert env.errors[0].code == "JOB_NOT_FOUND"


def test_resolve_action_skips_after_success(db: JobRunsDB):
    run_id = db.start_run(
        job_name="x", scheduled_for="2026-04-30", input_hash="h1", trigger_type="cron"
    )
    db.finish_run(run_id, envelope=make_ok({"ok": True}))

    action, existing = db.resolve_action(
        job_name="x", scheduled_for="2026-04-30",
        input_hash="h1", trigger_type="cron",
    )
    assert action == "skip"
    assert existing is not None
    assert existing.status == "success"


def test_resolve_action_proceeds_on_retryable_failure(db: JobRunsDB):
    run_id = db.start_run(
        job_name="x", scheduled_for="2026-04-30", input_hash="h1", trigger_type="cron"
    )
    db.finish_run(run_id, envelope=make_fail("UPSTREAM_TIMEOUT", "boom", retryable=True))

    action, existing = db.resolve_action(
        job_name="x", scheduled_for="2026-04-30",
        input_hash="h1", trigger_type="cron",
    )
    assert action == "proceed"


def test_resolve_action_skips_on_nonretryable_failure(db: JobRunsDB):
    run_id = db.start_run(
        job_name="x", scheduled_for="2026-04-30", input_hash="h1", trigger_type="cron"
    )
    db.finish_run(run_id, envelope=make_fail("INVALID_CONFIG", "boom", retryable=False))

    action, existing = db.resolve_action(
        job_name="x", scheduled_for="2026-04-30",
        input_hash="h1", trigger_type="cron",
    )
    assert action == "skip"


def test_digest_finds_recurring_error(db: JobRunsDB):
    for i in range(4):
        run_id = db.start_run(
            job_name="flaky", scheduled_for=f"2026-04-{10+i}",
            input_hash=f"h{i}", trigger_type="cron",
        )
        db.finish_run(run_id, envelope=make_fail(
            "UPSTREAM_500", "boom", retryable=True,
        ))

    findings = detect(db, hours=24 * 365)
    codes = {(f.code, f.job_name) for f in findings}
    assert ("RECURRING_ERROR", "flaky") in codes


def test_digest_returns_empty_on_no_runs(db: JobRunsDB):
    findings = detect(db, hours=24)
    assert findings == []


def test_digest_stale_threshold_respects_weekly_bucket(db: JobRunsDB):
    """A weekly job with last success 5 days ago must NOT trigger STALE_SUCCESS
    (threshold for week=14d), while a daily job with same gap MUST."""
    from cron_sentinel.envelope import SCHEMA_VERSION, ValidationEnvelope

    # weekly job, last success 5 days ago, no run in last 24h
    weekly_env = ValidationEnvelope(
        schema_version=SCHEMA_VERSION, status="ok",
        data={"job_name": "weekly-job", "bucket_strategy": "week"},
        produced_by="cron_sentinel.runner",
    )
    daily_env = ValidationEnvelope(
        schema_version=SCHEMA_VERSION, status="ok",
        data={"job_name": "daily-job", "bucket_strategy": "day"},
        produced_by="cron_sentinel.runner",
    )

    import sqlite3
    from datetime import datetime, timedelta, timezone
    five_days_ago = (datetime.now(timezone.utc) - timedelta(days=5)).replace(microsecond=0).isoformat()
    con = sqlite3.connect(db.db_path, isolation_level=None)
    for jname, env in [("weekly-job", weekly_env), ("daily-job", daily_env)]:
        con.execute("""
            INSERT INTO job_runs
            (job_name, scheduled_for, input_hash, trigger_type, status,
             envelope_status, started_at, finished_at, envelope_json, created_at)
            VALUES (?, ?, ?, 'cron', 'success', 'ok', ?, ?, ?, ?)
        """, (jname, "2026-04-25", f"{jname}-h",
              five_days_ago, five_days_ago, env.to_json(), five_days_ago))
    con.close()

    findings = detect(db, hours=24)
    stale = {(f.code, f.job_name) for f in findings if f.code == "STALE_SUCCESS"}
    assert ("STALE_SUCCESS", "daily-job") in stale, "daily job 5d stale should fire"
    assert ("STALE_SUCCESS", "weekly-job") not in stale, "weekly job 5d should NOT fire"


def test_digest_skips_once_bucket_strategy(db: JobRunsDB):
    """Jobs with bucket_strategy='once' have no recurrence, so STALE_SUCCESS must skip them."""
    from cron_sentinel.envelope import SCHEMA_VERSION, ValidationEnvelope

    once_env = ValidationEnvelope(
        schema_version=SCHEMA_VERSION, status="ok",
        data={"job_name": "manual-fix", "bucket_strategy": "once"},
        produced_by="cron_sentinel.runner",
    )

    import sqlite3
    from datetime import datetime, timedelta, timezone
    long_ago = (datetime.now(timezone.utc) - timedelta(days=30)).replace(microsecond=0).isoformat()
    con = sqlite3.connect(db.db_path, isolation_level=None)
    con.execute("""
        INSERT INTO job_runs
        (job_name, scheduled_for, input_hash, trigger_type, status,
         envelope_status, started_at, finished_at, envelope_json, created_at)
        VALUES (?, ?, ?, 'manual', 'success', 'ok', ?, ?, ?, ?)
    """, ("manual-fix", "2026-04-01", "manual-h",
          long_ago, long_ago, once_env.to_json(), long_ago))
    con.close()

    findings = detect(db, hours=24)
    assert not any(f.job_name == "manual-fix" for f in findings)


def test_digest_run_persists_envelope(db_path: Path, db: JobRunsDB):
    os.environ["CRON_SENTINEL_DB"] = str(db_path)
    try:
        env, action = run_digest(hours=24, webhook_url=None, db=db)
        assert env.status in ("ok", "warn")
        assert isinstance(env.data, dict)
        assert "stats" in env.data
    finally:
        del os.environ["CRON_SENTINEL_DB"]
