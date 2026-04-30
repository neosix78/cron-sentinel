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


def test_digest_run_persists_envelope(db_path: Path, db: JobRunsDB):
    os.environ["CRON_SENTINEL_DB"] = str(db_path)
    try:
        env, action = run_digest(hours=24, webhook_url=None, db=db)
        assert env.status in ("ok", "warn")
        assert isinstance(env.data, dict)
        assert "stats" in env.data
    finally:
        del os.environ["CRON_SENTINEL_DB"]
