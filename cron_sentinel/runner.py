#!/usr/bin/env python3
"""
cron_sentinel.runner — generic guardrail wrapper for cron jobs.

What it does:
- Computes a temporal bucket (day/hour/week/month/once) in a chosen timezone.
- Builds an input_hash from (job_name, cmd, bucket).
- Looks up job_runs: if a success exists for the same identity -> skip.
- If another run is 'running' and not stale -> exit 2 (lock held).
- Otherwise: subprocess.run the command, capture stdout/stderr/rc/elapsed,
  produce an envelope, persist to job_runs.

Exit codes:
  0  success or skip
  1  fail
  2  lock held (a run is already in progress)

Usage:
    python -m cron_sentinel.runner --job backup-db --bucket day \\
        --cmd "/usr/bin/bash /opt/scripts/backup.sh" --summary

In crontab, replace:
    0 5 * * * /opt/scripts/backup.sh >> /var/log/backup.log 2>&1
with:
    0 5 * * * /usr/bin/python3 -m cron_sentinel.runner \\
        --job backup-db --bucket day \\
        --cmd "/opt/scripts/backup.sh" >> /var/log/backup.log 2>&1
"""
from __future__ import annotations

import argparse
import hashlib
import os
import re
import shlex
import subprocess
import sys
import time
from datetime import datetime, timezone
from typing import Literal
from zoneinfo import ZoneInfo

from .envelope import (
    SCHEMA_VERSION,
    ValidationEnvelope,
    ValidationError,
)
from .hashing import compute_input_hash
from .job_runs import JobRunsDB

DEFAULT_TZ = os.environ.get("CRON_SENTINEL_TZ", "UTC")
BucketStrategy = Literal["day", "hour", "week", "month", "once"]

JOB_NAME_RE = re.compile(r"^[a-zA-Z0-9._-]{1,64}$")
STDOUT_TAIL_BYTES = 4000
STDERR_TAIL_BYTES = 4000


def compute_bucket(strategy: BucketStrategy, *,
                   tz_name: str = DEFAULT_TZ,
                   now: datetime | None = None) -> str:
    tz = ZoneInfo(tz_name)
    now = (now or datetime.now(timezone.utc)).astimezone(tz)
    if strategy == "day":
        return now.date().isoformat()
    if strategy == "hour":
        return now.strftime("%Y-%m-%dT%H")
    if strategy == "week":
        iso_year, iso_week, _ = now.isocalendar()
        return f"{iso_year}-W{iso_week:02d}"
    if strategy == "month":
        return now.strftime("%Y-%m")
    if strategy == "once":
        return now.strftime("%Y-%m-%dT%H:%M")
    raise ValueError(f"unknown bucket strategy: {strategy}")


def _tail(text: str | None, max_bytes: int) -> str:
    if not text:
        return ""
    b = text.encode("utf-8", errors="replace")
    if len(b) <= max_bytes:
        return b.decode("utf-8", errors="replace")
    return "...[TRUNCATED]...\n" + b[-max_bytes:].decode("utf-8", errors="replace")


def cmd_sha(cmd: str) -> str:
    return hashlib.sha256(cmd.encode("utf-8")).hexdigest()[:16]


def run(*, job_name: str, cmd: str, bucket_strategy: BucketStrategy,
        trigger_type: str, timeout_s: int | None,
        stale_hours: int, env_extra: dict[str, str] | None = None,
        tz_name: str = DEFAULT_TZ,
        dry_run: bool = False,
        db: JobRunsDB | None = None) -> tuple[ValidationEnvelope, str, int]:
    """Returns (envelope, action, exit_code)."""
    if not JOB_NAME_RE.match(job_name):
        env = ValidationEnvelope(
            schema_version=SCHEMA_VERSION, status="fail",
            data={"job_name": job_name, "reason": "invalid_name"},
            errors=[ValidationError(
                code="INVALID_JOB_NAME", severity="error", retryable=False,
                message="job_name must match [a-zA-Z0-9._-]{1,64}",
            )], produced_by="cron_sentinel.runner",
        )
        return env, "proceed", 1

    db = db or JobRunsDB().init()
    bucket = compute_bucket(bucket_strategy, tz_name=tz_name)
    cmd_hash = cmd_sha(cmd)

    cinput = {
        "job_name": job_name,
        "cmd_sha": cmd_hash,
        "bucket": bucket,
        "bucket_strategy": bucket_strategy,
    }
    input_hash = compute_input_hash(cinput)

    action, existing = db.resolve_action(
        job_name=job_name, scheduled_for=bucket,
        input_hash=input_hash, trigger_type=trigger_type,
        stale_after_hours=stale_hours,
    )

    if action == "skip" and existing:
        env = ValidationEnvelope(
            schema_version=SCHEMA_VERSION,
            status="ok" if existing.envelope_status != "fail" else "fail",  # type: ignore[arg-type]
            data={
                "job_name": job_name, "cmd": cmd, "bucket": bucket,
                "skipped": True,
                "reason": f"previous_{existing.status}",
                "previous_run_id": existing.id,
                "previous_envelope_status": existing.envelope_status,
                "previous_started_at": existing.started_at,
            },
            produced_by="cron_sentinel.runner",
        )
        exit_code = 2 if existing.status == "running" else 0
        return env, action, exit_code

    if dry_run:
        env = ValidationEnvelope(
            schema_version=SCHEMA_VERSION, status="ok",
            data={
                "job_name": job_name, "cmd": cmd, "cmd_sha": cmd_hash,
                "bucket": bucket, "bucket_strategy": bucket_strategy,
                "dry_run": True,
                "would_proceed": True,
                "input_hash_preview": input_hash[:16],
            },
            produced_by="cron_sentinel.runner",
        )
        return env, action, 0

    run_id = db.start_run(
        job_name=job_name, scheduled_for=bucket,
        input_hash=input_hash, trigger_type=trigger_type,
    )

    started = time.time()
    env_full = dict(os.environ)
    if env_extra:
        env_full.update(env_extra)

    try:
        proc = subprocess.run(
            shlex.split(cmd), capture_output=True, text=True,
            timeout=timeout_s, env=env_full,
        )
        rc = proc.returncode
        stdout = proc.stdout
        stderr = proc.stderr
        timed_out = False
    except subprocess.TimeoutExpired as e:
        rc = 124
        stdout = e.stdout or ""
        stderr = (e.stderr or "") + f"\n[cron-sentinel] Timed out after {timeout_s}s"
        timed_out = True
    except FileNotFoundError as e:
        rc = 127
        stdout = ""
        stderr = f"[cron-sentinel] Command not found: {e}"
        timed_out = False
    except Exception as e:  # noqa: BLE001
        rc = 1
        stdout = ""
        stderr = f"[cron-sentinel] Subprocess error: {type(e).__name__}: {e}"
        timed_out = False

    elapsed = round(time.time() - started, 2)

    errors: list[ValidationError] = []
    if rc == 0:
        status = "ok"
    elif timed_out:
        errors.append(ValidationError(
            code="JOB_TIMEOUT", severity="error", retryable=True,
            message=f"Timed out after {timeout_s}s, rc=124",
            details={"elapsed_s": elapsed},
        ))
        status = "fail"
    elif rc == 127:
        errors.append(ValidationError(
            code="JOB_NOT_FOUND", severity="error", retryable=False,
            message=stderr.strip()[:300],
        ))
        status = "fail"
    else:
        errors.append(ValidationError(
            code="JOB_NONZERO_EXIT", severity="error", retryable=True,
            message=f"Exit code {rc}",
            details={
                "rc": rc,
                "stderr_tail": _tail(stderr, 300),
            },
        ))
        status = "fail"

    env = ValidationEnvelope(
        schema_version=SCHEMA_VERSION, status=status,  # type: ignore[arg-type]
        data={
            "job_name": job_name,
            "cmd": cmd,
            "cmd_sha": cmd_hash,
            "bucket": bucket,
            "bucket_strategy": bucket_strategy,
            "rc": rc,
            "elapsed_s": elapsed,
            "timed_out": timed_out,
            "stdout_tail": _tail(stdout, STDOUT_TAIL_BYTES),
            "stderr_tail": _tail(stderr, STDERR_TAIL_BYTES),
        },
        errors=errors,
        produced_by="cron_sentinel.runner",
    )
    db.finish_run(run_id, envelope=env)

    exit_code = 0 if status == "ok" else 1
    return env, action, exit_code


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="cron_sentinel.runner", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--job", required=True, help="logical job name (used as job_name)")
    p.add_argument("--cmd", required=True, help="command to run (shell-split)")
    p.add_argument("--bucket", default="day",
                   choices=["day", "hour", "week", "month", "once"])
    p.add_argument("--trigger", default="cron",
                   choices=["cron", "manual", "chain", "retry"])
    p.add_argument("--timeout", type=int, default=3600,
                   help="subprocess timeout in seconds (default 1h)")
    p.add_argument("--stale-hours", type=int, default=6,
                   help="after how many hours a 'running' record is considered dead")
    p.add_argument("--tz", default=DEFAULT_TZ,
                   help="timezone name for bucket computation (default: $CRON_SENTINEL_TZ or UTC)")
    p.add_argument("--summary", action="store_true",
                   help="print a human-readable summary instead of full JSON")
    p.add_argument("--dry-run", action="store_true",
                   help="validate input + resolve_action WITHOUT running the command")
    args = p.parse_args(argv)

    env, action, exit_code = run(
        job_name=args.job, cmd=args.cmd,
        bucket_strategy=args.bucket, trigger_type=args.trigger,
        timeout_s=args.timeout, stale_hours=args.stale_hours,
        tz_name=args.tz, dry_run=args.dry_run,
    )

    if args.summary:
        data = env.data if isinstance(env.data, dict) else {}
        print(f"job          : {args.job}")
        print(f"bucket       : {data.get('bucket')} ({data.get('bucket_strategy') or args.bucket})")
        print(f"action       : {action}")
        print(f"status       : {env.status}")
        if data.get("skipped"):
            print(f"SKIPPED      : reason={data.get('reason')} prev_run={data.get('previous_run_id')}")
        else:
            print(f"rc           : {data.get('rc')}   elapsed: {data.get('elapsed_s')}s   timeout={data.get('timed_out')}")
        if env.errors:
            print(f"errors       : {len(env.errors)}")
            for e in env.errors[:3]:
                print(f"  [{e.severity}/{e.code}] {e.message[:200]}")
        if data.get("stdout_tail"):
            tail = data["stdout_tail"][-400:]
            if tail.strip():
                print("stdout_tail  :")
                for line in tail.splitlines()[-6:]:
                    print(f"  | {line}")
        if data.get("stderr_tail"):
            tail = data["stderr_tail"][-400:]
            if tail.strip():
                print("stderr_tail  :")
                for line in tail.splitlines()[-6:]:
                    print(f"  ! {line}")
    else:
        print(env.to_json())

    return exit_code


if __name__ == "__main__":
    sys.exit(main())
