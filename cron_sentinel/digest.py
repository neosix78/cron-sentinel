#!/usr/bin/env python3
"""
cron_sentinel.digest — read job_runs and surface meaningful patterns.

This closes the loop on the validator layer: not just structured errors,
but aggregation + alerts when something is getting worse.

Patterns detected:
  RECURRING_ERROR     same (job_name, error_code) for >= N consecutive runs
                      without a 'success' in between. Severity: critical.
  NEVER_SUCCEEDED     job present in window, zero successful runs. Critical.
  STALE_SUCCESS       job has a history but its last success was > X days ago. Warn.
  NEW_ERROR_CODE      error_code seen for the first time in the window. Info.
  WARN_SPIKE          job with envelope_status='warn' on > X% of runs. Info.
  ELEVATED_FAIL_RATE  job with fail_rate > threshold in the window. Warn.

Outputs:
- stdout: plain-text report (great for cron logs)
- optional: POST the report to a webhook URL (Slack-compatible, Discord, custom)

The digest registers itself in job_runs (job_name='cron-sentinel-digest').

Usage:
    python -m cron_sentinel.digest --hours 24
    python -m cron_sentinel.digest --hours 24 --webhook https://hooks.slack.com/...
    python -m cron_sentinel.digest --hours 168            # last 7 days
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Literal

from .envelope import (
    SCHEMA_VERSION,
    SideEffect,
    ValidationEnvelope,
    ValidationError,
)
from .hashing import canonical_date, compute_input_hash
from .job_runs import JobRunRow, JobRunsDB

JOB_NAME = "cron-sentinel-digest"

RECURRING_MIN_COUNT = 3
STALE_SUCCESS_DAYS = 3            # default; bucket-aware override below
WARN_SPIKE_RATIO = 0.5
FAIL_RATE_THRESHOLD = 0.5

# STALE_SUCCESS threshold calibrated per bucket strategy.
# A weekly job isn't stale at 3 days — it is around 2 weeks.
# A 'once' job has no recurring expectation, so it is excluded from STALE checks.
STALE_SUCCESS_DAYS_BY_BUCKET = {
    "hour": 1,
    "day": 3,
    "week": 14,
    "month": 45,
    # "once": skip
}

Severity = Literal["info", "warn", "critical"]


@dataclass
class Finding:
    code: str
    severity: Severity
    job_name: str
    message: str
    details: dict


# ---------- aggregation ----------

def _group_by_job(runs: list[JobRunRow]) -> dict[str, list[JobRunRow]]:
    d: dict[str, list[JobRunRow]] = defaultdict(list)
    for r in runs:
        d[r.job_name].append(r)
    return d


def _last_bucket_strategy(db: JobRunsDB, job_name: str) -> str | None:
    """Read bucket_strategy from the last run's envelope_json that has it.
    Returns None if no run for this job_name was produced by the runner."""
    import json as _json
    import sqlite3 as _sql
    try:
        with _sql.connect(db.db_path) as con:
            con.row_factory = _sql.Row
            rows = con.execute(
                "SELECT envelope_json FROM job_runs "
                "WHERE job_name=? AND envelope_json IS NOT NULL "
                "ORDER BY id DESC LIMIT 5",
                (job_name,),
            ).fetchall()
        for r in rows:
            try:
                env = _json.loads(r["envelope_json"])
                bs = (env.get("data") or {}).get("bucket_strategy")
                if bs:
                    return bs
            except Exception:
                continue
    except Exception:
        return None
    return None


def _consecutive_fail_streak(runs: list[JobRunRow]) -> tuple[int, str | None]:
    """From the most recent backwards, count consecutive failures with the same
    error_code (broken by any 'success'). Returns (count, error_code)."""
    count = 0
    code: str | None = None
    for r in reversed(sorted(runs, key=lambda x: x.id)):
        if r.status == "success":
            break
        if r.status == "failed" and r.error_code:
            if code is None:
                code = r.error_code
                count = 1
            elif r.error_code == code:
                count += 1
            else:
                break
        else:
            continue
    return count, code


# ---------- detection ----------

def detect(db: JobRunsDB, hours: int) -> list[Finding]:
    runs = db.runs_since(hours)
    findings: list[Finding] = []
    # NOTE: do not early-return on empty `runs` — STALE_SUCCESS is precisely
    # the pattern that fires when no run happened in the window.
    by_job = _group_by_job(runs)
    window_start = (datetime.now(timezone.utc) - timedelta(hours=hours)).replace(microsecond=0).isoformat()
    historic_codes = db.all_error_codes_before(window_start)
    last_success = db.last_success_per_job()

    for job_name, job_runs in by_job.items():
        total = len(job_runs)
        successes = [r for r in job_runs if r.status == "success"]
        fails = [r for r in job_runs if r.status == "failed"]
        warns = [r for r in job_runs if r.envelope_status == "warn"]

        streak, streak_code = _consecutive_fail_streak(job_runs)
        if streak >= RECURRING_MIN_COUNT and streak_code:
            findings.append(Finding(
                code="RECURRING_ERROR", severity="critical",
                job_name=job_name,
                message=f"{streak} consecutive failures with error_code={streak_code}",
                details={"streak": streak, "error_code": streak_code, "total_in_window": total},
            ))

        if total > 0 and not successes and fails:
            if not any(f.code == "RECURRING_ERROR" and f.job_name == job_name for f in findings):
                findings.append(Finding(
                    code="NEVER_SUCCEEDED", severity="critical",
                    job_name=job_name,
                    message=f"No successes in window: {len(fails)} failures across {total} runs",
                    details={
                        "fails": len(fails), "total": total,
                        "error_codes": sorted({r.error_code for r in fails if r.error_code}),
                    },
                ))

        if total >= 3:
            fail_rate = len(fails) / total
            if fail_rate >= FAIL_RATE_THRESHOLD and successes:
                findings.append(Finding(
                    code="ELEVATED_FAIL_RATE", severity="warn",
                    job_name=job_name,
                    message=f"fail rate {int(fail_rate*100)}% ({len(fails)}/{total})",
                    details={"fail_rate": round(fail_rate, 2), "fails": len(fails), "total": total},
                ))

        if total >= 3 and len(warns) / total >= WARN_SPIKE_RATIO:
            findings.append(Finding(
                code="WARN_SPIKE", severity="info",
                job_name=job_name,
                message=f"{len(warns)}/{total} runs in 'warn' (threshold {int(WARN_SPIKE_RATIO*100)}%)",
                details={"warn_count": len(warns), "total": total,
                         "sample_codes": sorted({r.error_code for r in warns if r.error_code})[:5]},
            ))

        job_codes_in_window = {r.error_code for r in job_runs if r.error_code}
        new_codes = job_codes_in_window - historic_codes
        for nc in sorted(new_codes):
            findings.append(Finding(
                code="NEW_ERROR_CODE", severity="info",
                job_name=job_name,
                message=f"first time seeing error_code: {nc}",
                details={"error_code": nc},
            ))

    now = datetime.now(timezone.utc)
    for job_name, ls_iso in last_success.items():
        if job_name in by_job:
            continue

        bucket_strategy = _last_bucket_strategy(db, job_name)
        if bucket_strategy == "once":
            continue  # one-shot/manual jobs have no recurrence to be stale against
        threshold = STALE_SUCCESS_DAYS_BY_BUCKET.get(bucket_strategy, STALE_SUCCESS_DAYS)

        try:
            ls = datetime.fromisoformat(ls_iso.replace("Z", "+00:00"))
            if ls.tzinfo is None:
                ls = ls.replace(tzinfo=timezone.utc)
            age_days = (now - ls).days
            if age_days >= threshold:
                findings.append(Finding(
                    code="STALE_SUCCESS", severity="warn",
                    job_name=job_name,
                    message=f"last success {age_days}d ago — job is silent or always failing",
                    details={
                        "age_days": age_days, "last_success": ls_iso,
                        "bucket_strategy": bucket_strategy or "unknown",
                        "threshold_days": threshold,
                    },
                ))
        except Exception:
            pass

    sev_order = {"critical": 0, "warn": 1, "info": 2}
    findings.sort(key=lambda f: (sev_order.get(f.severity, 3), f.job_name, f.code))
    return findings


# ---------- report ----------

SEV_TAG = {"critical": "[CRIT]", "warn": "[WARN]", "info": "[INFO]"}


def summarize_run_stats(runs: list[JobRunRow]) -> dict:
    total = len(runs)
    by_status: dict[str, int] = defaultdict(int)
    by_job: dict[str, int] = defaultdict(int)
    for r in runs:
        by_status[r.status] += 1
        by_job[r.job_name] += 1
    return {
        "total": total,
        "by_status": dict(by_status),
        "unique_jobs": len(by_job),
        "top_jobs": sorted(by_job.items(), key=lambda x: -x[1])[:5],
    }


def build_text_report(findings: list[Finding], stats: dict, hours: int) -> str:
    lines: list[str] = []
    lines.append(f"=== cron-sentinel digest — last {hours}h ===")
    lines.append(f"Total runs: {stats['total']}  |  Distinct jobs: {stats['unique_jobs']}")
    bs = stats["by_status"]
    lines.append(
        f"  success: {bs.get('success', 0)}  "
        f"failed: {bs.get('failed', 0)}  "
        f"skipped: {bs.get('skipped', 0)}  "
        f"running: {bs.get('running', 0)}"
    )
    if stats["top_jobs"]:
        tj = "  ".join(f"{j}:{n}" for j, n in stats["top_jobs"])
        lines.append(f"Top jobs (by run count): {tj}")
    lines.append("")

    if not findings:
        lines.append("No significant patterns detected. System looks stable.")
        return "\n".join(lines)

    sev_counts: dict[str, int] = defaultdict(int)
    for f in findings:
        sev_counts[f.severity] += 1
    tot = (
        f"{sev_counts.get('critical',0)} critical | "
        f"{sev_counts.get('warn',0)} warn | "
        f"{sev_counts.get('info',0)} info"
    )
    lines.append(f"Patterns detected: {tot}")
    lines.append("")

    for f in findings:
        tag = SEV_TAG.get(f.severity, "")
        lines.append(f"{tag} {f.code}  {f.job_name}")
        lines.append(f"    {f.message}")
        if f.details:
            detail_parts = []
            for k, v in list(f.details.items())[:4]:
                if isinstance(v, (list, tuple)):
                    v = ",".join(str(x) for x in v)[:60]
                detail_parts.append(f"{k}={v}")
            lines.append(f"    · {'  '.join(detail_parts)}")

    return "\n".join(lines)


def post_webhook(url: str, text: str, *, timeout: int = 30) -> tuple[bool, str]:
    """POST {"text": "..."} to a webhook (Slack-compatible, Discord, etc.)."""
    payload = json.dumps({"text": text}).encode("utf-8")
    req = urllib.request.Request(
        url, data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            if 200 <= resp.status < 300:
                return True, f"HTTP {resp.status}"
            return False, f"HTTP {resp.status}: {body[:300]}"
    except urllib.error.HTTPError as e:
        return False, f"HTTP {e.code}: {e.reason}"
    except Exception as e:  # noqa: BLE001
        return False, f"{type(e).__name__}: {e}"


# ---------- entry point ----------

def run(*, hours: int, webhook_url: str | None,
        trigger_type: str = "manual",
        db: JobRunsDB | None = None) -> tuple[ValidationEnvelope, str]:
    db = db or JobRunsDB().init()
    started = time.time()

    bucket = canonical_date(datetime.now(timezone.utc))
    cinput = {"op": "digest", "hours": hours, "bucket": bucket,
              "webhook": bool(webhook_url)}
    input_hash = compute_input_hash(cinput)

    action, existing = db.resolve_action(
        job_name=JOB_NAME, scheduled_for=bucket,
        input_hash=input_hash, trigger_type=trigger_type,
    )
    if action == "skip" and existing and existing.envelope_json:
        return existing.envelope(), "skip"  # type: ignore[return-value]

    run_id = db.start_run(
        job_name=JOB_NAME, scheduled_for=bucket,
        input_hash=input_hash, trigger_type=trigger_type,
    )

    runs = db.runs_since(hours)
    findings = detect(db, hours)
    stats = summarize_run_stats(runs)
    report = build_text_report(findings, stats, hours)

    errs: list[ValidationError] = []
    for f in findings:
        sev = "error" if f.severity == "critical" else "warn"
        errs.append(ValidationError(
            code=f.code, severity=sev, retryable=False,  # type: ignore[arg-type]
            message=f.message, details={**f.details, "job_name": f.job_name},
        ))
    status = "ok"
    if any(e.severity in ("error", "warn") for e in errs):
        status = "warn"

    side_effects: list[SideEffect] = []
    webhook_result = None
    if webhook_url:
        ok, info = post_webhook(webhook_url, report)
        webhook_result = {"ok": ok, "info": info}
        side_effects.append(SideEffect(
            type="webhook", operation="post",
            target=webhook_url[:120],
            payload_signature={"text_len": len(report), "findings": len(findings)},
            idempotency_key=input_hash[:32],
        ))

    env = ValidationEnvelope(
        schema_version=SCHEMA_VERSION, status=status,  # type: ignore[arg-type]
        data={
            "op": "digest",
            "hours": hours,
            "stats": stats,
            "findings_count": len(findings),
            "findings": [
                {"code": f.code, "severity": f.severity,
                 "job_name": f.job_name, "message": f.message,
                 "details": f.details}
                for f in findings
            ],
            "report": report,
            "webhook": webhook_result,
            "elapsed_s": round(time.time() - started, 2),
        },
        errors=errs,
        side_effects=side_effects,
        produced_by=JOB_NAME,
    )
    db.finish_run(run_id, envelope=env)
    return env, action


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="cron_sentinel.digest", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--hours", type=int, default=24,
                   help="analysis window in hours (default 24)")
    p.add_argument("--webhook", default=os.environ.get("CRON_SENTINEL_WEBHOOK"),
                   help="POST the report to this webhook URL (or $CRON_SENTINEL_WEBHOOK)")
    p.add_argument("--trigger", choices=["cron", "manual", "chain", "retry"], default="manual")
    p.add_argument("--quiet", action="store_true",
                   help="suppress stdout report (useful with --webhook)")
    args = p.parse_args(argv)

    env, action = run(hours=args.hours, webhook_url=args.webhook,
                      trigger_type=args.trigger)

    data = env.data if isinstance(env.data, dict) else {}
    if not args.quiet:
        print(data.get("report", "(no report)"))
        if args.webhook and data.get("webhook"):
            print(f"\nWebhook: {data['webhook']}")

    # The digest exits 0 even if it found problems: "the digest found issues"
    # is NOT a failure of the digest itself. Exit 1 only on a runtime fault.
    return 1 if env.status == "fail" else 0


if __name__ == "__main__":
    sys.exit(main())
