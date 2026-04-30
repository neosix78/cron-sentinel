#!/usr/bin/env python3
"""
cron_sentinel.cli — inspect and manage the job_runs database.

Usage:
    python -m cron_sentinel.cli list-runs [--job NAME] [--status STATUS] [--limit N]
    python -m cron_sentinel.cli show <run_id>
    python -m cron_sentinel.cli reset --yes-i-know
"""
from __future__ import annotations

import argparse
import json
import sys

from .job_runs import JobRunsDB


def _print_row_short(r) -> None:
    print(
        f"#{r.id:>5}  {r.started_at:>19}  {r.job_name:<28}  "
        f"{r.status:<8}  env={r.envelope_status or '-':<4}  "
        f"err={(r.error_code or '-'):<24}  bucket={r.scheduled_for}"
    )


def cmd_list(args) -> int:
    db = JobRunsDB(args.db).init()
    rows = db.list_recent(job_name=args.job, status=args.status, limit=args.limit)
    if not rows:
        print("(no runs)")
        return 0
    for r in rows:
        _print_row_short(r)
    return 0


def cmd_show(args) -> int:
    db = JobRunsDB(args.db).init()
    r = db.get(args.run_id)
    if not r:
        print(f"run {args.run_id} not found", file=sys.stderr)
        return 1

    print(f"id              : {r.id}")
    print(f"job_name        : {r.job_name}")
    print(f"scheduled_for   : {r.scheduled_for}")
    print(f"input_hash      : {r.input_hash}")
    print(f"trigger_type    : {r.trigger_type}")
    print(f"status          : {r.status}")
    print(f"envelope_status : {r.envelope_status}")
    print(f"started_at      : {r.started_at}")
    print(f"finished_at     : {r.finished_at}")
    print(f"error_code      : {r.error_code}")
    print(f"retryable       : {r.retryable}")
    print(f"side_effect_hash: {r.side_effect_hash}")
    if r.envelope_json:
        print("\nenvelope:")
        try:
            print(json.dumps(json.loads(r.envelope_json), indent=2, ensure_ascii=False))
        except Exception:
            print(r.envelope_json)
    return 0


def cmd_reset(args) -> int:
    if not args.yes_i_know:
        print("refused: pass --yes-i-know to confirm dropping all rows", file=sys.stderr)
        return 1
    db = JobRunsDB(args.db).init()
    db.reset()
    print("job_runs table cleared")
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="cron_sentinel.cli")
    p.add_argument("--db", default=None,
                   help="SQLite path (default: $CRON_SENTINEL_DB or ./job_runs.db)")
    sub = p.add_subparsers(dest="cmd", required=True)

    pl = sub.add_parser("list-runs", help="list recent runs")
    pl.add_argument("--job")
    pl.add_argument("--status", choices=["running", "success", "failed", "skipped"])
    pl.add_argument("--limit", type=int, default=50)
    pl.set_defaults(func=cmd_list)

    ps = sub.add_parser("show", help="show one run in detail")
    ps.add_argument("run_id", type=int)
    ps.set_defaults(func=cmd_show)

    pr = sub.add_parser("reset", help="DROP every row in job_runs")
    pr.add_argument("--yes-i-know", action="store_true")
    pr.set_defaults(func=cmd_reset)

    args = p.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
