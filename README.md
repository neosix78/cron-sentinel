# cron-sentinel

A small guardrail layer for cron jobs. Stops silent failures, prevents duplicate runs, and gives you a daily digest of what's actually going on.

## The problem

You have 10, 20, 50 cron jobs running across one or more servers. Some of them fail in silence. Some run twice when a previous run got stuck. You only notice when a downstream report is empty or someone asks "did the backup go through last night?"

A monitoring stack like Prometheus + Alertmanager works, but it's heavy for small fleets and it doesn't natively understand "this job already ran today, skip it" or "this run is identical to one that already failed for a non-retryable reason — don't try again."

## What this does

`cron-sentinel` is a Python wrapper you put **in front of** every cron job. It's three pieces, ~600 LOC total, zero dependencies (stdlib only):

| Piece | What it does |
|---|---|
| **runner** | Wraps your existing command. Computes a temporal bucket (day/hour/week), checks if the same identity already succeeded, and either runs or skips. Captures stdout/stderr/exit code into a structured envelope. |
| **job_runs DB** | A SQLite file tracking every run: status, error code, retryable flag, full envelope JSON. WAL mode, single file, easy to back up. |
| **digest** | A separate cron that reads `job_runs` and surfaces patterns: 3 fails in a row, jobs that haven't succeeded in 3 days, never-seen-before error codes, fail-rate spikes. POSTs to a webhook (Slack, Discord, custom). |

The job code itself stays untouched. You just change the crontab line.

## Install

```bash
pip install cron-sentinel
# or for local dev:
git clone https://github.com/neosix78/cron-sentinel
cd cron-sentinel && pip install -e .
```

## 60-second example

You have a backup script that runs every night:

```cron
0 3 * * * /opt/scripts/backup.sh >> /var/log/backup.log 2>&1
```

Wrap it with `cron-sentinel`:

```cron
0 3 * * * /usr/bin/python3 -m cron_sentinel.runner \
    --job nightly-backup --bucket day \
    --cmd "/opt/scripts/backup.sh" \
    >> /var/log/backup.log 2>&1
```

Add the digest at 9am, posting to a Slack incoming webhook:

```cron
0 9 * * * /usr/bin/python3 -m cron_sentinel.digest \
    --hours 24 --webhook "$SLACK_WEBHOOK" --quiet \
    >> /var/log/cron-digest.log 2>&1
```

Inspect what's happened:

```bash
$ cron-sentinel list-runs --limit 10
#  127  2026-04-30T03:00:14  nightly-backup    success   env=ok    err=-                          bucket=2026-04-30
#  126  2026-04-29T03:00:09  nightly-backup    success   env=ok    err=-                          bucket=2026-04-29
#  125  2026-04-28T03:00:11  nightly-backup    failed    env=fail  err=JOB_NONZERO_EXIT           bucket=2026-04-28
...

$ cron-sentinel show 125
# (full envelope JSON: stderr tail, exit code, elapsed time, etc.)
```

## What you get

- **Idempotency.** The runner refuses to run the same `(job, bucket, input_hash)` twice in a success state. Re-firing the cron after a manual restart is safe.
- **Locking.** A run that's already `running` and not stale (<6h) blocks a second invocation.
- **Stale recovery.** A `running` row older than `--stale-hours` is treated as a dead lock and recoverable.
- **Retryable vs non-retryable failures.** The envelope says whether re-running could plausibly succeed. Non-retryable failures get skipped on the next cron tick instead of looping forever.
- **Structured errors.** Every job has an `error_code`, not just an exit code. The digest can reason about "the same code keeps coming up."
- **Self-contained digest.** No external monitoring stack. Reads the same SQLite the runner writes to.

## Bucket strategies

| Strategy | Bucket value | Use it for |
|---|---|---|
| `day` | `2026-04-30` | nightly reports, daily backups |
| `hour` | `2026-04-30T14` | hourly polls, replication |
| `week` | `2026-W18` | weekly summaries |
| `month` | `2026-04` | monthly invoicing, archival |
| `once` | `2026-04-30T14:23` | dedup-free firings |

Bucket is computed in your local timezone (`CRON_SENTINEL_TZ` env var or `--tz`, default UTC).

## Patterns the digest detects

| Code | Severity | Meaning |
|---|---|---|
| `RECURRING_ERROR` | critical | Same `error_code` ≥ 3 runs in a row, no success in between |
| `NEVER_SUCCEEDED` | critical | Job ran in the window, zero successes |
| `STALE_SUCCESS` | warn | Last success ≥ 3 days ago, no run in the window |
| `ELEVATED_FAIL_RATE` | warn | ≥ 50% fail rate in the window (with at least one success) |
| `WARN_SPIKE` | info | ≥ 50% of runs ended in `warn` state |
| `NEW_ERROR_CODE` | info | An `error_code` never seen before just appeared |

## Wiring your own job to produce envelopes

The runner works with any subprocess — you don't need to change the underlying command. But if your job is Python code you control, you can produce a `ValidationEnvelope` directly and store richer information (entity refs, side effects, custom error codes):

```python
from cron_sentinel import JobRunsDB, make_ok, make_fail
from cron_sentinel.hashing import compute_input_hash, canonical_date

db = JobRunsDB().init()
bucket = canonical_date("2026-04-30", granularity="day")
input_hash = compute_input_hash({"op": "sync_users", "bucket": bucket})

action, existing = db.resolve_action(
    job_name="sync-users", scheduled_for=bucket,
    input_hash=input_hash, trigger_type="cron",
)
if action == "skip":
    return

run_id = db.start_run(
    job_name="sync-users", scheduled_for=bucket,
    input_hash=input_hash, trigger_type="cron",
)
try:
    n = sync_users()
    env = make_ok({"users_synced": n}, produced_by="sync-users")
except TransientError as e:
    env = make_fail("UPSTREAM_TIMEOUT", str(e), retryable=True)
except PermanentError as e:
    env = make_fail("INVALID_CONFIG", str(e), retryable=False)
db.finish_run(run_id, envelope=env)
```

## Configuration

| Env var | Default | Meaning |
|---|---|---|
| `CRON_SENTINEL_DB` | `./job_runs.db` | SQLite path |
| `CRON_SENTINEL_TZ` | `UTC` | Timezone name (IANA) used to compute buckets |
| `CRON_SENTINEL_WEBHOOK` | — | Default webhook URL for the digest |

## Status

Alpha. The contract is stable enough to use against a real fleet of 20+ cron jobs, but the API may still shift before 1.0. Issues and PRs welcome.

## License

MIT
