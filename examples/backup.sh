#!/usr/bin/env bash
# Toy backup script used by examples/crontab.example.
# Replace with your real one — cron-sentinel doesn't care what runs inside.
set -euo pipefail

OUT_DIR="${BACKUP_DIR:-/tmp/backups}"
mkdir -p "$OUT_DIR"

ts="$(date -u +%Y%m%dT%H%M%SZ)"
out="$OUT_DIR/db-$ts.sql.gz"

# pg_dump | gzip > "$out"
echo "fake backup" | gzip > "$out"

echo "wrote $out"
