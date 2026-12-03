#!/usr/bin/env bash
# One backup run: MongoDB dump to the off-site bucket, retention, and optionally a copy of
# the media bucket. Exits non-zero on any failure and leaves no partial dump behind.
set -euo pipefail

# shellcheck source=backup-common.sh
source /usr/local/bin/backup-common.sh

configure_backup_remote

stamp="$(date -u +%Y-%m-%dT%H-%M-%SZ)"
archive_name="${MONGODB_DATABASE}-${stamp}.archive.gz"
target="${BACKUP_MONGO_DIR}/${archive_name}"

log info mongo_dump_started "$archive_name"

# Streamed straight to the bucket, so the container needs no disk for the dump. A failed
# dump would otherwise leave a truncated archive that looks like a good one.
if ! mongodump --uri="$MONGODB_URI" --db="$MONGODB_DATABASE" --archive --gzip --quiet \
  | rclone rcat "$target"; then
  rclone deletefile "$target" >/dev/null 2>&1 || true
  log error mongo_dump_failed "$archive_name"
  exit 1
fi

size_bytes="$(rclone size --json "$target" | sed -n 's/.*"bytes":\([0-9]*\).*/\1/p')"

if [ -z "$size_bytes" ] || [ "$size_bytes" -le 0 ]; then
  rclone deletefile "$target" >/dev/null 2>&1 || true
  log error mongo_dump_empty "$archive_name"
  exit 1
fi

log info mongo_dump_uploaded "$archive_name ($size_bytes bytes)"

# Retention runs only after a good upload, so a broken dump never thins out the old ones.
if [ "$BACKUP_RETENTION_DAYS" -gt 0 ]; then
  rclone delete --min-age "${BACKUP_RETENTION_DAYS}d" "$BACKUP_MONGO_DIR"
  log info mongo_retention_applied "older than ${BACKUP_RETENTION_DAYS} days removed"
fi

if [ "${MEDIA_BACKUP_ENABLED:-false}" = "true" ]; then
  configure_media_remote
  log info media_copy_started "${S3_BUCKET}"
  # copy, not sync: an object deleted or overwritten by mistake in the media bucket stays in
  # the backup. Media keys are deterministic, so unchanged objects are skipped.
  rclone copy --fast-list --transfers 8 --checkers 16 "media:${S3_BUCKET}" "$BACKUP_MEDIA_DIR"
  log info media_copy_finished "${S3_BUCKET}"
fi

log info backup_finished "$archive_name"
