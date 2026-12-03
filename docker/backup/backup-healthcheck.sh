#!/usr/bin/env bash
# Healthy while the last run succeeded and is less than 26 hours old (a day plus slack).
# Before the first run, healthy for 26 hours after start. Any failure newer than the last
# success is unhealthy at once, which makes a missing or wrong configuration visible in
# Coolify right after the deploy.
set -u

# shellcheck source=backup-common.sh
source /usr/local/bin/backup-common.sh

max_age_seconds=$((26 * 3600))

if [ -e "$BACKUP_MARKER_FAILURE" ]; then
  if [ ! -e "$BACKUP_MARKER_SUCCESS" ] || [ "$BACKUP_MARKER_FAILURE" -nt "$BACKUP_MARKER_SUCCESS" ]; then
    exit 1
  fi
fi

reference="$BACKUP_MARKER_SUCCESS"
[ -e "$reference" ] || reference="$BACKUP_MARKER_STARTED"
[ -e "$reference" ] || exit 1

age=$(( $(date +%s) - $(stat -c %Y "$reference") ))
[ "$age" -lt "$max_age_seconds" ]
