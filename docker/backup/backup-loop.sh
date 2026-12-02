#!/usr/bin/env bash
# Container entrypoint: runs backup-run.sh once a day at BACKUP_HOUR_UTC, and once on start
# unless BACKUP_RUN_ON_START=false. A failed run is logged and retried at the next slot;
# backup-healthcheck.sh turns the container unhealthy meanwhile.
set -uo pipefail

# shellcheck source=backup-common.sh
source /usr/local/bin/backup-common.sh

BACKUP_HOUR_UTC="${BACKUP_HOUR_UTC:-2}"

touch "$BACKUP_MARKER_STARTED"
rm -f "$BACKUP_MARKER_SUCCESS" "$BACKUP_MARKER_FAILURE"

run_once() {
  if /usr/local/bin/backup-run.sh; then
    touch "$BACKUP_MARKER_SUCCESS"
  else
    touch "$BACKUP_MARKER_FAILURE"
  fi
}

seconds_until_next_slot() {
  local now next
  now="$(date -u +%s)"
  next="$(date -u -d "today ${BACKUP_HOUR_UTC}:00" +%s)"
  if [ "$next" -le "$now" ]; then
    next="$(date -u -d "tomorrow ${BACKUP_HOUR_UTC}:00" +%s)"
  fi
  echo $((next - now))
}

trap 'log info backup_loop_stopped ""; exit 0' TERM INT

log info backup_loop_started "daily at ${BACKUP_HOUR_UTC}:00 UTC, retention ${BACKUP_RETENTION_DAYS} days"

if [ "${BACKUP_RUN_ON_START:-true}" = "true" ]; then
  run_once
fi

while true; do
  wait_seconds="$(seconds_until_next_slot)"
  # sleep in the background so the TERM trap fires at once on a redeploy.
  sleep "$wait_seconds" &
  wait $!
  run_once
done
