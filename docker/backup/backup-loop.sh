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

# Optional: report each run to an external heartbeat monitor (Better Stack, Healthchecks.io).
# Success pings the URL, a failure pings URL/fail, and a missing ping raises the monitor's own
# alarm, so a stopped container is noticed too. A failed ping never fails the backup.
ping_heartbeat() {
  local url="${BACKUP_HEARTBEAT_URL:-}"
  [ -n "$url" ] || return 0
  [ "$1" = "fail" ] && url="${url%/}/fail"
  if ! curl -fsS -m 10 --retry 3 -o /dev/null "$url" 2>/dev/null; then
    log warn backup_heartbeat_failed "could not reach the heartbeat URL"
  fi
}

run_once() {
  if /usr/local/bin/backup-run.sh; then
    touch "$BACKUP_MARKER_SUCCESS"
    ping_heartbeat ok
  else
    touch "$BACKUP_MARKER_FAILURE"
    ping_heartbeat fail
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
