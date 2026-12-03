#!/usr/bin/env bash
# Lists backups and restores one. Run inside the backup container (Coolify terminal):
#
#   restore.sh list
#   RESTORE_MONGODB_URI='mongodb://...' restore.sh latest
#   RESTORE_MONGODB_URI='mongodb://...' RESTORE_DATABASE=nft_restore_test restore.sh <archive-name>
#
# The target is never taken from MONGODB_URI: a restore always names its target explicitly,
# so a test restore cannot overwrite production by accident. RESTORE_DATABASE (default: the
# source database name) restores under another name, which is how a restore test runs next
# to production on the same server. RESTORE_DROP=true drops each collection before restoring
# it; without it, documents whose _id already exists are kept and reported as errors.
set -euo pipefail

# shellcheck source=backup-common.sh
source /usr/local/bin/backup-common.sh

configure_backup_remote

command="${1:-}"

list_archives() {
  rclone lsf --files-only "$BACKUP_MONGO_DIR" | grep '\.archive\.gz$' | sort
}

case "$command" in
  list)
    list_archives
    exit 0
    ;;
  "")
    echo "usage: restore.sh list | latest | <archive-name>" >&2
    exit 2
    ;;
  latest)
    archive_name="$(list_archives | tail -n 1)"
    if [ -z "$archive_name" ]; then
      echo "no backups found under $BACKUP_MONGO_DIR" >&2
      exit 1
    fi
    ;;
  *)
    archive_name="$command"
    ;;
esac

require_env RESTORE_MONGODB_URI

source_database="${RESTORE_SOURCE_DATABASE:-$MONGODB_DATABASE}"
target_database="${RESTORE_DATABASE:-$source_database}"

restore_args=(
  --uri="$RESTORE_MONGODB_URI"
  --archive
  --gzip
  --nsInclude="${source_database}.*"
  --nsFrom="${source_database}.*"
  --nsTo="${target_database}.*"
)

auth_arg="$(mongo_auth_args "$RESTORE_MONGODB_URI")"
if [ -n "$auth_arg" ]; then
  restore_args+=("$auth_arg")
fi

if [ "${RESTORE_DROP:-false}" = "true" ]; then
  restore_args+=(--drop)
fi

log info restore_started "$archive_name -> $target_database"
rclone cat "${BACKUP_MONGO_DIR}/${archive_name}" | mongorestore "${restore_args[@]}"
log info restore_finished "$archive_name -> $target_database"
