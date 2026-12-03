#!/usr/bin/env bash
# Shared settings for backup-run.sh, backup-loop.sh and restore.sh. Sourced, not executed.
#
# rclone reads its remotes from RCLONE_CONFIG_<NAME>_<OPTION> variables, so no config file
# is written and no secret touches the disk:
#   backup: the off-site target (Hetzner Object Storage)
#   media:  the media bucket the app writes to (S3_* variables), only for the media copy

BACKUP_STATE_DIR="${BACKUP_STATE_DIR:-/tmp}"
BACKUP_MARKER_STARTED="$BACKUP_STATE_DIR/backup-started"
BACKUP_MARKER_SUCCESS="$BACKUP_STATE_DIR/backup-last-success"
BACKUP_MARKER_FAILURE="$BACKUP_STATE_DIR/backup-last-failure"

MONGODB_DATABASE="${MONGODB_DATABASE:-nft_data_platform}"
BACKUP_S3_PREFIX="${BACKUP_S3_PREFIX:-nft-data-platform}"
BACKUP_RETENTION_DAYS="${BACKUP_RETENTION_DAYS:-14}"

log() {
  # One JSON line per event, like the web and worker loggers.
  local level="$1" event="$2" detail="${3:-}"
  detail="${detail//\\/\\\\}"
  detail="${detail//\"/\\\"}"
  printf '{"timestamp":"%s","level":"%s","service":"backup","event":"%s","detail":"%s"}\n' \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$level" "$event" "$detail"
}

# Last lines of a tool's stderr on one line, with credentials in URIs masked, for a log detail.
error_summary() {
  grep -v '^[[:space:]]*$' "$1" | tail -n 3 \
    | sed -E 's#(://)[^/@[:space:]]+@#\1***@#g' | tr '\n' ' ' | cut -c1-600
}

# mongodump and mongorestore authenticate against --db when a URI names no authSource,
# while the Node driver the app uses falls back to the database in the URI path, or admin.
# A URI that works for the app (root user, no authSource) would fail here, so apply the
# driver's rule. Prints the extra flag, or nothing when the URI already decides.
mongo_auth_args() {
  local uri="$1" rest path_database
  case "$uri" in
    *authSource=*) return 0 ;;
  esac
  rest="${uri#*://}"
  case "$rest" in
    *@*) ;;
    *) return 0 ;;
  esac
  rest="${rest#*@}"
  path_database=""
  case "$rest" in
    */*) path_database="${rest#*/}"; path_database="${path_database%%\?*}" ;;
  esac
  printf -- '--authenticationDatabase=%s' "${path_database:-admin}"
}

require_env() {
  local missing=() name
  for name in "$@"; do
    if [ -z "${!name:-}" ]; then
      missing+=("$name")
    fi
  done
  if [ "${#missing[@]}" -gt 0 ]; then
    log error backup_not_configured "missing: ${missing[*]}"
    return 1
  fi
}

configure_backup_remote() {
  require_env MONGODB_URI BACKUP_S3_ENDPOINT BACKUP_S3_ACCESS_KEY BACKUP_S3_SECRET_KEY BACKUP_S3_BUCKET || return 1

  if [ "${BACKUP_S3_ENDPOINT}" = "local" ]; then
    # Only for tests: writes to a directory instead of S3.
    export RCLONE_CONFIG_BACKUP_TYPE=local
  else
    export RCLONE_CONFIG_BACKUP_TYPE=s3
    export RCLONE_CONFIG_BACKUP_PROVIDER=Other
    export RCLONE_CONFIG_BACKUP_ENDPOINT="$BACKUP_S3_ENDPOINT"
    export RCLONE_CONFIG_BACKUP_REGION="${BACKUP_S3_REGION:-fsn1}"
    export RCLONE_CONFIG_BACKUP_ACCESS_KEY_ID="$BACKUP_S3_ACCESS_KEY"
    export RCLONE_CONFIG_BACKUP_SECRET_ACCESS_KEY="$BACKUP_S3_SECRET_KEY"
    # Hetzner serves virtual-hosted buckets; set true for stores that only do path style.
    export RCLONE_CONFIG_BACKUP_FORCE_PATH_STYLE="${BACKUP_S3_FORCE_PATH_STYLE:-false}"
    # The bucket is created by hand, and the key may not be allowed to create buckets.
    export RCLONE_CONFIG_BACKUP_NO_CHECK_BUCKET=true
  fi

  BACKUP_ROOT="backup:${BACKUP_S3_BUCKET}/${BACKUP_S3_PREFIX}"
  BACKUP_MONGO_DIR="${BACKUP_ROOT}/mongo"
  BACKUP_MEDIA_DIR="${BACKUP_ROOT}/media"
}

configure_media_remote() {
  require_env S3_ENDPOINT S3_ACCESS_KEY S3_SECRET_KEY S3_BUCKET || return 1

  export RCLONE_CONFIG_MEDIA_TYPE=s3
  export RCLONE_CONFIG_MEDIA_PROVIDER=Other
  export RCLONE_CONFIG_MEDIA_ENDPOINT="$S3_ENDPOINT"
  export RCLONE_CONFIG_MEDIA_REGION="${S3_REGION:-us-east-1}"
  export RCLONE_CONFIG_MEDIA_ACCESS_KEY_ID="$S3_ACCESS_KEY"
  export RCLONE_CONFIG_MEDIA_SECRET_ACCESS_KEY="$S3_SECRET_KEY"
  # The app's storage client runs in path style (see .env.coolify.example).
  export RCLONE_CONFIG_MEDIA_FORCE_PATH_STYLE=true
  export RCLONE_CONFIG_MEDIA_NO_CHECK_BUCKET=true
  # RustFS can serve stored objects gzip-compressed (Content-Encoding: gzip) while listing
  # the original size and MD5. Without decompressing, rclone uploads the compressed bytes
  # under the original size and checksum, which the target rejects with BadDigest, and the
  # backup would hold gzip data instead of the media file.
  export RCLONE_CONFIG_MEDIA_DECOMPRESS=true
}
