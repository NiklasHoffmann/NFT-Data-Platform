# syntax=docker/dockerfile:1.7
# Same major version as the production MongoDB (docs/coolify-step-by-step.md, step 2), so
# mongodump and mongorestore match the server they talk to.
FROM mongo:8.0

RUN apt-get update \
  && apt-get install -y --no-install-recommends rclone ca-certificates curl \
  && rm -rf /var/lib/apt/lists/* \
  && mkdir -p /etc/rclone && touch /etc/rclone/rclone.conf

# Remotes come from RCLONE_CONFIG_* variables (backup-common.sh); the empty file only keeps
# rclone from warning about a missing config on every call.
ENV RCLONE_CONFIG=/etc/rclone/rclone.conf

COPY docker/backup/backup-common.sh docker/backup/backup-run.sh docker/backup/backup-loop.sh \
  docker/backup/backup-healthcheck.sh docker/backup/restore.sh /usr/local/bin/
RUN chmod 0755 /usr/local/bin/backup-*.sh /usr/local/bin/restore.sh

USER mongodb
WORKDIR /tmp

# The mongo image's own entrypoint would start a database server.
ENTRYPOINT ["/usr/local/bin/backup-loop.sh"]
