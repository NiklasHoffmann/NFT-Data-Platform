#!/bin/sh
# Creates the readWrite-only user the app connects with. Runs once from
# /docker-entrypoint-initdb.d on a fresh MongoDB volume; for an existing database, run the same
# mongosh commands by hand (docs/coolify-step-by-step.md, step 2).
#
# The user lives in the admin database, so app URIs keep `?authSource=admin` like the root URI.
# Re-running it resets the user's roles to readWrite on the app database and nothing else.
set -eu

export MONGODB_DATABASE="${MONGODB_DATABASE:-nft_data_platform}"
export MONGODB_APP_USERNAME="${MONGODB_APP_USERNAME:-}"
export MONGODB_APP_PASSWORD="${MONGODB_APP_PASSWORD:-}"

if [ -z "$MONGODB_APP_USERNAME" ] || [ -z "$MONGODB_APP_PASSWORD" ]; then
  echo "MONGODB_APP_USERNAME and MONGODB_APP_PASSWORD must be set for MongoDB initialization." >&2
  exit 1
fi

mongosh \
  --quiet \
  --username "$MONGO_INITDB_ROOT_USERNAME" \
  --password "$MONGO_INITDB_ROOT_PASSWORD" \
  --authenticationDatabase admin <<'MONGOSH'
const databaseName = process.env.MONGODB_DATABASE;
const appUsername = process.env.MONGODB_APP_USERNAME;
const appPassword = process.env.MONGODB_APP_PASSWORD;
const roles = [{ role: "readWrite", db: databaseName }];

const adminDatabase = db.getSiblingDB("admin");

if (adminDatabase.getUser(appUsername)) {
  adminDatabase.updateUser(appUsername, { pwd: appPassword, roles });
} else {
  adminDatabase.createUser({ user: appUsername, pwd: appPassword, roles });
}
MONGOSH
