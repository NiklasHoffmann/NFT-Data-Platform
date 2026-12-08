# Coolify Step-by-Step Deployment (App-Only + External Services)

This guide deploys the application (`web` + `worker` + `backup`) separately from MongoDB, Redis, and the object store so app deploys are fast and do not restart data services.

The object store is RustFS. The application only talks S3, so any S3-compatible store works; the step-by-step values below are for RustFS.

## 1. Target Architecture

Create 4 separate Coolify applications in the same project/network:

1. `nft-data-mongo`
2. `nft-data-redis`
3. `nft-data-rustfs`
4. `nft-data-platform` (this repository with `docker-compose.coolify.yml`)

## 2. MongoDB Service

Use a dedicated Docker image app.

1. General
2. Name: `nft-data-mongo`
3. Docker Image: `mongo:8.0`
4. Command: leave default
5. Domains: none
6. Ports Exposes: `27017`
7. Port Mappings: none
8. Custom Docker Options: empty
9. Pre/Post Deployment Commands: empty
10. Storage
11. Add persistent volume mounted to `/data/db`
12. Environment
13. `MONGO_INITDB_ROOT_USERNAME=root`
14. `MONGO_INITDB_ROOT_PASSWORD=<strong-password>`
15. Deploy and wait for healthy status.

Notes:

1. If Coolify cannot change the initial database field later, that is fine.
2. The application uses `MONGODB_DATABASE=nft_data_platform` and creates collections on first bootstrap.

### App user (do not run the app as root)

`root` stays for admin work only: `npm run db:init` (step 6) and restores (step 7). Web, worker
and backup connect with their own user that has `readWrite` on `nft_data_platform` and nothing
else, so a leaked app URI cannot drop other databases, create users or read the admin database.

1. Generate a password without special characters, so it needs no URL encoding, e.g.
   `openssl rand -hex 24`.
2. Open the Coolify terminal of the MongoDB container and log in as root (it asks for the root
   password):

   ```sh
   mongosh -u root -p --authenticationDatabase admin
   ```

3. Create the user in the `admin` database (it asks for the new password, so it never ends up in
   the shell history):

   ```js
   use admin
   db.createUser({
     user: "nft_app",
     pwd: passwordPrompt(),
     roles: [{ role: "readWrite", db: "nft_data_platform" }]
   })
   db.getUser("nft_app").roles
   ```

   The last line must show only `readWrite` on `nft_data_platform`. To change the password later:
   `db.changeUserPassword("nft_app", passwordPrompt())`.

4. Check the login before switching the app (mongosh asks for the app password):

   ```sh
   mongosh "mongodb://nft_app@localhost:27017/nft_data_platform?authSource=admin" \
     --eval 'db.tokens.estimatedDocumentCount()'
   ```

5. Set `MONGODB_URI` of the app to the new user (step 5) and redeploy.

On a fresh volume, `docker/mongo-init/01-app-user.sh` does steps 2 and 3 on first start when it is
mounted into `/docker-entrypoint-initdb.d` with `MONGODB_APP_USERNAME` and `MONGODB_APP_PASSWORD`
set.

To roll back, set `MONGODB_URI` to the root URI again and redeploy; nothing else depends on it.

## 3. Redis Service

Use a dedicated Docker image app.

1. General
2. Name: `nft-data-redis`
3. Docker Image: `redis:7.4-alpine`
4. Command: `redis-server --appendonly yes --maxmemory 512mb --maxmemory-policy noeviction --requirepass <strong-password>`
5. Domains: none
6. Ports Exposes: `6379`
7. Port Mappings: none
8. Custom Docker Options: empty
9. Pre/Post Deployment Commands: empty
10. Storage
11. Add persistent volume mounted to `/data`
12. Deploy and wait for healthy status.

If Redis runs as a Coolify database resource instead of a Docker image app, the limits go into
"Custom Redis / Valkey configuration" as redis.conf lines, one per line and without dashes:
`maxmemory 512mb` and `maxmemory-policy noeviction`. Coolify keeps setting the password and
persistence itself. Check with `redis-cli -a "$REDIS_PASSWORD" config get maxmemory-policy`.

This instance holds the job queues, locks, rate-limit counters and the replay guard of the
signed API. None of that may be dropped silently, so it never evicts (`noeviction`): when it is
full, writes fail loudly and Sentry reports them, instead of Redis quietly deleting a job or a
lock. `maxmemory` keeps it from growing into the memory of MongoDB on the same server; raise it if
`INFO memory` shows `used_memory` getting close.

### Separate Redis for the read cache (recommended)

The read cache can fill any amount of memory by design. On the instance above it would hit
`maxmemory` and then break the queues, so it gets a second, small instance that may evict:

1. New Docker image app `nft-data-redis-cache`, image `redis:7.4-alpine`
2. Command: `redis-server --maxmemory 256mb --maxmemory-policy volatile-lru --save "" --appendonly no --requirepass <other-password>`
3. Ports Exposes `6379`, no domain, no port mapping, no volume (a cache is rebuilt on its own)
   (As a Coolify database resource: `maxmemory 256mb`, `maxmemory-policy volatile-lru`,
   `save ""` and `appendonly no` in its configuration field, and no persistent storage needed.)
4. On the app set `READ_CACHE_REDIS_URL=redis://:<url-encoded-password>@nft-data-redis-cache:6379`
   and redeploy.

`volatile-lru` only evicts keys that carry a TTL. Cache entries always have one, the generation
counters the worker bumps on writes do not, so a full cache drops old entries but never forgets
that a collection changed. Without `READ_CACHE_REDIS_URL` the cache uses `REDIS_URL` as before.
If the cache instance is down, reads go straight to MongoDB within half a second, nothing fails.

### When Redis is down

- Public reads stay available and the public rate limit is skipped (`public_rate_limiter_backend_unavailable`
  in the log). Blocking every reader because the limiter is down would turn a Redis outage into a
  full outage, and MongoDB still bounds the load.
- Signed API requests fail, because their rate limit and replay guard cannot be checked.
- No jobs run; `/api/health` reports Redis as `down` and Better Stack alerts.

## 4. RustFS Service

Use a dedicated Docker image app.

1. General
2. Name: `nft-data-rustfs`
3. Docker Image: `rustfs/rustfs:latest`
4. Command: leave default
5. Domains
6. S3 API domain -> port `9000` (required)
7. Console domain -> port `9001` (optional)
8. Ports Exposes: `9000` and `9001`
9. Port Mappings: none
10. Custom Docker Options: empty
11. Pre/Post Deployment Commands: empty
12. Environment
13. `RUSTFS_ACCESS_KEY=<admin-user>`
14. `RUSTFS_SECRET_KEY=<strong-password-at-least-16-chars>`
15. `RUSTFS_ADDRESS=:9000`
16. `RUSTFS_CONSOLE_ADDRESS=:9001` and `RUSTFS_CONSOLE_ENABLE=true` for the optional console
17. Storage
18. Add persistent volume mounted to `/data`
19. Deploy and wait for healthy status.

Verify the exact variable names against the RustFS release you pull; they have
changed between versions.

After deploy:

1. Create bucket: `nft-media`.
2. Create a dedicated access key/secret for the app, rather than using the root
   credentials for application runtime.
3. Decide on bucket visibility. `/api/media` signs its own reads and works against a
   private bucket, but the `cdnUrl*` values the API returns are direct links. If
   consumers are meant to fetch those, the bucket needs an anonymous read policy;
   otherwise point consumers at `/api/media`.

### Switching object stores on a running deployment

The worker stores absolute media URLs in `media_assets.cdnUrl*`, built from
`S3_PUBLIC_BASE_URL` at the time of the upload. After changing that variable the
stored URLs still point at the old host, and `/api/media` rejects them because it
only proxies paths under the configured base URL. Re-mirror everything into the new
bucket:

```powershell
$env:API_BASE_URL = "https://<your-app-domain>"
$env:API_BOOTSTRAP_CLIENT_ID = "<same-value-as-coolify>"
$env:API_BOOTSTRAP_KEY = "<same-value-as-coolify>"
$env:API_BOOTSTRAP_SECRET = "<same-value-as-coolify>"
npm run media:remirror -- --dry-run
npm run media:remirror
```

This queues one `refresh-media` job per token with `forceDownload`, so the worker
re-downloads each source, uploads it to the new bucket, and overwrites the stored
URLs. Jobs are idempotent per token, so an interrupted run can be repeated. Watch
the first few jobs before queueing the whole set: if uploads fail with HTTP 400 or
501, the store is likely rejecting the checksum headers the AWS SDK sends by
default, which is fixed by passing `requestChecksumCalculation: "WHEN_REQUIRED"` in
`createStorageClientCandidates` in `packages/storage/src/index.ts`.

## 5. App Deployment From This Repository

Deploy this repository as a separate Coolify application using `docker-compose.coolify.yml`.

1. General
2. Name: `nft-data-platform`
3. Source: this git repository
4. Compose file: `docker-compose.coolify.yml`
5. Domain: attach to service `web` and route to port `3000`

Set environment variables from `.env.coolify.example`.

Required core variables:

1. `NODE_ENV=production`
2. `APP_BASE_URL=https://<your-app-domain>`
3. `MONGODB_URI=mongodb://nft_app:<app-password>@nft-data-mongo:27017/?authSource=admin`
   (the app user from step 2, never `root`)
4. `MONGODB_DATABASE=nft_data_platform`
5. `REDIS_URL=redis://:<url-encoded-password>@nft-data-redis:6379`
6. `S3_ENDPOINT=https://<your-rustfs-s3-domain>`
7. `S3_REGION=us-east-1`
8. `S3_ACCESS_KEY=<rustfs-app-access-key>`
9. `S3_SECRET_KEY=<rustfs-app-secret-key>`
10. `S3_BUCKET=nft-media`
11. `S3_PUBLIC_BASE_URL=https://<your-rustfs-s3-domain>/nft-media`

On the two storage URLs, which are the easiest pair to get wrong:

- Neither carries a port. The `:9000` notation belongs in Coolify's domain field,
  where it tells the proxy which container port to route to; from outside the stack
  the domain answers on 443.
- `S3_ENDPOINT` is the bare origin, without the bucket. `S3_PUBLIC_BASE_URL` is the
  same origin plus the bucket path, because the storage client runs in path style.
- `S3_ENDPOINT` may instead be the internal `http://<service-name>:9000`, which skips
  the proxy hop, but only if the object store and this stack share a Docker network.
  `docker-compose.coolify.yml` declares its own `public` network, so a separately
  deployed store is not reachable by container name unless both resources were
  explicitly joined to a shared Coolify network. The public domain always works.
- `S3_PUBLIC_BASE_URL` must be resolvable by API consumers. It is stored verbatim in
  `media_assets.cdnUrl*` and returned in API responses, so an internal address here
  hands out URLs that nobody outside the Docker network can fetch.
- Confirm the domain routes to the S3 API port `9000`, not the console port `9001`.

RPC variables:

1. Set `RPC_URL_<chainId>` entries you need (for example `RPC_URL_1`, `RPC_URL_11155111`).

Auth/bootstrap variables:

1. `API_CLIENT_SECRET_ENCRYPTION_KEY=<64-hex-or-base64-32-byte-key>`
2. `API_BOOTSTRAP_CLIENT_ID=<id>`
3. `API_BOOTSTRAP_KEY=<key>` (at least 32 characters, e.g. `openssl rand -base64 32`)
4. `API_BOOTSTRAP_SECRET=<secret>`
5. `API_BOOTSTRAP_SCOPES=<comma-separated-scopes>`
6. `API_BOOTSTRAP_RATE_LIMIT_PER_MINUTE=300`
7. `API_BOOTSTRAP_ALLOWED_IPS=`
8. `AUTH_MAX_TIMESTAMP_SKEW_SEC=300`

Optional web controls:

1. `CORS_ALLOWED_ORIGINS=https://<your-app-domain>`
2. `API_MAX_REQUEST_BYTES=1048576`
3. `PUBLIC_READ_RATE_LIMIT_PER_MINUTE=180`

Data freshness (web and worker must agree on the two token values, otherwise the read path and the
sweep disagree on what counts as stale):

1. `TOKEN_METADATA_TTL_SECONDS=86400`
2. `TOKEN_METADATA_FAILURE_RETRY_SECONDS=21600`
3. `COLLECTION_METADATA_TTL_SECONDS=604800`
4. `READ_REVALIDATION_ENABLED=true`
5. `READ_REVALIDATION_DEBOUNCE_SECONDS=300`
6. `METADATA_SWEEP_ENABLED=false`
7. `METADATA_SWEEP_INTERVAL_MS=60000`
8. `METADATA_SWEEP_BATCH_SIZE=25`

Worker throughput and chain indexing:

1. `WORKER_CONCURRENCY=4` — jobs processed in parallel per queue. `reindex-range` stays serial
   regardless, because parallel range jobs on one collection would interleave ownership writes.
   Lower this if your RPC plan is tight.
2. `WORKER_RATE_LIMIT_MAX=0` — caps how fast the worker pulls jobs, to stay inside an RPC provider
   rate limit. `0` disables the cap.
3. `WORKER_RATE_LIMIT_DURATION_MS=1000`
4. `CHAIN_INDEXING_ENABLED=false`
5. `CHAIN_INDEXING_POLL_INTERVAL_MS=30000`
6. `CHAIN_INDEXING_BATCH_SIZE=10`
7. `CHAIN_INDEXING_MAX_BLOCK_RANGE=2000`
8. `CHAIN_INDEXING_CONFIRMATIONS=12` — blocks to stay behind the chain head. Lowering this risks
   indexing blocks that are later reorged away, which is not repaired automatically.
9. `CHAIN_INDEXING_COLLECTION_ALLOWLIST=`

If you turn on `METADATA_SWEEP_ENABLED` for the first time, keep `WORKER_CONCURRENCY` low for the
initial run: everything indexed before the TTL existed looks stale at once, so the sweep will pull
a full batch every interval until it catches up.

### Decide explicitly whether this instance indexes on its own

`CHAIN_INDEXING_ENABLED` and `METADATA_SWEEP_ENABLED` default to `false`, and this is the single
most likely reason for a new deployment that "stays empty". Nothing fails: the worker runs, the API
answers, collections can be registered, and no block is ever scanned. There is no error to find
because nothing went wrong — the instance is doing exactly what it was configured to do.

Two valid setups, and you have to pick one:

- **Self-indexing.** Set `CHAIN_INDEXING_ENABLED=true` and `METADATA_SWEEP_ENABLED=true`. The worker
  polls the chain for every registered collection. This is what costs RPC budget, and
  `CHAIN_INDEXING_COLLECTION_ALLOWLIST` is the brake — note that empty means *no filter*, not
  *nothing*, so leaving it empty indexes everything that is registered.
- **Consumer-driven.** Leave both off and have the consuming service push identities through
  `POST /api/v1/tokens/discover` and the refresh endpoints. Read-path revalidation still keeps what
  has been read fresh. Nothing is picked up on its own.

After the deploy, `GET /api/health` reports which one you got:

```json
{
  "ok": true,
  "status": "ok",
  "background": { "liveWorkerCount": 1, "chainIndexingEnabled": false, "metadataSweepEnabled": false }
}
```

`liveWorkerCount: 0` means no worker is reporting at all — refresh jobs are queued but never
processed. The state is reported, not enforced: it never turns the health verdict red, because
running consumer-driven with indexing off is a legitimate configuration. The operator UI shows the
same under **Operations → Background workers**.

## 6. Database Bootstrap

In production mode, the worker creates missing indexes on every start (log line
`[worker] MongoDB indexes ensured`; a failure is logged and sent to Sentry, the worker keeps
running). Validators, TTL changes on existing indexes and the bootstrap API client still need
`db:init`. Run it after the first deploy, and again after any deploy that adds fields — it is
idempotent.

`db:init` uses the `collMod` command for schema validators and index retention, which requires
`dbAdmin` on the database. The `root` user from step 2 has it; the `nft_app` user does not, on
purpose, and the run fails with an explicit message saying so. So run `db:init` with the root URI
set only for that command, never with the `MONGODB_URI` of the deployed app.

Run it once now, and re-run it after deploying a version that introduces new fields: it backfills
defaults for collection documents written before those fields existed. Without that backfill the
API would serve `undefined` for them.

PowerShell example from a trusted machine with repo checkout:

```powershell
$env:MONGODB_URI = "mongodb://root:<url-encoded-password>@<mongo-host>:27017/?authSource=admin"
$env:MONGODB_DATABASE = "nft_data_platform"
$env:API_CLIENT_SECRET_ENCRYPTION_KEY = "<same-value-as-coolify>"
$env:API_BOOTSTRAP_CLIENT_ID = "<same-value-as-coolify>"
$env:API_BOOTSTRAP_KEY = "<same-value-as-coolify>"
$env:API_BOOTSTRAP_SECRET = "<same-value-as-coolify>"
$env:API_BOOTSTRAP_SCOPES = "collections:read,tokens:read,owners:read,search:read,refresh:token,refresh:collection,refresh:media,reindex:write,collections:write,admin:read"
npm run db:init
```

Or from the Coolify terminal of the **worker** container (the image has no tsx, so the scripts are
shipped as bundles in `dist/tools/`); prefix the command with the root URI:

```
MONGODB_URI='mongodb://root:<url-encoded-password>@<mongo-host>:27017/?authSource=admin' node dist/tools/init-db.js
node dist/tools/ensure-indexes.js
node dist/tools/create-api-client.js --client-id <id> --scopes <csv>
```

## 7. Backups

The `backup` service in `docker-compose.coolify.yml` dumps the database once a day to an S3
bucket outside this server, and optionally copies the media bucket next to it. Redis needs no
backup: it only holds queues, locks and the read cache, and keeps `appendonly yes` for restarts.

### Set up the target (Hetzner Object Storage)

1. In the Hetzner Console create a bucket for backups, e.g. `nft-data-backup`, private.
   Put it in a different location than the media bucket (media in `fsn1`, backups in `nbg1`),
   so one location failing never takes both.
2. Create S3 credentials for it. Hetzner keys apply to the whole project, so if the project
   holds other buckets, use a separate Hetzner project for backups to keep this key from
   reaching them.
3. Leave versioning and object lock off for now. With versioning, the dumps that retention
   deletes stay behind as old versions and storage grows without bound unless a lifecycle
   rule expires noncurrent versions.
4. Set the variables on the Coolify application (see `.env.coolify.example`):
   - `BACKUP_S3_ENDPOINT=https://nbg1.your-objectstorage.com`, `BACKUP_S3_REGION=nbg1`
   - `BACKUP_S3_ACCESS_KEY`, `BACKUP_S3_SECRET_KEY`, `BACKUP_S3_BUCKET`
   - `MEDIA_BACKUP_ENABLED=true` to copy the media bucket as well
   - optional: `BACKUP_HOUR_UTC` (default `2`), `BACKUP_RETENTION_DAYS` (default `14`)
5. Redeploy. The service runs one backup right after start (`BACKUP_RUN_ON_START=true`), so
   its logs show `backup_finished` within a minute or two, and Coolify shows it healthy.

Layout in the bucket:

```
<bucket>/<BACKUP_S3_PREFIX>/mongo/nft_data_platform-2026-12-03T02-00-00Z.archive.gz
<bucket>/<BACKUP_S3_PREFIX>/media/<same keys as the media bucket>
```

Dumps older than `BACKUP_RETENTION_DAYS` are deleted after each successful run, never after a
failed one. The media copy only adds and updates objects and never deletes, so an object
removed from the media bucket stays in the backup.

### When it fails

Every step logs one JSON line (`mongo_dump_started`, `mongo_dump_uploaded`, `backup_finished`,
or `backup_not_configured` / `mongo_dump_failed`). A failed run leaves no partial archive and
makes the container unhealthy at once; it also turns unhealthy when the last success is older
than 26 hours. The next attempt is at the next daily slot, or immediately after a restart.

### Restore

Run these in the Coolify terminal of the `backup` container. The restore target is never taken
from `MONGODB_URI`; it must be named in `RESTORE_MONGODB_URI`, so a test cannot overwrite
production by accident. Restores use the root user: the app user only has rights on
`nft_data_platform` and cannot create the test database.

```sh
restore.sh list

ROOT_URI='mongodb://root:<url-encoded-root-password>@nft-data-mongo:27017/?authSource=admin'

# Restore test next to production: the latest dump into a separate database
RESTORE_MONGODB_URI="$ROOT_URI" RESTORE_DATABASE=nft_restore_test restore.sh latest

# Real restore over production, dropping each collection first
RESTORE_MONGODB_URI="$ROOT_URI" RESTORE_DROP=true restore.sh nft_data_platform-<timestamp>.archive.gz
```

Daily dumps keep working with the app user: dumping one database only needs read access to it.

Indexes come back with the dump. After a real restore, run `npm run db:init` once (step 6) to
reapply validators and retention, then check `GET /api/health`. Drop the test database again
with `db.getSiblingDB("nft_restore_test").dropDatabase()`.

Media is restored with rclone from any machine, e.g.
`rclone copy hetzner:<bucket>/<prefix>/media rustfs:nft-media`. Media can also be rebuilt from
the original sources with `npm run media:remirror` (step 4), which is slower but needs no backup.

Do a restore test once after setting this up, and again after major MongoDB upgrades.

## 8. Monitoring and Alerts

Coolify only sees containers from the inside of this server. An outage of the whole server, the
proxy or DNS needs a check from outside, so these monitors run at an external service. The steps
use Better Stack (free plan); any uptime service that checks HTTP status codes and supports
heartbeats works the same way.

### Uptime monitors

Create one monitor per URL, type "URL returns HTTP status other than 2xx", alerting by e-mail (or
the app, Slack, Telegram):

| URL | What it catches |
| --- | --- |
| `https://<domain>/api/health/live` | web down, proxy or DNS broken, server offline |
| `https://<domain>/api/health` | MongoDB, Redis or object storage unreachable (`503`) |
| `https://<domain>/api/health/worker` | no worker heartbeat for 2 minutes: worker stopped, crashed or hung (`503`) |

Use the shortest interval the plan allows for `/api/health/live` and 3 to 5 minutes for the others.
All three are public and count against `PUBLIC_READ_RATE_LIMIT_PER_MINUTE` per IP, which these
intervals stay far below. `/api/health` deliberately ignores the worker, so the worker needs its
own monitor.

### Backup heartbeat

1. In Better Stack create a heartbeat, period 1 day, grace period 2 hours.
2. Put its URL into `BACKUP_HEARTBEAT_URL` on the Coolify application and redeploy.

The `backup` service then pings the URL after each successful run and `<URL>/fail` after a failed
one. A failed run alerts at once, a container that stopped running alerts when the ping is overdue.
Without the variable nothing is sent.

### Coolify notifications

In Coolify, under Notifications, connect e-mail (or Telegram, Discord) and enable at least
"Deployment failed" and "Container status changed". This catches a failed build and the
`backup` container turning unhealthy, even before the external heartbeat is due.

### Error tracking (Sentry)

1. At sentry.io create a project of type "Node.js" (one project for web and worker is enough;
   the events carry `server_name: worker` or the web host to tell them apart).
2. Copy its DSN into `SENTRY_DSN` on the Coolify application and redeploy. Optionally set
   `SENTRY_ENVIRONMENT` (default `production`).
3. In Sentry, under Alerts, keep the default "new issue" alert and route it to your e-mail.

What gets reported, only while `SENTRY_DSN` is set:

- web: uncaught errors in API routes and server components, plus every `logger.error`
  (for example MongoDB or Redis failures behind a `500`);
- worker: a job that failed on its last attempt (retries are not reported), queue
  connection errors, failed chain-indexing and metadata-sweep runs, a crash on start.

Only errors are sent, no performance traces, and no browser SDK runs on the public pages. Values
under credential-like keys and passwords in connection strings are replaced before an event leaves
the server, the same rule the logs follow.

### Test it once

Stop the `worker` service in Coolify. Within about 5 minutes `/api/health/worker` answers `503`
and the alarm arrives. Start the worker again and the monitor recovers on its own.

## 9. Validation Checklist

1. `GET /api/health/live` returns `200` quickly.
   Coolify should show the resource as "Running (healthy)". Both services carry a Docker
   healthcheck (web probes `/api/health/live`, the worker a file its heartbeat touches every 30 s);
   "no healthcheck" means a service in the deployed compose file lacks one.
2. `GET /api/health` returns all dependencies as `ok`.
3. Trigger one media refresh and verify storage object appears in `nft-media`.
4. Redeploy app and confirm Mongo/Redis/RustFS containers are not restarted. The worker log shows
   `[worker] shutting down on SIGTERM, waiting for active jobs` and then `all workers closed`; a
   redeploy does not leave stalled jobs behind (Sentry shows no `job stalled` issue). Web and
   worker run as the unprivileged `node` user: `whoami` in their Coolify terminal prints `node`.
5. Read one indexed token and confirm the response carries a `freshness` block.
6. Confirm no collection document is missing `indexedTokenCount`, `holderCount`, or
   `previewTokenId`, which would mean step 6 was skipped.
7. Check the `background` block of `GET /api/health` against what you intended. A `liveWorkerCount`
   of `0`, or indexing switches that are off when you meant them to be on, is the failure mode that
   produces no error anywhere else.
8. The `backup` container is healthy and its logs show `backup_finished`; `restore.sh list` shows
   at least one dump (step 7).
9. `GET /api/health/worker` returns `200`, and the external monitors and the backup heartbeat
   are green (step 8). With `SENTRY_DSN` set, the Sentry project shows no
   unexpected issues.
10. The worker log shows `[worker] MongoDB user` with `nft_app@admin` and only
    `readWrite@nft_data_platform`. A warning that the user has more rights than the app needs
    means `MONGODB_URI` still points at `root` (step 2).

## 10. Common Misconfigurations

1. Object store app configured with port `80` or mapping `3000:3000`.
2. Leftover pre-deploy command like `php artisan migrate`.
3. Missing persistent volume on Mongo/Redis/RustFS.
4. Passwords in URIs not URL-encoded.
5. `S3_PUBLIC_BASE_URL` not matching your S3 domain + bucket path.
6. Object store swapped without re-mirroring, leaving `media_assets.cdnUrl*` on the
   previous host and `/api/media` answering `400 unsupported_media_url`.
7. `CHAIN_INDEXING_ENABLED` left at its `false` default on an instance that is supposed to index by
   itself. Everything looks healthy and nothing is ever indexed.
8. `CHAIN_INDEXING_COLLECTION_ALLOWLIST` read as "nothing is indexed until listed". Empty means no
   filter. To stop a single collection, use
   `POST /api/v1/collections/:chainId/:contractAddress/status` instead of this variable.
9. App user URI without `?authSource=admin`: the user lives in `admin`, so authentication fails
   with `Authentication failed`.

