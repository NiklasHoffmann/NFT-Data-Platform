# syntax=docker/dockerfile:1.7
FROM node:22-bookworm-slim AS builder

WORKDIR /app

COPY . .

# Keep install in development mode even if Coolify passes NODE_ENV=production as build arg.
RUN --mount=type=cache,target=/root/.npm NODE_ENV=development NODE_OPTIONS=--max-old-space-size=768 npm ci --include=dev --workspace @nft-platform/worker --include-workspace-root --no-audit --no-fund --loglevel=info --prefer-offline --fetch-retries=5 --fetch-retry-factor=2 --fetch-retry-mintimeout=20000 --fetch-retry-maxtimeout=120000 --fetch-timeout=180000

# Bundles the worker and the workspace packages into apps/worker/dist/main.js (scripts/build.mjs).
RUN npm run build --workspace @nft-platform/worker

# ---- runner ----
FROM node:22-bookworm-slim AS runner

WORKDIR /app

ENV NODE_ENV=production

# Production dependencies only: no tsx, TypeScript compiler, esbuild or test tooling.
COPY package.json package-lock.json ./
COPY apps/worker/package.json apps/worker/
COPY packages/ packages/
RUN --mount=type=cache,target=/root/.npm npm ci --omit=dev --workspace @nft-platform/worker --include-workspace-root --no-audit --no-fund --prefer-offline --fetch-retries=5 --fetch-retry-factor=2 --fetch-retry-mintimeout=20000 --fetch-retry-maxtimeout=120000 --fetch-timeout=180000

COPY --from=builder /app/apps/worker/dist apps/worker/dist

WORKDIR /app/apps/worker

# Fails the build if a package the bundle leaves external cannot be loaded from here.
RUN node --input-type=module -e 'for (const name of ["@aws-sdk/client-s3", "@sentry/node", "bullmq", "ioredis", "mongodb", "sharp"]) await import(name);'

# The node image ships an unprivileged "node" user. The worker writes only /tmp (heartbeat file).
USER node

# node is PID 1 and receives SIGTERM directly; npm would sit in between.
CMD ["node", "--enable-source-maps", "dist/main.js"]
