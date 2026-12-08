import { dirname, resolve } from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";
import { Worker } from "bullmq";
import IORedis from "ioredis";
import {
  closeMongoClientSingleton,
  ensureCoreIndexes,
  getMongoDatabase,
  initializePlatformDatabase
} from "@nft-platform/db";
import { queueNames, type QueueName } from "@nft-platform/queue";
import { loadLocalEnvFiles } from "@nft-platform/runtime";
import { startChainIndexingLoop } from "./chain-indexing";
import { getWorkerRuntimeConfig } from "./env";
import {
  captureWorkerError,
  flushErrorTracking,
  initErrorTracking,
  isFinalAttempt
} from "./error-tracking";
import { startWorkerHeartbeat } from "./heartbeat";
import { startMetadataSweepLoop } from "./metadata-sweep";
import { logMongoAuth } from "./mongo-auth";
import { closeWorkers } from "./shutdown";
import { configureMetadataFetchTimeout, processQueueJob } from "./jobs/processors";

loadLocalEnvFiles({
  roots: [resolve(dirname(fileURLToPath(import.meta.url)), "../../../")]
});

initErrorTracking();

async function bootstrap(): Promise<void> {
  const config = getWorkerRuntimeConfig();
  const database = getMongoDatabase({
    uri: config.mongodbUri,
    databaseName: config.mongodbDatabase,
    appName: "nft-platform-worker"
  });

  if (config.nodeEnv !== "production") {
    if (
      config.bootstrapClientId &&
      config.bootstrapApiKey &&
      config.bootstrapApiSecret &&
      config.apiClientSecretEncryptionKey
    ) {
      await initializePlatformDatabase({
        database,
        bootstrapApiClient: {
          clientId: config.bootstrapClientId,
          clientName: config.bootstrapClientId,
          apiKey: config.bootstrapApiKey,
          apiSecret: config.bootstrapApiSecret,
          scopes: config.bootstrapScopes,
          rateLimitPerMinute: config.bootstrapRateLimitPerMinute,
          allowedIps: config.bootstrapAllowedIps,
          encryptionKey: config.apiClientSecretEncryptionKey
        }
      });
    } else {
      await initializePlatformDatabase({ database });
    }
  } else {
    // Indexes only: createIndex is part of readWrite, validators (collMod) are not. Without them
    // unique identities are not enforced and the audit log TTL never runs, so a missing index must
    // not wait for someone to remember db:init. A failure (e.g. duplicates blocking a unique index)
    // is reported but does not stop the worker.
    try {
      await ensureCoreIndexes(database);
      console.log("[worker] MongoDB indexes ensured");
    } catch (error) {
      console.error(
        "[worker] MongoDB index check failed; fix the cause, then run node dist/tools/ensure-indexes.js",
        error
      );
      captureWorkerError(error, { source: "ensure-indexes" });
    }
  }

  await logMongoAuth(database, config.nodeEnv);

  configureMetadataFetchTimeout(config.metadataFetchTimeoutMs);

  const connection = new IORedis(config.redisUrl, {
    maxRetriesPerRequest: null
  });
  // A separate read cache Redis must never hold up a job: invalidation fails fast and is logged,
  // and the cache TTL bounds how long the old entries survive.
  const readCacheConnection =
    config.readCacheRedisUrl === config.redisUrl
      ? connection
      : new IORedis(config.readCacheRedisUrl, {
          maxRetriesPerRequest: 1,
          connectTimeout: 2_000,
          commandTimeout: 1_000
        });

  if (readCacheConnection !== connection) {
    readCacheConnection.on("error", () => undefined);
  }

  const workers = Object.values(queueNames).map(
    (queueName) =>
      new Worker(
        queueName,
        async (job) => {
          const result = await processQueueJob({
            queueName,
            job,
            context: {
              database,
              redisConnection: connection,
              readCacheConnection,
              rpcUrls: config.rpcUrls,
              storage: config.storage,
              mediaMaxVideoBytes: config.mediaMaxVideoBytes,
              mediaMaxImageBytes: config.mediaMaxImageBytes,
              mediaFetchTimeoutMs: config.mediaFetchTimeoutMs
            }
          });

          console.log(`[worker] job processed`, {
            queueName,
            jobId: job.id,
            jobName: job.name,
            timestamp: new Date().toISOString(),
            result
          });

          return result;
        },
        {
          connection,
          concurrency: resolveQueueConcurrency(queueName, config.workerConcurrency),
          ...buildWorkerRateLimiter(config)
        }
      )
  );
  const stopMetadataSweepLoop = startMetadataSweepLoop({
    database,
    redisConnection: connection,
    config: {
      metadataSweepEnabled: config.metadataSweepEnabled,
      metadataSweepIntervalMs: config.metadataSweepIntervalMs,
      metadataSweepBatchSize: config.metadataSweepBatchSize,
      tokenMetadataTtlSeconds: config.tokenMetadataTtlSeconds,
      tokenMetadataFailureRetrySeconds: config.tokenMetadataFailureRetrySeconds,
      collectionMetadataTtlSeconds: config.collectionMetadataTtlSeconds
    }
  });
  const stopChainIndexingLoop = startChainIndexingLoop({
    database,
    redisConnection: connection,
    rpcUrls: config.rpcUrls,
    config: {
      chainIndexingEnabled: config.chainIndexingEnabled,
      chainIndexingPollIntervalMs: config.chainIndexingPollIntervalMs,
      chainIndexingBatchSize: config.chainIndexingBatchSize,
      chainIndexingMaxBlockRange: config.chainIndexingMaxBlockRange,
      chainIndexingCollectionAllowlist: config.chainIndexingCollectionAllowlist,
      chainIndexingConfirmations: config.chainIndexingConfirmations
    }
  });

  const stopWorkerHeartbeat = startWorkerHeartbeat({
    database,
    config: {
      chainIndexingEnabled: config.chainIndexingEnabled,
      chainIndexingPollIntervalMs: config.chainIndexingPollIntervalMs,
      chainIndexingAllowlistSize: config.chainIndexingCollectionAllowlist.length,
      metadataSweepEnabled: config.metadataSweepEnabled,
      metadataSweepIntervalMs: config.metadataSweepIntervalMs
    }
  });

  workers.forEach((worker) => {
    worker.on("ready", () => {
      console.log(`[worker] ready: ${worker.name}`);
    });

    worker.on("error", (error) => {
      console.error(`[worker] error: ${worker.name}`, error);
      captureWorkerError(error, { source: "worker", extra: { queue: worker.name } });
    });

    worker.on("failed", (job, error) => {
      if (!job || !isFinalAttempt(job)) {
        return;
      }

      captureWorkerError(error, {
        source: "job",
        extra: { queue: worker.name, jobName: job.name, jobId: job.id, attemptsMade: job.attemptsMade }
      });
    });
  });

  let shuttingDown = false;

  const shutdown = async (signal: NodeJS.Signals) => {
    // Docker sends SIGTERM once, but Ctrl+C in a terminal can arrive twice; a second call would
    // close everything again while the first is still waiting for jobs.
    if (shuttingDown) {
      return;
    }
    shuttingDown = true;

    const startedAt = Date.now();
    console.log(`[worker] shutting down on ${signal}, waiting for active jobs`, {
      timeoutMs: config.workerShutdownTimeoutMs
    });
    await stopWorkerHeartbeat();
    await stopChainIndexingLoop();
    await stopMetadataSweepLoop();
    await closeWorkers(workers, config.workerShutdownTimeoutMs);
    console.log("[worker] all workers closed", { durationMs: Date.now() - startedAt });
    await connection.quit();
    if (readCacheConnection !== connection) {
      await readCacheConnection.quit().catch(() => undefined);
    }
    await closeMongoClientSingleton({
      uri: config.mongodbUri,
      appName: "nft-platform-worker"
    });
    await flushErrorTracking();
    process.exit(0);
  };

  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);

  console.log("[worker] runtime online", {
    nodeEnv: config.nodeEnv,
    concurrency: Object.fromEntries(
      Object.values(queueNames).map((queueName) => [
        queueName,
        resolveQueueConcurrency(queueName, config.workerConcurrency)
      ])
    ),
    rateLimit:
      config.workerRateLimitMax > 0
        ? { max: config.workerRateLimitMax, durationMs: config.workerRateLimitDurationMs }
        : "disabled",
    database: config.mongodbDatabase,
    mediaMaxVideoBytes: config.mediaMaxVideoBytes,
    metadataSweep: {
      enabled: config.metadataSweepEnabled,
      intervalMs: config.metadataSweepIntervalMs,
      batchSize: config.metadataSweepBatchSize,
      tokenTtlSeconds: config.tokenMetadataTtlSeconds,
      tokenFailureRetrySeconds: config.tokenMetadataFailureRetrySeconds,
      collectionTtlSeconds: config.collectionMetadataTtlSeconds
    },
    chainIndexing: {
      enabled: config.chainIndexingEnabled,
      pollIntervalMs: config.chainIndexingPollIntervalMs,
      batchSize: config.chainIndexingBatchSize,
      maxBlockRange: config.chainIndexingMaxBlockRange,
      collectionAllowlist: config.chainIndexingCollectionAllowlist
    },
    queues: Object.values(queueNames)
  });
}

/**
 * Refresh work is IO-bound - RPC calls, metadata fetches, media downloads - so running one job at
 * a time leaves the worker idle waiting on the network.
 *
 * `reindex-range` is deliberately excluded. Its jobs rewrite the ownership state of a collection
 * from a block range, and two ranges of the same collection running at once can interleave those
 * writes. Serialising the queue is what currently prevents that.
 */
function resolveQueueConcurrency(queueName: QueueName, configuredConcurrency: number): number {
  return queueName === queueNames.reindexRange ? 1 : configuredConcurrency;
}

/**
 * Caps how fast a worker pulls jobs, which is the lever for staying inside an RPC provider's rate
 * limit. Disabled unless a maximum is configured, so the default behaviour is unthrottled.
 */
function buildWorkerRateLimiter(config: {
  workerRateLimitMax: number;
  workerRateLimitDurationMs: number;
}): { limiter?: { max: number; duration: number } } {
  if (config.workerRateLimitMax <= 0) {
    return {};
  }

  return {
    limiter: {
      max: config.workerRateLimitMax,
      duration: config.workerRateLimitDurationMs
    }
  };
}

bootstrap().catch(async (error) => {
  console.error("[worker] bootstrap failed", error);
  captureWorkerError(error, { source: "bootstrap" });
  await flushErrorTracking();
  process.exit(1);
});
