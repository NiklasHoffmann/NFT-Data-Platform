import IORedis from "ioredis";
import { getWebRuntimeConfig } from "./env";

const globalRedisRegistry = globalThis as typeof globalThis & {
  __nftPlatformRedisClients__?: Map<string, IORedis>;
};

export function getRedisClient(): IORedis {
  const config = getWebRuntimeConfig();
  const registry = (globalRedisRegistry.__nftPlatformRedisClients__ ??= new Map());
  const existingClient = registry.get(config.redisUrl);

  if (existingClient) {
    return existingClient;
  }

  const client = new IORedis(config.redisUrl, {
    maxRetriesPerRequest: null,
    lazyConnect: true
  });

  registry.set(config.redisUrl, client);
  return client;
}
/**
 * The read cache gets its own connection, to READ_CACHE_REDIS_URL or else REDIS_URL. Unlike the
 * queue connection it fails fast: a cache that is down or full must turn into a cache miss within
 * a fraction of a second, never into a request waiting for Redis to come back.
 */
export function getReadCacheRedisClient(): IORedis {
  const config = getWebRuntimeConfig();
  const registry = (globalRedisRegistry.__nftPlatformRedisClients__ ??= new Map());
  const registryKey = `read-cache:${config.readCacheRedisUrl}`;
  const existingClient = registry.get(registryKey);

  if (existingClient) {
    return existingClient;
  }

  const client = new IORedis(config.readCacheRedisUrl, {
    lazyConnect: true,
    maxRetriesPerRequest: 1,
    connectTimeout: 2_000,
    commandTimeout: 500
  });

  // Without a listener ioredis reports every reconnect attempt as an unhandled error event.
  client.on("error", () => undefined);
  registry.set(registryKey, client);
  return client;
}

/**
 * Upper bound for the small Redis calls a request makes before it can answer (rate limits, replay
 * guard, auth failure counter). The queue connection above keeps `maxRetriesPerRequest: null`,
 * which BullMQ needs, but it also means a command issued while Redis is reconnecting - a Redis
 * restart, a Docker network hiccup while Coolify redeploys something on the same host - waits
 * until the connection is back, however long that takes. Without a bound the request then hangs
 * with no response at all, which an uptime monitor reports as "Timeout (no headers received)".
 */
export const REQUEST_REDIS_TIMEOUT_MS = 1_000;

/**
 * Runs `operation` against the shared Redis client and rejects once `timeoutMs` has passed. The
 * command itself is not cancelled (ioredis cannot), it simply stops holding up the response.
 */
export async function withRedisTimeout<T>(
  operation: (redis: IORedis) => Promise<T>,
  timeoutMs: number = REQUEST_REDIS_TIMEOUT_MS
): Promise<T> {
  return raceWithTimeout(
    (async () => {
      const redis = getRedisClient();
      await redis.connect().catch(() => undefined);
      return operation(redis);
    })(),
    timeoutMs,
    "redis_request_timeout"
  );
}

export async function raceWithTimeout<T>(
  operation: Promise<T>,
  timeoutMs: number,
  timeoutMessage: string
): Promise<T> {
  let timeoutHandle: ReturnType<typeof setTimeout> | undefined;

  // A late rejection after the timeout won must not surface as an unhandled rejection.
  operation.catch(() => undefined);

  try {
    return await Promise.race([
      operation,
      new Promise<T>((_, reject) => {
        timeoutHandle = setTimeout(() => {
          reject(new Error(timeoutMessage));
        }, timeoutMs);
      })
    ]);
  } finally {
    if (timeoutHandle) {
      clearTimeout(timeoutHandle);
    }
  }
}
