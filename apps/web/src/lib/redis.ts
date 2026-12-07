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
