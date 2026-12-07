import { createHash } from "node:crypto";
import type { NextRequest } from "next/server";
import {
  buildReadCacheCollectionGenerationKey,
  bumpReadCacheGenerations,
  readCacheGlobalGenerationKey
} from "@nft-platform/queue";
import { getWebRuntimeConfig } from "./env";
import { logger } from "./logger";
import { getReadCacheRedisClient } from "./redis";

/**
 * Server-side read cache for the public read API.
 *
 * Every API request is HMAC-signed and replay-protected, so no two requests are byte-identical and
 * no CDN or proxy can reuse a response. The cache therefore sits inside the route, after
 * authentication, scope checks, rate limiting and audit logging have run, and only replaces the
 * MongoDB work. The consumer auth contract is unchanged.
 *
 * Entries are keyed by the request path and query plus the current generation of each scope the
 * response depends on (see `@nft-platform/queue` read-cache). The worker bumps those generations
 * after every job it processes, so a write makes the affected entries unreachable at once; the TTL
 * is only the backstop for writes that bypass the worker, such as maintenance scripts.
 *
 * Redis trouble never fails a read: any cache error falls through to the database.
 */

export type ReadCacheScope =
  | { kind: "global" }
  | { kind: "collection"; chainId: number; contractAddress: string };

export type ReadCacheOutcome = "hit" | "miss" | "bypass";

export const readCacheHeaderName = "x-read-cache";

/** The subset of an ioredis client the cache uses. */
export type ReadCacheStore = {
  mget(keys: string[]): Promise<Array<string | null>>;
  get(key: string): Promise<string | null>;
  setWithTtl(key: string, value: string, ttlSeconds: number): Promise<void>;
};

export type ReadCacheSettings = {
  enabled: boolean;
  ttlSeconds: number;
  maxEntryBytes: number;
};

type ReadCacheDependencies = {
  store?: ReadCacheStore;
  settings?: ReadCacheSettings;
};

const entryKeyVersion = "v1";

export const globalReadCacheScope: ReadCacheScope = { kind: "global" };

export function collectionReadCacheScope(chainId: number, contractAddress: string): ReadCacheScope {
  return { kind: "collection", chainId, contractAddress };
}

/**
 * A list or search narrowed to one contract on one chain only shows that collection; anything
 * broader can span collections and has to follow the global generation.
 */
export function resolveListReadCacheScope(filters: {
  chainId?: number | undefined;
  contractAddress?: string | undefined;
}): ReadCacheScope {
  if (filters.chainId !== undefined && filters.contractAddress) {
    return collectionReadCacheScope(filters.chainId, filters.contractAddress);
  }

  return globalReadCacheScope;
}

/**
 * Path plus query, with parameters ordered by name so `?a=1&b=2` and `?b=2&a=1` share an entry.
 * The sort is stable, so repeated parameters keep their relative order, which some routes echo.
 */
export function buildReadCacheIdentity(url: { pathname: string; searchParams: URLSearchParams }): string {
  const entries = [...url.searchParams.entries()].sort(([left], [right]) =>
    left < right ? -1 : left > right ? 1 : 0
  );
  const query = new URLSearchParams(entries).toString();

  return query ? `${url.pathname}?${query}` : url.pathname;
}

export function buildReadCacheGenerationKeys(scopes: ReadCacheScope[]): string[] {
  const keys = scopes.map((scope) =>
    scope.kind === "global"
      ? readCacheGlobalGenerationKey
      : buildReadCacheCollectionGenerationKey({ chainId: scope.chainId, contractAddress: scope.contractAddress })
  );

  return [...new Set(keys)];
}

export function buildReadCacheEntryKey(params: {
  namespace: string;
  identity: string;
  generations: Array<string | null>;
}): string {
  const generationPart = params.generations.map((generation) => generation ?? "0").join(".");
  const identityHash = createHash("sha256").update(params.identity).digest("hex");

  return `read-cache:entry:${entryKeyVersion}:${params.namespace}:${generationPart}:${identityHash}`;
}

/**
 * Returns the cached value for this identity under the current generations, or loads it, stores
 * it when `shouldCache` allows, and returns it.
 */
export async function readThroughCache<T>(
  params: {
    namespace: string;
    identity: string;
    scopes: ReadCacheScope[];
    load: () => Promise<T>;
    shouldCache?: (value: T) => boolean;
  },
  dependencies: ReadCacheDependencies = {}
): Promise<{ value: T; outcome: ReadCacheOutcome }> {
  const settings = dependencies.settings ?? resolveReadCacheSettings();

  if (!settings.enabled) {
    return { value: await params.load(), outcome: "bypass" };
  }

  const store = dependencies.store ?? getRedisReadCacheStore();
  let entryKey: string | null = null;

  try {
    const generations = await store.mget(buildReadCacheGenerationKeys(params.scopes));
    entryKey = buildReadCacheEntryKey({
      namespace: params.namespace,
      identity: params.identity,
      generations
    });

    const cached = await store.get(entryKey);

    if (cached !== null) {
      return { value: JSON.parse(cached) as T, outcome: "hit" };
    }
  } catch (error) {
    logger.warn("read_cache_lookup_failed", { namespace: params.namespace, error });
    entryKey = null;
  }

  const value = await params.load();

  if (!entryKey || (params.shouldCache && !params.shouldCache(value))) {
    return { value, outcome: "bypass" };
  }

  const serialized = JSON.stringify(value);

  if (Buffer.byteLength(serialized) > settings.maxEntryBytes) {
    return { value, outcome: "bypass" };
  }

  // The write is not awaited: the caller already has its answer and a failed write only costs a
  // later miss.
  void store.setWithTtl(entryKey, serialized, settings.ttlSeconds).catch((error: unknown) => {
    logger.warn("read_cache_write_failed", { namespace: params.namespace, error });
  });

  return { value, outcome: "miss" };
}

type CachedJsonResponse = {
  status: number;
  body: string;
};

/**
 * Wraps a read route's JSON response. Only `200` responses are stored; errors and validation
 * failures are passed through and recomputed each time.
 */
export async function withCachedJsonResponse(
  params: {
    request: NextRequest;
    namespace: string;
    scopes: ReadCacheScope[];
    build: () => Promise<Response>;
  },
  dependencies: ReadCacheDependencies = {}
): Promise<Response> {
  const { value, outcome } = await readThroughCache<CachedJsonResponse>(
    {
      namespace: params.namespace,
      identity: buildReadCacheIdentity(params.request.nextUrl),
      scopes: params.scopes,
      load: async () => {
        const response = await params.build();
        return { status: response.status, body: await response.text() };
      },
      shouldCache: (response) => response.status === 200
    },
    dependencies
  );

  return new Response(value.body, {
    status: value.status,
    headers: {
      "content-type": "application/json",
      [readCacheHeaderName]: outcome
    }
  });
}

/**
 * For the few writes the web app makes itself. Failure is logged, not thrown: the write already
 * happened, and the TTL bounds how long a stale entry can survive.
 */
export async function invalidateCollectionReadCache(chainId: number, contractAddress: string): Promise<void> {
  try {
    const redis = getReadCacheRedisClient();

    await redis.connect().catch(() => undefined);
    await bumpReadCacheGenerations(redis, [{ chainId, contractAddress }]);
  } catch (error) {
    logger.warn("read_cache_invalidation_failed", { chainId, contractAddress, error });
  }
}

export function resolveReadCacheSettings(): ReadCacheSettings {
  const config = getWebRuntimeConfig();

  return {
    enabled: config.readCacheEnabled,
    ttlSeconds: config.readCacheTtlSeconds,
    maxEntryBytes: config.readCacheMaxEntryBytes
  };
}

function getRedisReadCacheStore(): ReadCacheStore {
  const redis = getReadCacheRedisClient();
  const ready = redis.connect().catch(() => undefined);

  return {
    async mget(keys) {
      await ready;
      return keys.length === 0 ? [] : redis.mget(keys);
    },
    async get(key) {
      await ready;
      return redis.get(key);
    },
    async setWithTtl(key, value, ttlSeconds) {
      await ready;
      await redis.set(key, value, "EX", ttlSeconds);
    }
  };
}
