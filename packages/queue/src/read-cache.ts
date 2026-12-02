import { normalizeAddress } from "@nft-platform/domain";

/**
 * The web app caches read responses in Redis under keys that embed a generation number. Writers
 * do not delete cache entries; they increment the generation, and every entry built under the old
 * number simply stops being looked up and expires on its TTL. Both apps build the generation keys
 * from here so the web reader and the worker writer cannot drift apart.
 *
 * Two scopes exist:
 * - a collection scope, for responses that only show one collection (token detail, collection
 *   detail, token holders, lists filtered to one contract), and
 * - a global scope, for responses that can span collections (unfiltered lists, search, wallets).
 *
 * Every write to a collection bumps both, so collection-scoped entries survive writes to other
 * collections while cross-collection entries are always invalidated.
 */
export const readCacheGlobalGenerationKey = "read-cache:gen:global";

export type ReadCacheCollectionIdentity = {
  chainId: number;
  contractAddress: string;
};

export function buildReadCacheCollectionGenerationKey(identity: ReadCacheCollectionIdentity): string {
  return `read-cache:gen:collection:${identity.chainId}:${normalizeAddress(identity.contractAddress)}`;
}

/** The subset of an ioredis client the bump needs, so callers and tests can pass a narrow fake. */
export type ReadCacheGenerationWriter = {
  incr(key: string): Promise<number>;
};

export async function bumpReadCacheGenerations(
  redis: ReadCacheGenerationWriter,
  collections: ReadCacheCollectionIdentity[]
): Promise<void> {
  const keys = new Set<string>([readCacheGlobalGenerationKey]);

  for (const collection of collections) {
    keys.add(buildReadCacheCollectionGenerationKey(collection));
  }

  await Promise.all([...keys].map((key) => redis.incr(key)));
}
