import { NextRequest } from "next/server";
import { bumpReadCacheGenerations } from "@nft-platform/queue";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  buildReadCacheIdentity,
  collectionReadCacheScope,
  globalReadCacheScope,
  readThroughCache,
  resolveListReadCacheScope,
  withCachedJsonResponse,
  type ReadCacheSettings,
  type ReadCacheStore
} from "./read-cache";

const settings: ReadCacheSettings = { enabled: true, ttlSeconds: 60, maxEntryBytes: 10_000 };
const contractAddress = "0x1111111111111111111111111111111111111111";
const otherContractAddress = "0x3333333333333333333333333333333333333333";

function createMemoryStore() {
  const values = new Map<string, string>();
  const ttls = new Map<string, number>();
  const store: ReadCacheStore & { incr(key: string): Promise<number> } = {
    async mget(keys) {
      return keys.map((key) => values.get(key) ?? null);
    },
    async get(key) {
      return values.get(key) ?? null;
    },
    async setWithTtl(key, value, ttlSeconds) {
      values.set(key, value);
      ttls.set(key, ttlSeconds);
    },
    async incr(key) {
      const next = Number(values.get(key) ?? "0") + 1;
      values.set(key, String(next));
      return next;
    }
  };

  return { store, values, ttls };
}

// The write behind a miss is not awaited by readThroughCache; let it land before asserting.
const settle = () => new Promise((resolve) => setTimeout(resolve, 0));

describe("readThroughCache", () => {
  let memory: ReturnType<typeof createMemoryStore>;

  beforeEach(() => {
    memory = createMemoryStore();
  });

  async function read(load: () => Promise<unknown>, scopes = [collectionReadCacheScope(1, contractAddress)]) {
    const result = await readThroughCache(
      { namespace: "test", identity: "/api/v1/thing", scopes, load },
      { store: memory.store, settings }
    );
    await settle();
    return result;
  }

  it("loads on the first read and serves the stored value afterwards", async () => {
    const load = vi.fn(async () => ({ answer: 42 }));

    expect(await read(load)).toEqual({ value: { answer: 42 }, outcome: "miss" });
    expect(await read(load)).toEqual({ value: { answer: 42 }, outcome: "hit" });
    expect(load).toHaveBeenCalledTimes(1);
    expect([...memory.ttls.values()]).toEqual([60]);
  });

  it("misses again once the worker bumps the collection", async () => {
    const load = vi.fn(async () => ({ answer: 42 }));

    await read(load);
    await bumpReadCacheGenerations(memory.store, [{ chainId: 1, contractAddress }]);

    expect((await read(load)).outcome).toBe("miss");
    expect(load).toHaveBeenCalledTimes(2);
  });

  it("keeps a collection-scoped entry when another collection changes", async () => {
    const load = vi.fn(async () => ({ answer: 42 }));

    await read(load);
    await bumpReadCacheGenerations(memory.store, [{ chainId: 1, contractAddress: otherContractAddress }]);

    expect((await read(load)).outcome).toBe("hit");
  });

  it("drops a global entry whenever any collection changes", async () => {
    const load = vi.fn(async () => ({ answer: 42 }));

    await read(load, [globalReadCacheScope]);
    await bumpReadCacheGenerations(memory.store, [{ chainId: 1, contractAddress: otherContractAddress }]);

    expect((await read(load, [globalReadCacheScope])).outcome).toBe("miss");
  });

  it("matches the worker's generation key regardless of address casing", async () => {
    const load = vi.fn(async () => ({ answer: 42 }));
    const mixedCase = [collectionReadCacheScope(1, contractAddress.replace(/1/g, "A"))];

    await read(load, mixedCase);
    await bumpReadCacheGenerations(memory.store, [{ chainId: 1, contractAddress: contractAddress.replace(/1/g, "a") }]);

    expect((await read(load, mixedCase)).outcome).toBe("miss");
  });

  it("does not store values that shouldCache rejects or that exceed the size limit", async () => {
    const rejected = await readThroughCache(
      {
        namespace: "test",
        identity: "/a",
        scopes: [globalReadCacheScope],
        load: async () => ({ ok: false }),
        shouldCache: () => false
      },
      { store: memory.store, settings }
    );
    const oversized = await readThroughCache(
      {
        namespace: "test",
        identity: "/b",
        scopes: [globalReadCacheScope],
        load: async () => ({ blob: "x".repeat(settings.maxEntryBytes) })
      },
      { store: memory.store, settings }
    );
    await settle();

    expect(rejected.outcome).toBe("bypass");
    expect(oversized.outcome).toBe("bypass");
    expect(memory.ttls.size).toBe(0);
  });

  it("falls through to the database when Redis fails", async () => {
    const brokenStore: ReadCacheStore = {
      mget: async () => {
        throw new Error("redis down");
      },
      get: async () => null,
      setWithTtl: vi.fn(async () => undefined)
    };

    const result = await readThroughCache(
      { namespace: "test", identity: "/a", scopes: [globalReadCacheScope], load: async () => "fresh" },
      { store: brokenStore, settings }
    );

    expect(result).toEqual({ value: "fresh", outcome: "bypass" });
    expect(brokenStore.setWithTtl).not.toHaveBeenCalled();
  });

  it("does nothing when disabled", async () => {
    const result = await readThroughCache(
      { namespace: "test", identity: "/a", scopes: [globalReadCacheScope], load: async () => "fresh" },
      { store: memory.store, settings: { ...settings, enabled: false } }
    );

    expect(result.outcome).toBe("bypass");
    expect(memory.values.size).toBe(0);
  });
});

describe("withCachedJsonResponse", () => {
  it("caches 200 responses and replays them with the same body", async () => {
    const memory = createMemoryStore();
    const build = vi.fn(async () => Response.json({ ok: true, items: [1, 2] }));
    const request = new NextRequest("https://api.example/api/v1/tokens?limit=2");
    const call = () =>
      withCachedJsonResponse(
        { request, namespace: "tokens-list", scopes: [globalReadCacheScope], build },
        { store: memory.store, settings }
      );

    const first = await call();
    await settle();
    const second = await call();

    expect(first.headers.get("x-read-cache")).toBe("miss");
    expect(second.headers.get("x-read-cache")).toBe("hit");
    expect(second.status).toBe(200);
    expect(second.headers.get("content-type")).toBe("application/json");
    expect(await second.json()).toEqual({ ok: true, items: [1, 2] });
    expect(build).toHaveBeenCalledTimes(1);
  });

  it("passes error responses through without caching them", async () => {
    const memory = createMemoryStore();
    const build = vi.fn(async () => Response.json({ ok: false, error: "token_not_found" }, { status: 404 }));
    const request = new NextRequest("https://api.example/api/v1/tokens/1/0xabc/1/holders");
    const call = () =>
      withCachedJsonResponse(
        { request, namespace: "token-owners", scopes: [globalReadCacheScope], build },
        { store: memory.store, settings }
      );

    const first = await call();
    await settle();
    await call();

    expect(first.status).toBe(404);
    expect(await first.json()).toEqual({ ok: false, error: "token_not_found" });
    expect(build).toHaveBeenCalledTimes(2);
  });
});

describe("buildReadCacheIdentity", () => {
  it("orders parameters by name and keeps the order of repeated ones", () => {
    const left = new URL("https://api.example/api/v1/owners/wallets/0xabc?chainId=11155111&limit=5&chainId=1");
    const right = new URL("https://api.example/api/v1/owners/wallets/0xabc?limit=5&chainId=11155111&chainId=1");
    const swapped = new URL("https://api.example/api/v1/owners/wallets/0xabc?limit=5&chainId=1&chainId=11155111");

    expect(buildReadCacheIdentity(left)).toBe(buildReadCacheIdentity(right));
    expect(buildReadCacheIdentity(left)).not.toBe(buildReadCacheIdentity(swapped));
  });

  it("is the bare path without a query", () => {
    expect(buildReadCacheIdentity(new URL("https://api.example/api/v1/collections"))).toBe("/api/v1/collections");
  });
});

describe("resolveListReadCacheScope", () => {
  it("narrows to the collection only when both chain and contract are given", () => {
    expect(resolveListReadCacheScope({ chainId: 1, contractAddress })).toEqual(
      collectionReadCacheScope(1, contractAddress)
    );
    expect(resolveListReadCacheScope({ contractAddress })).toEqual(globalReadCacheScope);
    expect(resolveListReadCacheScope({ chainId: 1 })).toEqual(globalReadCacheScope);
  });
});
