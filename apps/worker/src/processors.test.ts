import { ObjectId } from "mongodb";
import type { Job } from "bullmq";
import type { Db } from "mongodb";
import type IORedis from "ioredis";
import type { CollectionDocument, TokenDocument } from "@nft-platform/db";
import { queueNames, type QueueName } from "@nft-platform/queue";
import type { StorageConfig } from "@nft-platform/storage";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

/**
 * Drives processQueueJob end to end against in-memory fakes for MongoDB, the chain,
 * object storage, BullMQ, DNS and fetch. The point is to pin down what the processors
 * write - job state, token status, media assets - for the outcomes that have needed
 * fixes before: disabled collections, metadata failures, direct-media tokenURIs and
 * retryable versus terminal media failures.
 */

const state = vi.hoisted(() => ({
  collections: [] as Array<Record<string, unknown>>,
  tokens: [] as Array<Record<string, unknown>>,
  mediaAssets: [] as Array<Record<string, unknown>>,
  jobStates: [] as Array<Record<string, unknown>>,
  queuedMediaJobs: [] as Array<Record<string, unknown>>
}));

const sameIdentity = (
  document: Record<string, unknown>,
  identity: { chainId: number; contractAddress: string; tokenId?: string }
) =>
  document.chainId === identity.chainId &&
  String(document.contractAddress).toLowerCase() === identity.contractAddress.toLowerCase() &&
  (identity.tokenId === undefined || document.tokenId === identity.tokenId);

vi.mock("@nft-platform/db", async () => {
  const { ObjectId: MongoObjectId } = await import("mongodb");

  return {
    upsertQueueBackedJobState: vi.fn(async (_database: unknown, input: Record<string, unknown>) => {
      state.jobStates.push(input);
    }),
    findCollectionByIdentity: vi.fn(
      async (params: { chainId: number; contractAddress: string }) =>
        state.collections.find((entry) => sameIdentity(entry, params)) ?? null
    ),
    findTokenByIdentity: vi.fn(
      async (params: { chainId: number; contractAddress: string; tokenId: string }) =>
        state.tokens.find((entry) => sameIdentity(entry, params)) ?? null
    ),
    upsertToken: vi.fn(async (_database: unknown, input: Record<string, unknown>) => {
      const index = state.tokens.findIndex((entry) =>
        sameIdentity(entry, input as { chainId: number; contractAddress: string; tokenId: string })
      );

      if (index === -1) {
        state.tokens.push({ _id: new MongoObjectId(), ...input });
      } else {
        state.tokens[index] = { ...state.tokens[index], ...input };
      }
    }),
    upsertMediaAsset: vi.fn(async (_database: unknown, input: Record<string, unknown>) => {
      const asset = { _id: new MongoObjectId(), ...input };
      state.mediaAssets.push(asset);
      return asset;
    }),
    findMediaAssetsByIds: vi.fn(async () => []),
    createMetadataVersion: vi.fn(async () => undefined),
    upsertErc721Ownership: vi.fn(async () => undefined),
    deleteErc721Ownership: vi.fn(async () => undefined),
    deleteTokenAndDependents: vi.fn(
      async (params: { chainId: number; contractAddress: string; tokenId: string }) => {
        state.tokens = state.tokens.filter((entry) => !sameIdentity(entry, params));
      }
    ),
    upsertCollection: vi.fn(async () => undefined),
    refreshCollectionMaterializedStats: vi.fn(async () => undefined),
    findAllErc1155BalancesForToken: vi.fn(async () => []),
    replaceErc1155BalancesForToken: vi.fn(async () => undefined),
    setErc1155BalanceForOwner: vi.fn(async () => undefined),
    setCollectionSyncStatus: vi.fn(
      async (params: { chainId: number; contractAddress: string; syncStatus: string }) => {
        const collection = state.collections.find((entry) => sameIdentity(entry, params));

        if (collection) {
          Object.assign(collection, { syncStatus: params.syncStatus });
        }

        return collection ?? null;
      }
    ),
    listTokens: vi.fn(async () => []),
    listErc1155Balances: vi.fn(async () => [])
  };
});

vi.mock("@nft-platform/chain", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@nft-platform/chain")>()),
  getChainPublicClient: vi.fn(() => ({})),
  readTokenOnChain: vi.fn(),
  readErc1155BalanceOf: vi.fn()
}));

vi.mock("@nft-platform/storage", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@nft-platform/storage")>()),
  createStorageClientCandidates: vi.fn(() => [{}]),
  uploadStorageObject: vi.fn(async (params: { key: string }) => ({
    publicUrl: `https://cdn.example/${params.key}`
  })),
  buildImageDerivatives: vi.fn(async () => {
    throw new Error("derivatives are not under test");
  })
}));

vi.mock("bullmq", () => ({
  Queue: class {
    async getJob() {
      return null;
    }

    async add(_name: string, payload: Record<string, unknown>) {
      state.queuedMediaJobs.push(payload);
    }

    async close() {}
  }
}));

vi.mock("node:dns/promises", () => {
  const lookup = vi.fn(async () => [{ address: "93.184.216.34", family: 4 }]);
  return { lookup, default: { lookup } };
});

const { lookup } = await import("node:dns/promises");
const { readErc1155BalanceOf, readTokenOnChain } = await import("@nft-platform/chain");
const db = await import("@nft-platform/db");
const { processQueueJob } = await import("./jobs/processors");
const { setRemoteTransportForTests } = await import("./safe-remote-fetch");

const chainId = 1;
const contractAddress = "0x1111111111111111111111111111111111111111";
const ownerAddress = "0x2222222222222222222222222222222222222222";
const metadataUrl = "https://metadata.example/tokens/1.json";
const imageUrl = "https://media.example/1.png";

const redisIncr = vi.fn(async (_key: string) => 1);

const context = {
  database: {} as Db,
  redisConnection: { incr: redisIncr } as unknown as IORedis,
  rpcUrls: { [chainId]: "https://rpc.example" },
  storage: {} as StorageConfig,
  mediaMaxVideoBytes: 25_000_000,
  mediaMaxImageBytes: 25_000_000,
  mediaFetchTimeoutMs: 1_000
};

const fetchMock = vi.fn<typeof fetch>();

beforeEach(() => {
  state.collections = [];
  state.tokens = [];
  state.mediaAssets = [];
  state.jobStates = [];
  state.queuedMediaJobs = [];
  vi.clearAllMocks();
  fetchMock.mockReset();
  vi.stubGlobal("fetch", fetchMock);
  // The real transport opens sockets; route the checked, pinned request to the mock
  // instead so DNS checks, redirects and size caps still run for real.
  setRemoteTransportForTests((target, init) => fetchMock(target.url.toString(), init));
  vi.spyOn(console, "log").mockImplementation(() => undefined);
  vi.spyOn(console, "warn").mockImplementation(() => undefined);
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

function seedCollection(overrides: Partial<CollectionDocument> = {}): void {
  const now = new Date("2026-01-01T00:00:00Z");

  state.collections.push({
    _id: new ObjectId(),
    chainId,
    contractAddress,
    standard: "erc721",
    name: "Fixture",
    symbol: "FIX",
    baseUri: null,
    contractUriRaw: null,
    contractUriResolved: null,
    creatorName: null,
    creatorAddress: null,
    contractOwnerAddress: null,
    royaltyRecipientAddress: null,
    royaltyBasisPoints: null,
    collectionMetadataPayload: null,
    collectionMetadataHash: null,
    lastCollectionMetadataFetchAt: null,
    lastCollectionMetadataError: null,
    description: null,
    externalUrl: null,
    imageOriginalUrl: null,
    bannerImageOriginalUrl: null,
    featuredImageOriginalUrl: null,
    animationOriginalUrl: null,
    audioOriginalUrl: null,
    interactiveOriginalUrl: null,
    totalSupply: null,
    indexedTokenCount: 0,
    holderCount: 0,
    previewTokenId: null,
    deployBlock: null,
    lastObservedBlock: null,
    lastIndexedBlock: null,
    syncStatus: "active",
    lastSyncAt: null,
    createdAt: now,
    updatedAt: now,
    ...overrides
  });
}

function seedToken(overrides: Partial<TokenDocument> = {}): TokenDocument {
  const now = new Date("2026-01-01T00:00:00Z");
  const token: TokenDocument = {
    _id: new ObjectId(),
    chainId,
    contractAddress,
    tokenId: "1",
    standard: "erc721",
    metadataUriRaw: metadataUrl,
    metadataUriResolved: metadataUrl,
    supplyQuantity: null,
    metadataStatus: "ok",
    metadataVersion: 1,
    metadataHash: null,
    metadataPayload: null,
    lastMetadataError: null,
    name: null,
    description: null,
    externalUrl: null,
    imageOriginalUrl: null,
    imageAssetId: null,
    animationOriginalUrl: null,
    animationAssetId: null,
    audioOriginalUrl: null,
    audioAssetId: null,
    interactiveOriginalUrl: null,
    interactiveMediaType: null,
    attributes: [],
    mediaStatus: "pending",
    ownerStateVersion: 0,
    lastMetadataFetchAt: null,
    lastMediaProcessAt: null,
    createdAt: now,
    updatedAt: now,
    ...overrides
  };

  state.tokens.push(token as unknown as Record<string, unknown>);
  return token;
}

function storedToken(tokenId = "1"): TokenDocument {
  const token = state.tokens.find((entry) => sameIdentity(entry, { chainId, contractAddress, tokenId }));

  if (!token) {
    throw new Error(`token ${tokenId} was not stored`);
  }

  return token as unknown as TokenDocument;
}

function mockOnChainToken(overrides: Partial<Awaited<ReturnType<typeof readTokenOnChain>>> = {}): void {
  vi.mocked(readTokenOnChain).mockResolvedValue({
    metadataUriRaw: metadataUrl,
    metadataUriResolved: metadataUrl,
    ownerAddress,
    supplyQuantity: null,
    ...overrides
  });
}

function jsonResponse(body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status: 200,
    headers: { "content-type": "application/json" }
  });
}

function buildJob(data: Record<string, unknown>, options: { attemptsMade?: number; attempts?: number } = {}): Job {
  return {
    id: "job-1",
    data,
    attemptsMade: options.attemptsMade ?? 0,
    opts: { attempts: options.attempts ?? 1 }
  } as unknown as Job;
}

function runJob(queueName: QueueName, job: Job) {
  return processQueueJob({ queueName, job, context });
}

function jobStatuses(): unknown[] {
  return state.jobStates.map((entry) => entry.status);
}

const tokenJobData = { chainId, contractAddress, tokenId: "1" };

describe("processQueueJob bookkeeping", () => {
  it("rejects a job without an id before recording anything", async () => {
    const job = { ...buildJob(tokenJobData), id: undefined } as unknown as Job;

    await expect(runJob(queueNames.refreshToken, job)).rejects.toThrow("missing a stable job id");
    expect(state.jobStates).toHaveLength(0);
  });

  it("records running, then failed, for a payload that does not validate", async () => {
    await expect(
      runJob(queueNames.refreshToken, buildJob({ chainId, contractAddress: "not-an-address", tokenId: "1" }))
    ).rejects.toThrow();

    expect(jobStatuses()).toEqual(["running", "failed"]);
    expect(state.jobStates[1]?.lastError).toEqual(expect.any(String));
  });

  it("fails a job from a queue it does not know", async () => {
    await expect(runJob("unknown-queue" as QueueName, buildJob(tokenJobData))).rejects.toThrow(
      "Unsupported queue name"
    );
    expect(jobStatuses()).toEqual(["running", "failed"]);
  });

  it("counts the current attempt in the stored attempt number", async () => {
    seedCollection({ syncStatus: "disabled" });

    await runJob(queueNames.refreshToken, buildJob(tokenJobData, { attemptsMade: 2, attempts: 5 }));

    expect(state.jobStates.map((entry) => entry.attempts)).toEqual([3, 3]);
  });
});

describe("read cache invalidation", () => {
  const collectionGenerationKey = `read-cache:gen:collection:${chainId}:${contractAddress}`;

  function bumpedKeys(): string[] {
    return redisIncr.mock.calls.map(([key]) => key).sort();
  }

  it("bumps the collection and global generations once a job is done", async () => {
    seedCollection({ syncStatus: "disabled" });

    await runJob(queueNames.refreshToken, buildJob(tokenJobData));

    expect(bumpedKeys()).toEqual([collectionGenerationKey, "read-cache:gen:global"].sort());
  });

  it("normalizes the address casing of the payload", async () => {
    seedCollection({ syncStatus: "disabled" });

    await runJob(
      queueNames.refreshCollection,
      buildJob({ chainId, contractAddress: contractAddress.replace(/1/g, "A") })
    ).catch(() => undefined);

    expect(bumpedKeys()).toContain(
      `read-cache:gen:collection:${chainId}:${contractAddress.replace(/1/g, "a")}`
    );
  });

  it("also bumps after a job fails, because it may have written part of its state", async () => {
    await expect(runJob("unknown-queue" as QueueName, buildJob(tokenJobData))).rejects.toThrow();

    expect(bumpedKeys()).toEqual([collectionGenerationKey, "read-cache:gen:global"].sort());
  });

  it("does not fail a finished job when Redis rejects the bump", async () => {
    seedCollection({ syncStatus: "disabled" });
    redisIncr.mockRejectedValueOnce(new Error("redis down"));

    await expect(runJob(queueNames.refreshToken, buildJob(tokenJobData))).resolves.toMatchObject({
      skipped: true
    });
    expect(jobStatuses()).toEqual(["running", "done"]);
  });
});

describe("disabled collections", () => {
  const cases: Array<[QueueName, Record<string, unknown>]> = [
    [queueNames.refreshToken, tokenJobData],
    [queueNames.refreshMedia, tokenJobData],
    [queueNames.refreshCollection, { chainId, contractAddress }],
    [queueNames.reindexRange, { chainId, contractAddress, fromBlock: 1, toBlock: 10 }]
  ];

  it.each(cases)("skips %s without touching the chain and reports it as done", async (queueName, data) => {
    seedCollection({ syncStatus: "disabled" });

    const result = await runJob(queueName, buildJob(data));

    expect(result).toEqual({ skipped: true, reason: "collection_disabled" });
    expect(jobStatuses()).toEqual(["running", "done"]);
    expect(readTokenOnChain).not.toHaveBeenCalled();
    expect(fetchMock).not.toHaveBeenCalled();
    expect(db.upsertToken).not.toHaveBeenCalled();
  });

  it("matches the collection regardless of address casing", async () => {
    seedCollection({ syncStatus: "disabled", contractAddress: contractAddress.toUpperCase().replace("0X", "0x") });

    const result = await runJob(queueNames.refreshToken, buildJob(tokenJobData));

    expect(result).toMatchObject({ skipped: true });
  });
});

describe("refresh-token", () => {
  it("stores fetched metadata, versions it, records ownership and queues the media", async () => {
    seedCollection();
    mockOnChainToken();
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        name: "Token One",
        description: "First",
        image: imageUrl,
        attributes: [{ trait_type: "Color", value: "Blue" }]
      })
    );

    const result = await runJob(queueNames.refreshToken, buildJob(tokenJobData));

    expect(result).toMatchObject({ tokenCreated: true, metadataStatus: "ok", metadataVersion: 1, metadataError: null });
    expect(jobStatuses()).toEqual(["running", "done"]);

    const token = storedToken();
    expect(token).toMatchObject({
      name: "Token One",
      description: "First",
      imageOriginalUrl: imageUrl,
      metadataStatus: "ok",
      metadataVersion: 1,
      mediaStatus: "pending",
      lastMetadataError: null,
      attributes: [{ trait_type: "Color", value: "Blue" }]
    });
    expect(token.metadataHash).toMatch(/^[0-9a-f]{64}$/);

    expect(db.createMetadataVersion).toHaveBeenCalledTimes(1);
    expect(db.upsertErc721Ownership).toHaveBeenCalledWith(
      context.database,
      expect.objectContaining({ tokenId: "1", ownerAddress })
    );
    expect(state.queuedMediaJobs).toEqual([
      { chainId, contractAddress, tokenId: "1", forceDownload: false }
    ]);
    expect(db.refreshCollectionMaterializedStats).toHaveBeenCalledTimes(1);
  });

  it("does not bump the metadata version when the document has not changed", async () => {
    seedCollection();
    mockOnChainToken();
    const body = { name: "Token One", image: imageUrl };
    fetchMock.mockResolvedValueOnce(jsonResponse(body)).mockResolvedValueOnce(jsonResponse(body));

    await runJob(queueNames.refreshToken, buildJob(tokenJobData));
    const second = await runJob(queueNames.refreshToken, buildJob(tokenJobData));

    expect(second).toMatchObject({ tokenCreated: false, metadataVersion: 1 });
    expect(db.createMetadataVersion).toHaveBeenCalledTimes(1);
  });

  it("marks metadata failed with the source's error and keeps what was stored before", async () => {
    seedCollection();
    seedToken({
      metadataPayload: { name: "Kept" },
      name: "Kept",
      metadataHash: "a".repeat(64),
      mediaStatus: "ready"
    });
    mockOnChainToken();
    fetchMock.mockResolvedValueOnce(new Response("upstream down", { status: 500 }));

    const result = await runJob(queueNames.refreshToken, buildJob(tokenJobData));

    // A metadata failure is a token state, not a job failure: the job itself completes.
    expect(jobStatuses()).toEqual(["running", "done"]);
    expect(result).toMatchObject({ metadataStatus: "failed" });

    const token = storedToken();
    expect(token.metadataStatus).toBe("failed");
    expect(token.lastMetadataError).toContain("status 500");
    expect(token.name).toBe("Kept");
    expect(token.metadataPayload).toEqual({ name: "Kept" });
    expect(token.mediaStatus).toBe("ready");
    expect(db.createMetadataVersion).not.toHaveBeenCalled();
    expect(state.queuedMediaJobs).toHaveLength(0);
  });

  it("refuses to fetch metadata from a host that resolves to a private address", async () => {
    seedCollection();
    mockOnChainToken();
    vi.mocked(lookup).mockResolvedValueOnce([{ address: "10.0.0.5", family: 4 }] as never);

    await runJob(queueNames.refreshToken, buildJob(tokenJobData));

    expect(fetchMock).not.toHaveBeenCalled();
    expect(storedToken().metadataStatus).toBe("failed");
    expect(storedToken().lastMetadataError).toContain("blocked private");
  });

  it("treats a tokenURI that serves an image as the artwork itself", async () => {
    seedCollection();
    mockOnChainToken({ metadataUriRaw: imageUrl, metadataUriResolved: imageUrl });
    fetchMock.mockResolvedValueOnce(
      new Response(new Uint8Array([0x89, 0x50, 0x4e, 0x47]), {
        status: 200,
        headers: { "content-type": "image/png" }
      })
    );

    await runJob(queueNames.refreshToken, buildJob(tokenJobData));

    const token = storedToken();
    expect(token.metadataStatus).toBe("ok");
    expect(token.imageOriginalUrl).toBe(imageUrl);
    expect(token.mediaStatus).toBe("pending");
    expect(state.queuedMediaJobs).toHaveLength(1);
  });

  it("reads inline data: metadata without any network request", async () => {
    seedCollection();
    const inline = `data:application/json;base64,${Buffer.from(JSON.stringify({ name: "Inline" })).toString("base64")}`;
    mockOnChainToken({ metadataUriRaw: inline, metadataUriResolved: inline });

    await runJob(queueNames.refreshToken, buildJob(tokenJobData));

    expect(fetchMock).not.toHaveBeenCalled();
    expect(storedToken()).toMatchObject({ name: "Inline", metadataStatus: "ok", mediaStatus: "pending" });
    expect(state.queuedMediaJobs).toHaveLength(0);
  });

  it("removes an ERC-721 token that no longer has an owner and fails the job", async () => {
    seedCollection();
    seedToken();
    mockOnChainToken({ ownerAddress: null });

    await expect(runJob(queueNames.refreshToken, buildJob(tokenJobData))).rejects.toThrow(
      "Token not found on chain."
    );

    expect(state.tokens).toHaveLength(0);
    expect(db.deleteTokenAndDependents).toHaveBeenCalledTimes(1);
    expect(jobStatuses()).toEqual(["running", "failed"]);
  });

  it("fails a job for a chain the platform does not support", async () => {
    await expect(
      runJob(queueNames.refreshToken, buildJob({ ...tokenJobData, chainId: 999_999 }))
    ).rejects.toThrow("Unsupported chainId 999999");
  });
});

describe("refresh-token spam airdrops", () => {
  it("drops the token and disables the collection when the metadata is scam bait", async () => {
    seedCollection();
    mockOnChainToken();
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        name: "$5,000 USDC Reward",
        description: "Claim your reward at usdc-bonus.com",
        image: imageUrl
      })
    );

    const result = await runJob(queueNames.refreshToken, buildJob(tokenJobData));

    expect(result).toMatchObject({ skipped: true, reason: "spam", signal: "bait_with_link" });
    expect(state.tokens).toHaveLength(0);
    expect(db.upsertToken).not.toHaveBeenCalled();
    expect(db.setCollectionSyncStatus).toHaveBeenCalledWith(
      expect.objectContaining({ chainId, contractAddress, syncStatus: "disabled" })
    );
    expect(state.queuedMediaJobs).toEqual([]);
  });
});

describe("refresh-token for ERC-1155 from wallet discover", () => {
  const erc1155Job = { ...tokenJobData, forceMetadata: true, forceOwnership: true, ownerAddress };

  // The fake public client has no methods, so any log scan (getBlockNumber/getLogs) would throw:
  // a passing job proves the worker never replayed the Transfer history.
  it("stores only the requesting wallet's balance instead of scanning the history", async () => {
    seedCollection({ standard: "erc1155", deployBlock: 100 });
    mockOnChainToken({ ownerAddress: null, supplyQuantity: null });
    vi.mocked(readErc1155BalanceOf).mockResolvedValueOnce(3n);
    fetchMock.mockResolvedValueOnce(jsonResponse({ name: "Edition", image: imageUrl }));

    const result = await runJob(queueNames.refreshToken, buildJob(erc1155Job));

    expect(result).toMatchObject({ tokenCreated: true });
    expect(db.setErc1155BalanceForOwner).toHaveBeenCalledWith(
      context.database,
      expect.objectContaining({ tokenId: "1", ownerAddress, balance: "3" })
    );
    expect(db.replaceErc1155BalancesForToken).not.toHaveBeenCalled();
  });

  it("keeps the full holder rebuild when no wallet is named", async () => {
    seedCollection({ standard: "erc1155", deployBlock: null });
    mockOnChainToken({ ownerAddress: null, supplyQuantity: "5" });
    fetchMock.mockResolvedValueOnce(jsonResponse({ name: "Edition", image: imageUrl }));

    await runJob(queueNames.refreshToken, buildJob({ ...tokenJobData, forceOwnership: true }));

    expect(readErc1155BalanceOf).not.toHaveBeenCalled();
    expect(db.setErc1155BalanceForOwner).not.toHaveBeenCalled();
  });
});

describe("refresh-media", () => {
  const svgDataUrl = `data:image/svg+xml;base64,${Buffer.from(
    '<svg xmlns="http://www.w3.org/2000/svg" width="1" height="1"></svg>'
  ).toString("base64")}`;

  it("fails when the token is not indexed", async () => {
    seedCollection();

    await expect(runJob(queueNames.refreshMedia, buildJob(tokenJobData))).rejects.toThrow(
      "Token does not exist for media refresh."
    );
  });

  it("fails when the token has nothing to download", async () => {
    seedCollection();
    seedToken();

    await expect(runJob(queueNames.refreshMedia, buildJob(tokenJobData))).rejects.toThrow(
      "Token has no media sources to process."
    );
  });

  it("uploads inline media and marks the token ready", async () => {
    seedCollection();
    seedToken({ imageOriginalUrl: svgDataUrl });

    const result = await runJob(queueNames.refreshMedia, buildJob(tokenJobData));

    expect(result).toMatchObject({ mediaAssetsUploaded: 1, mediaStatus: "ready" });
    expect(fetchMock).not.toHaveBeenCalled();
    expect(state.mediaAssets).toHaveLength(1);
    expect(state.mediaAssets[0]).toMatchObject({
      kind: "image",
      status: "ready",
      mimeType: "image/svg+xml",
      cdnUrlOptimized: null
    });
    expect(state.mediaAssets[0]?.cdnUrlOriginal).toMatch(/^https:\/\/cdn\.example\//);

    const token = storedToken();
    expect(token.mediaStatus).toBe("ready");
    expect(token.imageAssetId).toEqual(state.mediaAssets[0]?._id);
    expect(token.lastMediaProcessAt).toBeInstanceOf(Date);
  });

  it("marks a permanent failure on a regular host as failed without retrying", async () => {
    seedCollection();
    seedToken({ imageOriginalUrl: imageUrl });
    fetchMock.mockResolvedValue(new Response("gone", { status: 404 }));

    const result = await runJob(queueNames.refreshMedia, buildJob(tokenJobData, { attempts: 3 }));

    expect(result).toMatchObject({ mediaStatus: "failed", mediaAssetsFailed: ["image"] });
    expect(jobStatuses()).toEqual(["running", "done"]);
    expect(state.mediaAssets[0]).toMatchObject({ status: "failed", cdnUrlOriginal: null });
    expect(state.mediaAssets[0]?.statusDetail).toContain("status 404");
    expect(storedToken().mediaStatus).toBe("failed");
  });

  it("schedules a retry for a temporary failure while attempts remain", async () => {
    seedCollection();
    seedToken({ imageOriginalUrl: imageUrl });
    fetchMock.mockResolvedValue(new Response("busy", { status: 503 }));

    await expect(
      runJob(queueNames.refreshMedia, buildJob(tokenJobData, { attemptsMade: 0, attempts: 3 }))
    ).rejects.toThrow("retry scheduled");

    expect(jobStatuses()).toEqual(["running", "queued"]);
    expect(state.mediaAssets[0]).toMatchObject({ status: "processing" });
    expect(storedToken().mediaStatus).toBe("processing");
  });

  it("gives up on a temporary failure once the last attempt is used", async () => {
    seedCollection();
    seedToken({ imageOriginalUrl: imageUrl });
    fetchMock.mockResolvedValue(new Response("busy", { status: 503 }));

    const result = await runJob(queueNames.refreshMedia, buildJob(tokenJobData, { attemptsMade: 2, attempts: 3 }));

    expect(result).toMatchObject({ mediaStatus: "failed" });
    expect(jobStatuses()).toEqual(["running", "done"]);
    expect(state.mediaAssets[0]).toMatchObject({ status: "failed" });
  });

  it.each([25_000_000, 50_000_000])(
    "keeps an oversized video as an external fallback with a %i byte limit",
    async (mediaMaxVideoBytes) => {
      seedCollection();
      // Only the video, so the token status depends on the fallback alone: without it,
      // a token whose one media file is merely too large to mirror would read "failed".
      seedToken({ animationOriginalUrl: "https://media.example/1.mp4" });
      fetchMock.mockResolvedValue(
        new Response("", {
          status: 200,
          headers: { "content-type": "video/mp4", "content-length": String(mediaMaxVideoBytes + 1) }
        })
      );

      const result = await processQueueJob({
        queueName: queueNames.refreshMedia,
        job: buildJob(tokenJobData),
        context: { ...context, mediaMaxVideoBytes }
      });

      expect(result).toMatchObject({
        mediaStatus: "partial",
        mediaAssetsExternalFallback: ["animation"]
      });
      const animationAsset = state.mediaAssets.find((asset) => asset.kind === "animation");
      expect(animationAsset?.statusDetail).toContain("External fallback retained");
    }
  );

  it("never fetches media from a private address", async () => {
    seedCollection();
    seedToken({ imageOriginalUrl: imageUrl });
    vi.mocked(lookup).mockResolvedValueOnce([{ address: "127.0.0.1", family: 4 }] as never);

    const result = await runJob(queueNames.refreshMedia, buildJob(tokenJobData, { attempts: 3 }));

    expect(fetchMock).not.toHaveBeenCalled();
    expect(result).toMatchObject({ mediaStatus: "failed" });
  });
});
