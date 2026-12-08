import { createHash } from "node:crypto";
import { Queue, type Job } from "bullmq";
import type IORedis from "ioredis";
import type { Db, ObjectId } from "mongodb";
import {
  detectNftStandard,
  findContractDeploymentBlock,
  assetFetchUserAgent,
  buildIpfsGatewayUrls,
  buildIpfsRetryUrls,
  getChainPublicClient,
  getRpcUrlForChain,
  hasErc1155TokenTransferActivity,
  hasContractBytecode,
  isSupportedChainId,
  normalizeAssetUri,
  parseIpfsGatewayUrl,
  readCollectionSignalsOnChain,
  readErc721TransfersInRange,
  readErc1155BalanceOf,
  readErc1155TokenExists,
  readErc1155TransfersForTokenInRange,
  readErc1155TransfersInRange,
  readCollectionOnChain,
  readTokenOnChain
} from "@nft-platform/chain";
import { normalizeWalletAddress, type InteractiveMediaType, type TokenAttribute } from "@nft-platform/domain";
import {
  type CollectionDocument,
  createMetadataVersion,
  deleteErc721Ownership,
  deleteTokenAndDependents,
  findAllErc1155BalancesForToken,
  findCollectionByIdentity,
  findMediaAssetsByIds,
  refreshCollectionMaterializedStats,
  listTokens,
  listErc1155Balances,
  findTokenByIdentity,
  replaceErc1155BalancesForToken,
  setCollectionSyncStatus,
  setErc1155BalanceForOwner,
  upsertErc721Ownership,
  upsertCollection,
  upsertMediaAsset,
  upsertQueueBackedJobState,
  upsertToken
} from "@nft-platform/db";
import { bumpReadCacheGenerations, queueNames, type QueueName } from "@nft-platform/queue";
import {
  buildQueueAddOptions,
  refreshCollectionJobSchema,
  refreshMediaJobSchema,
  refreshTokenJobSchema,
  reindexRangeJobSchema,
  type RefreshCollectionJob,
  type RefreshMediaJob,
  type RefreshTokenJob,
  type ReindexRangeJob
} from "@nft-platform/queue";
import {
  buildImageDerivatives,
  buildMediaObjectKeys,
  createStorageClientCandidates,
  isStorageEndpointUnreachableError,
  type StorageConfig,
  uploadStorageObject
} from "@nft-platform/storage";
import { assertSafeRemoteUrl, safeRemoteFetch } from "../safe-remote-fetch";
import { detectSpamText, type SpamTextSignal } from "../spam-heuristic";

type JobProcessingContext = {
  database: Db;
  redisConnection: IORedis;
  /** Where the read cache generations live; the queue connection when no separate cache is set. */
  readCacheConnection?: IORedis;
  rpcUrls: Record<number, string>;
  storage: StorageConfig;
  mediaMaxVideoBytes: number;
  mediaMaxImageBytes: number;
  mediaFetchTimeoutMs: number;
};

const DEFAULT_METADATA_FETCH_TIMEOUT_MS = 10_000;

/**
 * Set from configuration at worker start. A module-level value because the metadata
 * fetch sits several layers below the job context, and threading it through every
 * caller would touch far more than the one place that needs it.
 */
let metadataFetchTimeoutMs = DEFAULT_METADATA_FETCH_TIMEOUT_MS;

export function configureMetadataFetchTimeout(timeoutMs: number): void {
  metadataFetchTimeoutMs = timeoutMs > 0 ? timeoutMs : DEFAULT_METADATA_FETCH_TIMEOUT_MS;
}
const MAX_METADATA_PAYLOAD_BYTES = 1_000_000;

export async function processQueueJob(params: {
  queueName: QueueName;
  job: Job;
  context: JobProcessingContext;
}): Promise<Record<string, unknown>> {
  const queueJobId = params.job.id;

  if (!queueJobId) {
    throw new Error("BullMQ job is missing a stable job id.");
  }

  const timestamp = new Date();
  await upsertQueueBackedJobState(params.context.database, {
    queueJobId,
    type: params.queueName,
    payload: params.job.data as Record<string, unknown>,
    status: "running",
    attempts: params.job.attemptsMade + 1,
    lastError: null,
    updatedAt: timestamp
  });

  try {
    const result = await dispatchJob(params.queueName, params.job, params.context);

    await invalidateReadCacheForJob(params.job, params.context);

    await upsertQueueBackedJobState(params.context.database, {
      queueJobId,
      type: params.queueName,
      payload: params.job.data as Record<string, unknown>,
      status: "done",
      attempts: params.job.attemptsMade + 1,
      lastError: null,
      updatedAt: new Date()
    });

    return result;
  } catch (error) {
    // A job that throws part-way may already have written token or collection state.
    await invalidateReadCacheForJob(params.job, params.context);

    const shouldRetry = isRetryableQueueError(error) && hasRemainingAttempts(params.job);

    await upsertQueueBackedJobState(params.context.database, {
      queueJobId,
      type: params.queueName,
      payload: params.job.data as Record<string, unknown>,
      status: shouldRetry ? "queued" : "failed",
      attempts: params.job.attemptsMade + 1,
      lastError: formatQueueProcessingError(error),
      updatedAt: new Date()
    });

    throw error;
  }
}

/**
 * Every job payload names one collection, and every job may have changed what the read API shows
 * for it, so the read cache generations for that collection (and the global one) are bumped once
 * the job is done. A Redis error here must not fail a job whose database writes already landed;
 * the read cache TTL bounds how long the old entries survive instead.
 */
async function invalidateReadCacheForJob(job: Job, context: JobProcessingContext): Promise<void> {
  const data = job.data as { chainId?: unknown; contractAddress?: unknown } | undefined;

  if (typeof data?.chainId !== "number" || typeof data.contractAddress !== "string") {
    return;
  }

  try {
    await bumpReadCacheGenerations(context.readCacheConnection ?? context.redisConnection, [
      { chainId: data.chainId, contractAddress: data.contractAddress }
    ]);
  } catch (error) {
    console.warn("[worker] read cache invalidation failed", {
      jobId: job.id,
      chainId: data.chainId,
      contractAddress: data.contractAddress,
      error
    });
  }
}

async function dispatchJob(
  queueName: QueueName,
  job: Job,
  context: JobProcessingContext
): Promise<Record<string, unknown>> {
  switch (queueName) {
    case queueNames.refreshCollection:
      return runUnlessCollectionIsDisabled(refreshCollectionJobSchema.parse(job.data), context, (payload) =>
        handleRefreshCollection(payload, context)
      );
    case queueNames.refreshToken:
      return runUnlessCollectionIsDisabled(refreshTokenJobSchema.parse(job.data), context, (payload) =>
        handleRefreshToken(payload, context)
      );
    case queueNames.refreshMedia:
      return runUnlessCollectionIsDisabled(refreshMediaJobSchema.parse(job.data), context, (payload) =>
        handleRefreshMedia(payload, context, job)
      );
    case queueNames.reindexRange:
      return runUnlessCollectionIsDisabled(reindexRangeJobSchema.parse(job.data), context, (payload) =>
        handleReindexRange(payload, context)
      );
    default:
      throw new Error(`Unsupported queue name: ${queueName}`);
  }
}

/**
 * A disabled collection must not cost anything, and jobs for it reach the worker from more places
 * than the public refresh endpoints: the metadata sweep queues them on a timer, read-path
 * revalidation queues them per stale token read, and the chain indexing loop queues reindex ranges.
 * Guarding here rather than at every one of those call sites keeps the switch in one place.
 *
 * The job is reported as done, not failed. Skipping is the intended outcome, and a failure would
 * retry and then sit in the failed list as if something had gone wrong.
 */
async function runUnlessCollectionIsDisabled<TPayload extends { chainId: number; contractAddress: string }>(
  payload: TPayload,
  context: JobProcessingContext,
  run: (payload: TPayload) => Promise<Record<string, unknown>>
): Promise<Record<string, unknown>> {
  const collection = await findCollectionByIdentity({
    database: context.database,
    chainId: payload.chainId,
    contractAddress: payload.contractAddress
  });

  if (collection?.syncStatus === "disabled") {
    console.log("[worker] skipped job for disabled collection", {
      chainId: payload.chainId,
      contractAddress: payload.contractAddress
    });

    return {
      skipped: true,
      reason: "collection_disabled"
    };
  }

  return run(payload);
}

function hasRemainingAttempts(job: Job): boolean {
  const configuredAttempts = typeof job.opts.attempts === "number" && job.opts.attempts > 0 ? job.opts.attempts : 1;
  return job.attemptsMade + 1 < configuredAttempts;
}

function isRetryableQueueError(error: unknown): boolean {
  return error instanceof RetryableQueueError;
}

class RetryableQueueError extends Error {
  readonly retryable = true;

  constructor(message: string) {
    super(message);
    this.name = "RetryableQueueError";
  }
}

function formatQueueProcessingError(error: unknown): string {
  const baseMessage = toNonEmptyErrorMessage(error, "Queue job failed.");
  const mongoValidationDetails = extractMongoValidationDetails(error);

  if (!mongoValidationDetails) {
    return baseMessage;
  }

  return `${baseMessage} | ${mongoValidationDetails}`;
}

function extractMongoValidationDetails(error: unknown): string | null {
  if (!error || typeof error !== "object") {
    return null;
  }

  const candidate = error as {
    code?: unknown;
    codeName?: unknown;
    errInfo?: unknown;
  };

  const isDocumentValidationFailure =
    candidate.code === 121 || candidate.codeName === "DocumentValidationFailure";

  if (!isDocumentValidationFailure) {
    return null;
  }

  const serializedDetails = serializeMongoErrInfo(candidate.errInfo);

  if (!serializedDetails) {
    return "mongo_validation_error";
  }

  return `mongo_validation_error details=${serializedDetails}`;
}

function serializeMongoErrInfo(errInfo: unknown): string | null {
  if (!errInfo) {
    return null;
  }

  try {
    const serialized = JSON.stringify(errInfo);

    if (!serialized || serialized === "{}") {
      return null;
    }

    return serialized.length <= 1200
      ? serialized
      : `${serialized.slice(0, 1200)}...`;
  } catch {
    return null;
  }
}

export function toNonEmptyErrorMessage(value: unknown, fallback: string): string {
  return describeErrorChain(value, 0) || fallback;
}

/**
 * Flattens an error and whatever it wraps into one readable line.
 *
 * fetch throws "TypeError: fetch failed" whose real reason lives in cause, and a
 * connection attempt across several addresses throws an AggregateError whose own
 * message is empty. Reading only error.message turned both into the useless string
 * "AggregateError" -- which was not just unhelpful in the stored statusDetail but
 * also broke retry classification, since that matches on the message text and so
 * treated transient network failures as terminal.
 */
function describeErrorChain(value: unknown, depth: number): string {
  if (depth > 3) {
    return "";
  }

  if (value instanceof AggregateError && value.errors.length > 0) {
    const inner = [
      ...new Set(
        value.errors
          .map((nested) => describeErrorChain(nested, depth + 1))
          .filter((entry) => entry.length > 0)
      )
    ];

    if (inner.length > 0) {
      return inner.join("; ");
    }
  }

  if (value instanceof Error) {
    const parts = [value.message.trim() || value.name];
    const code = (value as { code?: unknown }).code;

    if (typeof code === "string" && !parts[0]?.includes(code)) {
      parts.push(code);
    }

    const cause = describeErrorChain(value.cause, depth + 1);

    if (cause && !parts.some((part) => part.includes(cause))) {
      parts.push(cause);
    }

    return parts.join(": ");
  }

  return String(value ?? "").trim();
}

async function handleRefreshCollection(
  payload: RefreshCollectionJob,
  context: JobProcessingContext
): Promise<Record<string, unknown>> {
  const existingCollection = await findCollectionByIdentity({
    database: context.database,
    chainId: payload.chainId,
    contractAddress: payload.contractAddress
  });
  const collection = await ensureCollectionRegistration(payload, context, existingCollection);
  const materializedStats = await refreshCollectionMaterializedStats({
    database: context.database,
    chainId: collection.chainId,
    contractAddress: collection.contractAddress,
    standard: collection.standard,
    updatedAt: new Date()
  });

  return {
    collectionUpdated: true,
    collectionCreated: !existingCollection,
    indexedTokenCount: materializedStats.indexedTokenCount,
    holderCount: materializedStats.holderCount,
    syncStatus: collection.syncStatus,
    standard: collection.standard,
    deployBlock: collection.deployBlock,
    latestBlock: collection.lastObservedBlock
  };
}

async function ensureCollectionRegistration(
  payload: RefreshCollectionJob,
  context: JobProcessingContext,
  existingCollection?: CollectionDocument | null
): Promise<CollectionDocument> {
  assertSupportedChain(payload.chainId);
  const now = new Date();
  const publicClient = getPublicClientForChain(payload.chainId, context);
  const currentCollection =
    existingCollection ??
    (await findCollectionByIdentity({
      database: context.database,
      chainId: payload.chainId,
      contractAddress: payload.contractAddress
    }));

  const contractHasBytecode = await hasContractBytecode({
    client: publicClient,
    contractAddress: payload.contractAddress
  });

  if (!contractHasBytecode) {
    throw new Error("Address has no deployed contract bytecode on the selected chain.");
  }

  const standard =
    currentCollection?.standard ??
    payload.standard ??
    (await detectNftStandard(
      payload.tokenIdHint
        ? {
            client: publicClient,
            contractAddress: payload.contractAddress,
            tokenIdHint: payload.tokenIdHint
          }
        : {
            client: publicClient,
            contractAddress: payload.contractAddress
          }
    ));

  if (!standard) {
    throw new Error("Unable to detect NFT standard for the collection contract.");
  }

  const [onChainCollection, onChainSignals] = await Promise.all([
    readCollectionOnChain({
      client: publicClient,
      contractAddress: payload.contractAddress,
      standard
    }),
    readCollectionSignalsOnChain({
      client: publicClient,
      contractAddress: payload.contractAddress,
      royaltyTokenIdHint: payload.tokenIdHint ?? null
    })
  ]);
  let collectionMetadata: Awaited<ReturnType<typeof resolveCollectionMetadata>> = null;
  let collectionMetadataError: string | null = null;

  try {
    collectionMetadata = await resolveCollectionMetadata({
      chainId: payload.chainId,
      contractAddress: payload.contractAddress,
      rawUri: onChainCollection.contractUriRaw,
      resolvedUri: onChainCollection.contractUriResolved
    });
  } catch (error) {
    collectionMetadata = null;
    collectionMetadataError = error instanceof Error ? error.message : String(error);
  }
  const deployBlock =
    currentCollection?.deployBlock ??
    (await findContractDeploymentBlock({
      client: publicClient,
      contractAddress: payload.contractAddress,
      latestBlock: onChainCollection.latestBlock
    }));
  const resetIndexedCheckpoint = payload.fullRescan === true;

  await upsertCollection(context.database, {
    chainId: payload.chainId,
    contractAddress: payload.contractAddress,
    standard,
    name: collectionMetadata?.name ?? onChainCollection.name ?? currentCollection?.name ?? null,
    symbol: onChainCollection.symbol ?? currentCollection?.symbol ?? null,
    baseUri: currentCollection?.baseUri ?? null,
    contractUriRaw: onChainCollection.contractUriRaw ?? currentCollection?.contractUriRaw ?? null,
    contractUriResolved: onChainCollection.contractUriResolved ?? currentCollection?.contractUriResolved ?? null,
    creatorName: collectionMetadata?.creatorName ?? currentCollection?.creatorName ?? null,
    creatorAddress: collectionMetadata?.creatorAddress ?? currentCollection?.creatorAddress ?? null,
    contractOwnerAddress: onChainSignals.contractOwnerAddress ?? currentCollection?.contractOwnerAddress ?? null,
    royaltyRecipientAddress:
      onChainSignals.royaltyRecipientAddress ??
      collectionMetadata?.royaltyRecipientAddress ??
      currentCollection?.royaltyRecipientAddress ??
      null,
    royaltyBasisPoints:
      onChainSignals.royaltyBasisPoints ?? collectionMetadata?.royaltyBasisPoints ?? currentCollection?.royaltyBasisPoints ?? null,
    collectionMetadataPayload: collectionMetadata?.payload ?? currentCollection?.collectionMetadataPayload ?? null,
    collectionMetadataHash: collectionMetadata?.payloadHash ?? currentCollection?.collectionMetadataHash ?? null,
    lastCollectionMetadataFetchAt:
      collectionMetadata ? now : currentCollection?.lastCollectionMetadataFetchAt ?? null,
    lastCollectionMetadataError:
      onChainCollection.contractUriResolved && !collectionMetadata
        ? collectionMetadataError ?? currentCollection?.lastCollectionMetadataError ?? "Collection metadata could not be resolved."
        : null,
    description: collectionMetadata?.description ?? currentCollection?.description ?? null,
    externalUrl: collectionMetadata?.externalUrl ?? currentCollection?.externalUrl ?? null,
    imageOriginalUrl: collectionMetadata?.imageOriginalUrl ?? currentCollection?.imageOriginalUrl ?? null,
    bannerImageOriginalUrl:
      collectionMetadata?.bannerImageOriginalUrl ?? currentCollection?.bannerImageOriginalUrl ?? null,
    featuredImageOriginalUrl:
      collectionMetadata?.featuredImageOriginalUrl ?? currentCollection?.featuredImageOriginalUrl ?? null,
    animationOriginalUrl: collectionMetadata?.animationOriginalUrl ?? currentCollection?.animationOriginalUrl ?? null,
    audioOriginalUrl: collectionMetadata?.audioOriginalUrl ?? currentCollection?.audioOriginalUrl ?? null,
    interactiveOriginalUrl:
      collectionMetadata?.interactiveOriginalUrl ?? currentCollection?.interactiveOriginalUrl ?? null,
    totalSupply: onChainCollection.totalSupply ?? currentCollection?.totalSupply ?? null,
    indexedTokenCount: currentCollection?.indexedTokenCount ?? 0,
    deployBlock,
    lastObservedBlock: onChainCollection.latestBlock ?? currentCollection?.lastObservedBlock ?? null,
    lastIndexedBlock: resetIndexedCheckpoint ? null : currentCollection?.lastIndexedBlock ?? null,
    syncStatus: "active",
    lastSyncAt: now,
    createdAt: currentCollection?.createdAt ?? now,
    updatedAt: now
  });

  const registeredCollection = await findCollectionByIdentity({
    database: context.database,
    chainId: payload.chainId,
    contractAddress: payload.contractAddress
  });

  if (!registeredCollection) {
    throw new Error("Collection refresh upsert did not persist the collection document.");
  }

  return registeredCollection;
}

async function handleRefreshToken(
  payload: RefreshTokenJob,
  context: JobProcessingContext
): Promise<Record<string, unknown>> {
  assertSupportedChain(payload.chainId);
  const now = new Date();
  const publicClient = getPublicClientForChain(payload.chainId, context);
  const collection =
    (await findCollectionByIdentity({
      database: context.database,
      chainId: payload.chainId,
      contractAddress: payload.contractAddress
    })) ??
    (await ensureCollectionRegistration(
      {
        chainId: payload.chainId,
        contractAddress: payload.contractAddress,
        tokenIdHint: payload.tokenId,
        fullRescan: false
      },
      context
    ));

  const onChainToken = await readTokenOnChain({
    client: publicClient,
    contractAddress: payload.contractAddress,
    standard: collection.standard,
    tokenId: payload.tokenId
  });

  const existingToken = await findTokenByIdentity({
    database: context.database,
    chainId: payload.chainId,
    contractAddress: payload.contractAddress,
    tokenId: payload.tokenId
  });

  const hasOnChainErc1155Uri =
    collection.standard === "erc1155" &&
    Boolean(onChainToken.metadataUriRaw || onChainToken.metadataUriResolved);

  // Wallet discover names the wallet it asks for. For ERC-1155 its current balance is one eth_call,
  // while rebuilding every holder replays the Transfer logs from the deploy block, which public
  // RPCs refuse for old blocks.
  const requestedOwnerErc1155Balance =
    collection.standard === "erc1155" && payload.ownerAddress
      ? await readErc1155BalanceOf({
          client: publicClient,
          contractAddress: payload.contractAddress,
          tokenId: payload.tokenId,
          ownerAddress: payload.ownerAddress
        })
      : null;
  const usesRequestedOwnerBalance = requestedOwnerErc1155Balance !== null;

  const erc1155TokenExists =
    collection.standard === "erc1155"
      ? requestedOwnerErc1155Balance !== null && requestedOwnerErc1155Balance > 0n
        ? true
        : await detectErc1155TokenExistence({
            // The owner's balance already answered the ownership question, so skip the log scan.
            payload: usesRequestedOwnerBalance ? { ...payload, forceOwnership: false } : payload,
            collection,
            context,
            publicClient,
            onChainToken
          })
      : null;

  if (requestedOwnerErc1155Balance !== null && payload.ownerAddress) {
    await setErc1155BalanceForOwner(context.database, {
      chainId: payload.chainId,
      contractAddress: payload.contractAddress,
      tokenId: payload.tokenId,
      ownerAddress: payload.ownerAddress,
      balance: requestedOwnerErc1155Balance.toString(),
      updatedAt: now
    });
  }

  const shouldMaterializeErc1155Balances =
    collection.standard === "erc1155" &&
    payload.forceOwnership &&
    !usesRequestedOwnerBalance &&
    (onChainToken.supplyQuantity === null || hasOnChainErc1155Uri || erc1155TokenExists === true);

  const erc1155BalanceSnapshot = shouldMaterializeErc1155Balances
    ? await materializeErc1155BalancesForToken({
        chainId: payload.chainId,
        contractAddress: payload.contractAddress,
        tokenId: payload.tokenId,
        collection,
        context,
        updatedAt: now,
        publicClient
      })
    : null;

  if (collection.standard === "erc721" && !onChainToken.ownerAddress) {
    await removeMissingTokenFromReadModel({
      collection,
      existingToken,
      context,
      updatedAt: now
    });

    throw new Error("Token not found on chain.");
  }

  if (collection.standard === "erc1155" && erc1155TokenExists === false) {
    await removeMissingTokenFromReadModel({
      collection,
      existingToken,
      context,
      updatedAt: now
    });

    throw new Error("Token not found on chain.");
  }

  let metadata: Awaited<ReturnType<typeof resolveMetadata>> = null;
  let metadataError: string | null = null;

  try {
    metadata = await resolveMetadata({
      chainId: payload.chainId,
      contractAddress: payload.contractAddress,
      tokenId: payload.tokenId,
      rawUri: onChainToken.metadataUriRaw,
      resolvedUri: onChainToken.metadataUriResolved
    });
  } catch (error) {
    metadataError = error instanceof Error ? error.message : String(error);
  }

  const spamSignal = detectSpamText({
    tokenName: metadata?.name ?? null,
    description: metadata?.description ?? null,
    collectionName: collection.name,
    collectionSymbol: collection.symbol
  });

  if (spamSignal) {
    return quarantineSpamCollection({ payload, collection, context, signal: spamSignal, updatedAt: now });
  }

  const metadataHashChanged = Boolean(
    metadata?.payloadHash && metadata.payloadHash !== existingToken?.metadataHash
  );
  const nextMetadataVersion = metadataHashChanged
    ? (existingToken?.metadataVersion ?? 0) + 1
    : existingToken?.metadataVersion ?? 0;
  const nextMetadataStatus = metadata
    ? "ok"
    : metadataError
      ? "failed"
      : onChainToken.metadataUriResolved
        ? existingToken?.metadataStatus ?? "pending"
      : existingToken?.metadataStatus ?? "pending";
  const nextMediaStatus = metadataHashChanged || payload.forceMetadata
    ? metadata?.hasDownloadableMedia
      ? "pending"
      : metadata?.hasMedia
        ? "ready"
      : metadataError
        ? existingToken?.mediaStatus ?? "failed"
        : existingToken?.mediaStatus ?? "pending"
    : existingToken?.mediaStatus ?? "pending";
  const nextOwnerStateVersion =
    (existingToken?.ownerStateVersion ?? 0) +
    (payload.forceOwnership || Boolean(onChainToken.ownerAddress) ? 1 : 0);

  await upsertToken(context.database, {
    chainId: payload.chainId,
    contractAddress: payload.contractAddress,
    tokenId: payload.tokenId,
    standard: existingToken?.standard ?? collection.standard,
    metadataUriRaw: onChainToken.metadataUriRaw,
    metadataUriResolved: onChainToken.metadataUriResolved,
    supplyQuantity:
      onChainToken.supplyQuantity ?? erc1155BalanceSnapshot?.totalQuantity ?? existingToken?.supplyQuantity ?? null,
    metadataStatus: nextMetadataStatus,
    metadataVersion: nextMetadataVersion,
    metadataHash: metadata?.payloadHash ?? existingToken?.metadataHash ?? null,
    metadataPayload: metadata?.payload ?? existingToken?.metadataPayload ?? null,
    lastMetadataError: metadata ? null : metadataError ?? existingToken?.lastMetadataError ?? null,
    name: metadata?.name ?? existingToken?.name ?? null,
    description: metadata?.description ?? existingToken?.description ?? null,
    externalUrl: metadata?.externalUrl ?? existingToken?.externalUrl ?? null,
    imageOriginalUrl: metadata?.imageOriginalUrl ?? existingToken?.imageOriginalUrl ?? null,
    imageAssetId: resolveNextMediaAssetId({
      existingAssetId: existingToken?.imageAssetId ?? null,
      existingSourceUrl: existingToken?.imageOriginalUrl ?? null,
      nextSourceUrl: metadata?.imageOriginalUrl ?? existingToken?.imageOriginalUrl ?? null,
      shouldReconcile: metadataHashChanged || payload.forceMetadata
    }),
    animationOriginalUrl: metadata?.animationOriginalUrl ?? existingToken?.animationOriginalUrl ?? null,
    animationAssetId: resolveNextMediaAssetId({
      existingAssetId: existingToken?.animationAssetId ?? null,
      existingSourceUrl: existingToken?.animationOriginalUrl ?? null,
      nextSourceUrl: metadata?.animationOriginalUrl ?? existingToken?.animationOriginalUrl ?? null,
      shouldReconcile: metadataHashChanged || payload.forceMetadata
    }),
    audioOriginalUrl: metadata?.audioOriginalUrl ?? existingToken?.audioOriginalUrl ?? null,
    audioAssetId: resolveNextMediaAssetId({
      existingAssetId: existingToken?.audioAssetId ?? null,
      existingSourceUrl: existingToken?.audioOriginalUrl ?? null,
      nextSourceUrl: metadata?.audioOriginalUrl ?? existingToken?.audioOriginalUrl ?? null,
      shouldReconcile: metadataHashChanged || payload.forceMetadata
    }),
    interactiveOriginalUrl: metadata?.interactiveOriginalUrl ?? existingToken?.interactiveOriginalUrl ?? null,
    interactiveMediaType: metadata?.interactiveMediaType ?? existingToken?.interactiveMediaType ?? null,
    attributes: metadata?.attributes ?? existingToken?.attributes ?? [],
    mediaStatus: nextMediaStatus,
    ownerStateVersion: nextOwnerStateVersion,
    lastMetadataFetchAt: metadata || metadataError ? now : existingToken?.lastMetadataFetchAt ?? null,
    lastMediaProcessAt: existingToken?.lastMediaProcessAt ?? null,
    createdAt: existingToken?.createdAt ?? now,
    updatedAt: now
  });

  const persistedToken = await findTokenByIdentity({
    database: context.database,
    chainId: payload.chainId,
    contractAddress: payload.contractAddress,
    tokenId: payload.tokenId
  });

  if (!persistedToken) {
    throw new Error("Token refresh upsert did not persist the token document.");
  }

  if (metadataHashChanged && metadata) {
    await createMetadataVersion(context.database, {
      tokenRef: persistedToken._id,
      version: nextMetadataVersion,
      sourceUri: onChainToken.metadataUriResolved ?? onChainToken.metadataUriRaw ?? "unknown",
      payload: metadata.payload,
      payloadHash: metadata.payloadHash,
      fetchedAt: now
    });
  }

  const shouldForceMediaDownload = metadata?.hasDownloadableMedia
    ? await resolveForceMediaDownload({
        database: context.database,
        token: persistedToken,
        forceMetadata: payload.forceMetadata
      })
    : false;

  if (collection.standard === "erc721" && onChainToken.ownerAddress) {
    await upsertErc721Ownership(context.database, {
      chainId: payload.chainId,
      contractAddress: payload.contractAddress,
      tokenId: payload.tokenId,
      ownerAddress: onChainToken.ownerAddress,
      updatedAt: now
    });
  }

  if (metadata?.hasDownloadableMedia) {
    await enqueueFollowUpMediaRefresh({
      redisConnection: context.redisConnection,
      payload: {
        chainId: payload.chainId,
        contractAddress: payload.contractAddress,
        tokenId: payload.tokenId,
        forceDownload: shouldForceMediaDownload
      }
    });
  }

  await upsertCollection(context.database, {
    chainId: collection.chainId,
    contractAddress: collection.contractAddress,
    standard: collection.standard,
    name: collection.name,
    symbol: collection.symbol,
    baseUri: collection.baseUri,
    contractUriRaw: collection.contractUriRaw,
    contractUriResolved: collection.contractUriResolved,
    creatorName: collection.creatorName,
    creatorAddress: collection.creatorAddress,
    contractOwnerAddress: collection.contractOwnerAddress,
    royaltyRecipientAddress: collection.royaltyRecipientAddress,
    royaltyBasisPoints: collection.royaltyBasisPoints,
    collectionMetadataPayload: collection.collectionMetadataPayload,
    collectionMetadataHash: collection.collectionMetadataHash,
    lastCollectionMetadataFetchAt: collection.lastCollectionMetadataFetchAt,
    lastCollectionMetadataError: collection.lastCollectionMetadataError,
    description: collection.description,
    externalUrl: collection.externalUrl,
    imageOriginalUrl: collection.imageOriginalUrl,
    bannerImageOriginalUrl: collection.bannerImageOriginalUrl,
    featuredImageOriginalUrl: collection.featuredImageOriginalUrl,
    animationOriginalUrl: collection.animationOriginalUrl,
    audioOriginalUrl: collection.audioOriginalUrl,
    interactiveOriginalUrl: collection.interactiveOriginalUrl,
    totalSupply: collection.totalSupply,
    indexedTokenCount: collection.indexedTokenCount,
    deployBlock: collection.deployBlock,
    lastObservedBlock: collection.lastObservedBlock,
    lastIndexedBlock: collection.lastIndexedBlock,
    syncStatus: collection.syncStatus,
    lastSyncAt: now,
    createdAt: collection.createdAt,
    updatedAt: now
  });

  await refreshCollectionMaterializedStats({
    database: context.database,
    chainId: collection.chainId,
    contractAddress: collection.contractAddress,
    standard: collection.standard,
    updatedAt: now
  });

  return {
    tokenUpdated: true,
    tokenCreated: !existingToken,
    metadataStatus: nextMetadataStatus,
    metadataVersion: nextMetadataVersion,
    ownerStateVersion: nextOwnerStateVersion,
    ownerAddress: onChainToken.ownerAddress,
    metadataUriResolved: onChainToken.metadataUriResolved,
    metadataError
  };
}

async function resolveForceMediaDownload(params: {
  database: Db;
  token: Awaited<ReturnType<typeof findTokenByIdentity>>;
  forceMetadata: boolean;
}): Promise<boolean> {
  if (!params.token) {
    return params.forceMetadata;
  }

  if (params.forceMetadata || params.token.mediaStatus === "failed") {
    return true;
  }

  if (!params.token.imageAssetId) {
    return false;
  }

  const [imageAsset] = await findMediaAssetsByIds({
    database: params.database,
    assetIds: [params.token.imageAssetId]
  });

  return shouldBackfillImageDerivatives(imageAsset);
}

function shouldBackfillImageDerivatives(
  imageAsset: Awaited<ReturnType<typeof findMediaAssetsByIds>>[number] | undefined
): boolean {
  if (!imageAsset || imageAsset.kind !== "image" || imageAsset.status !== "ready") {
    return false;
  }

  if (!imageAsset.cdnUrlOriginal || !imageAsset.mimeType?.startsWith("image/")) {
    return false;
  }

  const normalizedMimeType = imageAsset.mimeType.split(";")[0]?.trim().toLowerCase();

  if (normalizedMimeType === "image/svg+xml") {
    return false;
  }

  return !imageAsset.cdnUrlOptimized || !imageAsset.cdnUrlThumbnail;
}

/**
 * A scam airdrop is a property of the whole contract, not of one token: drop what this job wrote
 * for it and disable the collection, so every later job and wallet discover for it is refused.
 * An operator can re-enable it through the collection status endpoint if the heuristic was wrong.
 */
async function quarantineSpamCollection(params: {
  payload: RefreshTokenJob;
  collection: CollectionDocument;
  context: JobProcessingContext;
  signal: SpamTextSignal;
  updatedAt: Date;
}): Promise<Record<string, unknown>> {
  await deleteTokenAndDependents({
    database: params.context.database,
    chainId: params.payload.chainId,
    contractAddress: params.payload.contractAddress,
    tokenId: params.payload.tokenId
  });
  await setCollectionSyncStatus({
    database: params.context.database,
    chainId: params.payload.chainId,
    contractAddress: params.payload.contractAddress,
    syncStatus: "disabled",
    updatedAt: params.updatedAt
  });

  console.log("[worker] disabled spam collection", {
    chainId: params.payload.chainId,
    contractAddress: params.payload.contractAddress,
    tokenId: params.payload.tokenId,
    signal: params.signal
  });

  return {
    skipped: true,
    reason: "spam",
    signal: params.signal
  };
}

async function removeMissingTokenFromReadModel(params: {
  collection: CollectionDocument;
  existingToken: Awaited<ReturnType<typeof findTokenByIdentity>>;
  context: JobProcessingContext;
  updatedAt: Date;
}): Promise<void> {
  if (!params.existingToken) {
    return;
  }

  await deleteTokenAndDependents({
    database: params.context.database,
    chainId: params.existingToken.chainId,
    contractAddress: params.existingToken.contractAddress,
    tokenId: params.existingToken.tokenId
  });

  await upsertCollection(params.context.database, {
    chainId: params.collection.chainId,
    contractAddress: params.collection.contractAddress,
    standard: params.collection.standard,
    name: params.collection.name,
    symbol: params.collection.symbol,
    baseUri: params.collection.baseUri,
    contractUriRaw: params.collection.contractUriRaw,
    contractUriResolved: params.collection.contractUriResolved,
    creatorName: params.collection.creatorName,
    creatorAddress: params.collection.creatorAddress,
    contractOwnerAddress: params.collection.contractOwnerAddress,
    royaltyRecipientAddress: params.collection.royaltyRecipientAddress,
    royaltyBasisPoints: params.collection.royaltyBasisPoints,
    collectionMetadataPayload: params.collection.collectionMetadataPayload,
    collectionMetadataHash: params.collection.collectionMetadataHash,
    lastCollectionMetadataFetchAt: params.collection.lastCollectionMetadataFetchAt,
    lastCollectionMetadataError: params.collection.lastCollectionMetadataError,
    description: params.collection.description,
    externalUrl: params.collection.externalUrl,
    imageOriginalUrl: params.collection.imageOriginalUrl,
    bannerImageOriginalUrl: params.collection.bannerImageOriginalUrl,
    featuredImageOriginalUrl: params.collection.featuredImageOriginalUrl,
    animationOriginalUrl: params.collection.animationOriginalUrl,
    audioOriginalUrl: params.collection.audioOriginalUrl,
    interactiveOriginalUrl: params.collection.interactiveOriginalUrl,
    totalSupply: params.collection.totalSupply,
    indexedTokenCount: params.collection.indexedTokenCount,
    deployBlock: params.collection.deployBlock,
    lastObservedBlock: params.collection.lastObservedBlock,
    lastIndexedBlock: params.collection.lastIndexedBlock,
    syncStatus: params.collection.syncStatus,
    lastSyncAt: params.updatedAt,
    createdAt: params.collection.createdAt,
    updatedAt: params.updatedAt
  });

  await refreshCollectionMaterializedStats({
    database: params.context.database,
    chainId: params.collection.chainId,
    contractAddress: params.collection.contractAddress,
    standard: params.collection.standard,
    updatedAt: params.updatedAt
  });
}

async function materializeErc1155BalancesForToken(params: {
  chainId: number;
  contractAddress: string;
  tokenId: string;
  collection: CollectionDocument;
  context: JobProcessingContext;
  updatedAt: Date;
  publicClient: ReturnType<typeof getPublicClientForChain>;
}): Promise<{ holderCount: number; totalQuantity: string } | null> {
  if (params.collection.deployBlock === null) {
    return null;
  }

  const latestBlock = await params.publicClient
    .getBlockNumber()
    .then((value) => Number(value))
    .catch(() => null);

  if (latestBlock === null || latestBlock < params.collection.deployBlock) {
    return null;
  }

  const transfers = await readErc1155TransfersForTokenInRange({
    client: params.publicClient,
    contractAddress: params.contractAddress,
    tokenId: params.tokenId,
    fromBlock: params.collection.deployBlock,
    toBlock: latestBlock
  });
  const balancesByOwner = new Map<string, bigint>();

  for (const transfer of transfers) {
    applyErc1155TokenBalanceDelta({
      balancesByOwner,
      ownerAddress: transfer.fromAddress,
      delta: -BigInt(transfer.value)
    });
    applyErc1155TokenBalanceDelta({
      balancesByOwner,
      ownerAddress: transfer.toAddress,
      delta: BigInt(transfer.value)
    });
  }

  await replaceErc1155BalancesForToken(params.context.database, {
    chainId: params.chainId,
    contractAddress: params.contractAddress,
    tokenId: params.tokenId,
    balances: [...balancesByOwner.entries()].map(([ownerAddress, balance]) => ({
      chainId: params.chainId,
      contractAddress: params.contractAddress,
      tokenId: params.tokenId,
      ownerAddress,
      balance: balance.toString(),
      updatedAt: params.updatedAt
    }))
  });

  const totalQuantity = [...balancesByOwner.values()]
    .filter((balance) => balance > 0n)
    .reduce((total, balance) => total + balance, 0n);

  return {
    holderCount: [...balancesByOwner.values()].filter((balance) => balance > 0n).length,
    totalQuantity: totalQuantity.toString()
  };
}

async function detectErc1155TokenExistence(params: {
  payload: RefreshTokenJob;
  collection: CollectionDocument;
  context: JobProcessingContext;
  publicClient: ReturnType<typeof getPublicClientForChain>;
  onChainToken: {
    supplyQuantity: string | null;
  };
}): Promise<boolean | null> {
  const existingBalances = await listErc1155Balances({
    database: params.context.database,
    chainId: params.payload.chainId,
    contractAddress: params.payload.contractAddress,
    tokenId: params.payload.tokenId,
    limit: 1
  });

  if (existingBalances.length > 0) {
    return true;
  }

  if (params.onChainToken.supplyQuantity !== null && BigInt(params.onChainToken.supplyQuantity) > 0n) {
    return true;
  }

  if (params.collection.deployBlock === null) {
    return null;
  }

  const latestBlock = await params.publicClient
    .getBlockNumber()
    .then((value) => Number(value))
    .catch(() => null);

  if (latestBlock === null || latestBlock < params.collection.deployBlock) {
    return null;
  }

  const existsOnChain = await readErc1155TokenExists({
    client: params.publicClient,
    contractAddress: params.payload.contractAddress,
    tokenId: params.payload.tokenId
  });

  if (existsOnChain === true) {
    return true;
  }

  // For default discovery flows, avoid an expensive full-history scan.
  // Deep transfer activity checks are only used when ownership hydration is explicitly requested.
  if (!params.payload.forceOwnership) {
    return null;
  }

  return hasErc1155TokenTransferActivity({
    client: params.publicClient,
    contractAddress: params.payload.contractAddress,
    tokenId: params.payload.tokenId,
    fromBlock: params.collection.deployBlock,
    toBlock: latestBlock
  });
}

function resolveNextMediaAssetId(params: {
  existingAssetId: ObjectId | null;
  existingSourceUrl: string | null;
  nextSourceUrl: string | null;
  shouldReconcile: boolean;
}): ObjectId | null {
  if (!params.shouldReconcile) {
    return params.existingAssetId;
  }

  if (params.existingSourceUrl === params.nextSourceUrl) {
    return params.existingAssetId;
  }

  return null;
}

async function handleRefreshMedia(
  payload: RefreshMediaJob,
  context: JobProcessingContext,
  job: Job
): Promise<Record<string, unknown>> {
  assertSupportedChain(payload.chainId);
  const now = new Date();
  const shouldScheduleRetry = hasRemainingAttempts(job);
  const token = await findTokenByIdentity({
    database: context.database,
    chainId: payload.chainId,
    contractAddress: payload.contractAddress,
    tokenId: payload.tokenId
  });

  if (!token) {
    throw new Error("Token does not exist for media refresh.");
  }

  const mediaSources = [
    token.imageOriginalUrl ? { kind: "image" as const, sourceUrl: token.imageOriginalUrl } : null,
    token.animationOriginalUrl
      ? { kind: "animation" as const, sourceUrl: token.animationOriginalUrl }
      : null,
    token.audioOriginalUrl ? { kind: "audio" as const, sourceUrl: token.audioOriginalUrl } : null
  ].filter((entry): entry is { kind: "image" | "animation" | "audio"; sourceUrl: string } =>
    Boolean(entry)
  );

  if (mediaSources.length === 0) {
    throw new Error("Token has no media sources to process.");
  }

  const storageClients = createStorageClientCandidates(context.storage);
  const assetIdsByKind: Partial<Record<"image" | "animation" | "audio", typeof token._id>> = {};
  const failedKinds: Array<"image" | "animation" | "audio"> = [];
  const retryPendingKinds: Array<"image" | "animation" | "audio"> = [];
  const externalFallbackKinds: Array<"image" | "animation" | "audio"> = [];
  let successfulUploads = 0;

  for (const mediaSource of mediaSources) {
    try {
      const normalizedSourceUrl = normalizeAssetUri(mediaSource.sourceUrl);
      const downloadedMedia = await loadMediaSource({
        sourceUrl: normalizedSourceUrl,
        kind: mediaSource.kind,
        mediaMaxVideoBytes: context.mediaMaxVideoBytes,
        mediaMaxImageBytes: context.mediaMaxImageBytes,
        mediaFetchTimeoutMs: context.mediaFetchTimeoutMs
      });
      const checksumSha256 = createHash("sha256").update(downloadedMedia.bytes).digest("hex");
      const objectKeys = buildMediaObjectKeys({
        chainId: token.chainId,
        contractAddress: token.contractAddress,
        tokenId: token.tokenId,
        kind: mediaSource.kind,
        checksumSha256
      });
      const uploadResult = await uploadStorageObjectWithEndpointFallback({
        clients: storageClients,
        config: context.storage,
        key: objectKeys.original,
        body: downloadedMedia.bytes,
        contentType: downloadedMedia.mimeType,
        cacheControl: "public, max-age=31536000, immutable"
      });
      const imageDerivatives = await maybeBuildImageDerivatives({
        kind: mediaSource.kind,
        mimeType: downloadedMedia.mimeType,
        bytes: downloadedMedia.bytes
      });
      const optimizedUploadResult = imageDerivatives
        ? await uploadStorageObjectWithEndpointFallback({
            clients: storageClients,
            config: context.storage,
            key: objectKeys.optimized,
            body: imageDerivatives.optimized.bytes,
            contentType: imageDerivatives.optimized.contentType,
            cacheControl: "public, max-age=31536000, immutable"
          })
        : null;
      const thumbnailUploadResult = imageDerivatives
        ? await uploadStorageObjectWithEndpointFallback({
            clients: storageClients,
            config: context.storage,
            key: objectKeys.thumbnail,
            body: imageDerivatives.thumbnail.bytes,
            contentType: imageDerivatives.thumbnail.contentType,
            cacheControl: "public, max-age=31536000, immutable"
          })
        : null;
      const mediaAsset = await upsertMediaAsset(context.database, {
        tokenRef: token._id,
        kind: mediaSource.kind,
        sourceUrl: normalizedSourceUrl,
        storageKeyOriginal: objectKeys.original,
        storageKeyOptimized: optimizedUploadResult ? objectKeys.optimized : null,
        storageKeyThumbnail: thumbnailUploadResult ? objectKeys.thumbnail : null,
        cdnUrlOriginal: uploadResult.publicUrl,
        cdnUrlOptimized: optimizedUploadResult?.publicUrl ?? null,
        cdnUrlThumbnail: thumbnailUploadResult?.publicUrl ?? null,
        mimeType: downloadedMedia.mimeType,
        sizeBytes: downloadedMedia.sizeBytes,
        checksumSha256,
        width: imageDerivatives?.width ?? null,
        height: imageDerivatives?.height ?? null,
        durationSec: null,
        status: "ready",
        statusDetail: null,
        createdAt: now,
        updatedAt: new Date()
      });

      assetIdsByKind[mediaSource.kind] = mediaAsset._id;
      successfulUploads += 1;
    } catch (error) {
      const failure = classifyMediaProcessingFailure({
        kind: mediaSource.kind,
        error,
        mediaMaxVideoBytes: context.mediaMaxVideoBytes,
        sourceUrl: mediaSource.sourceUrl,
        shouldScheduleRetry
      });

      if (shouldKeepExternalMediaFallback({ kind: mediaSource.kind, error })) {
        externalFallbackKinds.push(mediaSource.kind);
      }

      if (failure.retryScheduled) {
        retryPendingKinds.push(mediaSource.kind);
      } else {
        failedKinds.push(mediaSource.kind);
      }

        const normalizedSourceUrl = normalizeAssetUri(mediaSource.sourceUrl);
        const fallbackChecksum = createHash("sha256").update(normalizedSourceUrl).digest("hex");
        const fallbackObjectKeys = buildMediaObjectKeys({
          chainId: token.chainId,
          contractAddress: token.contractAddress,
          tokenId: token.tokenId,
          kind: mediaSource.kind,
          checksumSha256: fallbackChecksum
        });

        await upsertMediaAsset(context.database, {
          tokenRef: token._id,
          kind: mediaSource.kind,
          sourceUrl: normalizedSourceUrl,
          storageKeyOriginal: fallbackObjectKeys.original,
          storageKeyOptimized: null,
          storageKeyThumbnail: null,
          cdnUrlOriginal: null,
          cdnUrlOptimized: null,
          cdnUrlThumbnail: null,
          mimeType: null,
          sizeBytes: null,
          checksumSha256: null,
          width: null,
          height: null,
          durationSec: null,
          status: failure.assetStatus,
          statusDetail: failure.statusDetail,
          createdAt: now,
          updatedAt: new Date()
        });
    }
  }

  const nextImageAssetId = assetIdsByKind.image ?? (failedKinds.includes("image") ? token.imageAssetId : token.imageAssetId);
  const nextAnimationAssetId =
    assetIdsByKind.animation ?? (failedKinds.includes("animation") ? token.animationAssetId : token.animationAssetId);
  const nextAudioAssetId = assetIdsByKind.audio ?? (failedKinds.includes("audio") ? token.audioAssetId : token.audioAssetId);
  const nextMediaStatus =
    retryPendingKinds.length > 0
      ? successfulUploads > 0 || externalFallbackKinds.length > 0
        ? "partial"
        : "processing"
      : failedKinds.length === 0
      ? successfulUploads > 0
        ? "ready"
        : "failed"
      : successfulUploads > 0 || externalFallbackKinds.length > 0
        ? "partial"
        : "failed";

  await upsertToken(context.database, {
    chainId: token.chainId,
    contractAddress: token.contractAddress,
    tokenId: token.tokenId,
    standard: token.standard,
    metadataUriRaw: token.metadataUriRaw,
    metadataUriResolved: token.metadataUriResolved,
    supplyQuantity: token.supplyQuantity,
    metadataStatus: token.metadataStatus,
    metadataVersion: token.metadataVersion,
    metadataHash: token.metadataHash,
    metadataPayload: token.metadataPayload,
    lastMetadataError: token.lastMetadataError,
    name: token.name,
    description: token.description,
    externalUrl: token.externalUrl,
    imageOriginalUrl: token.imageOriginalUrl,
    imageAssetId: nextImageAssetId,
    animationOriginalUrl: token.animationOriginalUrl,
    animationAssetId: nextAnimationAssetId,
    audioOriginalUrl: token.audioOriginalUrl,
    audioAssetId: nextAudioAssetId,
    interactiveOriginalUrl: token.interactiveOriginalUrl,
    interactiveMediaType: token.interactiveMediaType,
    attributes: token.attributes,
    mediaStatus: nextMediaStatus,
    ownerStateVersion: token.ownerStateVersion,
    lastMetadataFetchAt: token.lastMetadataFetchAt,
    lastMediaProcessAt: now,
    createdAt: token.createdAt,
    updatedAt: now
  });

  if (retryPendingKinds.length > 0) {
    throw new RetryableQueueError(
      `Temporary media fetch failure for ${retryPendingKinds.join(", ")}; retry scheduled while the source remains available.`
    );
  }

  return {
    mediaAssetsUploaded: successfulUploads,
    mediaAssetsFailed: failedKinds,
    mediaAssetsRetryPending: retryPendingKinds,
    mediaAssetsExternalFallback: externalFallbackKinds,
    mediaStatus: nextMediaStatus,
    forceDownload: payload.forceDownload
  };
}

function shouldKeepExternalMediaFallback(params: {
  kind: "image" | "animation" | "audio";
  error: unknown;
}): boolean {
  const message = params.error instanceof Error ? params.error.message : String(params.error ?? "");

  // Matches any limit, not the 25 MB default: since MEDIA_MAX_VIDEO_BYTES became
  // configurable the message names the configured size, and a fixed "25 MB" here
  // silently dropped the fallback on every instance with a different limit.
  return params.kind === "animation" && message.includes("safety limit");
}

async function handleReindexRange(
  payload: ReindexRangeJob,
  context: JobProcessingContext
): Promise<Record<string, unknown>> {
  assertSupportedChain(payload.chainId);

  if (payload.fromBlock > payload.toBlock) {
    throw new Error("fromBlock must be less than or equal to toBlock.");
  }

  const now = new Date();
  const collection =
    (await findCollectionByIdentity({
      database: context.database,
      chainId: payload.chainId,
      contractAddress: payload.contractAddress
    })) ??
    (await ensureCollectionRegistration(
      { chainId: payload.chainId, contractAddress: payload.contractAddress, fullRescan: false },
      context,
      null
    ));

  const ownerSyncResult =
    collection.standard === "erc1155"
      ? await materializeErc1155Balances({
          payload,
          chainId: collection.chainId,
          contractAddress: collection.contractAddress,
          deployBlock: collection.deployBlock,
          context,
          updatedAt: now
        })
      : collection.standard === "erc721"
        ? await materializeErc721Ownership({
            payload,
            chainId: collection.chainId,
            contractAddress: collection.contractAddress,
            deployBlock: collection.deployBlock,
            context,
            updatedAt: now
          })
        : null;
  const erc1155QuantitySyncResult =
    collection.standard === "erc1155"
      ? await refreshKnownErc1155TokenQuantities({
          collection,
          context,
          updatedAt: now
        })
      : null;

  await upsertCollection(context.database, {
    chainId: collection.chainId,
    contractAddress: collection.contractAddress,
    standard: collection.standard,
    name: collection.name,
    symbol: collection.symbol,
    baseUri: collection.baseUri,
    contractUriRaw: collection.contractUriRaw,
    contractUriResolved: collection.contractUriResolved,
    creatorName: collection.creatorName,
    creatorAddress: collection.creatorAddress,
    contractOwnerAddress: collection.contractOwnerAddress,
    royaltyRecipientAddress: collection.royaltyRecipientAddress,
    royaltyBasisPoints: collection.royaltyBasisPoints,
    collectionMetadataPayload: collection.collectionMetadataPayload,
    collectionMetadataHash: collection.collectionMetadataHash,
    lastCollectionMetadataFetchAt: collection.lastCollectionMetadataFetchAt,
    lastCollectionMetadataError: collection.lastCollectionMetadataError,
    description: collection.description,
    externalUrl: collection.externalUrl,
    imageOriginalUrl: collection.imageOriginalUrl,
    bannerImageOriginalUrl: collection.bannerImageOriginalUrl,
    featuredImageOriginalUrl: collection.featuredImageOriginalUrl,
    animationOriginalUrl: collection.animationOriginalUrl,
    audioOriginalUrl: collection.audioOriginalUrl,
    interactiveOriginalUrl: collection.interactiveOriginalUrl,
    totalSupply: collection.totalSupply,
    indexedTokenCount: collection.indexedTokenCount,
    deployBlock: collection.deployBlock,
    lastObservedBlock: Math.max(collection.lastObservedBlock ?? 0, payload.toBlock),
    lastIndexedBlock: Math.max(collection.lastIndexedBlock ?? 0, payload.toBlock),
    syncStatus: "active",
    lastSyncAt: now,
    createdAt: collection.createdAt,
    updatedAt: now
  });

  // Ownership changed across the reindexed range, so the derived counters are recomputed here
  // rather than left for the next read to work out.
  const materializedStats = await refreshCollectionMaterializedStats({
    database: context.database,
    chainId: collection.chainId,
    contractAddress: collection.contractAddress,
    standard: collection.standard,
    updatedAt: now
  });

  return {
    reindexed: true,
    fromBlock: payload.fromBlock,
    toBlock: payload.toBlock,
    ownerSync: ownerSyncResult,
    quantitySync: erc1155QuantitySyncResult,
    indexedTokenCount: materializedStats.indexedTokenCount,
    holderCount: materializedStats.holderCount
  };
}

async function refreshKnownErc1155TokenQuantities(params: {
  collection: CollectionDocument;
  context: JobProcessingContext;
  updatedAt: Date;
}): Promise<{
  processedTokenCount: number;
  positiveSupplyTokenCount: number;
  updatedTokenCount: number;
}> {
  if (params.collection.indexedTokenCount <= 0) {
    return {
      processedTokenCount: 0,
      positiveSupplyTokenCount: 0,
      updatedTokenCount: 0
    };
  }

  const publicClient = getPublicClientForChain(params.collection.chainId, params.context);
  const knownTokens = await listTokens({
    database: params.context.database,
    chainId: params.collection.chainId,
    contractAddress: params.collection.contractAddress,
    limit: params.collection.indexedTokenCount
  });
  let positiveSupplyTokenCount = 0;
  let updatedTokenCount = 0;

  for (const token of knownTokens) {
    const onChainToken = await readTokenOnChain({
      client: publicClient,
      contractAddress: params.collection.contractAddress,
      standard: "erc1155",
      tokenId: token.tokenId
    });
    const nextSupplyQuantity = onChainToken.supplyQuantity ?? token.supplyQuantity;

    if (nextSupplyQuantity !== null && BigInt(nextSupplyQuantity) > 0n) {
      positiveSupplyTokenCount += 1;
    }

    if (nextSupplyQuantity === token.supplyQuantity) {
      continue;
    }

    await upsertToken(params.context.database, {
      chainId: token.chainId,
      contractAddress: token.contractAddress,
      tokenId: token.tokenId,
      standard: token.standard,
      metadataUriRaw: token.metadataUriRaw,
      metadataUriResolved: token.metadataUriResolved,
      supplyQuantity: nextSupplyQuantity,
      metadataStatus: token.metadataStatus,
      metadataVersion: token.metadataVersion,
      metadataHash: token.metadataHash,
      metadataPayload: token.metadataPayload,
      lastMetadataError: token.lastMetadataError,
      name: token.name,
      description: token.description,
      externalUrl: token.externalUrl,
      imageOriginalUrl: token.imageOriginalUrl,
      imageAssetId: token.imageAssetId,
      animationOriginalUrl: token.animationOriginalUrl,
      animationAssetId: token.animationAssetId,
      audioOriginalUrl: token.audioOriginalUrl,
      audioAssetId: token.audioAssetId,
      interactiveOriginalUrl: token.interactiveOriginalUrl,
      interactiveMediaType: token.interactiveMediaType,
      attributes: token.attributes,
      mediaStatus: token.mediaStatus,
      ownerStateVersion: token.ownerStateVersion,
      lastMetadataFetchAt: token.lastMetadataFetchAt,
      lastMediaProcessAt: token.lastMediaProcessAt,
      createdAt: token.createdAt,
      updatedAt: params.updatedAt
    });
    updatedTokenCount += 1;
  }

  return {
    processedTokenCount: knownTokens.length,
    positiveSupplyTokenCount,
    updatedTokenCount
  };
}

async function materializeErc1155Balances(params: {
  payload: ReindexRangeJob;
  chainId: number;
  contractAddress: string;
  deployBlock: number | null;
  context: JobProcessingContext;
  updatedAt: Date;
}): Promise<{
  replayedFromBlock: number;
  snapshotBlock: number;
  holderCount: number;
  tokenCount: number;
  affectedTokens: string[];
}> {
  const publicClient = getPublicClientForChain(params.chainId, params.context);
  const transfers = await readErc1155TransfersInRange({
    client: publicClient,
    contractAddress: params.contractAddress,
    fromBlock: params.payload.fromBlock,
    toBlock: params.payload.toBlock
  });

  // Build per-token delta maps: tokenId -> ownerAddress -> delta (bigint)
  const deltasByToken = new Map<string, Map<string, bigint>>();

  for (const transfer of transfers) {
    let tokenDeltas = deltasByToken.get(transfer.tokenId);

    if (!tokenDeltas) {
      tokenDeltas = new Map();
      deltasByToken.set(transfer.tokenId, tokenDeltas);
    }

    applyErc1155BalanceDeltaToMap(tokenDeltas, transfer.fromAddress, -BigInt(transfer.value));
    applyErc1155BalanceDeltaToMap(tokenDeltas, transfer.toAddress, BigInt(transfer.value));
  }

  const affectedTokens = [...deltasByToken.keys()];
  let totalHolderCount = 0;

  for (const [tokenId, deltas] of deltasByToken) {
    // Read current DB balances for this token and apply the new deltas on top.
    const existingBalances = await findAllErc1155BalancesForToken({
      database: params.context.database,
      chainId: params.chainId,
      contractAddress: params.contractAddress,
      tokenId
    });
    const balanceMap = new Map<string, bigint>(
      existingBalances.map((doc) => [doc.ownerAddress, BigInt(doc.balance)])
    );

    for (const [ownerAddress, delta] of deltas) {
      const next = (balanceMap.get(ownerAddress) ?? 0n) + delta;

      if (next <= 0n) {
        balanceMap.delete(ownerAddress);
      } else {
        balanceMap.set(ownerAddress, next);
      }
    }

    totalHolderCount += balanceMap.size;

    await replaceErc1155BalancesForToken(params.context.database, {
      chainId: params.chainId,
      contractAddress: params.contractAddress,
      tokenId,
      balances: [...balanceMap.entries()].map(([ownerAddress, balance]) => ({
        chainId: params.chainId,
        contractAddress: params.contractAddress,
        tokenId,
        ownerAddress,
        balance: balance.toString(),
        updatedAt: params.updatedAt
      }))
    });
  }

  await Promise.all(
    affectedTokens.map((tokenId) =>
      bumpTokenOwnerStateVersion({
        database: params.context.database,
        chainId: params.chainId,
        contractAddress: params.contractAddress,
        tokenId,
        updatedAt: params.updatedAt
      })
    )
  );

  return {
    replayedFromBlock: params.payload.fromBlock,
    snapshotBlock: params.payload.toBlock,
    holderCount: totalHolderCount,
    tokenCount: deltasByToken.size,
    affectedTokens: affectedTokens.sort((left, right) => Number(left) - Number(right))
  };
}

function applyErc1155BalanceDeltaToMap(
  map: Map<string, bigint>,
  ownerAddress: string | null,
  delta: bigint
): void {
  if (!ownerAddress || delta === 0n) {
    return;
  }

  const next = (map.get(ownerAddress) ?? 0n) + delta;

  if (next <= 0n) {
    map.delete(ownerAddress);
  } else {
    map.set(ownerAddress, next);
  }
}

async function materializeErc721Ownership(params: {
  payload: ReindexRangeJob;
  chainId: number;
  contractAddress: string;
  deployBlock: number | null;
  context: JobProcessingContext;
  updatedAt: Date;
}): Promise<{
  replayedFromBlock: number;
  snapshotBlock: number;
  ownerCount: number;
  tokenCount: number;
  affectedTokens: string[];
}> {
  const publicClient = getPublicClientForChain(params.chainId, params.context);
  const transfers = await readErc721TransfersInRange({
    client: publicClient,
    contractAddress: params.contractAddress,
    fromBlock: params.payload.fromBlock,
    toBlock: params.payload.toBlock
  });

  // Derive the final ownership state for each token touched in this range.
  // Transfers are ordered ascending, so iterating naturally yields the latest owner.
  const finalOwnerByToken = new Map<string, string | null>();

  for (const transfer of transfers) {
    finalOwnerByToken.set(transfer.tokenId, transfer.toAddress ?? null);
  }

  const liveTokens = [...finalOwnerByToken.entries()].filter(([, owner]) => owner !== null);
  const burnedTokenIds = [...finalOwnerByToken.entries()]
    .filter(([, owner]) => owner === null)
    .map(([tokenId]) => tokenId);

  await Promise.all([
    ...liveTokens.map(([tokenId, ownerAddress]) =>
      upsertErc721Ownership(params.context.database, {
        chainId: params.chainId,
        contractAddress: params.contractAddress,
        tokenId,
        ownerAddress: ownerAddress!,
        updatedAt: params.updatedAt
      })
    ),
    ...burnedTokenIds.map((tokenId) =>
      deleteErc721Ownership(params.context.database, {
        chainId: params.chainId,
        contractAddress: params.contractAddress,
        tokenId
      })
    )
  ]);

  const affectedTokens = [...finalOwnerByToken.keys()];

  await Promise.all(
    affectedTokens.map((tokenId) =>
      bumpTokenOwnerStateVersion({
        database: params.context.database,
        chainId: params.chainId,
        contractAddress: params.contractAddress,
        tokenId,
        updatedAt: params.updatedAt
      })
    )
  );

  return {
    replayedFromBlock: params.payload.fromBlock,
    snapshotBlock: params.payload.toBlock,
    ownerCount: new Set(liveTokens.map(([, owner]) => owner)).size,
    tokenCount: finalOwnerByToken.size,
    affectedTokens: affectedTokens.sort((left, right) => Number(left) - Number(right))
  };
}

function applyErc1155TokenBalanceDelta(params: {
  balancesByOwner: Map<string, bigint>;
  ownerAddress: string | null;
  delta: bigint;
}): void {
  if (!params.ownerAddress || params.delta === 0n) {
    return;
  }

  const existing = params.balancesByOwner.get(params.ownerAddress) ?? 0n;
  const nextBalance = existing + params.delta;

  if (nextBalance <= 0n) {
    params.balancesByOwner.delete(params.ownerAddress);
    return;
  }

  params.balancesByOwner.set(params.ownerAddress, nextBalance);
}

async function bumpTokenOwnerStateVersion(params: {
  database: Db;
  chainId: number;
  contractAddress: string;
  tokenId: string;
  updatedAt: Date;
}): Promise<void> {
  const token = await findTokenByIdentity({
    database: params.database,
    chainId: params.chainId,
    contractAddress: params.contractAddress,
    tokenId: params.tokenId
  });

  if (!token) {
    return;
  }

  await upsertToken(params.database, {
    chainId: token.chainId,
    contractAddress: token.contractAddress,
    tokenId: token.tokenId,
    standard: token.standard,
    metadataUriRaw: token.metadataUriRaw,
    metadataUriResolved: token.metadataUriResolved,
    supplyQuantity: token.supplyQuantity,
    metadataStatus: token.metadataStatus,
    metadataVersion: token.metadataVersion,
    metadataHash: token.metadataHash,
    metadataPayload: token.metadataPayload,
    lastMetadataError: token.lastMetadataError,
    name: token.name,
    description: token.description,
    externalUrl: token.externalUrl,
    imageOriginalUrl: token.imageOriginalUrl,
    imageAssetId: token.imageAssetId,
    animationOriginalUrl: token.animationOriginalUrl,
    animationAssetId: token.animationAssetId,
    audioOriginalUrl: token.audioOriginalUrl,
    audioAssetId: token.audioAssetId,
    interactiveOriginalUrl: token.interactiveOriginalUrl,
    interactiveMediaType: token.interactiveMediaType,
    attributes: token.attributes,
    mediaStatus: token.mediaStatus,
    ownerStateVersion: token.ownerStateVersion + 1,
    lastMetadataFetchAt: token.lastMetadataFetchAt,
    lastMediaProcessAt: token.lastMediaProcessAt,
    createdAt: token.createdAt,
    updatedAt: params.updatedAt
  });
}

function assertSupportedChain(chainId: number): void {
  if (!isSupportedChainId(chainId)) {
    throw new Error(`Unsupported chainId ${chainId}.`);
  }
}

function getPublicClientForChain(chainId: number, context: JobProcessingContext) {
  return getChainPublicClient({
    chainId,
    rpcUrl: getRpcUrlForChain({
      chainId,
      rpcUrls: context.rpcUrls
    })
  });
}

type NormalizedMetadataMediaReference = {
  url: string;
  classification: "downloadable" | "interactive";
  interactiveMediaType: InteractiveMediaType | null;
};

type ResolvedTokenMetadata = NonNullable<Awaited<ReturnType<typeof resolveMetadata>>>;

/**
 * Builds a metadata result for a tokenURI that answers with the artwork itself.
 *
 * Returns null for anything that is not recognisably media, so a JSON document -- or
 * a server that forgot its content type -- still takes the normal parsing path.
 */
export function buildDirectMediaMetadata(document: {
  contentType: string | null;
  sourceUrl: string;
}): ResolvedTokenMetadata | null {
  const mediaKind = classifyDirectMediaContentType(document.contentType);

  if (!mediaKind) {
    return null;
  }

  const payload = { image: document.sourceUrl, contentType: document.contentType };

  return {
    payload,
    // Hashed from the synthesised payload rather than the file: the bytes are the
    // artwork and belong in the bucket, not in a metadata hash.
    payloadHash: createHash("sha256").update(JSON.stringify(payload)).digest("hex"),
    name: null,
    description: null,
    externalUrl: null,
    imageOriginalUrl: mediaKind === "image" ? document.sourceUrl : null,
    animationOriginalUrl: mediaKind === "animation" ? document.sourceUrl : null,
    audioOriginalUrl: mediaKind === "audio" ? document.sourceUrl : null,
    interactiveOriginalUrl: null,
    interactiveMediaType: null,
    attributes: [],
    hasMedia: true,
    hasDownloadableMedia: true
  };
}

function classifyDirectMediaContentType(
  contentType: string | null
): "image" | "animation" | "audio" | null {
  const normalized = contentType?.split(";")[0]?.trim().toLowerCase() ?? "";

  if (normalized.startsWith("image/")) {
    return "image";
  }

  if (normalized.startsWith("video/")) {
    return "animation";
  }

  if (normalized.startsWith("audio/")) {
    return "audio";
  }

  return null;
}

async function resolveMetadata(
  metadataUri: {
    chainId: number;
    contractAddress: string;
    tokenId: string;
    rawUri: string | null;
    resolvedUri: string | null;
  }
): Promise<{
  payload: Record<string, unknown>;
  payloadHash: string;
  name: string | null;
  description: string | null;
  externalUrl: string | null;
  imageOriginalUrl: string | null;
  animationOriginalUrl: string | null;
  audioOriginalUrl: string | null;
  interactiveOriginalUrl: string | null;
  interactiveMediaType: InteractiveMediaType | null;
  attributes: TokenAttribute[];
  hasMedia: boolean;
  hasDownloadableMedia: boolean;
} | null> {
  if (!metadataUri.rawUri && !metadataUri.resolvedUri) {
    return null;
  }

  const document = await loadMetadataPayloadText(buildMetadataFetchCandidateUrls(metadataUri), {
    entityType: "token",
    chainId: metadataUri.chainId,
    contractAddress: metadataUri.contractAddress,
    tokenId: metadataUri.tokenId,
    rawUri: metadataUri.rawUri,
    resolvedUri: metadataUri.resolvedUri
  });

  // Some contracts point tokenURI straight at the artwork rather than at a metadata
  // document. Parsing that as JSON fails on the file's first bytes, which is how it
  // used to surface: 'Unexpected token "����Exif"'. Treat the
  // response as the media it says it is instead.
  const directMedia = buildDirectMediaMetadata(document);

  if (directMedia) {
    return directMedia;
  }

  const responseText = document.text;
  const parsedPayload = JSON.parse(responseText) as Record<string, unknown>;
  const imageReference =
    extractMetadataMediaReference(parsedPayload, [
      "image",
      "image_url",
      "imageUrl",
      "imageURL",
      "image_uri",
      "imageUri",
      "imageURI"
    ]) ??
    extractMetadataMediaReference(parsedPayload, ["image_data", "imageData"], {
      allowInlineSvg: true
    });
  const animationReference = extractMetadataMediaReference(parsedPayload, [
    "animation_url",
    "animationUrl",
    "animation",
    "video",
    "video_url",
    "videoUrl",
    "media",
    "media_url",
    "mediaUrl",
    "content",
    "content_url",
    "contentUrl"
  ]);
  const htmlReference = extractMetadataMediaReference(
    parsedPayload,
    ["html_url", "htmlUrl", "interactive_url", "interactiveUrl", "iframe_url", "iframeUrl"],
    { forceInteractiveType: "html" }
  );
  const youtubeReference = extractMetadataMediaReference(parsedPayload, ["youtube_url", "youtubeUrl", "youtube"], {
    forceInteractiveType: "youtube"
  });
  const audioOriginalUrl = extractMetadataMediaValue(parsedPayload, [
    "audio",
    "audio_url",
    "audioUrl",
    "sound",
    "sound_url",
    "soundUrl"
  ]);
  const imageOriginalUrl = imageReference?.url ?? null;
  const animationOriginalUrl = animationReference?.classification === "downloadable" ? animationReference.url : null;
  const interactiveReference =
    youtubeReference ??
    htmlReference ??
    (animationReference?.classification === "interactive" ? animationReference : null);
  const interactiveOriginalUrl = interactiveReference?.url ?? null;
  const interactiveMediaType = interactiveReference?.interactiveMediaType ?? null;
  const externalUrl =
    extractMetadataUrl(parsedPayload, ["external_url", "externalUrl", "home_url", "homeUrl", "website"]) ??
    interactiveOriginalUrl;

  return {
    payload: parsedPayload,
    payloadHash: createHash("sha256").update(responseText).digest("hex"),
    name: extractMetadataString(parsedPayload, ["name", "title"]),
    description: extractMetadataString(parsedPayload, ["description", "desc"]),
    externalUrl,
    imageOriginalUrl,
    animationOriginalUrl,
    audioOriginalUrl,
    interactiveOriginalUrl,
    interactiveMediaType,
    attributes: normalizeAttributes(parsedPayload.attributes ?? parsedPayload.traits ?? parsedPayload.properties),
    hasMedia: Boolean(imageOriginalUrl || animationOriginalUrl || audioOriginalUrl || interactiveOriginalUrl),
    hasDownloadableMedia: Boolean(imageOriginalUrl || animationOriginalUrl || audioOriginalUrl)
  };
}

async function resolveCollectionMetadata(
  metadataUri: {
    chainId: number;
    contractAddress: string;
    rawUri: string | null;
    resolvedUri: string | null;
  }
): Promise<{
  payload: Record<string, unknown>;
  payloadHash: string;
  name: string | null;
  creatorName: string | null;
  creatorAddress: string | null;
  royaltyRecipientAddress: string | null;
  royaltyBasisPoints: number | null;
  description: string | null;
  externalUrl: string | null;
  imageOriginalUrl: string | null;
  bannerImageOriginalUrl: string | null;
  featuredImageOriginalUrl: string | null;
  animationOriginalUrl: string | null;
  audioOriginalUrl: string | null;
  interactiveOriginalUrl: string | null;
} | null> {
  if (!metadataUri.rawUri && !metadataUri.resolvedUri) {
    return null;
  }

  const { text: responseText } = await loadMetadataPayloadText(buildMetadataFetchCandidateUrls(metadataUri), {
    entityType: "collection",
    chainId: metadataUri.chainId,
    contractAddress: metadataUri.contractAddress,
    rawUri: metadataUri.rawUri,
    resolvedUri: metadataUri.resolvedUri
  });
  const parsedPayload = JSON.parse(responseText) as Record<string, unknown>;
  const nestedCollectionPayload = getNestedObjectPropertyCaseInsensitive(parsedPayload, "collection");
  const payloads = nestedCollectionPayload ? [parsedPayload, nestedCollectionPayload] : [parsedPayload];
  const animationReference = extractMetadataMediaReferenceFromPayloads(payloads, [
    "animation_url",
    "animationUrl",
    "animation",
    "video",
    "video_url",
    "videoUrl",
    "media",
    "media_url",
    "mediaUrl",
    "content",
    "content_url",
    "contentUrl"
  ]);
  const htmlReference = extractMetadataMediaReferenceFromPayloads(
    payloads,
    ["html_url", "htmlUrl", "interactive_url", "interactiveUrl", "iframe_url", "iframeUrl"],
    { forceInteractiveType: "html" }
  );
  const youtubeReference = extractMetadataMediaReferenceFromPayloads(payloads, ["youtube_url", "youtubeUrl", "youtube"], {
    forceInteractiveType: "youtube"
  });
  const interactiveReference =
    youtubeReference ??
    htmlReference ??
    (animationReference?.classification === "interactive" ? animationReference : null);

  return {
    payload: parsedPayload,
    payloadHash: createHash("sha256").update(responseText).digest("hex"),
    name: extractMetadataStringFromPayloads(payloads, ["name", "title", "collection_name", "collectionName"]),
    creatorName:
      extractMetadataStringFromPayloads(payloads, ["creator_name", "creatorName", "artist_name", "artistName"]) ??
      extractMetadataPersonNameFromPayloads(payloads, ["creator", "creators", "artist", "artists", "author", "publisher"]),
    creatorAddress:
      extractMetadataAddressFromPayloads(payloads, ["creator_address", "creatorAddress"]) ??
      extractMetadataAddressFromPayloads(payloads, ["creator", "creators", "artist", "artists", "author"]),
    royaltyRecipientAddress:
      extractMetadataAddressFromPayloads(payloads, [
        "fee_recipient",
        "feeRecipient",
        "seller_fee_recipient",
        "sellerFeeRecipient",
        "payout_address",
        "payoutAddress",
        "royalty_address",
        "royaltyAddress"
      ]) ?? null,
    royaltyBasisPoints:
      extractMetadataNumberFromPayloads(payloads, [
        "seller_fee_basis_points",
        "sellerFeeBasisPoints",
        "fee_basis_points",
        "feeBasisPoints",
        "royalty_bps",
        "royaltyBps"
      ]) ?? null,
    description: extractMetadataStringFromPayloads(payloads, ["description", "collection_description", "collectionDescription"]),
    externalUrl: extractMetadataUrlFromPayloads(payloads, [
      "external_link",
      "externalLink",
      "external_url",
      "externalUrl",
      "website",
      "home_url",
      "homeUrl"
    ]),
    imageOriginalUrl:
      extractMetadataMediaValueFromPayloads(payloads, [
        "image",
        "image_url",
        "imageUrl",
        "imageURI",
        "profile_image",
        "profileImage",
        "icon",
        "logo"
      ]) ?? null,
    bannerImageOriginalUrl:
      extractMetadataMediaValueFromPayloads(payloads, [
        "banner_image",
        "bannerImage",
        "cover_image",
        "coverImage",
        "header_image",
        "headerImage"
      ]) ?? null,
    featuredImageOriginalUrl:
      extractMetadataMediaValueFromPayloads(payloads, ["featured_image", "featuredImage", "featured_media", "featuredMedia"]) ??
      null,
    animationOriginalUrl: animationReference?.classification === "downloadable" ? animationReference.url : null,
    audioOriginalUrl:
      extractMetadataMediaValueFromPayloads(payloads, ["audio", "audio_url", "audioUrl", "sound", "sound_url", "soundUrl"]) ??
      null,
    interactiveOriginalUrl: interactiveReference?.url ?? null
  };
}

type MetadataFetchContext = {
  entityType: "token" | "collection";
  chainId: number;
  contractAddress: string;
  tokenId?: string;
  rawUri: string | null;
  resolvedUri: string | null;
};

type MetadataFetchFailure = {
  error: Error;
  durationMs: number;
  timedOut: boolean;
  aborted: boolean;
};

type MetadataDocument = {
  text: string;
  contentType: string | null;
  sourceUrl: string;
};

async function loadMetadataPayloadText(
  metadataUris: string[],
  context: MetadataFetchContext
): Promise<MetadataDocument> {
  if (metadataUris.length === 0) {
    throw new Error("No metadata URI candidates were available.");
  }

  // The first candidate is what the contract actually named; the ones after it are
  // gateway fallbacks this code appends. Reporting the last failure therefore
  // described a synthetic retry rather than the real source -- and since a fallback
  // built from a non-CID identifier is answered with 400 by every gateway, the stored
  // reason was frequently that 400 instead of whatever truly went wrong.
  let firstError: Error | null = null;
  let lastError: Error | null = null;

  for (const [index, metadataUri] of metadataUris.entries()) {
    const startedAt = Date.now();
    let timedOut = false;

    try {
      if (metadataUri.startsWith("data:")) {
        const inlineMetadata = decodeDataUrlText(metadataUri);

        if (inlineMetadata.length > MAX_METADATA_PAYLOAD_BYTES) {
          throw new Error("Metadata payload exceeds the 1 MB safety limit.");
        }

        return { text: inlineMetadata, contentType: null, sourceUrl: metadataUri };
      }

      const controller = new AbortController();
      const timeout = setTimeout(() => {
        timedOut = true;
        controller.abort(new Error(`Metadata request timed out after ${metadataFetchTimeoutMs} ms.`));
      }, metadataFetchTimeoutMs);

      try {
        // safeRemoteFetch checks the resolved address of every hop, pins the
        // connection to it, re-checks each redirect and caps the body while reading.
        const response = await safeRemoteFetch(metadataUri, {
          signal: controller.signal,
          // The AbortController above owns the timeout so it can tell a timeout apart
          // from other failures; this one is only a backstop.
          timeoutMs: metadataFetchTimeoutMs + 1_000,
          maxBytes: MAX_METADATA_PAYLOAD_BYTES,
          tooLargeMessage: "Metadata payload exceeds the 1 MB safety limit.",
          headers: {
            accept: "application/json,text/plain;q=0.9,*/*;q=0.1",
            "user-agent": assetFetchUserAgent
          }
        });

        if (!response.ok) {
          throw new Error(`Metadata request failed with status ${response.status}.`);
        }

        const responseText = await response.text();

        return {
          text: responseText,
          contentType: response.headers.get("content-type"),
          sourceUrl: metadataUri
        };
      } finally {
        clearTimeout(timeout);
      }
    } catch (error) {
      const failure = normalizeMetadataFetchFailure({
        error,
        durationMs: Date.now() - startedAt,
        timedOut
      });

      logMetadataFetchFailure({
        context,
        candidateUrl: metadataUri,
        candidateIndex: index,
        candidateCount: metadataUris.length,
        failure
      });

      firstError ??= failure.error;
      lastError = failure.error;
    }
  }

  throw buildMetadataFetchError({
    firstError,
    lastError,
    candidateCount: metadataUris.length
  });
}

export function buildMetadataFetchError(params: {
  firstError: Error | null;
  lastError: Error | null;
  candidateCount: number;
}): Error {
  const reported = params.firstError ?? params.lastError;

  if (!reported) {
    return new Error("Metadata payload could not be fetched from any candidate URI.");
  }

  if (params.candidateCount < 2) {
    return reported;
  }

  // Naming the count keeps the message honest: the gateways were tried and also
  // failed, the reason shown is simply the one from the source itself.
  return new Error(`${reported.message} (${params.candidateCount} candidates tried)`);
}

function normalizeMetadataFetchFailure(params: {
  error: unknown;
  durationMs: number;
  timedOut: boolean;
}): MetadataFetchFailure {
  const baseError = params.error instanceof Error ? params.error : new Error(String(params.error));

  if (params.timedOut) {
    return {
      error: new Error(`Metadata request timed out after ${metadataFetchTimeoutMs} ms.`),
      durationMs: params.durationMs,
      timedOut: true,
      aborted: true
    };
  }

  if (isAbortLikeError(baseError)) {
    return {
      error: new Error(`Metadata request was aborted after ${params.durationMs} ms.`),
      durationMs: params.durationMs,
      timedOut: false,
      aborted: true
    };
  }

  return {
    error: baseError,
    durationMs: params.durationMs,
    timedOut: false,
    aborted: false
  };
}

function isAbortLikeError(error: Error): boolean {
  return error.name === "AbortError" || /aborted|timeout|timed out/i.test(error.message);
}

function logMetadataFetchFailure(params: {
  context: MetadataFetchContext;
  candidateUrl: string;
  candidateIndex: number;
  candidateCount: number;
  failure: MetadataFetchFailure;
}): void {
  console.warn("[worker] metadata fetch failed", {
    entityType: params.context.entityType,
    chainId: params.context.chainId,
    contractAddress: params.context.contractAddress,
    tokenId: params.context.tokenId,
    candidateIndex: params.candidateIndex + 1,
    candidateCount: params.candidateCount,
    candidateUrl: sanitizeMetadataLogUrl(params.candidateUrl),
    rawUri: sanitizeMetadataLogUrl(params.context.rawUri),
    resolvedUri: sanitizeMetadataLogUrl(params.context.resolvedUri),
    durationMs: params.failure.durationMs,
    timedOut: params.failure.timedOut,
    aborted: params.failure.aborted,
    errorName: params.failure.error.name,
    errorMessage: params.failure.error.message
  });
}

function sanitizeMetadataLogUrl(value: string | null): string | null {
  if (!value?.trim()) {
    return null;
  }

  const trimmed = value.trim();

  if (trimmed.startsWith("data:")) {
    const header = trimmed.slice(0, trimmed.indexOf(",") > -1 ? trimmed.indexOf(",") : 64);
    return header.length === trimmed.length ? header : `${header}...`;
  }

  const normalizedWithoutQuery = trimmed.split(/[?#]/, 1)[0] ?? trimmed;

  try {
    const url = new URL(normalizedWithoutQuery);
    return `${url.origin}${url.pathname}`;
  } catch {
    return normalizedWithoutQuery.length <= 240
      ? normalizedWithoutQuery
      : `${normalizedWithoutQuery.slice(0, 240)}...`;
  }
}

function buildMetadataFetchCandidateUrls(params: {
  rawUri: string | null;
  resolvedUri: string | null;
}): string[] {
  const direct = [
    ...(params.resolvedUri ? [params.resolvedUri] : []),
    ...(params.rawUri ? expandMetadataFetchCandidatesFromRawUri(params.rawUri) : [])
  ].map((candidate) => candidate.trim()).filter(Boolean);

  // resolvedUri was written when the token was first indexed and can name a gateway
  // that has since stopped serving content, and a contract may store such a URL
  // directly. Append the configured gateways for every candidate that references
  // IPFS, so a dead host is a slow first attempt rather than a terminal failure.
  const retries = direct.flatMap((candidate) => buildIpfsRetryUrls(candidate));

  return [...new Set([...direct, ...retries])];
}

function expandMetadataFetchCandidatesFromRawUri(rawUri: string): string[] {
  if (rawUri.startsWith("data:")) {
    return [rawUri];
  }

  if (rawUri.startsWith("http://") || rawUri.startsWith("https://") || rawUri.startsWith("ar://")) {
    return [normalizeAssetUri(rawUri)];
  }

  if (!rawUri.startsWith("ipfs://")) {
    return [];
  }

  return buildIpfsGatewayUrls(rawUri);
}

function asNullableString(value: unknown): string | null {
  return typeof value === "string" && value.trim() ? value.trim() : null;
}

function normalizeMetadataUrl(value: unknown): string | null {
  const asString = extractMetadataStringValue(value);
  return asString && isSupportedMetadataUrlReference(asString) ? normalizeAssetUri(asString) : null;
}

function extractMetadataMediaValue(
  payload: Record<string, unknown>,
  aliases: string[],
  options?: {
    allowInlineSvg?: boolean;
    forceInteractiveType?: InteractiveMediaType;
  }
): string | null {
  return extractMetadataMediaReference(payload, aliases, options)?.url ?? null;
}

function extractMetadataMediaReference(
  payload: Record<string, unknown>,
  aliases: string[],
  options?: {
    allowInlineSvg?: boolean;
    forceInteractiveType?: InteractiveMediaType;
  }
): NormalizedMetadataMediaReference | null {
  for (const alias of aliases) {
    const candidate = getObjectPropertyCaseInsensitive(payload, alias);
    const normalized = normalizeMetadataMediaValue(candidate, options);

    if (normalized) {
      return normalized;
    }
  }

  return null;
}

function extractMetadataUrl(payload: Record<string, unknown>, aliases: string[]): string | null {
  for (const alias of aliases) {
    const candidate = getObjectPropertyCaseInsensitive(payload, alias);
    const normalized = normalizeMetadataUrl(candidate);

    if (normalized) {
      return normalized;
    }
  }

  return null;
}

function extractMetadataMediaValueFromPayloads(
  payloads: Record<string, unknown>[],
  aliases: string[],
  options?: {
    allowInlineSvg?: boolean;
    forceInteractiveType?: InteractiveMediaType;
  }
): string | null {
  for (const payload of payloads) {
    const normalized = extractMetadataMediaValue(payload, aliases, options);

    if (normalized) {
      return normalized;
    }
  }

  return null;
}

function extractMetadataMediaReferenceFromPayloads(
  payloads: Record<string, unknown>[],
  aliases: string[],
  options?: {
    allowInlineSvg?: boolean;
    forceInteractiveType?: InteractiveMediaType;
  }
): NormalizedMetadataMediaReference | null {
  for (const payload of payloads) {
    const normalized = extractMetadataMediaReference(payload, aliases, options);

    if (normalized) {
      return normalized;
    }
  }

  return null;
}

function extractMetadataUrlFromPayloads(payloads: Record<string, unknown>[], aliases: string[]): string | null {
  for (const payload of payloads) {
    const normalized = extractMetadataUrl(payload, aliases);

    if (normalized) {
      return normalized;
    }
  }

  return null;
}

function extractMetadataStringFromPayloads(payloads: Record<string, unknown>[], aliases: string[]): string | null {
  for (const payload of payloads) {
    const normalized = extractMetadataString(payload, aliases);

    if (normalized) {
      return normalized;
    }
  }

  return null;
}

function extractMetadataAddressFromPayloads(payloads: Record<string, unknown>[], aliases: string[]): string | null {
  for (const payload of payloads) {
    const normalized = extractMetadataAddress(payload, aliases);

    if (normalized) {
      return normalized;
    }
  }

  return null;
}

function extractMetadataNumberFromPayloads(payloads: Record<string, unknown>[], aliases: string[]): number | null {
  for (const payload of payloads) {
    const normalized = extractMetadataNumber(payload, aliases);

    if (normalized !== null) {
      return normalized;
    }
  }

  return null;
}

function extractMetadataPersonNameFromPayloads(payloads: Record<string, unknown>[], aliases: string[]): string | null {
  for (const payload of payloads) {
    const normalized = extractMetadataPersonName(payload, aliases);

    if (normalized) {
      return normalized;
    }
  }

  return null;
}

function extractMetadataString(payload: Record<string, unknown>, aliases: string[]): string | null {
  for (const alias of aliases) {
    const candidate = getObjectPropertyCaseInsensitive(payload, alias);
    const normalized = extractMetadataStringValue(candidate);

    if (normalized) {
      return normalized;
    }
  }

  return null;
}

function extractMetadataAddress(payload: Record<string, unknown>, aliases: string[]): string | null {
  for (const alias of aliases) {
    const candidate = getObjectPropertyCaseInsensitive(payload, alias);
    const normalized = extractMetadataAddressValue(candidate);

    if (normalized) {
      return normalized;
    }
  }

  return null;
}

function extractMetadataNumber(payload: Record<string, unknown>, aliases: string[]): number | null {
  for (const alias of aliases) {
    const candidate = getObjectPropertyCaseInsensitive(payload, alias);
    const normalized = extractMetadataNumberValue(candidate);

    if (normalized !== null) {
      return normalized;
    }
  }

  return null;
}

function extractMetadataPersonName(payload: Record<string, unknown>, aliases: string[]): string | null {
  for (const alias of aliases) {
    const candidate = getObjectPropertyCaseInsensitive(payload, alias);
    const normalized = extractMetadataPersonNameValue(candidate);

    if (normalized) {
      return normalized;
    }
  }

  return null;
}

function getObjectPropertyCaseInsensitive(payload: Record<string, unknown>, key: string): unknown {
  if (key in payload) {
    return payload[key];
  }

  const matchingKey = Object.keys(payload).find((candidateKey) => candidateKey.toLowerCase() === key.toLowerCase());
  return matchingKey ? payload[matchingKey] : undefined;
}

function getNestedObjectPropertyCaseInsensitive(payload: Record<string, unknown>, key: string): Record<string, unknown> | null {
  const value = getObjectPropertyCaseInsensitive(payload, key);

  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return null;
  }

  return value as Record<string, unknown>;
}

function extractMetadataStringValue(value: unknown): string | null {
  const asString = asNullableString(value);

  if (asString) {
    return asString;
  }

  if (!value || typeof value !== "object") {
    return null;
  }

  const candidateObject = value as Record<string, unknown>;

  for (const key of ["url", "src", "uri", "href", "gateway", "raw", "original", "value"]) {
    const nestedValue = getObjectPropertyCaseInsensitive(candidateObject, key);
    const nestedString = asNullableString(nestedValue);

    if (nestedString) {
      return nestedString;
    }
  }

  return null;
}

function extractMetadataAddressValue(value: unknown): string | null {
  const asString = asNullableString(value);

  if (asString && /^0x[a-fA-F0-9]{40}$/.test(asString)) {
    return normalizeWalletAddress(asString);
  }

  if (Array.isArray(value)) {
    for (const entry of value) {
      const normalized = extractMetadataAddressValue(entry);

      if (normalized) {
        return normalized;
      }
    }

    return null;
  }

  if (!value || typeof value !== "object") {
    return null;
  }

  const candidateObject = value as Record<string, unknown>;

  for (const key of ["address", "wallet", "account", "recipient", "receiver", "owner"]) {
    const normalized = extractMetadataAddressValue(getObjectPropertyCaseInsensitive(candidateObject, key));

    if (normalized) {
      return normalized;
    }
  }

  return null;
}

function extractMetadataNumberValue(value: unknown): number | null {
  if (typeof value === "number" && Number.isFinite(value) && value >= 0) {
    return Math.trunc(value);
  }

  if (typeof value === "string" && /^\d+$/.test(value.trim())) {
    return Number.parseInt(value.trim(), 10);
  }

  if (Array.isArray(value)) {
    for (const entry of value) {
      const normalized = extractMetadataNumberValue(entry);

      if (normalized !== null) {
        return normalized;
      }
    }
  }

  return null;
}

function extractMetadataPersonNameValue(value: unknown): string | null {
  const asString = asNullableString(value);

  if (asString && !/^0x[a-fA-F0-9]{40}$/.test(asString)) {
    return asString;
  }

  if (Array.isArray(value)) {
    for (const entry of value) {
      const normalized = extractMetadataPersonNameValue(entry);

      if (normalized) {
        return normalized;
      }
    }

    return null;
  }

  if (!value || typeof value !== "object") {
    return null;
  }

  const candidateObject = value as Record<string, unknown>;

  for (const key of ["name", "display_name", "displayName", "username", "title", "label"]) {
    const normalized = extractMetadataStringValue(getObjectPropertyCaseInsensitive(candidateObject, key));

    if (normalized && !/^0x[a-fA-F0-9]{40}$/.test(normalized)) {
      return normalized;
    }
  }

  return null;
}

function normalizeMetadataMediaValue(
  value: unknown,
  options?: {
    allowInlineSvg?: boolean;
    forceInteractiveType?: InteractiveMediaType;
  }
): NormalizedMetadataMediaReference | null {
  const asString = extractMetadataStringValue(value);

  if (!asString) {
    return null;
  }

  if (asString.startsWith("data:")) {
    const interactiveMediaType = inferInteractiveMediaType(asString) ?? options?.forceInteractiveType ?? null;

    return {
      url: asString,
      classification: interactiveMediaType ? "interactive" : "downloadable",
      interactiveMediaType
    };
  }

  if (options?.allowInlineSvg && looksLikeInlineSvgMarkup(asString)) {
    return {
      url: createInlineSvgDataUrl(asString),
      classification: "downloadable",
      interactiveMediaType: null
    };
  }

  if (!isSupportedMetadataUrlReference(asString)) {
    return null;
  }

  const normalizedUrl = normalizeAssetUri(asString);
  const interactiveMediaType = options?.forceInteractiveType ?? inferInteractiveMediaType(normalizedUrl);

  return {
    url: normalizedUrl,
    classification: interactiveMediaType ? "interactive" : "downloadable",
    interactiveMediaType
  };
}

function isSupportedMetadataUrlReference(value: string): boolean {
  return /^(https?:\/\/|ipfs:\/\/|ar:\/\/|data:)/i.test(value);
}

function looksLikeInlineSvgMarkup(value: string): boolean {
  return /^<svg[\s>]/i.test(value.trim());
}

function createInlineSvgDataUrl(svgMarkup: string): string {
  return `data:image/svg+xml;charset=utf-8,${encodeURIComponent(svgMarkup)}`;
}

/** True for the domain itself and its subdomains, never for look-alikes such as evilyoutube.com. */
function isHostOrSubdomain(hostname: string, domain: string): boolean {
  return hostname === domain || hostname.endsWith(`.${domain}`);
}

function inferInteractiveMediaType(value: string): InteractiveMediaType | null {
  if (/^data:text\/html/i.test(value) || /\.(html?|xhtml)(?:[?#].*)?$/i.test(value)) {
    return "html";
  }

  try {
    const url = new URL(value);
    const hostname = url.hostname.toLowerCase();

    if (
      hostname === "youtu.be" ||
      isHostOrSubdomain(hostname, "youtube.com") ||
      isHostOrSubdomain(hostname, "youtube-nocookie.com")
    ) {
      return "youtube";
    }

    if (isHostOrSubdomain(hostname, "vimeo.com")) {
      return "interactive";
    }
  } catch {
    return null;
  }

  return null;
}

async function maybeBuildImageDerivatives(params: {
  kind: "image" | "animation" | "audio";
  mimeType: string | null;
  bytes: Uint8Array;
}) {
  if (params.kind !== "image") {
    return null;
  }

  if (!params.mimeType?.startsWith("image/")) {
    return null;
  }

  if (params.mimeType.split(";")[0]?.trim().toLowerCase() === "image/svg+xml") {
    return null;
  }

  try {
    return await buildImageDerivatives({
      originalBytes: params.bytes
    });
  } catch {
    return null;
  }
}

async function loadMediaSource(params: {
  sourceUrl: string;
  kind: "image" | "animation" | "audio";
  mediaMaxVideoBytes: number;
  mediaMaxImageBytes: number;
  mediaFetchTimeoutMs: number;
}): Promise<{
  bytes: Uint8Array;
  mimeType: string | null;
  sizeBytes: number;
}> {
  if (params.sourceUrl.startsWith("data:")) {
    return decodeDataUrlMedia(params.sourceUrl);
  }

  const remoteMedia = await downloadRemoteMedia({
    sourceUrl: params.sourceUrl,
    kind: params.kind,
    mediaMaxVideoBytes: params.mediaMaxVideoBytes,
    mediaMaxImageBytes: params.mediaMaxImageBytes,
    mediaFetchTimeoutMs: params.mediaFetchTimeoutMs
  });

  return {
    ...remoteMedia,
    mimeType: detectMediaMimeType(remoteMedia.bytes, remoteMedia.mimeType)
  };
}

async function downloadRemoteMedia(params: {
  sourceUrl: string;
  kind: "image" | "animation" | "audio";
  mediaMaxVideoBytes: number;
  mediaMaxImageBytes: number;
  mediaFetchTimeoutMs: number;
}): Promise<{
  bytes: Uint8Array;
  mimeType: string | null;
  sizeBytes: number;
}> {
  await assertSafeRemoteUrl(params.sourceUrl);
  const byteLimit = getMediaByteLimit({
    kind: params.kind,
    mediaMaxVideoBytes: params.mediaMaxVideoBytes,
    mediaMaxImageBytes: params.mediaMaxImageBytes
  });
  const candidateUrls = buildMediaFetchCandidateUrls(params.sourceUrl);
  const failures: Array<{ message: string; retryable: boolean }> = [];

  for (const candidateUrl of candidateUrls) {
    try {
      return await fetchRemoteMediaCandidate({
        candidateUrl,
        byteLimit,
        timeoutMs: params.mediaFetchTimeoutMs
      });
    } catch (error) {
      failures.push(
        classifyRemoteMediaFetchFailure({
          sourceUrl: params.sourceUrl,
          candidateUrl,
          error
        })
      );
    }
  }

  const retryableFailure = failures.find((failure) => failure.retryable);

  if (retryableFailure) {
    throw new RetryableQueueError(retryableFailure.message);
  }

  throw new Error(failures[0]?.message ?? "Media fetch failed.");
}

async function fetchRemoteMediaCandidate(params: {
  candidateUrl: string;
  byteLimit: number;
  timeoutMs: number;
}): Promise<{
  bytes: Uint8Array;
  mimeType: string | null;
  sizeBytes: number;
}> {
  // Each candidate, including gateway fallbacks and every redirect target, is
  // resolved, checked and pinned by safeRemoteFetch; the size cap applies while the
  // body streams in rather than after it has been buffered.
  const response = await safeRemoteFetch(params.candidateUrl, {
    timeoutMs: params.timeoutMs,
    maxBytes: params.byteLimit,
    tooLargeMessage: `Media payload exceeds the ${formatByteLimit(params.byteLimit)} safety limit.`,
    headers: {
      accept: "image/*,video/*,audio/*,application/octet-stream;q=0.9,*/*;q=0.1",
      "user-agent": assetFetchUserAgent
    }
  });

  if (!response.ok) {
    throw new Error(`Media request failed with status ${response.status}.`);
  }

  const bytes = new Uint8Array(await response.arrayBuffer());

  return {
    bytes,
    mimeType: asNullableString(response.headers.get("content-type")),
    sizeBytes: bytes.byteLength
  };
}

function getMediaByteLimit(params: {
  kind: "image" | "animation" | "audio";
  mediaMaxVideoBytes: number;
  mediaMaxImageBytes: number;
}): number {
  // Images and audio share one budget; animation gets its own because a video is
  // expected to be larger and is capped separately by the operator.
  return params.kind === "animation" ? params.mediaMaxVideoBytes : params.mediaMaxImageBytes;
}

function formatByteLimit(value: number): string {
  const megabytes = Math.round((value / 1_000_000) * 10) / 10;
  return `${megabytes} MB`;
}

function describeMediaProcessingFailure(params: {
  kind: "image" | "animation" | "audio";
  error: unknown;
  mediaMaxVideoBytes: number;
}): string {
  const message = toNonEmptyErrorMessage(params.error, "Unknown media error.");

  if (params.kind === "animation" && message.includes("safety limit")) {
    return `External fallback retained because the video exceeds the configured ${formatByteLimit(params.mediaMaxVideoBytes)} ingest limit.`;
  }

  return message;
}

function classifyMediaProcessingFailure(params: {
  kind: "image" | "animation" | "audio";
  error: unknown;
  mediaMaxVideoBytes: number;
  sourceUrl: string;
  shouldScheduleRetry: boolean;
}): {
  assetStatus: "processing" | "failed";
  statusDetail: string;
  retryScheduled: boolean;
} {
  const message = describeMediaProcessingFailure({
    kind: params.kind,
    error: params.error,
    mediaMaxVideoBytes: params.mediaMaxVideoBytes
  });
  const retryable = isRetryableMediaFailure({
    error: params.error,
    sourceUrl: params.sourceUrl
  });

  if (retryable && params.shouldScheduleRetry) {
    return {
      assetStatus: "processing",
      statusDetail: `Temporary media fetch failure; retry scheduled. Last error: ${message}`,
      retryScheduled: true
    };
  }

  return {
    assetStatus: "failed",
    statusDetail: message,
    retryScheduled: false
  };
}

export function isRetryableMediaFailure(params: { error: unknown; sourceUrl: string }): boolean {
  if (params.error instanceof RetryableQueueError) {
    return true;
  }

  // Uses the flattened chain, not error.message: a wrapped fetch failure carries its
  // reason in cause, and matching the bare message marked those as terminal.
  const message = toNonEmptyErrorMessage(params.error, "");
  const isIpfsLikeSource = isIpfsLikeMediaUrl(params.sourceUrl);
  const statusMatch = message.match(/status\s+(\d{3})/i);
  const statusCode = statusMatch ? Number(statusMatch[1]) : null;

  if (message.includes("safety limit") || message.includes("Unsupported") || message.includes("blocked private or loopback")) {
    return false;
  }

  if (statusCode !== null) {
    if ([408, 425, 429, 500, 502, 503, 504, 522, 524].includes(statusCode)) {
      return true;
    }

    if (isIpfsLikeSource && [404, 410].includes(statusCode)) {
      return true;
    }

    return false;
  }

  // ETIMEDOUT and ECONNREFUSED are spelled without a separator and so are not covered
  // by "timeout". They only became visible once the error chain was unwrapped, and a
  // gateway refusing or dropping a connection is worth another attempt. ENOTFOUND is
  // left out on purpose: a hostname that does not resolve will not resolve on a retry.
  return /aborted|timeout|timed out|etimedout|econnrefused|fetch failed|network|econnreset|socket|temporar/i.test(
    message
  );
}

function classifyRemoteMediaFetchFailure(params: {
  sourceUrl: string;
  candidateUrl: string;
  error: unknown;
}): { message: string; retryable: boolean } {
  const originalMessage = toNonEmptyErrorMessage(params.error, "Unknown media fetch error.");
  const retryable = isRetryableMediaFailure({
    error: params.error,
    sourceUrl: params.sourceUrl
  });

  return {
    message: candidateUrlMatchesSource(params.sourceUrl, params.candidateUrl)
      ? originalMessage
      : `${originalMessage} Gateway tried: ${params.candidateUrl}`,
    retryable
  };
}

function buildMediaFetchCandidateUrls(sourceUrl: string): string[] {
  // The source URL already names a gateway; retry the same content on the configured
  // ones, which is what rescues media whose original gateway is gone. buildIpfsRetryUrls
  // handles both path style and subdomain style, so a stored <cid>.ipfs.dweb.link URL
  // is retried rather than left stuck on a host that no longer serves it.
  return [...new Set([sourceUrl, ...buildIpfsRetryUrls(sourceUrl)])];
}

function isIpfsLikeMediaUrl(value: string): boolean {
  // Decides whether a 404 or 410 counts as retryable, so it has to recognise the same
  // shapes the retry list does -- including subdomain gateways.
  return parseIpfsGatewayUrl(value) !== null || /^ipfs:\/\//i.test(value);
}

function candidateUrlMatchesSource(sourceUrl: string, candidateUrl: string): boolean {
  return sourceUrl === candidateUrl;
}

function decodeDataUrlMedia(sourceUrl: string): {
  bytes: Uint8Array;
  mimeType: string | null;
  sizeBytes: number;
} {
  const match = sourceUrl.match(/^data:([^,]*?),(.*)$/s);

  if (!match) {
    throw new Error("Invalid data URL media payload.");
  }

  const metadataSection = match[1] ?? "";
  const dataSection = match[2] ?? "";
  const isBase64 = /;base64/i.test(metadataSection);
  const mimeType = asNullableString(metadataSection.replace(/;base64/gi, "").split(";")[0] ?? "");
  const buffer = isBase64
    ? Buffer.from(dataSection, "base64")
    : Buffer.from(decodeURIComponent(dataSection), "utf8");

  if (buffer.byteLength > 25_000_000) {
    throw new Error("Media payload exceeds the 25 MB safety limit.");
  }

  const bytes = new Uint8Array(buffer);

  return {
    bytes,
    mimeType: detectMediaMimeType(bytes, mimeType),
    sizeBytes: buffer.byteLength
  };
}

function decodeDataUrlText(sourceUrl: string): string {
  const match = sourceUrl.match(/^data:([^,]*?),(.*)$/s);

  if (!match) {
    throw new Error("Invalid data URL metadata payload.");
  }

  const metadataSection = match[1] ?? "";
  const dataSection = match[2] ?? "";
  const isBase64 = /;base64/i.test(metadataSection);
  const buffer = isBase64
    ? Buffer.from(dataSection, "base64")
    : Buffer.from(decodeURIComponent(dataSection), "utf8");

  return buffer.toString("utf8");
}

function detectMediaMimeType(bytes: Uint8Array, reportedMimeType: string | null): string | null {
  const normalizedMimeType = reportedMimeType?.split(";")[0]?.trim().toLowerCase() ?? null;

  if (normalizedMimeType && normalizedMimeType !== "text/plain" && normalizedMimeType !== "application/octet-stream") {
    return reportedMimeType;
  }

  if (looksLikeSvgContent(bytes)) {
    return "image/svg+xml";
  }

  return reportedMimeType;
}

function looksLikeSvgContent(bytes: Uint8Array): boolean {
  const prefix = new TextDecoder("utf-8", { fatal: false }).decode(bytes.slice(0, 512)).trimStart();
  return /^<svg[\s>]/i.test(prefix) || /^<\?xml[\s\S]*?<svg[\s>]/i.test(prefix);
}

function normalizeAttributes(value: unknown): TokenAttribute[] {
  if (value && typeof value === "object" && !Array.isArray(value)) {
    return Object.entries(value as Record<string, unknown>).flatMap(([traitType, traitValue]) => {
      const normalizedTraitType = asNullableString(traitType);
      const normalizedValue = normalizeAttributeValue(traitValue);

      if (!normalizedTraitType || normalizedValue === null) {
        return [];
      }

      return [{
        trait_type: normalizedTraitType,
        value: normalizedValue
      } satisfies TokenAttribute];
    });
  }

  if (!Array.isArray(value)) {
    return [];
  }

  const attributes: TokenAttribute[] = [];

  for (const entry of value) {
    if (!entry || typeof entry !== "object") {
      continue;
    }

    const raw = entry as Record<string, unknown>;
    const normalizedAttribute: TokenAttribute = {};
    const traitType = asNullableString(raw.trait_type);
    const attributeValue = normalizeAttributeValue(raw.value);
    const displayType = asNullableString(raw.display_type);

    if (traitType) {
      normalizedAttribute.trait_type = traitType;
    }

    if (attributeValue !== null) {
      normalizedAttribute.value = attributeValue;
    }

    if (displayType) {
      normalizedAttribute.display_type = displayType;
    }

    if (Object.keys(normalizedAttribute).length > 0) {
      attributes.push(normalizedAttribute);
    }
  }

  return attributes;
}

function normalizeAttributeValue(value: unknown): string | number | boolean | null {
  if (typeof value === "string") {
    return asNullableString(value);
  }

  if (typeof value === "number" || typeof value === "boolean") {
    return value;
  }

  return null;
}

export async function enqueueFollowUpMediaRefresh(params: {
  redisConnection: IORedis;
  payload: RefreshMediaJob;
}): Promise<string> {
  const queueAddOptions = buildQueueAddOptions(queueNames.refreshMedia, params.payload);
  const queueJobId = queueAddOptions.jobId;
  const queue = new Queue(queueNames.refreshMedia, {
    connection: params.redisConnection
  });

  const existingJob = await queue.getJob(queueJobId);

  if (existingJob) {
    const state = await existingJob.getState();

    if (state === "failed" || (state === "completed" && params.payload.forceDownload)) {
      await existingJob.remove();
    } else {
      await queue.close();
      return queueJobId;
    }
  }

  await queue.add(queueNames.refreshMedia, params.payload, queueAddOptions);
  await queue.close();

  return queueJobId;
}

async function uploadStorageObjectWithEndpointFallback(params: {
  clients: ReturnType<typeof createStorageClientCandidates>;
  config: StorageConfig;
  key: string;
  body: Uint8Array;
  contentType?: string | null;
  cacheControl?: string;
}): Promise<{ publicUrl: string }> {
  let lastError: unknown;

  for (const client of params.clients) {
    try {
      const uploadParams = {
        client,
        config: params.config,
        key: params.key,
        body: params.body,
        ...(params.contentType !== undefined ? { contentType: params.contentType } : {}),
        ...(params.cacheControl !== undefined ? { cacheControl: params.cacheControl } : {})
      };

      return await uploadStorageObject(uploadParams);
    } catch (error) {
      lastError = error;

      if (isStorageEndpointUnreachableError(error)) {
        continue;
      }

      throw error;
    }
  }

  throw lastError ?? new Error("storage_endpoint_candidates_unreachable");
}