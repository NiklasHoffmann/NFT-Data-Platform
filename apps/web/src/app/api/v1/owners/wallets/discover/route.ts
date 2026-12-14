import type { NextRequest } from "next/server";
import { findTokensByIdentities, getMongoCollections } from "@nft-platform/db";
import { evmAddressSchema, evmTokenIdSchema } from "@nft-platform/domain";
import { z } from "zod";
import { buildApiSuccessResponse } from "../../../../../../lib/api-response";
import {
  buildValidationErrorResponse,
  buildValidationIssues,
  safeParseJsonRequestBody
} from "../../../../../../lib/api-validation";
import { withAuthenticatedRoute } from "../../../../../../lib/api-auth";
import { serializeEnrichedCollections } from "../../../../../../lib/collection-response";
import {
  collectionDisabledMessage,
  isDisabledCollection
} from "../../../../../../lib/collection-status-guard";
import { getWebMongoDatabase } from "../../../../../../lib/mongodb";
import { enqueueRefreshTokenJob } from "../../../../../../lib/queue";
import {
  mapQueueBackedDiscoveryStatus,
  persistQueueBackedJobRecord
} from "../../../../../../services/jobs/queue-job-service";
import { serializeEnrichedTokens } from "../../../../../../lib/token-response";
import {
  buildHoldingKey,
  findRejectedWalletTokens,
  rejectedHoldingMessages
} from "../../../../../../lib/wallet-holding-guard";
import { syncMissingErc1155Balances } from "../../../../../../lib/wallet-erc1155-balance-sync";

export const dynamic = "force-dynamic";

const walletDiscoverRequestSchema = z.object({
  ownerAddress: evmAddressSchema,
  items: z
    .array(
      z.object({
        chainId: z.number().int().positive(),
        contractAddress: evmAddressSchema,
        tokenId: evmTokenIdSchema
      })
    )
    .min(1)
    .max(500)
});

const postHandler = withAuthenticatedRoute(["owners:read", "refresh:token"], async ({ auth }) => {
  const parsedBody = safeParseJsonRequestBody(auth.bodyText);

  if (!parsedBody.ok) {
    return parsedBody.response;
  }

  const validatedPayloadResult = walletDiscoverRequestSchema.safeParse(parsedBody.data);

  if (!validatedPayloadResult.success) {
    return buildValidationErrorResponse({
      error: "invalid_wallet_discover_request",
      issues: buildValidationIssues(validatedPayloadResult.error)
    });
  }

  const validatedPayload = validatedPayloadResult.data;
  const database = getWebMongoDatabase();
  const requestedItems = dedupeWalletDiscoverItems(validatedPayload.items);
  const tokens = await findTokensByIdentities({
    database,
    identities: requestedItems
  });
  const serializedTokens = await serializeEnrichedTokens(database, tokens);
  const tokensByIdentity = new Map(
    serializedTokens.map((token) => [`${token.chainId}:${token.contractAddress}:${token.tokenId}`, token])
  );
  const collectionIdentities = [...new Map(
    tokens.map((token) => [`${token.chainId}:${token.contractAddress}`, {
      chainId: token.chainId,
      contractAddress: token.contractAddress
    }])
  ).values()];
  const collections = collectionIdentities.length > 0
    ? await getMongoCollections(database)
        .collections
        .find({
          $or: collectionIdentities
        })
        .toArray()
    : [];
  const serializedCollections = await serializeEnrichedCollections(database, collections);
  const collectionsByIdentity = new Map(
    serializedCollections.map((collection) => [`${collection.chainId}:${collection.contractAddress}`, collection])
  );
  const now = new Date();
  // Only items that would be queued need the on-chain check: known tokens answer from the read
  // model, and disabled collections are refused anyway.
  const rejectedTokens = await findRejectedWalletTokens({
    ownerAddress: validatedPayload.ownerAddress,
    items: requestedItems.filter((item) => {
      const identity = `${item.chainId}:${item.contractAddress}:${item.tokenId}`;
      return !tokensByIdentity.has(identity) &&
        !isDisabledCollection(collectionsByIdentity.get(`${item.chainId}:${item.contractAddress}`) ?? null);
    })
  });

  // A known token answers "ready" below without queueing anything, so a known ERC-1155 token
  // would never get this wallet's balance row and stay out of the owner inventory. Read the
  // balance now for the ones that lack it.
  await syncMissingErc1155Balances({
    database,
    ownerAddress: validatedPayload.ownerAddress,
    now,
    items: requestedItems.filter((item) => {
      const collection = collections.find(
        (candidate) =>
          candidate.chainId === item.chainId &&
          candidate.contractAddress === item.contractAddress.toLowerCase()
      );
      return tokensByIdentity.has(`${item.chainId}:${item.contractAddress.toLowerCase()}:${item.tokenId}`) &&
        collection?.standard === "erc1155" &&
        !isDisabledCollection(collection);
    })
  });

  const responseItems = await Promise.all(requestedItems.map(async (item) => {
    const tokenIdentity = `${item.chainId}:${item.contractAddress}:${item.tokenId}`;
    const collectionIdentity = `${item.chainId}:${item.contractAddress}`;
    const token = tokensByIdentity.get(tokenIdentity) ?? null;
    const collection = collectionsByIdentity.get(collectionIdentity) ?? null;

    if (token) {
      return {
        chainId: item.chainId,
        contractAddress: item.contractAddress,
        tokenId: item.tokenId,
        ownerAddress: validatedPayload.ownerAddress,
        discoveryStatus: "ready" as const,
        queuedJobId: null,
        jobId: null,
        token,
        collection
      };
    }

    // The worker skips every job of a disabled collection, so queueing one here would answer
    // "queued" for work that never runs and leave the wallet view waiting on it forever. Holdings
    // that are already indexed answered "ready" above: the switch stops ingest, it does not hide
    // what a wallet owns.
    if (isDisabledCollection(collection)) {
      return {
        chainId: item.chainId,
        contractAddress: item.contractAddress,
        tokenId: item.tokenId,
        ownerAddress: validatedPayload.ownerAddress,
        discoveryStatus: "failed" as const,
        queuedJobId: null,
        jobId: null,
        token: null,
        collection,
        message: collectionDisabledMessage
      };
    }

    const rejectedVerdict = rejectedTokens.get(buildHoldingKey(item));

    if (rejectedVerdict) {
      return {
        chainId: item.chainId,
        contractAddress: item.contractAddress,
        tokenId: item.tokenId,
        ownerAddress: validatedPayload.ownerAddress,
        discoveryStatus: "failed" as const,
        queuedJobId: null,
        jobId: null,
        token: null,
        collection: null,
        message: rejectedHoldingMessages[rejectedVerdict]
      };
    }

    const queuedPayload = {
      chainId: item.chainId,
      contractAddress: item.contractAddress,
      tokenId: item.tokenId,
      forceMetadata: true,
      forceOwnership: true,
      // Lets the worker read this wallet's ERC-1155 balance directly instead of replaying the
      // token's whole Transfer history.
      ownerAddress: validatedPayload.ownerAddress.toLowerCase()
    } satisfies Record<string, unknown>;
    const queuedJob = await enqueueRefreshTokenJob(queuedPayload);
    const persistedJob = await persistQueueBackedJobRecord({
      database,
      queuedJob,
      type: "refresh-token",
      payload: queuedPayload,
      now
    });

    return {
      chainId: item.chainId,
      contractAddress: item.contractAddress,
      tokenId: item.tokenId,
      ownerAddress: validatedPayload.ownerAddress,
      discoveryStatus: mapQueueBackedDiscoveryStatus(queuedJob.status),
      queuedJobId: queuedJob.jobId,
      jobId: persistedJob.jobId,
      token: null,
      collection: null
    };
  }));

  return buildApiSuccessResponse({
    ownerAddress: validatedPayload.ownerAddress,
    summary: {
      total: responseItems.length,
      ready: responseItems.filter((item) => item.discoveryStatus === "ready").length,
      queued: responseItems.filter((item) => item.discoveryStatus === "queued").length,
      failed: responseItems.filter((item) => item.discoveryStatus === "failed").length
    },
    items: responseItems
  });
});

function dedupeWalletDiscoverItems(items: Array<{ chainId: number; contractAddress: string; tokenId: string }>) {
  return [...new Map(
    items.map((item) => [`${item.chainId}:${item.contractAddress.toLowerCase()}:${item.tokenId}`, item])
  ).values()];
}

export async function POST(request: NextRequest): Promise<Response> {
  return postHandler(request, undefined);
}