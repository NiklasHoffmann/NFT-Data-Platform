import type { NextRequest } from "next/server";
import { findCollectionByIdentity, findTokenByIdentity, type TokenDocument } from "@nft-platform/db";
import { buildApiErrorResponse, buildApiSuccessResponse } from "../../../../../../../lib/api-response";
import { getWebMongoDatabase } from "../../../../../../../lib/mongodb";
import { withAuthenticatedRoute } from "../../../../../../../lib/api-auth";
import { serializeEnrichedCollection } from "../../../../../../../lib/collection-response";
import { buildTokenLookup } from "../../../../../../../lib/lookup-status";
import {
  buildReadCacheIdentity,
  collectionReadCacheScope,
  readCacheHeaderName,
  readThroughCache
} from "../../../../../../../lib/read-cache";
import { revalidateTokenIfStale } from "../../../../../../../lib/revalidation";
import { serializeEnrichedToken } from "../../../../../../../lib/token-response";

export const dynamic = "force-dynamic";

type TokenRouteContext = {
  params: Promise<{ chainId: string; contractAddress: string; tokenId: string }>;
};

const getHandler = withAuthenticatedRoute<TokenRouteContext>(
  ["tokens:read"],
  async ({ context, request }) => {
    const params = await context.params;
    const chainId = Number(params.chainId);

    if (!Number.isInteger(chainId) || chainId <= 0) {
      return buildApiErrorResponse({
        error: "invalid_chain_id",
        message: "The chainId path parameter must be a positive integer.",
        status: 400
      });
    }

    const requestedIdentity = {
      chainId,
      contractAddress: params.contractAddress,
      tokenId: params.tokenId
    };

    // The cache holds the read-model snapshot, not the response: `freshness` depends on the time of
    // the request and may queue a refresh, so it is worked out on every request, hit or miss.
    const { value: snapshot, outcome } = await readThroughCache<TokenDetailSnapshot>({
      namespace: "token-detail",
      identity: buildReadCacheIdentity(request.nextUrl),
      scopes: [collectionReadCacheScope(chainId, params.contractAddress)],
      load: () => loadTokenDetailSnapshot(requestedIdentity),
      shouldCache: (loaded) => loaded.item !== null
    });

    const response = await buildTokenDetailResponse(requestedIdentity, snapshot);
    response.headers.set(readCacheHeaderName, outcome);
    return response;
  }
);

type RequestedTokenIdentity = {
  chainId: number;
  contractAddress: string;
  tokenId: string;
};

type TokenDetailSnapshot = {
  collection: Awaited<ReturnType<typeof serializeEnrichedCollection>> | null;
  item: Awaited<ReturnType<typeof serializeEnrichedToken>> | null;
  staleness: {
    chainId: number;
    contractAddress: string;
    tokenId: string;
    metadataStatus: TokenDocument["metadataStatus"];
    lastMetadataFetchAt: string | null;
  } | null;
};

async function loadTokenDetailSnapshot(identity: RequestedTokenIdentity): Promise<TokenDetailSnapshot> {
  const database = getWebMongoDatabase();
  const [collection, token] = await Promise.all([
    findCollectionByIdentity({
      database,
      chainId: identity.chainId,
      contractAddress: identity.contractAddress
    }),
    findTokenByIdentity({
      database,
      chainId: identity.chainId,
      contractAddress: identity.contractAddress,
      tokenId: identity.tokenId
    })
  ]);

  const [serializedCollection, serializedToken] = await Promise.all([
    collection ? serializeEnrichedCollection(database, collection) : null,
    token ? serializeEnrichedToken(database, token) : null
  ]);

  return {
    collection: serializedCollection,
    item: serializedToken,
    staleness: token
      ? {
          chainId: token.chainId,
          contractAddress: token.contractAddress,
          tokenId: token.tokenId,
          metadataStatus: token.metadataStatus,
          lastMetadataFetchAt: token.lastMetadataFetchAt ? token.lastMetadataFetchAt.toISOString() : null
        }
      : null
  };
}

async function buildTokenDetailResponse(
  requestedIdentity: RequestedTokenIdentity,
  snapshot: TokenDetailSnapshot
): Promise<Response> {
  const lookup = buildTokenLookup({
    hasCollection: Boolean(snapshot.collection),
    hasToken: Boolean(snapshot.item)
  });

  if (!snapshot.item || !snapshot.staleness) {
    return buildApiErrorResponse({
      error: "token_not_found",
      message: snapshot.collection
        ? "The collection exists, but the requested token could not be confirmed from public data."
        : "Neither the requested collection nor the requested token could be confirmed from public data.",
      status: 404,
      details: {
        lookup,
        requestedIdentity,
        collection: snapshot.collection,
        item: null
      }
    });
  }

  // Answer from the read model and let a refresh run behind the response when the token has
  // aged past its TTL, rather than making the caller wait on chain and metadata IO.
  const freshness = await revalidateTokenIfStale(
    {
      ...snapshot.staleness,
      lastMetadataFetchAt: snapshot.staleness.lastMetadataFetchAt
        ? new Date(snapshot.staleness.lastMetadataFetchAt)
        : null
    },
    new Date()
  );

  return buildApiSuccessResponse({
    lookup,
    requestedIdentity,
    collection: snapshot.collection,
    freshness,
    item: snapshot.item
  });
}

export async function GET(request: NextRequest, context: TokenRouteContext): Promise<Response> {
  return getHandler(request, context);
}