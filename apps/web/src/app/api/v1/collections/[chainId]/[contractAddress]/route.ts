import type { NextRequest } from "next/server";
import {
  findCollectionByIdentity,
  serializeCollectionDocument
} from "@nft-platform/db";
import { buildApiErrorResponse, buildApiSuccessResponse } from "../../../../../../lib/api-response";
import { getWebMongoDatabase } from "../../../../../../lib/mongodb";
import { withAuthenticatedRoute } from "../../../../../../lib/api-auth";
import { serializeEnrichedCollection } from "../../../../../../lib/collection-response";
import { buildCollectionLookup } from "../../../../../../lib/lookup-status";
import { collectionReadCacheScope, withCachedJsonResponse } from "../../../../../../lib/read-cache";

export const dynamic = "force-dynamic";

type CollectionRouteContext = { params: Promise<{ chainId: string; contractAddress: string }> };

const getHandler = withAuthenticatedRoute<CollectionRouteContext>(
  ["collections:read"],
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

    return withCachedJsonResponse({
      request,
      namespace: "collection-detail",
      scopes: [collectionReadCacheScope(chainId, params.contractAddress)],
      build: () => buildCollectionDetailResponse(chainId, params.contractAddress)
    });
  }
);

async function buildCollectionDetailResponse(chainId: number, contractAddress: string): Promise<Response> {
  const database = getWebMongoDatabase();
  const collection = await findCollectionByIdentity({
    database,
    chainId,
    contractAddress
  });
  const requestedIdentity = { chainId, contractAddress };

  if (!collection) {
    return buildApiErrorResponse({
      error: "collection_not_found",
      status: 404,
      details: {
        lookup: buildCollectionLookup(false),
        requestedIdentity,
        item: null
      }
    });
  }

  return buildApiSuccessResponse({
    lookup: buildCollectionLookup(true),
    requestedIdentity,
    item: await serializeEnrichedCollection(database, collection)
  });
}

export async function GET(request: NextRequest, context: CollectionRouteContext): Promise<Response> {
  return getHandler(request, context);
}