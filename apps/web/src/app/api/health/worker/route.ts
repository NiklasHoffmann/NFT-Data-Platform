import type { NextRequest } from "next/server";
import { buildApiErrorResponse } from "../../../../lib/api-response";
import { getWebRuntimeConfig } from "../../../../lib/env";
import { readBackgroundHealth } from "../../../../lib/health-checks";
import {
  attachPublicRateLimitHeaders,
  consumePublicRateLimit
} from "../../../../lib/public-rate-limit";

export const dynamic = "force-dynamic";

/**
 * Fails when no worker has written a heartbeat recently. `/api/health` deliberately leaves the
 * worker out of its verdict, so an external monitor needs this endpoint to notice a stopped or
 * hung worker.
 */
export async function GET(request: NextRequest): Promise<Response> {
  const config = getWebRuntimeConfig();
  const rateLimit = await consumePublicRateLimit({
    request,
    namespace: "health:worker",
    limitPerMinute: config.publicReadRateLimitPerMinute
  });

  if (!rateLimit.allowed) {
    const rateLimitedResponse = buildApiErrorResponse({
      error: "rate_limit_exceeded",
      message: "Too many requests for health endpoints.",
      status: 429
    });

    attachPublicRateLimitHeaders(rateLimitedResponse, rateLimit);
    return rateLimitedResponse;
  }

  const background = await readBackgroundHealth();
  const isHealthy = background.liveWorkerCount > 0;

  const response = Response.json(
    {
      ok: isHealthy,
      service: "worker",
      status: isHealthy ? "ok" : "down",
      ...background
    },
    {
      status: isHealthy ? 200 : 503
    }
  );

  attachPublicRateLimitHeaders(response, rateLimit);
  return response;
}
