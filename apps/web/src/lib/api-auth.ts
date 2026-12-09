import type { NextRequest } from "next/server";
import { findApiClientByKeyHash, insertAuditLog, markApiClientUsed } from "@nft-platform/db";
import type { Scope } from "@nft-platform/domain";
import {
  buildBootstrapApiClient,
  canonicalizeSignedRequest,
  decryptSecret,
  extractAuthHeaders,
  hasRequiredScopes,
  isIpAllowed,
  isTimestampFresh,
  resolveRequestIp,
  sha256Hex,
  verifyRequestSignature,
  type AuthenticatedApiClient
} from "@nft-platform/security";
import { buildApiErrorResponse } from "./api-response";
import { getWebRuntimeConfig } from "./env";
import { logger } from "./logger";
import { getWebMongoDatabase } from "./mongodb";
import { getRedisClient } from "./redis";
import { RequestBodyTooLargeError, readBodyTextWithLimit, truncateForLog } from "./request-guards";

type AuthorizedRequest = {
  client: AuthenticatedApiClient;
  bodyText: string;
  ip: string | null;
  rateLimit: {
    limit: number;
    remaining: number;
  };
};

type AuthenticationFailure = {
  ok: false;
  response: Response;
  /** Answered without looking at the request; not worth an audit document. */
  skipAudit?: boolean;
  clientId: string;
  ip: string | null;
  rateLimitDecision: "allow" | "deny";
};

type AuthenticationSuccess = {
  ok: true;
  value: AuthorizedRequest;
};

type AuthenticationResult = AuthenticationFailure | AuthenticationSuccess;

type CachedApiClientEntry = {
  client: AuthenticatedApiClient & { source: "database" };
  expiresAt: number;
};

/**
 * Resolving an API client costs a MongoDB lookup plus an AES decryption of the stored secret on
 * every authenticated request. Caching the resolved client for a short window removes both from
 * the hot path. The trade-off is that a revoked or re-scoped client stays usable for at most this
 * long; keep it short enough that a revocation still takes effect promptly.
 */
const apiClientCacheTtlMs = 60_000;

const globalApiClientCacheRegistry = globalThis as typeof globalThis & {
  __nftPlatformApiClientCache__?: Map<string, CachedApiClientEntry>;
};

function getApiClientCache(): Map<string, CachedApiClientEntry> {
  return (globalApiClientCacheRegistry.__nftPlatformApiClientCache__ ??= new Map());
}

function readCachedApiClient(keyHash: string): (AuthenticatedApiClient & { source: "database" }) | null {
  const cache = getApiClientCache();
  const entry = cache.get(keyHash);

  if (!entry) {
    return null;
  }

  if (entry.expiresAt <= Date.now()) {
    cache.delete(keyHash);
    return null;
  }

  return entry.client;
}

// Only successful lookups are cached, so an unknown key can never populate the map and a newly
// created client becomes visible on its first request.
function writeCachedApiClient(
  keyHash: string,
  client: AuthenticatedApiClient & { source: "database" }
): void {
  getApiClientCache().set(keyHash, {
    client,
    expiresAt: Date.now() + apiClientCacheTtlMs
  });
}

/**
 * `lastUsedAt` exists to tell an operator whether a client is still in use, which does not need
 * per-request resolution. Throttling it keeps a busy client from issuing one write per request
 * against `api_clients`.
 */
const apiClientUsageWriteIntervalMs = 60_000;

const globalApiClientUsageRegistry = globalThis as typeof globalThis & {
  __nftPlatformApiClientUsageWrites__?: Map<string, number>;
};

function shouldMarkApiClientUsed(clientId: string): boolean {
  const usageWrites = (globalApiClientUsageRegistry.__nftPlatformApiClientUsageWrites__ ??= new Map());
  const now = Date.now();
  const lastWrittenAt = usageWrites.get(clientId);

  if (lastWrittenAt !== undefined && now - lastWrittenAt < apiClientUsageWriteIntervalMs) {
    return false;
  }

  usageWrites.set(clientId, now);
  return true;
}

export function withAuthenticatedRoute<TContext>(
  requiredScopes: Scope[],
  handler: (params: {
    request: NextRequest;
    context: TContext;
    auth: AuthorizedRequest;
  }) => Promise<Response> | Response
) {
  return async (request: NextRequest, context: TContext): Promise<Response> => {
    const startedAt = Date.now();
    const authResult = await authenticateApiRequest(request, requiredScopes);
    const requestedScope = requiredScopes[0] ?? null;

    if (!authResult.ok) {
      const responseTimeMs = Date.now() - startedAt;
      const status = authResult.response.status;

      if (status === 401 || status === 403) {
        void recordAuthFailure(authResult.ip);
      }

      // Once an address is over the failure limit, its requests are answered from Redis alone:
      // no MongoDB lookup and no audit document per attempt, so a flood of bad credentials
      // cannot turn into a flood of database writes.
      if (authResult.skipAudit) {
        return authResult.response;
      }

      scheduleAuditLog({
        clientId: authResult.clientId,
        scope: requestedScope,
        method: request.method,
        path: `${request.nextUrl.pathname}${request.nextUrl.search}`,
        statusCode: authResult.response.status,
        responseTimeMs,
        ip: authResult.ip,
        rateLimitDecision: authResult.rateLimitDecision
      });

      logger.info("authenticated_request_denied", {
        clientId: authResult.clientId,
        scope: requestedScope,
        method: request.method,
        path: `${request.nextUrl.pathname}${request.nextUrl.search}`,
        statusCode: authResult.response.status,
        responseTimeMs,
        ip: authResult.ip,
        rateLimitDecision: authResult.rateLimitDecision
      });

      return authResult.response;
    }

    try {
      const response = await handler({
        request,
        context,
        auth: authResult.value
      });
      const responseTimeMs = Date.now() - startedAt;

      attachRateLimitHeaders(response, authResult.value.rateLimit);

      scheduleAuditLog({
        clientId: authResult.value.client.clientId,
        scope: requestedScope,
        method: request.method,
        path: `${request.nextUrl.pathname}${request.nextUrl.search}`,
        statusCode: response.status,
        responseTimeMs,
        ip: authResult.value.ip,
        rateLimitDecision: "allow"
      });

      logger.info("authenticated_request_completed", {
        clientId: authResult.value.client.clientId,
        scope: requestedScope,
        method: request.method,
        path: `${request.nextUrl.pathname}${request.nextUrl.search}`,
        statusCode: response.status,
        responseTimeMs,
        ip: authResult.value.ip
      });

      return response;
    } catch (error) {
      const responseTimeMs = Date.now() - startedAt;

      logger.error("authenticated_route_handler_failed", {
        method: request.method,
        path: `${request.nextUrl.pathname}${request.nextUrl.search}`,
        clientId: authResult.value.client.clientId,
        error
      });

      scheduleAuditLog({
        clientId: authResult.value.client.clientId,
        scope: requestedScope,
        method: request.method,
        path: `${request.nextUrl.pathname}${request.nextUrl.search}`,
        statusCode: 500,
        responseTimeMs,
        ip: authResult.value.ip,
        rateLimitDecision: "allow"
      });

      logger.error("authenticated_request_failed", {
        clientId: authResult.value.client.clientId,
        scope: requestedScope,
        method: request.method,
        path: `${request.nextUrl.pathname}${request.nextUrl.search}`,
        statusCode: 500,
        responseTimeMs,
        ip: authResult.value.ip,
        error
      });

      const failureResponse = buildApiErrorResponse({
        error: "internal_server_error",
        message: "The server encountered an unexpected error.",
        status: 500
      });

      attachRateLimitHeaders(failureResponse, authResult.value.rateLimit);
      return failureResponse;
    }
  };
}

export async function authenticateApiRequest(
  request: NextRequest,
  requiredScopes: Scope[]
): Promise<AuthenticationResult> {
  const config = getWebRuntimeConfig();
  const ip = resolveRequestIp(request.headers, { trustedProxyHops: config.trustedProxyHops });
  const headerValues = extractAuthHeaders(request.headers);

  if (await hasExceededAuthFailureLimit(ip)) {
    return buildFailureResponse({
      clientId: headerValues ? truncateForLog(headerValues.clientId) : "unknown",
      ip,
      rateLimitDecision: "deny",
      status: 429,
      code: authFailureLimitCode,
      message: "Too many failed authentication attempts from this address. Try again in a minute.",
      skipAudit: true
    });
  }

  if (!headerValues) {
    return buildFailureResponse({
      clientId: "unknown",
      ip,
      rateLimitDecision: "allow",
      status: 401,
      code: "missing_auth_headers",
      message: "Expected x-client-id, x-api-key, x-signature, and x-timestamp headers."
    });
  }

  let bodyText = "";

  if (request.method !== "GET" && request.method !== "HEAD") {
    try {
      bodyText = await readBodyTextWithLimit(request.body, config.apiMaxRequestBytes);
    } catch (error) {
      if (!(error instanceof RequestBodyTooLargeError)) {
        throw error;
      }

      return buildFailureResponse({
        clientId: truncateForLog(headerValues.clientId),
        ip,
        rateLimitDecision: "allow",
        status: 413,
        code: "request_too_large",
        message: "The request body exceeds the configured maximum size."
      });
    }
  }

  const database = getWebMongoDatabase();

  const resolvedClient = await resolveApiClient({
    headerClientId: headerValues.clientId,
    apiKey: headerValues.apiKey,
    database
  });

  if (!resolvedClient) {
    return buildFailureResponse({
      clientId: truncateForLog(headerValues.clientId),
      ip,
      rateLimitDecision: "allow",
      status: 401,
      code: "invalid_api_key",
      message: "The provided API credentials are not valid."
    });
  }

  if (!isIpAllowed(ip, resolvedClient.allowedIps)) {
    return buildFailureResponse({
      clientId: resolvedClient.clientId,
      ip,
      rateLimitDecision: "allow",
      status: 403,
      code: "ip_not_allowed",
      message: "The request IP is not allowlisted for this API client."
    });
  }

  if (
    !isTimestampFresh({
      timestamp: headerValues.timestamp,
      maxSkewSeconds: config.authMaxTimestampSkewSec
    })
  ) {
    return buildFailureResponse({
      clientId: resolvedClient.clientId,
      ip,
      rateLimitDecision: "allow",
      status: 401,
      code: "stale_timestamp",
      message: "The request timestamp is outside the accepted replay-protection window."
    });
  }

  const canonicalPayload = canonicalizeSignedRequest({
    method: request.method,
    path: `${request.nextUrl.pathname}${request.nextUrl.search}`,
    body: bodyText,
    timestamp: headerValues.timestamp
  });

  if (
    !verifyRequestSignature({
      payload: canonicalPayload,
      providedSignature: headerValues.signature,
      secret: resolvedClient.secret
    })
  ) {
    return buildFailureResponse({
      clientId: resolvedClient.clientId,
      ip,
      rateLimitDecision: "allow",
      status: 401,
      code: "invalid_signature",
      message: "The request signature could not be validated."
    });
  }

  if (!hasRequiredScopes(resolvedClient.scopes, requiredScopes)) {
    return buildFailureResponse({
      clientId: resolvedClient.clientId,
      ip,
      rateLimitDecision: "allow",
      status: 403,
      code: "missing_scope",
      message: "The API client does not have the required scope for this endpoint."
    });
  }

  try {
    const replayAccepted = await consumeReplayGuard({
      clientId: resolvedClient.clientId,
      signature: headerValues.signature,
      canonicalPayload,
      ttlSeconds: config.authMaxTimestampSkewSec + 5
    });

    if (!replayAccepted) {
      return buildFailureResponse({
        clientId: resolvedClient.clientId,
        ip,
        rateLimitDecision: "deny",
        status: 409,
        code: "replayed_request",
        message: "The signed request has already been used within the accepted replay-protection window."
      });
    }
  } catch (error) {
    logger.error("auth_replay_guard_unavailable", {
      clientId: resolvedClient.clientId,
      error
    });

    return buildFailureResponse({
      clientId: resolvedClient.clientId,
      ip,
      rateLimitDecision: "deny",
      status: 503,
      code: "replay_guard_backend_unavailable",
      message: "The authentication replay-protection backend is currently unavailable."
    });
  }

  let rateLimit: { allowed: boolean; remaining: number };

  try {
    rateLimit = await consumeRateLimit({
      clientId: resolvedClient.clientId,
      limit: resolvedClient.rateLimitPerMinute,
      windowSeconds: 60
    });
  } catch (error) {
    logger.error("auth_rate_limit_unavailable", {
      clientId: resolvedClient.clientId,
      error
    });

    return buildFailureResponse({
      clientId: resolvedClient.clientId,
      ip,
      rateLimitDecision: "deny",
      status: 503,
      code: "rate_limit_backend_unavailable",
      message: "The authentication rate-limit backend is currently unavailable."
    });
  }

  if (!rateLimit.allowed) {
    return buildFailureResponse({
      clientId: resolvedClient.clientId,
      ip,
      rateLimitDecision: "deny",
      status: 429,
      code: "rate_limit_exceeded",
      message: "The API client exceeded its configured rate limit."
    });
  }

  if (resolvedClient.source === "database" && shouldMarkApiClientUsed(resolvedClient.clientId)) {
    void markApiClientUsed({
      database,
      clientId: resolvedClient.clientId,
      usedAt: new Date()
    }).catch((error) => {
      logger.warn("auth_mark_api_client_used_failed", {
        clientId: resolvedClient.clientId,
        error
      });
    });
  }

  return {
    ok: true,
    value: {
      client: resolvedClient,
      bodyText,
      ip,
      rateLimit: {
        limit: resolvedClient.rateLimitPerMinute,
        remaining: rateLimit.remaining
      }
    }
  };
}

async function resolveApiClient(params: {
  headerClientId: string;
  apiKey: string;
  database: ReturnType<typeof getWebMongoDatabase>;
}): Promise<(AuthenticatedApiClient & { source: "database" | "env" }) | null> {
  const config = getWebRuntimeConfig();
  const keyHash = sha256Hex(params.apiKey);
  const cachedClient = readCachedApiClient(keyHash);

  if (cachedClient) {
    return cachedClient.clientId === params.headerClientId ? cachedClient : null;
  }

  try {
    const databaseClient = await findApiClientByKeyHash({
      database: params.database,
      keyHash
    });

    if (databaseClient) {
      if (databaseClient.status !== "active") {
        return null;
      }

      if (!databaseClient.secretEncrypted || !config.apiClientSecretEncryptionKey) {
        return null;
      }

      const resolvedClient: AuthenticatedApiClient & { source: "database" } = {
        clientId: databaseClient.clientId,
        clientName: databaseClient.clientName,
        keyPrefix: databaseClient.keyPrefix,
        keyHash: databaseClient.keyHash,
        scopes: databaseClient.scopes,
        rateLimitPerMinute: databaseClient.rateLimitPerMinute,
        allowedIps: databaseClient.allowedIps,
        status: databaseClient.status,
        secret: decryptSecret({
          ciphertext: databaseClient.secretEncrypted,
          encryptionKey: config.apiClientSecretEncryptionKey
        }),
        source: "database"
      };

      writeCachedApiClient(keyHash, resolvedClient);

      return resolvedClient.clientId === params.headerClientId ? resolvedClient : null;
    }
  } catch (error) {
    logger.error("auth_resolve_client_failed", {
      requestedClientId: params.headerClientId,
      error
    });
  }

  if (!config.bootstrapClientId || !config.bootstrapApiKey || !config.bootstrapApiSecret) {
    return null;
  }

  const bootstrapClient = buildBootstrapApiClient({
    clientId: config.bootstrapClientId,
    apiKey: config.bootstrapApiKey,
    apiSecret: config.bootstrapApiSecret,
    scopes: config.bootstrapScopes,
    rateLimitPerMinute: config.bootstrapRateLimitPerMinute,
    allowedIps: config.bootstrapAllowedIps
  });

  if (
    params.headerClientId !== bootstrapClient.clientId ||
    keyHash !== bootstrapClient.keyHash
  ) {
    return null;
  }

  return {
    ...bootstrapClient,
    source: "env"
  };
}

const authFailureLimitCode = "auth_failure_limit_exceeded";
const authFailureWindowSeconds = 60;

/**
 * Failed attempts per client address and minute before further requests from it are refused
 * without being looked at. A correctly configured consumer never fails authentication, so the
 * limit only has to leave room for clock skew and a key rotation.
 */
const authFailureLimitPerMinute = 30;

function authFailureKey(ip: string | null): string {
  const bucket = Math.floor(Date.now() / 1000 / authFailureWindowSeconds);
  return `auth-failures:${ip ?? "unknown"}:${bucket}`;
}

async function hasExceededAuthFailureLimit(ip: string | null): Promise<boolean> {
  try {
    const redis = getRedisClient();
    await redis.connect().catch(() => undefined);
    const count = Number(await redis.get(authFailureKey(ip)));
    return Number.isFinite(count) && count >= authFailureLimitPerMinute;
  } catch {
    // Fails open: the replay guard and the per-client rate limit still need Redis and fail
    // closed on their own.
    return false;
  }
}

async function recordAuthFailure(ip: string | null): Promise<void> {
  try {
    const redis = getRedisClient();
    await redis.connect().catch(() => undefined);
    const key = authFailureKey(ip);
    const count = await redis.incr(key);

    if (count === 1) {
      await redis.expire(key, authFailureWindowSeconds + 5);
    }
  } catch (error) {
    logger.warn("auth_failure_counter_unavailable", { error });
  }
}

async function consumeRateLimit(params: {
  clientId: string;
  limit: number;
  windowSeconds: number;
}): Promise<{ allowed: boolean; remaining: number }> {
  const bucket = Math.floor(Date.now() / 1000 / params.windowSeconds);
  const redisKey = `rate-limit:${params.clientId}:${bucket}`;
  const redis = getRedisClient();

  await redis.connect().catch(() => undefined);
  const countResult = await redis.eval(
    `local current = redis.call("INCR", KEYS[1])
if current == 1 then
  redis.call("EXPIRE", KEYS[1], ARGV[1])
end
return current`,
    1,
    redisKey,
    String(params.windowSeconds + 5)
  );
  const count = typeof countResult === "number" ? countResult : Number(countResult);

  if (!Number.isFinite(count)) {
    throw new Error("Rate limit backend returned an invalid counter value.");
  }

  return {
    allowed: count <= params.limit,
    remaining: Math.max(params.limit - count, 0)
  };
}

async function consumeReplayGuard(params: {
  clientId: string;
  signature: string;
  canonicalPayload: string;
  ttlSeconds: number;
}): Promise<boolean> {
  const replayDigest = sha256Hex(`${params.signature}\n${params.canonicalPayload}`);
  const redisKey = `replay-guard:${params.clientId}:${replayDigest}`;
  const redis = getRedisClient();

  await redis.connect().catch(() => undefined);

  const writeResult = await redis.set(redisKey, "1", "EX", params.ttlSeconds, "NX");
  return writeResult === "OK";
}

/**
 * Audit logging is operational bookkeeping, not part of the response contract. Awaiting it would
 * add a MongoDB round trip to the latency of every authenticated request, so the write is started
 * and left to settle on its own; `writeAuditLog` already swallows and logs its own failures.
 */
function scheduleAuditLog(params: {
  clientId: string;
  scope: Scope | null;
  method: string;
  path: string;
  statusCode: number;
  responseTimeMs: number;
  ip: string | null;
  rateLimitDecision: "allow" | "deny";
}): void {
  void writeAuditLog(params);
}

async function writeAuditLog(params: {
  clientId: string;
  scope: Scope | null;
  method: string;
  path: string;
  statusCode: number;
  responseTimeMs: number;
  ip: string | null;
  rateLimitDecision: "allow" | "deny";
}): Promise<void> {
  try {
    await insertAuditLog(getWebMongoDatabase(), {
      clientId: params.clientId,
      scope: params.scope,
      method: params.method,
      path: params.path,
      statusCode: params.statusCode,
      responseTimeMs: params.responseTimeMs,
      ip: params.ip,
      timestamp: new Date(),
      rateLimitDecision: params.rateLimitDecision
    });
  } catch (error) {
    logger.error("audit_log_persist_failed", {
      clientId: params.clientId,
      scope: params.scope,
      method: params.method,
      path: params.path,
      statusCode: params.statusCode,
      error
    });
  }
}

function attachRateLimitHeaders(
  response: Response,
  rateLimit: { limit: number; remaining: number }
): void {
  response.headers.set("x-ratelimit-limit", String(rateLimit.limit));
  response.headers.set("x-ratelimit-remaining", String(rateLimit.remaining));
}

function buildFailureResponse(params: {
  clientId: string;
  ip: string | null;
  rateLimitDecision: "allow" | "deny";
  status: number;
  code: string;
  message: string;
  skipAudit?: boolean;
}): AuthenticationFailure {
  return {
    ok: false,
    ...(params.skipAudit ? { skipAudit: true } : {}),
    clientId: params.clientId,
    ip: params.ip,
    rateLimitDecision: params.rateLimitDecision,
    response: buildApiErrorResponse({
      error: params.code,
      message: params.message,
      status: params.status
    })
  };
}