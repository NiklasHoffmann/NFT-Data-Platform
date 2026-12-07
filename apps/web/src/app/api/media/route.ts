import { GetObjectCommand, S3Client } from "@aws-sdk/client-s3";
import type { NextRequest } from "next/server";
import { buildApiErrorResponse } from "../../../lib/api-response";
import { getWebRuntimeConfig } from "../../../lib/env";
import {
  decodeStorageObjectKey,
  exceedsDeclaredLength,
  isAllowedMediaContentType,
  isRedirectStatus,
  limitBodyStream
} from "../../../lib/media-proxy";
import {
  attachPublicRateLimitHeaders,
  consumePublicRateLimit,
  type PublicRateLimitResult
} from "../../../lib/public-rate-limit";

export const dynamic = "force-dynamic";

const mediaProxyTimeoutMs = 15_000;

const passthroughHeaders = [
  "content-type",
  "content-length",
  "cache-control",
  "etag",
  "last-modified",
  "accept-ranges",
  "content-range"
] as const;

export async function GET(request: NextRequest): Promise<Response> {
  const config = getWebRuntimeConfig();
  const rateLimit = await consumePublicRateLimit({
    request,
    namespace: "media",
    limitPerMinute: config.publicReadRateLimitPerMinute
  });

  if (!rateLimit.allowed) {
    return finalizeResponse(
      buildApiErrorResponse({
        error: "rate_limit_exceeded",
        message: "Too many requests for media preview endpoints.",
        status: 429
      }),
      rateLimit
    );
  }

  const target = request.nextUrl.searchParams.get("url");

  if (!target) {
    return finalizeResponse(
      buildApiErrorResponse({
        error: "missing_media_url",
        message: "Missing media url.",
        status: 400
      }),
      rateLimit
    );
  }

  const parsedTargetUrl = safeParseUrl(target);
  const targetUrl = parsedTargetUrl ? buildAllowedMediaProxyTarget(parsedTargetUrl) : null;

  if (!targetUrl) {
    return finalizeResponse(
      buildApiErrorResponse({
        error: "unsupported_media_url",
        message: "Unsupported media url.",
        status: 400
      }),
      rateLimit
    );
  }

  const storageObjectKey = resolveStorageObjectKey({
    targetUrl,
    mediaPublicBaseUrl: config.mediaPublicBaseUrl
  });

  if (storageObjectKey && hasConfiguredStorageCredentials(config)) {
    const storageResponse = await fetchStorageObject({
      maxBytes: config.mediaProxyMaxBytes,
      endpoint: config.storageEndpoint,
      region: config.storageRegion,
      accessKey: config.storageAccessKey,
      secretKey: config.storageSecretKey,
      bucket: config.storageBucket,
      key: storageObjectKey,
      requestHeaders: buildUpstreamHeaders(request)
    });

    if (storageResponse) {
      return finalizeResponse(storageResponse, rateLimit);
    }
  }

  // Only our own media base is ever fetched here (see buildAllowedMediaProxyTarget), and
  // a redirect must not be able to move the request anywhere else.
  const upstream = await fetch(targetUrl, {
    method: "GET",
    headers: buildUpstreamHeaders(request),
    redirect: "manual",
    signal: AbortSignal.timeout(mediaProxyTimeoutMs)
  }).catch((error) => error);

  if (upstream instanceof Error) {
    if (upstream.name === "TimeoutError" || upstream.name === "AbortError") {
      return finalizeResponse(
        buildApiErrorResponse({
          error: "upstream_timeout",
          message: "Media proxy upstream timed out.",
          status: 504
        }),
        rateLimit
      );
    }

    return finalizeResponse(
      buildApiErrorResponse({
        error: "upstream_request_failed",
        message: "Media proxy request failed.",
        status: 502
      }),
      rateLimit
    );
  }

  if (isRedirectStatus(upstream.status)) {
    await upstream.body?.cancel().catch(() => undefined);
    return finalizeResponse(
      buildApiErrorResponse({
        error: "upstream_redirect_refused",
        message: "Media proxy does not follow redirects.",
        status: 502
      }),
      rateLimit
    );
  }

  const responseHeaders = new Headers();

  for (const headerName of passthroughHeaders) {
    const value = upstream.headers.get(headerName);

    if (value) {
      responseHeaders.set(headerName, value);
    }
  }

  return finalizeResponse(
    buildGuardedMediaResponse({
      status: upstream.status,
      statusText: upstream.statusText,
      headers: responseHeaders,
      body: upstream.body,
      maxBytes: config.mediaProxyMaxBytes
    }),
    rateLimit
  );
}

/**
 * Applies the proxy's own limits to whatever came back: only media types, a size cap
 * that holds even without Content-Length, and headers that stop a browser from
 * treating the body as a document.
 */
function buildGuardedMediaResponse(params: {
  status: number;
  statusText?: string;
  headers: Headers;
  body: ReadableStream<Uint8Array> | null;
  maxBytes: number;
}): Response {
  const isSuccess = params.status === 200 || params.status === 206;

  if (!isSuccess) {
    // Error bodies from storage can be HTML or XML; only the status is passed on.
    void params.body?.cancel().catch(() => undefined);
    return buildApiErrorResponse({
      error: params.status === 404 ? "media_not_found" : "upstream_media_error",
      message: `Media upstream answered with status ${params.status}.`,
      status: params.status >= 400 && params.status < 600 ? params.status : 502
    });
  }

  if (!isAllowedMediaContentType(params.headers.get("content-type"))) {
    void params.body?.cancel().catch(() => undefined);
    return buildApiErrorResponse({
      error: "unsupported_media_type",
      message: "Media proxy only serves image, video, audio and model content.",
      status: 415
    });
  }

  if (exceedsDeclaredLength(params.headers.get("content-length"), params.maxBytes)) {
    void params.body?.cancel().catch(() => undefined);
    return buildApiErrorResponse({
      error: "media_too_large",
      message: "Media asset exceeds the proxy size limit.",
      status: 413
    });
  }

  if (!params.headers.get("content-type")) {
    params.headers.set("content-type", "application/octet-stream");
  }

  params.headers.set("x-media-proxy", "1");
  params.headers.set("x-content-type-options", "nosniff");
  params.headers.set("content-security-policy", "sandbox; default-src 'none'; img-src 'self' data:; media-src 'self'; style-src 'unsafe-inline'");

  return new Response(params.body ? limitBodyStream(params.body, params.maxBytes) : null, {
    status: params.status,
    ...(params.statusText ? { statusText: params.statusText } : {}),
    headers: params.headers
  });
}

function buildUpstreamHeaders(request: NextRequest): Headers {
  const headers = new Headers();
  const accept = request.headers.get("accept");
  const range = request.headers.get("range");

  if (accept) {
    headers.set("accept", accept);
  }

  if (range) {
    headers.set("range", range);
  }

  return headers;
}

function safeParseUrl(value: string): string | null {
  try {
    const url = new URL(value);

    if (!["http:", "https:"].includes(url.protocol)) {
      return null;
    }

    return url.toString();
  } catch {
    return null;
  }
}

/**
 * Returns the URL to fetch when `target` lies under our own media base, otherwise null. The
 * result is rebuilt from the configured origin plus the target's path and query, so the host
 * that is fetched never comes from the request.
 */
function buildAllowedMediaProxyTarget(target: string): string | null {
  const config = getWebRuntimeConfig();
  const targetUrl = new URL(target);
  const configuredMediaBase = new URL(config.mediaPublicBaseUrl);
  const normalizedMediaBasePath = configuredMediaBase.pathname.endsWith("/")
    ? configuredMediaBase.pathname
    : `${configuredMediaBase.pathname}/`;

  if (
    targetUrl.origin === configuredMediaBase.origin &&
    (targetUrl.pathname === configuredMediaBase.pathname || targetUrl.pathname.startsWith(normalizedMediaBasePath))
  ) {
    return `${configuredMediaBase.origin}${targetUrl.pathname}${targetUrl.search}`;
  }

  return null;
}

async function fetchStorageObject(params: {
  maxBytes: number;
  endpoint: string;
  region: string;
  accessKey: string;
  secretKey: string;
  bucket: string;
  key: string;
  requestHeaders: Headers;
}): Promise<Response | null> {
  const client = new S3Client({
    region: params.region,
    endpoint: params.endpoint,
    credentials: {
      accessKeyId: params.accessKey,
      secretAccessKey: params.secretKey
    },
    forcePathStyle: true
  });

  const range = params.requestHeaders.get("range") ?? undefined;
  const result = await client.send(
    new GetObjectCommand({
      Bucket: params.bucket,
      Key: params.key,
      ...(range ? { Range: range } : {})
    })
  ).catch((error) => error);

  if (result instanceof Error) {
    const statusCode = extractStorageErrorStatusCode(result);

    if (statusCode === 404) {
      return buildApiErrorResponse({
        error: "storage_asset_not_found",
        message: "Media asset not found in storage.",
        status: 404
      });
    }

    if (statusCode === 416) {
      return buildApiErrorResponse({
        error: "invalid_media_range",
        message: "Requested media range is invalid.",
        status: 416
      });
    }

    return null;
  }

  const body = typeof result.Body?.transformToWebStream === "function"
    ? result.Body.transformToWebStream()
    : null;

  if (!body) {
    return buildApiErrorResponse({
      error: "storage_asset_body_unavailable",
      message: "Media asset body is unavailable.",
      status: 502
    });
  }

  const responseHeaders = new Headers();

  for (const headerName of passthroughHeaders) {
    const value = resolveStorageHeaderValue(result, headerName);

    if (value) {
      responseHeaders.set(headerName, value);
    }
  }

  return buildGuardedMediaResponse({
    status: result.$metadata.httpStatusCode ?? 200,
    headers: responseHeaders,
    body,
    maxBytes: params.maxBytes
  });
}

function finalizeResponse(response: Response, rateLimit: PublicRateLimitResult): Response {
  attachPublicRateLimitHeaders(response, rateLimit);
  return response;
}

function resolveStorageObjectKey(params: {
  targetUrl: string;
  mediaPublicBaseUrl: string;
}): string | null {
  const target = new URL(params.targetUrl);
  const configuredMediaBase = new URL(params.mediaPublicBaseUrl);
  const normalizedMediaBasePath = configuredMediaBase.pathname.endsWith("/")
    ? configuredMediaBase.pathname
    : `${configuredMediaBase.pathname}/`;

  if (target.pathname === configuredMediaBase.pathname) {
    return null;
  }

  if (!target.pathname.startsWith(normalizedMediaBasePath)) {
    return null;
  }

  return decodeStorageObjectKey(target.pathname.slice(normalizedMediaBasePath.length));
}

function hasConfiguredStorageCredentials(config: ReturnType<typeof getWebRuntimeConfig>): boolean {
  return Boolean(config.storageAccessKey.trim() && config.storageSecretKey.trim() && config.storageBucket.trim());
}

function extractStorageErrorStatusCode(error: Error & { $metadata?: { httpStatusCode?: number } }): number | null {
  return typeof error.$metadata?.httpStatusCode === "number" ? error.$metadata.httpStatusCode : null;
}

function resolveStorageHeaderValue(
  result: {
    ContentType?: string;
    ContentLength?: number;
    CacheControl?: string;
    ETag?: string;
    LastModified?: Date;
    AcceptRanges?: string;
    ContentRange?: string;
  },
  headerName: (typeof passthroughHeaders)[number]
): string | null {
  switch (headerName) {
    case "content-type":
      return result.ContentType ?? null;
    case "content-length":
      return typeof result.ContentLength === "number" ? String(result.ContentLength) : null;
    case "cache-control":
      return result.CacheControl ?? null;
    case "etag":
      return result.ETag ?? null;
    case "last-modified":
      return result.LastModified ? result.LastModified.toUTCString() : null;
    case "accept-ranges":
      return result.AcceptRanges ?? null;
    case "content-range":
      return result.ContentRange ?? null;
    default:
      return null;
  }
}