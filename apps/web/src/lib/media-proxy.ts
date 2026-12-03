/**
 * Guards for /api/media. The route only ever serves objects under the configured
 * S3_PUBLIC_BASE_URL (our own bucket), never arbitrary URLs, so these limits are
 * defence in depth: no redirect may take the request elsewhere, only media types are
 * passed on, and the body is capped while it streams.
 */

const allowedMediaTypePrefixes = ["image/", "video/", "audio/", "model/"];
const allowedExactMediaTypes = new Set(["application/octet-stream"]);

export function isAllowedMediaContentType(value: string | null): boolean {
  if (!value) {
    // Missing types are served as application/octet-stream with nosniff.
    return true;
  }

  const mediaType = value.split(";")[0]?.trim().toLowerCase() ?? "";

  return allowedExactMediaTypes.has(mediaType) || allowedMediaTypePrefixes.some((prefix) => mediaType.startsWith(prefix));
}

export function exceedsDeclaredLength(contentLength: string | null, maxBytes: number): boolean {
  if (!contentLength) {
    return false;
  }

  const declared = Number(contentLength);
  return Number.isFinite(declared) && declared > maxBytes;
}

/** Passes the stream through and errors it as soon as more than maxBytes went by. */
export function limitBodyStream(body: ReadableStream<Uint8Array>, maxBytes: number): ReadableStream<Uint8Array> {
  let seen = 0;

  return body.pipeThrough(
    new TransformStream<Uint8Array, Uint8Array>({
      transform(chunk, controller) {
        seen += chunk.byteLength;

        if (seen > maxBytes) {
          controller.error(new Error(`Media body exceeds the ${maxBytes} byte proxy limit.`));
          return;
        }

        controller.enqueue(chunk);
      }
    })
  );
}

export function isRedirectStatus(status: number): boolean {
  return status >= 300 && status < 400 && status !== 304;
}

/** Turns the path below the media base into a storage key, or null when it does not decode. */
export function decodeStorageObjectKey(encodedKey: string): string | null {
  try {
    const key = decodeURIComponent(encodedKey);
    return key && !key.split("/").some((segment) => segment === ".." || segment === ".") ? key : null;
  } catch {
    return null;
  }
}
