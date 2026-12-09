/**
 * Small request guards shared by the middleware-free parts of the web app. Kept free of Next.js
 * and Node built-ins so they can be unit tested directly.
 */

export class RequestBodyTooLargeError extends Error {
  constructor(readonly maxBytes: number) {
    super(`The request body exceeds the configured maximum of ${maxBytes} bytes.`);
    this.name = "RequestBodyTooLargeError";
  }
}

/**
 * Reads a request body as text and stops as soon as more than `maxBytes` arrived. The middleware
 * rejects oversized bodies by their Content-Length, but a chunked request carries none, and
 * `request.text()` would buffer whatever the client keeps sending.
 */
export async function readBodyTextWithLimit(
  body: ReadableStream<Uint8Array> | null,
  maxBytes: number
): Promise<string> {
  if (!body) {
    return "";
  }

  const reader = body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;

  for (;;) {
    const { done, value } = await reader.read();

    if (done) {
      break;
    }

    total += value.byteLength;

    if (total > maxBytes) {
      await reader.cancel().catch(() => undefined);
      throw new RequestBodyTooLargeError(maxBytes);
    }

    chunks.push(value);
  }

  const merged = new Uint8Array(total);
  let offset = 0;

  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }

  return new TextDecoder().decode(merged);
}

/**
 * True when a state-changing browser request to the operator UI comes from another site. The UI
 * is protected by HTTP basic auth, which the browser attaches to every request to the host,
 * including form posts that a foreign page submits. Browsers mark those with Sec-Fetch-Site and
 * Origin; a request without either (curl, scripts) is not a browser CSRF and passes.
 */
export function isCrossSiteStateChange(params: {
  method: string;
  host: string | null;
  origin: string | null;
  secFetchSite: string | null;
}): boolean {
  if (["GET", "HEAD", "OPTIONS"].includes(params.method.toUpperCase())) {
    return false;
  }

  if (params.secFetchSite) {
    return params.secFetchSite !== "same-origin" && params.secFetchSite !== "none";
  }

  if (params.origin) {
    if (params.origin === "null") {
      return true;
    }

    try {
      return new URL(params.origin).host !== params.host;
    } catch {
      return true;
    }
  }

  return false;
}

/** Header values end up in logs and the audit collection; cap what a caller can write there. */
export function truncateForLog(value: string, maxLength = 128): string {
  return value.length > maxLength ? `${value.slice(0, maxLength)}…` : value;
}
