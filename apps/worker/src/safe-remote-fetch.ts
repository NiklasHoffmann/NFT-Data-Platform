import { lookup } from "node:dns/promises";
import http from "node:http";
import https from "node:https";
import { isIP, type LookupFunction } from "node:net";
import { Readable } from "node:stream";
import zlib from "node:zlib";

/**
 * Fetching URLs that contracts and their metadata name is the worker's SSRF surface:
 * anyone can deploy a contract whose tokenURI points at their own host, and that host
 * can resolve to (or redirect to) an internal address such as 169.254.169.254.
 *
 * Every hop therefore goes through the same steps:
 *   1. resolve the host once and refuse it if any address is private or reserved,
 *   2. connect to exactly that checked address (no second DNS lookup, so DNS
 *      rebinding between check and connect does not work),
 *   3. never follow redirects automatically; each Location is checked like a new URL,
 *   4. cap time and the decoded body size while streaming, not after buffering.
 */

export const blockedHostMessage = "Remote URL points to a blocked private or loopback host.";
export const DEFAULT_MAX_REDIRECTS = 5;

export class RemoteFetchBlockedError extends Error {
  constructor(message: string = blockedHostMessage) {
    super(message);
    this.name = "RemoteFetchBlockedError";
  }
}

export class RemotePayloadTooLargeError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "RemotePayloadTooLargeError";
  }
}

export type CheckedRemoteTarget = {
  url: URL;
  address: string;
  family: 4 | 6;
};

/**
 * The transport opens one connection to an already checked address. It must not
 * resolve DNS itself and must not follow redirects. Tests swap it for a stub.
 */
export type RemoteTransport = (
  target: CheckedRemoteTarget,
  init: { headers: Record<string, string>; signal: AbortSignal }
) => Promise<Response>;

let transport: RemoteTransport = pinnedNodeTransport;

export function setRemoteTransportForTests(next: RemoteTransport | null): void {
  transport = next ?? pinnedNodeTransport;
}

export type SafeRemoteFetchOptions = {
  headers?: Record<string, string>;
  /** Total budget for all hops including reading the body. */
  timeoutMs: number;
  /** Cap on the decoded body; the response is refused as soon as it is exceeded. */
  maxBytes: number;
  tooLargeMessage?: string;
  maxRedirects?: number;
  signal?: AbortSignal;
};

/**
 * Fetches a remote URL with the SSRF guards above and returns a fully buffered
 * Response, so callers can keep using .ok, .status, .headers, .text() and
 * .arrayBuffer(). Redirect responses are followed here hop by hop; a redirect chain
 * that is too long, or a 3xx without Location, is returned as a non-ok response.
 */
export async function safeRemoteFetch(rawUrl: string, options: SafeRemoteFetchOptions): Promise<Response> {
  const maxRedirects = options.maxRedirects ?? DEFAULT_MAX_REDIRECTS;
  const tooLargeMessage = options.tooLargeMessage ?? `Remote payload exceeds the ${options.maxBytes} byte safety limit.`;
  const timeoutSignal = AbortSignal.timeout(options.timeoutMs);
  const signal = options.signal ? AbortSignal.any([options.signal, timeoutSignal]) : timeoutSignal;
  let currentUrl = rawUrl;

  for (let hop = 0; ; hop += 1) {
    const target = await resolveCheckedRemoteTarget(currentUrl);
    signal.throwIfAborted();
    const response = await transport(target, { headers: options.headers ?? {}, signal });

    if (isRedirectStatus(response.status)) {
      const location = response.headers.get("location");
      await response.body?.cancel().catch(() => undefined);

      if (!location) {
        return new Response(null, { status: response.status, headers: response.headers });
      }

      if (hop >= maxRedirects) {
        throw new Error(`Remote URL redirected more than ${maxRedirects} times.`);
      }

      currentUrl = new URL(location, target.url).toString();
      continue;
    }

    const declaredLength = Number(response.headers.get("content-length") ?? "");

    if (Number.isFinite(declaredLength) && declaredLength > options.maxBytes) {
      await response.body?.cancel().catch(() => undefined);
      throw new RemotePayloadTooLargeError(tooLargeMessage);
    }

    const bytes = await readBodyWithLimit(response, options.maxBytes, tooLargeMessage, signal);
    const headers = new Headers(response.headers);
    headers.delete("content-encoding");
    headers.set("content-length", String(bytes.byteLength));

    return new Response(isNullBodyStatus(response.status) ? null : bytes, {
      status: response.status,
      statusText: response.statusText,
      headers
    });
  }
}

/** Resolves the URL's host once and refuses it if any resolved address is not public. */
export async function resolveCheckedRemoteTarget(rawUrl: string): Promise<CheckedRemoteTarget> {
  const url = new URL(rawUrl);

  if (!["http:", "https:"].includes(url.protocol)) {
    throw new RemoteFetchBlockedError(`Unsupported remote URL protocol: ${url.protocol}`);
  }

  if (url.username || url.password) {
    throw new RemoteFetchBlockedError("Remote URL must not contain credentials.");
  }

  const host = normalizeIpLiteral(url.hostname);

  if (!host || host === "localhost" || host.endsWith(".localhost")) {
    throw new RemoteFetchBlockedError();
  }

  const addresses = await resolveRemoteHostAddresses(host);

  if (addresses.length === 0 || addresses.some(isBlockedRemoteAddress)) {
    throw new RemoteFetchBlockedError();
  }

  const [address] = addresses as [string, ...string[]];

  return { url, address, family: isIP(address) === 6 ? 6 : 4 };
}

/** Kept for callers that want to refuse a URL before doing any other work. */
export async function assertSafeRemoteUrl(candidate: string): Promise<void> {
  await resolveCheckedRemoteTarget(candidate);
}

async function resolveRemoteHostAddresses(host: string): Promise<string[]> {
  if (isIP(host)) {
    return [host];
  }

  try {
    const resolved = await lookup(host, { all: true, verbatim: true });
    return [...new Set(resolved.map((entry) => normalizeIpLiteral(entry.address)))];
  } catch {
    throw new Error("Remote URL host could not be resolved.");
  }
}

export function isBlockedRemoteAddress(address: string): boolean {
  const normalized = normalizeIpLiteral(address);
  const family = isIP(normalized);

  if (family === 4) {
    return isBlockedIpv4Address(normalized);
  }

  if (family === 6) {
    return isBlockedIpv6Address(normalized);
  }

  return true;
}

function isBlockedIpv4Address(address: string): boolean {
  const octets = address.split(".").map((segment) => Number.parseInt(segment, 10));

  if (octets.length !== 4 || octets.some((segment) => !Number.isInteger(segment) || segment < 0 || segment > 255)) {
    return true;
  }

  const [a = -1, b = -1, c = -1] = octets;

  return (
    a === 0 || // "this" network
    a === 10 || // private
    a === 127 || // loopback
    (a === 100 && b >= 64 && b <= 127) || // carrier-grade NAT
    (a === 169 && b === 254) || // link-local, cloud metadata
    (a === 172 && b >= 16 && b <= 31) || // private
    (a === 192 && b === 0 && (c === 0 || c === 2)) || // IETF protocol assignments, TEST-NET-1
    (a === 192 && b === 88 && c === 99) || // 6to4 relay anycast
    (a === 192 && b === 168) || // private
    (a === 198 && (b === 18 || b === 19)) || // benchmarking
    (a === 198 && b === 51 && c === 100) || // TEST-NET-2
    (a === 203 && b === 0 && c === 113) || // TEST-NET-3
    a >= 224 // multicast, reserved, broadcast
  );
}

function isBlockedIpv6Address(address: string): boolean {
  const hextets = expandIpv6(address);

  if (!hextets) {
    return true;
  }

  const embeddedIpv4 = (high: number, low: number): string =>
    `${high >> 8}.${high & 0xff}.${low >> 8}.${low & 0xff}`;
  const [h0, h1, h2, h3, h4, h5, h6, h7] = hextets as [number, number, number, number, number, number, number, number];
  const firstSixZero = h0 === 0 && h1 === 0 && h2 === 0 && h3 === 0 && h4 === 0;

  // :: and ::1
  if (firstSixZero && h5 === 0 && h6 === 0 && (h7 === 0 || h7 === 1)) {
    return true;
  }

  // IPv4-mapped ::ffff:a.b.c.d and IPv4-compatible ::a.b.c.d
  if (firstSixZero && (h5 === 0xffff || h5 === 0)) {
    return isBlockedIpv4Address(embeddedIpv4(h6, h7));
  }

  // NAT64 64:ff9b::/96 carries an IPv4 address in the last 32 bits
  if (h0 === 0x64 && h1 === 0xff9b && h2 === 0 && h3 === 0 && h4 === 0 && h5 === 0) {
    return isBlockedIpv4Address(embeddedIpv4(h6, h7));
  }

  // 6to4 2002::/16 carries an IPv4 address in bits 16-47
  if (h0 === 0x2002) {
    return isBlockedIpv4Address(embeddedIpv4(h1, h2));
  }

  return (
    (h0 & 0xfe00) === 0xfc00 || // unique local fc00::/7
    (h0 & 0xffc0) === 0xfe80 || // link-local fe80::/10
    (h0 & 0xffc0) === 0xfec0 || // site-local fec0::/10 (deprecated)
    (h0 & 0xff00) === 0xff00 || // multicast
    (h0 === 0x2001 && h1 === 0x0db8) || // documentation
    (h0 === 0x0100 && h1 === 0 && h2 === 0 && h3 === 0) // discard-only 100::/64
  );
}

function expandIpv6(address: string): number[] | null {
  let value = address;
  const ipv4Tail = value.match(/(\d+\.\d+\.\d+\.\d+)$/);

  if (ipv4Tail?.[1]) {
    const octets = ipv4Tail[1].split(".").map(Number);

    if (octets.some((octet) => !Number.isInteger(octet) || octet > 255)) {
      return null;
    }

    const [a = 0, b = 0, c = 0, d = 0] = octets;
    value = `${value.slice(0, -ipv4Tail[1].length)}${((a << 8) | b).toString(16)}:${((c << 8) | d).toString(16)}`;
  }

  const halves = value.split("::");

  if (halves.length > 2) {
    return null;
  }

  const parse = (part: string): number[] => (part ? part.split(":").map((group) => Number.parseInt(group, 16)) : []);
  const head = parse(halves[0] ?? "");
  const tail = halves.length === 2 ? parse(halves[1] ?? "") : [];
  const missing = 8 - head.length - tail.length;

  if ((halves.length === 1 && missing !== 0) || missing < 0) {
    return null;
  }

  const hextets = [...head, ...new Array<number>(missing).fill(0), ...tail];

  return hextets.length === 8 && hextets.every((group) => Number.isInteger(group) && group >= 0 && group <= 0xffff)
    ? hextets
    : null;
}

function normalizeIpLiteral(value: string): string {
  return value.trim().replace(/^\[/, "").replace(/\]$/, "").replace(/%.*$/, "").toLowerCase();
}

function isRedirectStatus(status: number): boolean {
  return status === 301 || status === 302 || status === 303 || status === 307 || status === 308;
}

function isNullBodyStatus(status: number): boolean {
  return status === 204 || status === 205 || status === 304;
}

async function readBodyWithLimit(
  response: Response,
  maxBytes: number,
  tooLargeMessage: string,
  signal: AbortSignal
): Promise<Uint8Array> {
  if (!response.body) {
    return new Uint8Array(0);
  }

  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  const onAbort = (): void => {
    void reader.cancel(signal.reason).catch(() => undefined);
  };
  signal.addEventListener("abort", onAbort, { once: true });

  try {
    for (;;) {
      signal.throwIfAborted();
      const { done, value } = await reader.read();

      if (done) {
        break;
      }

      total += value.byteLength;

      if (total > maxBytes) {
        await reader.cancel().catch(() => undefined);
        throw new RemotePayloadTooLargeError(tooLargeMessage);
      }

      chunks.push(value);
    }

    signal.throwIfAborted();
  } finally {
    signal.removeEventListener("abort", onAbort);
  }

  const bytes = new Uint8Array(total);
  let offset = 0;

  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }

  return bytes;
}

/**
 * Opens the connection with node:http(s) and a lookup function that always answers
 * with the address checked above. The URL's hostname stays the Host header and the
 * TLS server name, so certificates are still verified against the real host.
 */
export function pinnedNodeTransport(target: CheckedRemoteTarget, init: { headers: Record<string, string>; signal: AbortSignal }): Promise<Response> {
  const pinnedLookup: LookupFunction = (_hostname, options, callback) => {
    if (options.all) {
      (callback as unknown as (error: null, addresses: Array<{ address: string; family: number }>) => void)(null, [
        { address: target.address, family: target.family }
      ]);
      return;
    }

    callback(null, target.address, target.family);
  };
  const client = target.url.protocol === "https:" ? https : http;
  const hostname = normalizeIpLiteral(target.url.hostname);

  return new Promise<Response>((resolve, reject) => {
    const request = client.request(
      {
        protocol: target.url.protocol,
        // An IP literal host never reaches lookup, so connect to the checked address
        // directly; for names the pinned lookup supplies it.
        host: isIP(hostname) ? target.address : target.url.hostname,
        port: target.url.port || undefined,
        path: `${target.url.pathname}${target.url.search}`,
        method: "GET",
        headers: {
          ...init.headers,
          "accept-encoding": "gzip, deflate, br"
        },
        lookup: pinnedLookup,
        agent: false,
        signal: init.signal
      },
      (incoming) => {
        const headers = new Headers();

        for (const [name, value] of Object.entries(incoming.headers)) {
          if (Array.isArray(value)) {
            for (const entry of value) {
              headers.append(name, entry);
            }
          } else if (typeof value === "string") {
            headers.set(name, value);
          }
        }

        const status = incoming.statusCode ?? 502;
        let bodyStream: Readable = incoming;
        const encoding = (incoming.headers["content-encoding"] ?? "").toLowerCase().trim();

        if (encoding === "gzip" || encoding === "x-gzip") {
          bodyStream = incoming.pipe(zlib.createGunzip());
        } else if (encoding === "deflate") {
          bodyStream = incoming.pipe(zlib.createInflate());
        } else if (encoding === "br") {
          bodyStream = incoming.pipe(zlib.createBrotliDecompress());
        }

        if (bodyStream !== incoming) {
          // A declared length describes the compressed bytes, so it is not a useful cap.
          headers.delete("content-length");
          incoming.on("error", (error) => bodyStream.destroy(error));
        }

        const body = isNullBodyStatus(status) || status < 200
          ? null
          : (Readable.toWeb(bodyStream) as unknown as ReadableStream<Uint8Array>);

        resolve(
          new Response(body, {
            status: status < 200 || status > 599 ? 502 : status,
            statusText: incoming.statusMessage ?? "",
            headers
          })
        );
      }
    );

    request.on("error", reject);
    request.end();
  });
}
