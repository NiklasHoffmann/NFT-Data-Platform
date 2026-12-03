import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { gzipSync } from "node:zlib";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("node:dns/promises", () => {
  const lookup = vi.fn(async () => [{ address: "93.184.216.34", family: 4 }]);
  return { lookup, default: { lookup } };
});

const { lookup } = await import("node:dns/promises");
const {
  RemoteFetchBlockedError,
  RemotePayloadTooLargeError,
  isBlockedRemoteAddress,
  pinnedNodeTransport,
  resolveCheckedRemoteTarget,
  safeRemoteFetch,
  setRemoteTransportForTests
} = await import("./safe-remote-fetch");

const transport = vi.fn<Parameters<typeof setRemoteTransportForTests>[0] & {}>();

beforeEach(() => {
  vi.mocked(lookup).mockClear();
  transport.mockReset();
  setRemoteTransportForTests(transport);
});

afterEach(() => {
  setRemoteTransportForTests(null);
});

describe("isBlockedRemoteAddress", () => {
  it.each([
    "0.0.0.0",
    "10.1.2.3",
    "100.64.0.1",
    "127.0.0.1",
    "169.254.169.254",
    "172.16.0.1",
    "172.31.255.255",
    "192.168.0.10",
    "224.0.0.1",
    "255.255.255.255",
    "::",
    "::1",
    "fc00::1",
    "fd12:3456::1",
    "fe80::1",
    "::ffff:127.0.0.1",
    "::ffff:7f00:1",
    "::ffff:a9fe:a9fe",
    "::ffff:10.0.0.1",
    "64:ff9b::a9fe:a9fe",
    "2002:7f00:1::",
    "ff02::1",
    "not-an-ip"
  ])("blocks %s", (address) => {
    expect(isBlockedRemoteAddress(address)).toBe(true);
  });

  it.each(["93.184.216.34", "1.1.1.1", "172.32.0.1", "100.128.0.1", "2606:4700:4700::1111", "::ffff:8.8.8.8"])(
    "allows %s",
    (address) => {
      expect(isBlockedRemoteAddress(address)).toBe(false);
    }
  );
});

describe("resolveCheckedRemoteTarget", () => {
  it.each([
    "http://localhost/x",
    "http://foo.localhost/x",
    "http://127.0.0.1/x",
    "http://2130706433/x",
    "http://[::1]/x",
    "http://[::ffff:169.254.169.254]/latest/meta-data",
    "http://169.254.169.254/latest/meta-data",
    "file:///etc/passwd",
    "http://user:pass@example.com/"
  ])("refuses %s", async (url) => {
    await expect(resolveCheckedRemoteTarget(url)).rejects.toBeInstanceOf(RemoteFetchBlockedError);
  });

  it("refuses a host when any resolved address is private", async () => {
    vi.mocked(lookup).mockResolvedValueOnce([
      { address: "93.184.216.34", family: 4 },
      { address: "10.0.0.5", family: 4 }
    ] as never);

    await expect(resolveCheckedRemoteTarget("https://rebind.example/x")).rejects.toBeInstanceOf(RemoteFetchBlockedError);
  });

  it("returns the checked address so the connection can be pinned to it", async () => {
    await expect(resolveCheckedRemoteTarget("https://example.com/x")).resolves.toMatchObject({
      address: "93.184.216.34",
      family: 4
    });
  });
});

describe("safeRemoteFetch", () => {
  const options = { timeoutMs: 2_000, maxBytes: 1_000 };

  it("does not reach the transport for a host resolving to a private address", async () => {
    vi.mocked(lookup).mockResolvedValueOnce([{ address: "169.254.169.254", family: 4 }] as never);

    await expect(safeRemoteFetch("https://evil.example/meta", options)).rejects.toBeInstanceOf(RemoteFetchBlockedError);
    expect(transport).not.toHaveBeenCalled();
  });

  it("checks every redirect target and refuses one pointing inside", async () => {
    transport.mockResolvedValueOnce(
      new Response(null, { status: 302, headers: { location: "http://169.254.169.254/latest/meta-data" } })
    );

    await expect(safeRemoteFetch("https://evil.example/token/1", options)).rejects.toBeInstanceOf(RemoteFetchBlockedError);
    expect(transport).toHaveBeenCalledTimes(1);
  });

  it("re-resolves a redirect to another host and refuses it when that host is private", async () => {
    vi.mocked(lookup)
      .mockResolvedValueOnce([{ address: "93.184.216.34", family: 4 }] as never)
      .mockResolvedValueOnce([{ address: "10.0.0.7", family: 4 }] as never);
    transport.mockResolvedValueOnce(new Response(null, { status: 301, headers: { location: "https://internal.example/" } }));

    await expect(safeRemoteFetch("https://evil.example/", options)).rejects.toBeInstanceOf(RemoteFetchBlockedError);
    expect(lookup).toHaveBeenCalledTimes(2);
  });

  it("follows a redirect to a public host, resolving it relative to the previous URL", async () => {
    transport
      .mockResolvedValueOnce(new Response(null, { status: 307, headers: { location: "/moved.json" } }))
      .mockResolvedValueOnce(new Response("{\"ok\":true}", { status: 200, headers: { "content-type": "application/json" } }));

    const response = await safeRemoteFetch("https://example.com/a/b.json", options);

    expect(await response.json()).toEqual({ ok: true });
    expect(transport.mock.calls[1]?.[0].url.toString()).toBe("https://example.com/moved.json");
  });

  it("gives up after too many redirects", async () => {
    transport.mockImplementation(async () => new Response(null, { status: 302, headers: { location: "/again" } }));

    await expect(safeRemoteFetch("https://example.com/", { ...options, maxRedirects: 3 })).rejects.toThrow(
      /redirected more than 3 times/
    );
    expect(transport).toHaveBeenCalledTimes(4);
  });

  it("refuses a declared content-length above the cap without reading the body", async () => {
    transport.mockResolvedValueOnce(new Response("x", { status: 200, headers: { "content-length": "5000" } }));

    await expect(safeRemoteFetch("https://example.com/big", { ...options, tooLargeMessage: "too big" })).rejects.toThrow(
      new RemotePayloadTooLargeError("too big")
    );
  });

  it("stops reading a body without content-length once it passes the cap", async () => {
    let pulls = 0;
    const endless = new ReadableStream<Uint8Array>({
      pull(controller) {
        pulls += 1;
        controller.enqueue(new Uint8Array(400));
      }
    });
    transport.mockResolvedValueOnce(new Response(endless, { status: 200 }));

    await expect(safeRemoteFetch("https://example.com/stream", options)).rejects.toBeInstanceOf(RemotePayloadTooLargeError);
    expect(pulls).toBeLessThan(10);
  });

  it("times out a body that never finishes", async () => {
    const stalled = new ReadableStream<Uint8Array>({ start() {} });
    transport.mockResolvedValueOnce(new Response(stalled, { status: 200 }));

    await expect(safeRemoteFetch("https://example.com/slow", { ...options, timeoutMs: 50 })).rejects.toThrow(/timeout|abort/i);
  });
});

describe("pinnedNodeTransport", () => {
  let server: Server;
  let port: number;
  let seenHost: string | undefined;

  beforeEach(async () => {
    server = createServer((request, response) => {
      seenHost = request.headers.host;
      response.writeHead(200, { "content-type": "application/json", "content-encoding": "gzip" });
      response.end(gzipSync(JSON.stringify({ path: request.url })));
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    port = (server.address() as AddressInfo).port;
  });

  afterEach(async () => {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });

  it("connects to the checked address without another DNS lookup and keeps the Host header", async () => {
    const response = await pinnedNodeTransport(
      { url: new URL(`http://rebind.invalid:${port}/meta?id=1`), address: "127.0.0.1", family: 4 },
      { headers: {}, signal: AbortSignal.timeout(2_000) }
    );

    expect(await response.json()).toEqual({ path: "/meta?id=1" });
    expect(seenHost).toBe(`rebind.invalid:${port}`);
    expect(lookup).not.toHaveBeenCalled();
  });
});
