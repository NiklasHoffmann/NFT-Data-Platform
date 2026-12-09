import { describe, expect, it } from "vitest";
import {
  RequestBodyTooLargeError,
  isCrossSiteStateChange,
  readBodyTextWithLimit,
  truncateForLog
} from "./request-guards";

function streamOf(...parts: string[]): ReadableStream<Uint8Array> {
  const encoder = new TextEncoder();
  return new ReadableStream({
    start(controller) {
      for (const part of parts) {
        controller.enqueue(encoder.encode(part));
      }
      controller.close();
    }
  });
}

describe("readBodyTextWithLimit", () => {
  it("returns the body when it fits", async () => {
    await expect(readBodyTextWithLimit(streamOf('{"a":', "1}"), 10)).resolves.toBe('{"a":1}');
  });

  it("returns an empty string without a body", async () => {
    await expect(readBodyTextWithLimit(null, 10)).resolves.toBe("");
  });

  it("stops once the limit is passed", async () => {
    await expect(readBodyTextWithLimit(streamOf("12345", "67890", "x"), 10)).rejects.toBeInstanceOf(
      RequestBodyTooLargeError
    );
  });

  it("keeps multi-byte characters split across chunks intact", async () => {
    const bytes = new TextEncoder().encode("äöü");
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(bytes.slice(0, 1));
        controller.enqueue(bytes.slice(1));
        controller.close();
      }
    });
    await expect(readBodyTextWithLimit(stream, 10)).resolves.toBe("äöü");
  });
});

describe("isCrossSiteStateChange", () => {
  const base = { method: "POST", host: "nft.example.com", origin: null, secFetchSite: null };

  it("lets reads through", () => {
    expect(isCrossSiteStateChange({ ...base, method: "GET", secFetchSite: "cross-site" })).toBe(false);
  });

  it("blocks a cross-site form post", () => {
    expect(isCrossSiteStateChange({ ...base, secFetchSite: "cross-site", origin: "https://evil.example" })).toBe(true);
  });

  it("blocks a same-site but different-origin post", () => {
    expect(isCrossSiteStateChange({ ...base, secFetchSite: "same-site" })).toBe(true);
  });

  it("allows a same-origin post", () => {
    expect(isCrossSiteStateChange({ ...base, secFetchSite: "same-origin", origin: "https://nft.example.com" })).toBe(false);
  });

  it("falls back to Origin without Sec-Fetch-Site", () => {
    expect(isCrossSiteStateChange({ ...base, origin: "https://evil.example" })).toBe(true);
    expect(isCrossSiteStateChange({ ...base, origin: "https://nft.example.com" })).toBe(false);
    expect(isCrossSiteStateChange({ ...base, origin: "null" })).toBe(true);
  });

  it("lets non-browser clients without either header through", () => {
    expect(isCrossSiteStateChange(base)).toBe(false);
  });
});

describe("truncateForLog", () => {
  it("caps long values", () => {
    expect(truncateForLog("a".repeat(200))).toHaveLength(129);
    expect(truncateForLog("short")).toBe("short");
  });
});
