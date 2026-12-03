import { describe, expect, it } from "vitest";
import {
  decodeStorageObjectKey,
  exceedsDeclaredLength,
  isAllowedMediaContentType,
  isRedirectStatus,
  limitBodyStream
} from "./media-proxy";

describe("media proxy guards", () => {
  it("only passes media content types", () => {
    expect(isAllowedMediaContentType("image/png")).toBe(true);
    expect(isAllowedMediaContentType("video/mp4; codecs=avc1")).toBe(true);
    expect(isAllowedMediaContentType("audio/mpeg")).toBe(true);
    expect(isAllowedMediaContentType("model/gltf-binary")).toBe(true);
    expect(isAllowedMediaContentType("application/octet-stream")).toBe(true);
    expect(isAllowedMediaContentType(null)).toBe(true);
    expect(isAllowedMediaContentType("text/html")).toBe(false);
    expect(isAllowedMediaContentType("application/json")).toBe(false);
    expect(isAllowedMediaContentType("application/javascript")).toBe(false);
  });

  it("detects a declared length above the cap", () => {
    expect(exceedsDeclaredLength("101", 100)).toBe(true);
    expect(exceedsDeclaredLength("100", 100)).toBe(false);
    expect(exceedsDeclaredLength(null, 100)).toBe(false);
  });

  it("treats every 3xx except 304 as a redirect", () => {
    expect(isRedirectStatus(301)).toBe(true);
    expect(isRedirectStatus(307)).toBe(true);
    expect(isRedirectStatus(304)).toBe(false);
    expect(isRedirectStatus(200)).toBe(false);
  });

  it("errors a stream once it passes the cap", async () => {
    const body = new Response(new Uint8Array(150)).body!;
    await expect(new Response(limitBodyStream(body, 100)).arrayBuffer()).rejects.toThrow(/proxy limit/);

    const small = new Response(new Uint8Array(50)).body!;
    expect((await new Response(limitBodyStream(small, 100)).arrayBuffer()).byteLength).toBe(50);
  });

  it("refuses storage keys that do not decode or contain dot segments", () => {
    expect(decodeStorageObjectKey("media/a%20b.png")).toBe("media/a b.png");
    expect(decodeStorageObjectKey("%E0%A4%A")).toBeNull();
    expect(decodeStorageObjectKey("media%2F..%2Fsecret")).toBeNull();
    expect(decodeStorageObjectKey("")).toBeNull();
  });
});
