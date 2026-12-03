import { isIpAllowed, resolveRequestIp } from "@nft-platform/security";
import { describe, expect, it } from "vitest";

function headers(values: Record<string, string>): Headers {
  return new Headers(values);
}

describe("resolveRequestIp", () => {
  it("takes the entry our single proxy appended, not one the client sent", () => {
    // The client sent "X-Forwarded-For: 6.6.6.6"; Traefik appended the real peer address.
    expect(resolveRequestIp(headers({ "x-forwarded-for": "6.6.6.6, 203.0.113.7" }))).toBe(
      "203.0.113.7"
    );
  });

  it("returns the only entry when the proxy replaced a forged header", () => {
    expect(resolveRequestIp(headers({ "x-forwarded-for": "203.0.113.7" }))).toBe("203.0.113.7");
  });

  it("skips one more entry per additional trusted proxy", () => {
    const forwarded = headers({ "x-forwarded-for": "6.6.6.6, 203.0.113.7, 172.70.1.1" });

    expect(resolveRequestIp(forwarded, { trustedProxyHops: 2 })).toBe("203.0.113.7");
  });

  it("falls back to the leftmost entry when the chain is shorter than the configured hops", () => {
    expect(
      resolveRequestIp(headers({ "x-forwarded-for": "203.0.113.7" }), { trustedProxyHops: 3 })
    ).toBe("203.0.113.7");
  });

  it("ignores forwarded headers entirely without a proxy", () => {
    const forwarded = headers({ "x-forwarded-for": "6.6.6.6", "x-real-ip": "6.6.6.6" });

    expect(resolveRequestIp(forwarded, { trustedProxyHops: 0 })).toBeNull();
  });

  it("uses X-Real-IP when no X-Forwarded-For is present", () => {
    expect(resolveRequestIp(headers({ "x-real-ip": " 198.51.100.4 " }))).toBe("198.51.100.4");
  });

  it("ignores empty list entries", () => {
    expect(resolveRequestIp(headers({ "x-forwarded-for": "203.0.113.7, , " }))).toBe("203.0.113.7");
  });

  it("returns null without any forwarding header", () => {
    expect(resolveRequestIp(headers({}))).toBeNull();
  });

  it("keeps a forged address out of an IP allowlist", () => {
    const ip = resolveRequestIp(headers({ "x-forwarded-for": "10.0.0.5, 203.0.113.7" }));

    expect(isIpAllowed(ip, ["10.0.0.5"])).toBe(false);
    expect(isIpAllowed(ip, ["203.0.113.7"])).toBe(true);
  });
});
