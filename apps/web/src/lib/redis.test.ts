import { describe, expect, it } from "vitest";
import { raceWithTimeout } from "./redis";

describe("raceWithTimeout", () => {
  it("returns the result of an operation that settles in time", async () => {
    await expect(raceWithTimeout(Promise.resolve(42), 50, "too_slow")).resolves.toBe(42);
  });

  it("rejects instead of waiting on an operation that never settles", async () => {
    const neverSettles = new Promise<number>(() => undefined);
    const startedAt = Date.now();

    await expect(raceWithTimeout(neverSettles, 30, "too_slow")).rejects.toThrow("too_slow");
    expect(Date.now() - startedAt).toBeLessThan(1_000);
  });

  it("passes through the operation's own error", async () => {
    await expect(raceWithTimeout(Promise.reject(new Error("boom")), 50, "too_slow")).rejects.toThrow("boom");
  });
});
