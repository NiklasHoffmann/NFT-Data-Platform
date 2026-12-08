import { afterEach, describe, expect, it, vi } from "vitest";
import { closeWorkers, type ClosableWorker } from "./shutdown";

function fakeWorker(name: string, finishAfterMs: number) {
  const calls: Array<boolean | undefined> = [];
  const worker: ClosableWorker = {
    name,
    close: (force) => {
      calls.push(force);
      return force ? Promise.resolve() : new Promise((resolve) => setTimeout(resolve, finishAfterMs));
    }
  };
  return { worker, calls };
}

describe("closeWorkers", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("waits for active jobs when they finish in time", async () => {
    vi.useFakeTimers();
    const first = fakeWorker("refresh-token", 1_000);
    const second = fakeWorker("refresh-media", 2_000);

    const result = closeWorkers([first.worker, second.worker], 5_000);
    await vi.advanceTimersByTimeAsync(2_000);

    await expect(result).resolves.toBe("drained");
    expect(first.calls).toEqual([undefined]);
    expect(second.calls).toEqual([undefined]);
  });

  it("forces the close once the timeout passes", async () => {
    vi.useFakeTimers();
    vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const slow = fakeWorker("reindex-range", 60_000);

    const result = closeWorkers([slow.worker], 5_000);
    await vi.advanceTimersByTimeAsync(5_000);

    await expect(result).resolves.toBe("timed_out");
    expect(slow.calls).toEqual([undefined, true]);
  });
});
