import { rmSync, statSync } from "node:fs";
import type { Db } from "mongodb";
import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("@nft-platform/db", () => ({
  upsertWorkerHeartbeat: vi.fn(async () => {
    throw new Error("mongo unreachable");
  }),
  deleteWorkerHeartbeat: vi.fn(async () => undefined)
}));

const { startWorkerHeartbeat, workerAliveFilePath } = await import("./heartbeat");

describe("startWorkerHeartbeat", () => {
  afterEach(() => {
    rmSync(workerAliveFilePath, { force: true });
    vi.restoreAllMocks();
  });

  it("touches the alive file for the container healthcheck even when the database write fails", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => undefined);
    rmSync(workerAliveFilePath, { force: true });
    const before = Date.now();

    const stop = startWorkerHeartbeat({
      database: {} as Db,
      config: {
        chainIndexingEnabled: false,
        chainIndexingPollIntervalMs: 30_000,
        chainIndexingAllowlistSize: 0,
        metadataSweepEnabled: false,
        metadataSweepIntervalMs: 60_000
      }
    });
    await stop();

    expect(statSync(workerAliveFilePath).mtimeMs).toBeGreaterThanOrEqual(before - 1_000);
  });
});
