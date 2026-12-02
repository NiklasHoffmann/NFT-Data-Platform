import { describe, expect, it } from "vitest";
import { abandonedJobAgeMs, getPollingReason } from "./polling-reason";

const now = new Date("2026-12-02T14:45:00Z");
const recently = new Date(now.getTime() - 30_000);
const loadedToken = { metadataStatus: "ok", mediaStatus: "ready" };
const indexedCollection = { syncStatus: "active", indexedTokenCount: 120 };

function reason(overrides: Partial<Parameters<typeof getPollingReason>[0]> = {}) {
  return getPollingReason({
    bannerStatus: "loaded",
    requestedTokenId: "20254",
    collection: indexedCollection,
    token: loadedToken,
    jobRecords: [],
    now,
    ...overrides
  });
}

describe("getPollingReason", () => {
  it("stops for a loaded token", () => {
    expect(reason()).toBeNull();
  });

  it("ignores the reindex-range jobs the chain indexing loop queues all the time", () => {
    expect(
      reason({ jobRecords: [{ type: "reindex-range", status: "queued", updatedAt: recently }] })
    ).toBeNull();
  });

  it("ignores a collection that is only following the chain head", () => {
    expect(reason({ collection: { syncStatus: "syncing", indexedTokenCount: 120 } })).toBeNull();
  });

  it("keeps refreshing during the first sync of a collection", () => {
    expect(reason({ collection: { syncStatus: "syncing", indexedTokenCount: 0 } })).toMatch(/sync/);
  });

  it("keeps refreshing while a refresh job for the token runs", () => {
    expect(
      reason({ jobRecords: [{ type: "refresh-token", status: "running", updatedAt: recently }] })
    ).toMatch(/refresh-token is running/);
  });

  it("ignores a job record that has been stuck for too long", () => {
    const abandoned = new Date(now.getTime() - abandonedJobAgeMs - 1_000);

    expect(reason({ jobRecords: [{ type: "refresh-media", status: "queued", updatedAt: abandoned }] })).toBeNull();
  });

  it("keeps refreshing while metadata or media are still loading", () => {
    expect(reason({ token: { metadataStatus: "pending", mediaStatus: "ready" } })).toMatch(/Metadata/);
    expect(reason({ token: { metadataStatus: "ok", mediaStatus: "processing" } })).toMatch(/Media/);
  });

  it("waits for the token document after a queued lookup", () => {
    expect(reason({ bannerStatus: "queued", token: null })).toMatch(/token documents/);
    expect(reason({ bannerStatus: "queued" })).toBeNull();
  });
});
