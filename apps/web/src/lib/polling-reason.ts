/**
 * Decides whether the operator page should keep refreshing itself while it waits for the worker.
 *
 * Live refresh is meant for one-off loading states: a lookup that was just queued, metadata or
 * media that is still being fetched. It must not follow steady-state background work. On a busy
 * chain such as Polygon the chain indexing loop queues a `reindex-range` job and marks the
 * collection `syncing` on almost every tick, so treating those as "still loading" kept a fully
 * loaded token page refreshing every few seconds, forever.
 */

export type PollingBannerStatus = "loaded" | "queued" | "invalid" | "not-found" | "unresolved" | "failed" | undefined;

type PollingJob = {
  type: string;
  status: string;
  updatedAt: Date | string;
};

type PollingCollection = {
  syncStatus: string;
  indexedTokenCount: number;
};

type PollingToken = {
  metadataStatus: string;
  mediaStatus: string;
};

/** Jobs the chain indexing loop queues continuously; they are not a loading state of the page. */
const backgroundJobTypes = new Set(["reindex-range"]);

/**
 * A job record still marked queued or running after this long was left behind (worker restart,
 * lost BullMQ job) and will not move on its own; refreshing for it would never end.
 */
export const abandonedJobAgeMs = 15 * 60 * 1000;

export function getPollingReason(params: {
  bannerStatus: PollingBannerStatus;
  requestedTokenId: string | null;
  collection: PollingCollection | null;
  token: PollingToken | null;
  jobRecords: PollingJob[];
  now?: Date;
}): string | null {
  const now = (params.now ?? new Date()).getTime();
  const activeJob = params.jobRecords.find(
    (job) =>
      (job.status === "queued" || job.status === "running") &&
      !backgroundJobTypes.has(job.type) &&
      now - new Date(job.updatedAt).getTime() < abandonedJobAgeMs
  );

  if (activeJob) {
    return `Job ${activeJob.type} is ${activeJob.status}. The page refreshes until MongoDB reflects the next state.`;
  }

  // Only the first sync is a loading state. Once tokens are indexed, `syncing` just means the
  // collection is following the chain head, which on a fast chain is almost always.
  if (
    params.collection &&
    ["pending", "syncing"].includes(params.collection.syncStatus) &&
    params.collection.indexedTokenCount === 0
  ) {
    return "Collection sync is still in progress.";
  }

  if (params.token && ["pending", "stale"].includes(params.token.metadataStatus)) {
    return "Metadata is still loading from the source URI.";
  }

  if (params.token && ["pending", "processing"].includes(params.token.mediaStatus)) {
    return "Media processing is still running. Assets appear automatically once they are stored.";
  }

  if (params.bannerStatus === "queued") {
    if (params.requestedTokenId) {
      return params.token ? null : "Discovery is queued. Waiting for token documents to arrive.";
    }

    if (!params.collection) {
      return "Discovery is queued. Waiting for collection documents to arrive.";
    }
  }

  return null;
}
