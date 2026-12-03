import * as Sentry from "@sentry/node";
import { readSentryBaseOptions } from "@nft-platform/runtime";

/**
 * Sentry for the worker, active only when SENTRY_DSN is set. Its default integrations also
 * report uncaught exceptions and unhandled rejections.
 */
export function initErrorTracking(): void {
  const options = readSentryBaseOptions();

  if (options) {
    Sentry.init({ ...options, serverName: "worker" });
  }
}

export function captureWorkerError(
  error: unknown,
  context: { source: string; extra?: Record<string, unknown> }
): void {
  if (!Sentry.isInitialized()) {
    return;
  }

  Sentry.captureException(error, {
    tags: { source: context.source },
    ...(context.extra ? { extra: context.extra } : {})
  });
}

/**
 * Only the last attempt counts: a job BullMQ will retry is not a failure yet, and reporting
 * every attempt would flood the quota during an RPC outage.
 */
export function isFinalAttempt(job: { attemptsMade: number; opts: { attempts?: number } }): boolean {
  return job.attemptsMade >= (job.opts.attempts ?? 1);
}

export async function flushErrorTracking(timeoutMs = 2_000): Promise<void> {
  if (Sentry.isInitialized()) {
    await Sentry.close(timeoutMs);
  }
}
