import { describe, expect, it } from "vitest";
import { readSentryBaseOptions, scrubSentryValue } from "@nft-platform/runtime";
import { isFinalAttempt } from "./error-tracking";

describe("readSentryBaseOptions", () => {
  it("stays off without a DSN", () => {
    expect(readSentryBaseOptions({})).toBeNull();
    expect(readSentryBaseOptions({ SENTRY_DSN: "  " })).toBeNull();
  });

  it("reads DSN, environment and release, errors only", () => {
    const options = readSentryBaseOptions({
      SENTRY_DSN: "https://key@o1.ingest.sentry.io/2",
      SENTRY_ENVIRONMENT: "staging",
      SOURCE_COMMIT: "abc123"
    });

    expect(options).toMatchObject({
      dsn: "https://key@o1.ingest.sentry.io/2",
      environment: "staging",
      release: "abc123",
      tracesSampleRate: 0,
      sendDefaultPii: false
    });
    expect(readSentryBaseOptions({ SENTRY_DSN: "https://key@host/1" })?.environment).toBe("production");
  });
});

describe("scrubSentryValue", () => {
  it("masks credentials in connection strings and credential-like keys", () => {
    const event = {
      message: "connect failed: mongodb://root:hunter2@mongo:27017/?authSource=admin",
      exception: { values: [{ value: "redis://default:s3cret@redis:6379 refused" }] },
      request: { headers: { authorization: "Bearer abc", "x-api-key": "k", accept: "*/*" } },
      extra: { tokenId: "42", queue: "refresh-token" }
    };

    expect(scrubSentryValue(event, 0)).toEqual({
      message: "connect failed: mongodb://[redacted]@mongo:27017/?authSource=admin",
      exception: { values: [{ value: "redis://[redacted]@redis:6379 refused" }] },
      request: { headers: { authorization: "[redacted]", "x-api-key": "[redacted]", accept: "*/*" } },
      extra: { tokenId: "[redacted]", queue: "refresh-token" }
    });
  });
});

describe("isFinalAttempt", () => {
  it("reports only once BullMQ stops retrying", () => {
    expect(isFinalAttempt({ attemptsMade: 1, opts: { attempts: 3 } })).toBe(false);
    expect(isFinalAttempt({ attemptsMade: 3, opts: { attempts: 3 } })).toBe(true);
    expect(isFinalAttempt({ attemptsMade: 1, opts: {} })).toBe(true);
  });
});
