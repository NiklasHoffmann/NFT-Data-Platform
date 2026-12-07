import process from "node:process";

/**
 * Error tracking is optional: without SENTRY_DSN nothing is initialised and nothing leaves the
 * server. The options are shared by web and worker so both scrub events the same way.
 */
export type SentryBaseOptions = {
  dsn: string;
  environment: string;
  release?: string;
  tracesSampleRate: number;
  sendDefaultPii: false;
  beforeSend: <T>(event: T) => T;
};

const sensitiveKeyPattern = /(secret|password|token|authorization|api[-_]?key|signature|cookie|credential)/i;
const credentialsInUrlPattern = /(\/\/)[^/@\s:]+:[^/@\s]+@/g;

export function readSentryBaseOptions(
  env: NodeJS.ProcessEnv = process.env
): SentryBaseOptions | null {
  const dsn = env.SENTRY_DSN?.trim();

  if (!dsn) {
    return null;
  }

  const release = env.SENTRY_RELEASE?.trim() || env.SOURCE_COMMIT?.trim() || undefined;

  return {
    dsn,
    environment: env.SENTRY_ENVIRONMENT?.trim() || "production",
    ...(release ? { release } : {}),
    // Errors only. Performance tracing would use the free quota up quickly.
    tracesSampleRate: 0,
    sendDefaultPii: false,
    beforeSend: (event) => scrubSentryValue(event, 0) as typeof event
  };
}

/**
 * Same rule as the loggers: values under keys that look like credentials are replaced, and
 * credentials inside connection strings (mongodb://user:pass@host) are masked wherever they
 * appear, so an error message quoting MONGODB_URI or REDIS_URL never reaches Sentry.
 */
export function scrubSentryValue(value: unknown, depth: number): unknown {
  if (depth > 8) {
    return value;
  }

  if (typeof value === "string") {
    return value.replace(credentialsInUrlPattern, "$1[redacted]@");
  }

  if (Array.isArray(value)) {
    return value.map((item) => scrubSentryValue(item, depth + 1));
  }

  if (value && typeof value === "object") {
    const scrubbed: Record<string, unknown> = {};

    for (const [key, nested] of Object.entries(value as Record<string, unknown>)) {
      scrubbed[key] = sensitiveKeyPattern.test(key) && nested !== null && typeof nested !== "object"
        ? "[redacted]"
        : scrubSentryValue(nested, depth + 1);
    }

    return scrubbed;
  }

  return value;
}
