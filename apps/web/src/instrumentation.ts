import * as Sentry from "@sentry/nextjs";

/**
 * Sentry runs on the server only and only when SENTRY_DSN is set. No browser SDK: the DSN stays
 * off the public pages, and the errors that matter here (API routes, MongoDB, Redis, storage)
 * happen on the server.
 */
export async function register(): Promise<void> {
  // Written as a literal check so Next strips the import from the edge bundle.
  if (process.env.NEXT_RUNTIME === "nodejs") {
    await import("./instrumentation-node");
  }
}

// Uncaught errors in route handlers, server components and middleware. A no-op without init.
export const onRequestError = Sentry.captureRequestError;
