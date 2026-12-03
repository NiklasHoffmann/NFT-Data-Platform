import * as Sentry from "@sentry/nextjs";
import { readSentryBaseOptions } from "@nft-platform/runtime";

const options = readSentryBaseOptions();

if (options) {
  Sentry.init(options);
}
