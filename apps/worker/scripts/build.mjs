// Bundles the worker into dist/main.js, so production runs plain node instead of tsx.
//
// Everything is bundled, including the workspace packages (@nft-platform/*, shipped as
// TypeScript source) and pure-JS libraries such as viem and zod, except the packages below. They
// read files next to their own code at runtime (BullMQ's Lua scripts, sharp's native binary),
// patch modules on load (Sentry) or carry optional native add-ons (mongodb), so they stay
// external and are loaded from node_modules. Each of them must resolve from apps/worker in the
// production image; the Dockerfile checks that by importing them after the install.
import { build } from "esbuild";

export const externalPackages = [
  "@aws-sdk/client-s3",
  "@sentry/node",
  "bullmq",
  "ioredis",
  "mongodb",
  "sharp"
];

await build({
  entryPoints: ["src/main.ts"],
  outfile: "dist/main.js",
  bundle: true,
  platform: "node",
  target: "node22",
  format: "esm",
  sourcemap: true,
  external: externalPackages,
  // Bundled CommonJS dependencies may call require(); ESM output has no require of its own.
  banner: {
    js: 'import { createRequire as __createRequire } from "node:module"; const require = __createRequire(import.meta.url);'
  },
  logLevel: "info"
});
