// Bundles the worker into dist/main.js, so production runs plain node instead of tsx, and the
// operator scripts into dist/tools/ for the same reason.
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

const shared = {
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
};

await build({ ...shared, entryPoints: ["src/main.ts"], outfile: "dist/main.js" });

// Operator tools from the repo's scripts/ folder. The production image has no tsx, so
// `npm run db:init` and friends cannot run there; these run as `node dist/tools/<name>.js`.
await build({
  ...shared,
  entryPoints: {
    "init-db": "../../scripts/init-db.ts",
    "ensure-indexes": "../../scripts/ensure-indexes.ts",
    "create-api-client": "../../scripts/create-api-client.ts"
  },
  outdir: "dist/tools"
});
