import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  output: "standalone",
  // Loaded by @sentry/nextjs at runtime only, so file tracing misses it and the standalone build
  // would log a warning on every start. Repo root relative to apps/web.
  outputFileTracingIncludes: {
    "/**": ["../../node_modules/@sentry/server-runtime-injection/**"]
  },
  transpilePackages: [
    "@nft-platform/chain",
    "@nft-platform/db",
    "@nft-platform/domain",
    "@nft-platform/queue",
    "@nft-platform/security",
    "@nft-platform/storage"
  ],
  eslint: {
    ignoreDuringBuilds: true
  },
  images: {
    localPatterns: [
      {
        pathname: "/api/media"
      }
    ]
  }
};

export default nextConfig;
