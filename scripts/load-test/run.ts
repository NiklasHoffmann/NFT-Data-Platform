/**
 * Load test for the signed read API. Sends a weighted mix of token lists, token details, search
 * and wallet inventories with a fixed number of concurrent connections for a fixed time, and
 * prints throughput, latency percentiles, status codes and the read-cache hit ratio.
 *
 *   LOAD_BASE_URL=http://localhost:3000 \
 *   LOAD_CLIENT_ID=... LOAD_API_KEY=... LOAD_API_SECRET=... \
 *   LOAD_CHAIN_ID=8453 LOAD_CONTRACTS=0x..,0x.. LOAD_OWNERS=0x..,0x.. \
 *   npx tsx scripts/load-test/run.ts
 *
 * Options: LOAD_CONCURRENCY (default 20), LOAD_DURATION_SECONDS (default 30),
 * LOAD_TOKEN_ID_MAX (default 9999), LOAD_SCENARIO (mixed | list | detail | search | wallet).
 *
 * The client needs tokens:read, search:read and owners:read and a rate limit above the request
 * rate (requests per minute), otherwise the run measures 429s. Every request is signed with a
 * millisecond timestamp plus a counter, so concurrent identical requests do not trip the replay
 * guard. Run it from a machine close to the server, never from a laptop on Wi-Fi: the network
 * would dominate the numbers.
 */
import { createHash, createHmac } from "node:crypto";
import process from "node:process";

type Scenario = "list" | "detail" | "search" | "wallet";

const baseUrl = required("LOAD_BASE_URL").replace(/\/$/, "");
const clientId = required("LOAD_CLIENT_ID");
const apiKey = required("LOAD_API_KEY");
const apiSecret = required("LOAD_API_SECRET");
const chainId = Number(process.env.LOAD_CHAIN_ID ?? 8453);
const contracts = required("LOAD_CONTRACTS").split(",").map((value) => value.trim()).filter(Boolean);
const owners = (process.env.LOAD_OWNERS ?? "").split(",").map((value) => value.trim()).filter(Boolean);
const concurrency = Number(process.env.LOAD_CONCURRENCY ?? 20);
const durationMs = Number(process.env.LOAD_DURATION_SECONDS ?? 30) * 1000;
const tokenIdMax = Number(process.env.LOAD_TOKEN_ID_MAX ?? 9_999);
const scenarioSetting = (process.env.LOAD_SCENARIO ?? "mixed") as Scenario | "mixed";

// Weighted like a marketplace front end: mostly details and collection pages, some search.
const mix: Array<[Scenario, number]> = [
  ["detail", 45],
  ["list", 30],
  ["search", 15],
  ["wallet", owners.length > 0 ? 10 : 0]
];
const searchTerms = ["ember", "drift", "signal", "orbit", "prism", "nova", "echo #1", "quartz 12"];
const emptyBodyHash = createHash("sha256").update("").digest("hex");

let sequence = 0;

function required(name: string): string {
  const value = process.env[name]?.trim();
  if (!value) {
    throw new Error(`Missing ${name}`);
  }
  return value;
}

function pick<T>(values: T[]): T {
  return values[Math.floor(Math.random() * values.length)]!;
}

function pickScenario(): Scenario {
  if (scenarioSetting !== "mixed") {
    return scenarioSetting;
  }
  const total = mix.reduce((sum, [, weight]) => sum + weight, 0);
  let roll = Math.random() * total;
  for (const [scenario, weight] of mix) {
    roll -= weight;
    if (roll < 0) {
      return scenario;
    }
  }
  return "detail";
}

function buildPath(scenario: Scenario): string {
  const contract = pick(contracts);
  switch (scenario) {
    case "detail":
      return `/api/v1/tokens/${chainId}/${contract}/${Math.floor(Math.random() * (tokenIdMax + 1))}`;
    case "list":
      return `/api/v1/tokens?chainId=${chainId}&contractAddress=${contract}&limit=50`;
    case "search":
      // URLSearchParams encodes spaces as "+", which is how the server re-serializes the query it
      // verifies the signature against; "%20" fails the signature check.
      return `/api/v1/search?${new URLSearchParams({ q: pick(searchTerms), chainId: String(chainId), limit: "24" })}`;
    case "wallet":
      return `/api/v1/owners/wallets/${chainId}/${pick(owners)}?limit=50`;
  }
}

function signedHeaders(path: string): Record<string, string> {
  sequence += 1;
  // Milliseconds plus a fraction that is unique per request in this process.
  const timestamp = `${Date.now()}.${sequence}`;
  const payload = ["GET", path, emptyBodyHash, timestamp].join("\n");
  return {
    "x-client-id": clientId,
    "x-api-key": apiKey,
    "x-timestamp": timestamp,
    "x-signature": createHmac("sha256", apiSecret).update(payload).digest("hex")
  };
}

type Sample = { scenario: Scenario; ms: number; status: number; cache: string };

async function runConnection(deadline: number, samples: Sample[]): Promise<void> {
  while (Date.now() < deadline) {
    const scenario = pickScenario();
    const path = buildPath(scenario);
    const started = performance.now();
    let status = 0;
    let cache = "none";
    try {
      const response = await fetch(`${baseUrl}${path}`, { headers: signedHeaders(path) });
      await response.arrayBuffer();
      status = response.status;
      cache = response.headers.get("x-read-cache") ?? "none";
    } catch {
      status = 0;
    }
    samples.push({ scenario, ms: performance.now() - started, status, cache });
  }
}

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) {
    return 0;
  }
  return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))]!;
}

function summarize(label: string, samples: Sample[], seconds: number) {
  const latencies = samples.map((sample) => sample.ms).sort((a, b) => a - b);
  const errors = samples.filter((sample) => sample.status === 0 || sample.status >= 500).length;
  const cached = samples.filter((sample) => sample.cache !== "none");
  return {
    scenario: label,
    requests: samples.length,
    rps: Number((samples.length / seconds).toFixed(1)),
    p50: Number(percentile(latencies, 50).toFixed(1)),
    p95: Number(percentile(latencies, 95).toFixed(1)),
    p99: Number(percentile(latencies, 99).toFixed(1)),
    errorRate: Number(((errors / Math.max(samples.length, 1)) * 100).toFixed(2)),
    cacheHitRate:
      cached.length === 0
        ? null
        : Number(((cached.filter((sample) => sample.cache === "hit").length / cached.length) * 100).toFixed(1))
  };
}

async function main(): Promise<void> {
  const samples: Sample[] = [];
  const startedAt = Date.now();
  const deadline = startedAt + durationMs;
  console.log(`[load-test] ${baseUrl} scenario=${scenarioSetting} concurrency=${concurrency} duration=${durationMs / 1000}s`);
  await Promise.all(Array.from({ length: concurrency }, () => runConnection(deadline, samples)));
  const seconds = (Date.now() - startedAt) / 1000;

  const statusCounts: Record<string, number> = {};
  for (const sample of samples) {
    statusCounts[sample.status] = (statusCounts[sample.status] ?? 0) + 1;
  }

  const rows = [summarize("all", samples, seconds)];
  for (const scenario of ["detail", "list", "search", "wallet"] as Scenario[]) {
    const subset = samples.filter((sample) => sample.scenario === scenario);
    if (subset.length > 0) {
      rows.push(summarize(scenario, subset, seconds));
    }
  }
  console.table(rows);
  console.log("[load-test] status codes", statusCounts);
}

main().catch((error) => {
  console.error("[load-test] failed", error);
  process.exit(1);
});
