import process from "node:process";
import { parseIpfsGatewayHosts } from "@nft-platform/chain";
import { normalizeContractAddress, supportedChains, type Scope } from "@nft-platform/domain";
import { storageConfigSchema, type StorageConfig } from "@nft-platform/storage";
import { parseScopeList } from "@nft-platform/security";
import { z } from "zod";

// API keys are stored as a fast SHA-256 hash, so a manually chosen one must be long enough not to be guessed.
const minimumApiKeyLength = 32;

const workerRuntimeConfigSchema = z.object({
  NODE_ENV: z.enum(["development", "test", "production"]).default("development"),
  REDIS_URL: z.string().min(1).default("redis://localhost:6379"),
  READ_CACHE_REDIS_URL: z.string().default(""),
  MONGODB_URI: z.string().min(1).default("mongodb://localhost:27017"),
  MONGODB_DATABASE: z.string().min(1).default("nft_data_platform"),
  S3_ENDPOINT: z.string().url(),
  S3_REGION: z.string().min(1),
  S3_ACCESS_KEY: z.string().min(1),
  S3_SECRET_KEY: z.string().min(1),
  S3_BUCKET: z.string().min(1),
  S3_PUBLIC_BASE_URL: z.string().url(),
  MEDIA_MAX_VIDEO_BYTES: z.coerce.number().int().positive().default(25_000_000),
  MEDIA_MAX_IMAGE_BYTES: z.coerce.number().int().positive().default(25_000_000),
  MEDIA_FETCH_TIMEOUT_MS: z.coerce.number().int().positive().default(60_000),
  METADATA_FETCH_TIMEOUT_MS: z.coerce.number().int().positive().default(10_000),
  IPFS_GATEWAY_URLS: z.string().default(""),
  CHAIN_INDEXING_ENABLED: z.string().default("false"),
  CHAIN_INDEXING_POLL_INTERVAL_MS: z.coerce.number().int().positive().default(30_000),
  CHAIN_INDEXING_BATCH_SIZE: z.coerce.number().int().positive().default(10),
  CHAIN_INDEXING_MAX_BLOCK_RANGE: z.coerce.number().int().positive().default(2_000),
  CHAIN_INDEXING_COLLECTION_ALLOWLIST: z.string().default(""),
  CHAIN_INDEXING_CONFIRMATIONS: z.coerce.number().int().nonnegative().default(12),
  WORKER_CONCURRENCY: z.coerce.number().int().positive().default(4),
  WORKER_RATE_LIMIT_MAX: z.coerce.number().int().nonnegative().default(0),
  WORKER_RATE_LIMIT_DURATION_MS: z.coerce.number().int().positive().default(1_000),
  // How long a shutdown waits for active jobs before abandoning them. Keep it below the
  // container's stop_grace_period (120 s in docker-compose.coolify.yml), or Docker kills the
  // process first and the jobs count as stalled.
  WORKER_SHUTDOWN_TIMEOUT_MS: z.coerce.number().int().positive().default(90_000),
  METADATA_SWEEP_ENABLED: z.string().default("false"),
  METADATA_SWEEP_INTERVAL_MS: z.coerce.number().int().positive().default(60_000),
  METADATA_SWEEP_BATCH_SIZE: z.coerce.number().int().positive().default(25),
  TOKEN_METADATA_TTL_SECONDS: z.coerce.number().int().positive().default(86_400),
  TOKEN_METADATA_FAILURE_RETRY_SECONDS: z.coerce.number().int().positive().default(21_600),
  COLLECTION_METADATA_TTL_SECONDS: z.coerce.number().int().positive().default(604_800),
  API_CLIENT_SECRET_ENCRYPTION_KEY: z.string().default(""),
  API_BOOTSTRAP_CLIENT_ID: z.string().default(""),
  API_BOOTSTRAP_KEY: z.string().default(""),
  API_BOOTSTRAP_SECRET: z.string().default(""),
  API_BOOTSTRAP_SCOPES: z.string().default(""),
  API_BOOTSTRAP_RATE_LIMIT_PER_MINUTE: z.coerce.number().int().positive().default(300),
  API_BOOTSTRAP_ALLOWED_IPS: z.string().default("")
}).superRefine((value, context) => {
  const hasAnyBootstrapCredential = Boolean(
    value.API_BOOTSTRAP_CLIENT_ID.trim() || value.API_BOOTSTRAP_KEY.trim() || value.API_BOOTSTRAP_SECRET.trim()
  );

  if (value.API_CLIENT_SECRET_ENCRYPTION_KEY.trim() && !looksLikeValidEncryptionKey(value.API_CLIENT_SECRET_ENCRYPTION_KEY)) {
    context.addIssue({
      code: z.ZodIssueCode.custom,
      path: ["API_CLIENT_SECRET_ENCRYPTION_KEY"],
      message: "API_CLIENT_SECRET_ENCRYPTION_KEY must be 32 bytes encoded as 64 hex chars or base64."
    });
  }

  if (value.NODE_ENV === "production" && hasAnyBootstrapCredential) {
    if (!value.API_BOOTSTRAP_CLIENT_ID.trim() || !value.API_BOOTSTRAP_KEY.trim() || !value.API_BOOTSTRAP_SECRET.trim()) {
      context.addIssue({
        code: z.ZodIssueCode.custom,
        path: ["API_BOOTSTRAP_CLIENT_ID"],
        message: "Bootstrap auth in production requires API_BOOTSTRAP_CLIENT_ID, API_BOOTSTRAP_KEY, and API_BOOTSTRAP_SECRET together."
      });
    }

    if (value.API_BOOTSTRAP_KEY.trim() && value.API_BOOTSTRAP_KEY.trim().length < minimumApiKeyLength) {
      context.addIssue({
        code: z.ZodIssueCode.custom,
        path: ["API_BOOTSTRAP_KEY"],
        message: `API_BOOTSTRAP_KEY must be at least ${minimumApiKeyLength} characters in production (generate one with \`openssl rand -base64 32\`).`
      });
    }

    if (!value.API_CLIENT_SECRET_ENCRYPTION_KEY.trim()) {
      context.addIssue({
        code: z.ZodIssueCode.custom,
        path: ["API_CLIENT_SECRET_ENCRYPTION_KEY"],
        message: "API_CLIENT_SECRET_ENCRYPTION_KEY must be set when bootstrap auth is configured in production."
      });
    }
  }
});

export type WorkerRuntimeConfig = {
  nodeEnv: "development" | "test" | "production";
  redisUrl: string;
  /** Separate Redis for the read cache generations; falls back to REDIS_URL when empty. */
  readCacheRedisUrl: string;
  mongodbUri: string;
  mongodbDatabase: string;
  rpcUrls: Record<number, string>;
  storage: StorageConfig;
  mediaMaxVideoBytes: number;
  mediaMaxImageBytes: number;
  mediaFetchTimeoutMs: number;
  metadataFetchTimeoutMs: number;
  ipfsGatewayHosts: string[];
  chainIndexingEnabled: boolean;
  chainIndexingPollIntervalMs: number;
  chainIndexingBatchSize: number;
  chainIndexingMaxBlockRange: number;
  chainIndexingCollectionAllowlist: Array<{
    chainId: number;
    contractAddress: string;
  }>;
  chainIndexingConfirmations: number;
  workerConcurrency: number;
  workerRateLimitMax: number;
  workerRateLimitDurationMs: number;
  workerShutdownTimeoutMs: number;
  metadataSweepEnabled: boolean;
  metadataSweepIntervalMs: number;
  metadataSweepBatchSize: number;
  tokenMetadataTtlSeconds: number;
  tokenMetadataFailureRetrySeconds: number;
  collectionMetadataTtlSeconds: number;
  apiClientSecretEncryptionKey: string;
  bootstrapClientId: string;
  bootstrapApiKey: string;
  bootstrapApiSecret: string;
  bootstrapScopes: Scope[];
  bootstrapRateLimitPerMinute: number;
  bootstrapAllowedIps: string[];
};

export function getWorkerRuntimeConfig(): WorkerRuntimeConfig {
  const parsed = workerRuntimeConfigSchema.parse(process.env);

  return {
    nodeEnv: parsed.NODE_ENV,
    redisUrl: parsed.REDIS_URL,
    readCacheRedisUrl: parsed.READ_CACHE_REDIS_URL.trim() || parsed.REDIS_URL,
    mongodbUri: parsed.MONGODB_URI,
    mongodbDatabase: parsed.MONGODB_DATABASE,
    rpcUrls: buildRpcUrlsFromEnv(),
    storage: storageConfigSchema.parse({
      endpoint: parsed.S3_ENDPOINT,
      region: parsed.S3_REGION,
      accessKey: parsed.S3_ACCESS_KEY,
      secretKey: parsed.S3_SECRET_KEY,
      bucket: parsed.S3_BUCKET,
      publicBaseUrl: parsed.S3_PUBLIC_BASE_URL
    }),
    mediaMaxVideoBytes: parsed.MEDIA_MAX_VIDEO_BYTES,
    mediaMaxImageBytes: parsed.MEDIA_MAX_IMAGE_BYTES,
    mediaFetchTimeoutMs: parsed.MEDIA_FETCH_TIMEOUT_MS,
    metadataFetchTimeoutMs: parsed.METADATA_FETCH_TIMEOUT_MS,
    // Surfaced on the config so a startup log can show which gateways are in use;
    // the resolution itself is memoized inside @nft-platform/chain.
    ipfsGatewayHosts: parseIpfsGatewayHosts(parsed.IPFS_GATEWAY_URLS),
    chainIndexingEnabled: parsed.CHAIN_INDEXING_ENABLED.trim().toLowerCase() === "true",
    chainIndexingPollIntervalMs: parsed.CHAIN_INDEXING_POLL_INTERVAL_MS,
    chainIndexingBatchSize: parsed.CHAIN_INDEXING_BATCH_SIZE,
    chainIndexingMaxBlockRange: parsed.CHAIN_INDEXING_MAX_BLOCK_RANGE,
    chainIndexingCollectionAllowlist: parseCollectionAllowlist(parsed.CHAIN_INDEXING_COLLECTION_ALLOWLIST),
    chainIndexingConfirmations: parsed.CHAIN_INDEXING_CONFIRMATIONS,
    workerConcurrency: parsed.WORKER_CONCURRENCY,
    workerRateLimitMax: parsed.WORKER_RATE_LIMIT_MAX,
    workerRateLimitDurationMs: parsed.WORKER_RATE_LIMIT_DURATION_MS,
    workerShutdownTimeoutMs: parsed.WORKER_SHUTDOWN_TIMEOUT_MS,
    metadataSweepEnabled: parsed.METADATA_SWEEP_ENABLED.trim().toLowerCase() === "true",
    metadataSweepIntervalMs: parsed.METADATA_SWEEP_INTERVAL_MS,
    metadataSweepBatchSize: parsed.METADATA_SWEEP_BATCH_SIZE,
    tokenMetadataTtlSeconds: parsed.TOKEN_METADATA_TTL_SECONDS,
    tokenMetadataFailureRetrySeconds: parsed.TOKEN_METADATA_FAILURE_RETRY_SECONDS,
    collectionMetadataTtlSeconds: parsed.COLLECTION_METADATA_TTL_SECONDS,
    apiClientSecretEncryptionKey: parsed.API_CLIENT_SECRET_ENCRYPTION_KEY,
    bootstrapClientId: parsed.API_BOOTSTRAP_CLIENT_ID,
    bootstrapApiKey: parsed.API_BOOTSTRAP_KEY,
    bootstrapApiSecret: parsed.API_BOOTSTRAP_SECRET,
    bootstrapScopes: parseScopeList(parsed.API_BOOTSTRAP_SCOPES),
    bootstrapRateLimitPerMinute: parsed.API_BOOTSTRAP_RATE_LIMIT_PER_MINUTE,
    bootstrapAllowedIps: parseCsvList(parsed.API_BOOTSTRAP_ALLOWED_IPS)
  };
}

// Reads RPC_URL_<chainId> env vars for all supported chains.
// Also accepts the legacy RPC_MAINNET_URL and RPC_SEPOLIA_URL names for backward compatibility.
function buildRpcUrlsFromEnv(): Record<number, string> {
  const rpcUrls: Record<number, string> = {};

  for (const chain of supportedChains) {
    const url = process.env[`RPC_URL_${chain.id}`];

    if (url?.trim()) {
      rpcUrls[chain.id] = url.trim();
    }
  }

  // Backward-compat aliases
  if (process.env.RPC_MAINNET_URL?.trim() && !rpcUrls[1]) {
    rpcUrls[1] = process.env.RPC_MAINNET_URL.trim();
  }

  if (process.env.RPC_SEPOLIA_URL?.trim() && !rpcUrls[11155111]) {
    rpcUrls[11155111] = process.env.RPC_SEPOLIA_URL.trim();
  }

  return rpcUrls;
}

function parseCsvList(value: string): string[] {
  if (!value.trim()) {
    return [];
  }

  return value
    .split(",")
    .map((entry) => entry.trim())
    .filter(Boolean);
}

function parseCollectionAllowlist(value: string): Array<{ chainId: number; contractAddress: string }> {
  if (!value.trim()) {
    return [];
  }

  return value
    .split(",")
    .map((entry) => entry.trim())
    .filter(Boolean)
    .map((entry) => {
      const separatorIndex = entry.indexOf(":");

      if (separatorIndex <= 0 || separatorIndex === entry.length - 1) {
        throw new Error(
          `Invalid CHAIN_INDEXING_COLLECTION_ALLOWLIST entry \"${entry}\". Expected \"<chainId>:<contractAddress>\".`
        );
      }

      const chainId = Number(entry.slice(0, separatorIndex).trim());
      const contractAddress = entry.slice(separatorIndex + 1).trim();

      if (!Number.isInteger(chainId) || chainId <= 0) {
        throw new Error(
          `Invalid CHAIN_INDEXING_COLLECTION_ALLOWLIST chainId in entry \"${entry}\". Expected a positive integer.`
        );
      }

      if (!/^0x[a-fA-F0-9]{40}$/.test(contractAddress)) {
        throw new Error(
          `Invalid CHAIN_INDEXING_COLLECTION_ALLOWLIST contractAddress in entry \"${entry}\". Expected a valid EVM address.`
        );
      }

      return {
        chainId,
        contractAddress: normalizeContractAddress(contractAddress)
      };
    });
}

function looksLikeValidEncryptionKey(value: string): boolean {
  const trimmed = value.trim();

  if (/^[a-fA-F0-9]{64}$/.test(trimmed)) {
    return true;
  }

  return Buffer.from(trimmed, "base64").length === 32;
}

export type MetadataSweepRuntimeConfig = Pick<
  WorkerRuntimeConfig,
  | "metadataSweepEnabled"
  | "metadataSweepIntervalMs"
  | "metadataSweepBatchSize"
  | "tokenMetadataTtlSeconds"
  | "tokenMetadataFailureRetrySeconds"
  | "collectionMetadataTtlSeconds"
>;

export type ChainIndexingRuntimeConfig = Pick<
  WorkerRuntimeConfig,
  | "chainIndexingConfirmations"
  | "chainIndexingEnabled"
  | "chainIndexingPollIntervalMs"
  | "chainIndexingBatchSize"
  | "chainIndexingMaxBlockRange"
  | "chainIndexingCollectionAllowlist"
>;
