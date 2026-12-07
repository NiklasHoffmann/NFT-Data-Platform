import { dirname, resolve } from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";
import type { Scope } from "@nft-platform/domain";
import { loadLocalEnvFiles } from "@nft-platform/runtime";
import { parseScopeList } from "@nft-platform/security";
import { z } from "zod";

loadLocalEnvFiles({
  roots: [resolve(dirname(fileURLToPath(import.meta.url)), "../../../../")]
});

const emptyStringToUndefined = (value: unknown): unknown => {
  if (typeof value === "string" && value.trim() === "") {
    return undefined;
  }

  return value;
};

const optionalUrlWithDefault = (defaultValue: string) =>
  z.preprocess(emptyStringToUndefined, z.string().url().default(defaultValue));

const optionalNonEmptyStringWithDefault = (defaultValue: string) =>
  z.preprocess(emptyStringToUndefined, z.string().min(1).default(defaultValue));

const optionalPositiveIntWithDefault = (defaultValue: number) =>
  z.preprocess(emptyStringToUndefined, z.coerce.number().int().positive().default(defaultValue));

// API keys are stored as a fast SHA-256 hash, so a manually chosen one must be long enough not to be guessed.
const minimumApiKeyLength = 32;

const webRuntimeConfigSchema = z.object({
  NODE_ENV: z.enum(["development", "test", "production"]).default("development"),
  APP_BASE_URL: optionalUrlWithDefault("http://localhost:3000"),
  S3_PUBLIC_BASE_URL: optionalUrlWithDefault("http://localhost:9000/nft-media"),
  S3_ENDPOINT: optionalUrlWithDefault("http://localhost:9000"),
  S3_REGION: optionalNonEmptyStringWithDefault("us-east-1"),
  S3_ACCESS_KEY: z.string().default(""),
  S3_SECRET_KEY: z.string().default(""),
  S3_BUCKET: optionalNonEmptyStringWithDefault("nft-media"),
  MONGODB_URI: optionalNonEmptyStringWithDefault("mongodb://localhost:27017"),
  MONGODB_DATABASE: optionalNonEmptyStringWithDefault("nft_data_platform"),
  REDIS_URL: optionalNonEmptyStringWithDefault("redis://localhost:6379"),
  READ_CACHE_REDIS_URL: z.string().default(""),
  CORS_ALLOWED_ORIGINS: z.string().default(""),
  API_MAX_REQUEST_BYTES: optionalPositiveIntWithDefault(1_048_576),
  PUBLIC_READ_RATE_LIMIT_PER_MINUTE: optionalPositiveIntWithDefault(180),
  MEDIA_PROXY_MAX_BYTES: optionalPositiveIntWithDefault(100_000_000),
  TRUSTED_PROXY_HOPS: z.preprocess(emptyStringToUndefined, z.coerce.number().int().min(0).max(10).default(1)),
  API_CLIENT_SECRET_ENCRYPTION_KEY: z.string().default(""),
  API_BOOTSTRAP_CLIENT_ID: z.string().default(""),
  API_BOOTSTRAP_KEY: z.string().default(""),
  API_BOOTSTRAP_SECRET: z.string().default(""),
  API_BOOTSTRAP_SCOPES: z.string().default(""),
  API_BOOTSTRAP_RATE_LIMIT_PER_MINUTE: optionalPositiveIntWithDefault(300),
  API_BOOTSTRAP_ALLOWED_IPS: z.string().default(""),
  AUTH_MAX_TIMESTAMP_SKEW_SEC: optionalPositiveIntWithDefault(300),
  TOKEN_METADATA_TTL_SECONDS: optionalPositiveIntWithDefault(86_400),
  TOKEN_METADATA_FAILURE_RETRY_SECONDS: optionalPositiveIntWithDefault(21_600),
  READ_REVALIDATION_ENABLED: z.string().default("true"),
  READ_REVALIDATION_DEBOUNCE_SECONDS: optionalPositiveIntWithDefault(300),
  READ_CACHE_ENABLED: z.string().default("true"),
  READ_CACHE_TTL_SECONDS: optionalPositiveIntWithDefault(60),
  READ_CACHE_MAX_ENTRY_BYTES: optionalPositiveIntWithDefault(1_048_576)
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

export type WebRuntimeConfig = {
  nodeEnv: "development" | "test" | "production";
  appBaseUrl: string;
  mediaPublicBaseUrl: string;
  storageEndpoint: string;
  storageRegion: string;
  storageAccessKey: string;
  storageSecretKey: string;
  storageBucket: string;
  mongodbUri: string;
  mongodbDatabase: string;
  redisUrl: string;
  /** Separate Redis for the read cache; falls back to REDIS_URL when empty. */
  readCacheRedisUrl: string;
  corsAllowedOrigins: string[];
  apiMaxRequestBytes: number;
  publicReadRateLimitPerMinute: number;
  mediaProxyMaxBytes: number;
  trustedProxyHops: number;
  apiClientSecretEncryptionKey: string;
  bootstrapClientId: string;
  bootstrapApiKey: string;
  bootstrapApiSecret: string;
  bootstrapScopes: Scope[];
  bootstrapRateLimitPerMinute: number;
  bootstrapAllowedIps: string[];
  authMaxTimestampSkewSec: number;
  tokenMetadataTtlSeconds: number;
  tokenMetadataFailureRetrySeconds: number;
  readRevalidationEnabled: boolean;
  readRevalidationDebounceSeconds: number;
  readCacheEnabled: boolean;
  readCacheTtlSeconds: number;
  readCacheMaxEntryBytes: number;
};

export function getWebRuntimeConfig(): WebRuntimeConfig {
  const parsed = webRuntimeConfigSchema.parse(process.env);

  return {
    nodeEnv: parsed.NODE_ENV,
    appBaseUrl: parsed.APP_BASE_URL,
    mediaPublicBaseUrl: parsed.S3_PUBLIC_BASE_URL,
    storageEndpoint: parsed.S3_ENDPOINT,
    storageRegion: parsed.S3_REGION,
    storageAccessKey: parsed.S3_ACCESS_KEY,
    storageSecretKey: parsed.S3_SECRET_KEY,
    storageBucket: parsed.S3_BUCKET,
    mongodbUri: parsed.MONGODB_URI,
    mongodbDatabase: parsed.MONGODB_DATABASE,
    redisUrl: parsed.REDIS_URL,
    readCacheRedisUrl: parsed.READ_CACHE_REDIS_URL.trim() || parsed.REDIS_URL,
    corsAllowedOrigins: parseCsvList(parsed.CORS_ALLOWED_ORIGINS),
    apiMaxRequestBytes: parsed.API_MAX_REQUEST_BYTES,
    publicReadRateLimitPerMinute: parsed.PUBLIC_READ_RATE_LIMIT_PER_MINUTE,
    mediaProxyMaxBytes: parsed.MEDIA_PROXY_MAX_BYTES,
    trustedProxyHops: parsed.TRUSTED_PROXY_HOPS,
    apiClientSecretEncryptionKey: parsed.API_CLIENT_SECRET_ENCRYPTION_KEY,
    bootstrapClientId: parsed.API_BOOTSTRAP_CLIENT_ID,
    bootstrapApiKey: parsed.API_BOOTSTRAP_KEY,
    bootstrapApiSecret: parsed.API_BOOTSTRAP_SECRET,
    bootstrapScopes: parseScopeList(parsed.API_BOOTSTRAP_SCOPES),
    bootstrapRateLimitPerMinute: parsed.API_BOOTSTRAP_RATE_LIMIT_PER_MINUTE,
    bootstrapAllowedIps: parseCsvList(parsed.API_BOOTSTRAP_ALLOWED_IPS),
    authMaxTimestampSkewSec: parsed.AUTH_MAX_TIMESTAMP_SKEW_SEC,
    tokenMetadataTtlSeconds: parsed.TOKEN_METADATA_TTL_SECONDS,
    tokenMetadataFailureRetrySeconds: parsed.TOKEN_METADATA_FAILURE_RETRY_SECONDS,
    readRevalidationEnabled: parsed.READ_REVALIDATION_ENABLED.trim().toLowerCase() !== "false",
    readRevalidationDebounceSeconds: parsed.READ_REVALIDATION_DEBOUNCE_SECONDS,
    readCacheEnabled: parsed.READ_CACHE_ENABLED.trim().toLowerCase() !== "false",
    readCacheTtlSeconds: parsed.READ_CACHE_TTL_SECONDS,
    readCacheMaxEntryBytes: parsed.READ_CACHE_MAX_ENTRY_BYTES
  };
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

function looksLikeValidEncryptionKey(value: string): boolean {
  const trimmed = value.trim();

  if (/^[a-fA-F0-9]{64}$/.test(trimmed)) {
    return true;
  }

  return Buffer.from(trimmed, "base64").length === 32;
}
