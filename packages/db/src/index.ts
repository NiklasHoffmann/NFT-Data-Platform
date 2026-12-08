import {
  MongoClient,
  ObjectId,
  type Collection,
  type Db,
  type Document,
  type Filter,
  type MongoClientOptions,
  type OptionalUnlessRequiredId
} from "mongodb";
import {
  apiClientStatusSchema,
  auditRateLimitDecisionSchema,
  interactiveMediaTypeSchema,
  jobStatusSchema,
  jobTypeSchema,
  mediaKindSchema,
  mediaStatusSchema,
  metadataStatusSchema,
  nftStandardSchema,
  normalizeContractAddress,
  normalizeWalletAddress,
  scopeSchema,
  syncStatusSchema,
  type ApiClientStatus,
  type AuditRateLimitDecision,
  type CollectionIdentity,
  type InteractiveMediaType,
  type JobStatus,
  type JobType,
  type MediaKind,
  type MediaStatus,
  type MetadataStatus,
  type NftStandard,
  type Scope,
  type SyncStatus,
  type TokenAttribute
} from "@nft-platform/domain";
import { buildApiKeyPrefix, encryptSecret, sha256Hex } from "@nft-platform/security";

export const mongoCollectionNames = {
  collections: "collections",
  tokens: "tokens",
  erc721Ownership: "erc721_ownership",
  erc1155Balances: "erc1155_balances",
  metadataVersions: "metadata_versions",
  mediaAssets: "media_assets",
  jobs: "jobs",
  apiClients: "api_clients",
  auditLogs: "audit_logs",
  workerHeartbeats: "worker_heartbeats"
} as const;

export type MongoCollectionName =
  (typeof mongoCollectionNames)[keyof typeof mongoCollectionNames];

export type CollectionDocument = {
  _id: ObjectId;
  chainId: number;
  contractAddress: string;
  standard: NftStandard;
  name: string | null;
  symbol: string | null;
  baseUri: string | null;
  contractUriRaw: string | null;
  contractUriResolved: string | null;
  creatorName: string | null;
  creatorAddress: string | null;
  contractOwnerAddress: string | null;
  royaltyRecipientAddress: string | null;
  royaltyBasisPoints: number | null;
  collectionMetadataPayload: Record<string, unknown> | null;
  collectionMetadataHash: string | null;
  lastCollectionMetadataFetchAt: Date | null;
  lastCollectionMetadataError: string | null;
  description: string | null;
  externalUrl: string | null;
  imageOriginalUrl: string | null;
  bannerImageOriginalUrl: string | null;
  featuredImageOriginalUrl: string | null;
  animationOriginalUrl: string | null;
  audioOriginalUrl: string | null;
  interactiveOriginalUrl: string | null;
  totalSupply: string | null;
  indexedTokenCount: number;
  /**
   * Distinct owners of the collection, maintained by the worker. Counting holders on read means
   * grouping every ownership row of the collection per request, which is exactly the work a read
   * API should not be doing.
   */
  holderCount: number;
  /** Token chosen to represent the collection, maintained alongside `holderCount`. */
  previewTokenId: ObjectId | null;
  deployBlock: number | null;
  lastObservedBlock: number | null;
  lastIndexedBlock: number | null;
  syncStatus: SyncStatus;
  lastSyncAt: Date | null;
  createdAt: Date;
  updatedAt: Date;
};

export type TokenDocument = {
  _id: ObjectId;
  chainId: number;
  contractAddress: string;
  tokenId: string;
  standard: NftStandard;
  metadataUriRaw: string | null;
  metadataUriResolved: string | null;
  supplyQuantity: string | null;
  metadataStatus: MetadataStatus;
  metadataVersion: number;
  metadataHash: string | null;
  metadataPayload: Record<string, unknown> | null;
  lastMetadataError: string | null;
  name: string | null;
  description: string | null;
  externalUrl: string | null;
  imageOriginalUrl: string | null;
  imageAssetId: ObjectId | null;
  animationOriginalUrl: string | null;
  animationAssetId: ObjectId | null;
  audioOriginalUrl: string | null;
  audioAssetId: ObjectId | null;
  interactiveOriginalUrl: string | null;
  interactiveMediaType: InteractiveMediaType | null;
  attributes: TokenAttribute[];
  mediaStatus: MediaStatus;
  ownerStateVersion: number;
  lastMetadataFetchAt: Date | null;
  lastMediaProcessAt: Date | null;
  createdAt: Date;
  updatedAt: Date;
};

export type Erc721OwnershipDocument = {
  _id: ObjectId;
  chainId: number;
  contractAddress: string;
  tokenId: string;
  ownerAddress: string;
  updatedAt: Date;
};

export type Erc1155BalanceDocument = {
  _id: ObjectId;
  chainId: number;
  contractAddress: string;
  tokenId: string;
  ownerAddress: string;
  balance: string;
  updatedAt: Date;
};

export type MetadataVersionDocument = {
  _id: ObjectId;
  tokenRef: ObjectId;
  version: number;
  sourceUri: string;
  payload: Record<string, unknown>;
  payloadHash: string;
  fetchedAt: Date;
};

export type MediaAssetDocument = {
  _id: ObjectId;
  tokenRef: ObjectId;
  kind: MediaKind;
  sourceUrl: string;
  storageKeyOriginal: string;
  storageKeyOptimized: string | null;
  storageKeyThumbnail: string | null;
  cdnUrlOriginal: string | null;
  cdnUrlOptimized: string | null;
  cdnUrlThumbnail: string | null;
  mimeType: string | null;
  sizeBytes: number | null;
  checksumSha256: string | null;
  width: number | null;
  height: number | null;
  durationSec: number | null;
  status: MediaStatus;
  statusDetail: string | null;
  createdAt: Date;
  updatedAt: Date;
};

export type JobDocument = {
  _id: ObjectId;
  queueJobId: string | null;
  type: JobType;
  payload: Record<string, unknown>;
  status: JobStatus;
  attempts: number;
  lastError: string | null;
  createdAt: Date;
  updatedAt: Date;
};

export type ApiClientDocument = {
  _id: ObjectId;
  clientId: string;
  clientName: string;
  keyPrefix: string;
  keyHash: string;
  secretEncrypted: string | null;
  scopes: Scope[];
  rateLimitPerMinute: number;
  allowedIps: string[];
  status: ApiClientStatus;
  lastUsedAt: Date | null;
  createdAt: Date;
  updatedAt: Date;
};

export type AuditLogDocument = {
  _id: ObjectId;
  clientId: string;
  scope: Scope | null;
  method: string;
  path: string;
  statusCode: number;
  responseTimeMs: number;
  ip: string | null;
  timestamp: Date;
  rateLimitDecision: AuditRateLimitDecision;
};

/**
 * What a worker process reports about itself while it is alive. The web service has no way to read
 * the worker's environment - separate container, separate variables - so the background switches
 * only become visible through what the worker writes down here.
 */
export type WorkerHeartbeatDocument = {
  _id: ObjectId;
  instanceId: string;
  startedAt: Date;
  lastSeenAt: Date;
  chainIndexingEnabled: boolean;
  chainIndexingPollIntervalMs: number;
  chainIndexingAllowlistSize: number;
  metadataSweepEnabled: boolean;
  metadataSweepIntervalMs: number;
};

export type MongoCollections = {
  collections: Collection<CollectionDocument>;
  tokens: Collection<TokenDocument>;
  erc721Ownership: Collection<Erc721OwnershipDocument>;
  erc1155Balances: Collection<Erc1155BalanceDocument>;
  metadataVersions: Collection<MetadataVersionDocument>;
  mediaAssets: Collection<MediaAssetDocument>;
  jobs: Collection<JobDocument>;
  apiClients: Collection<ApiClientDocument>;
  auditLogs: Collection<AuditLogDocument>;
  workerHeartbeats: Collection<WorkerHeartbeatDocument>;
};

export type BootstrapApiClientSeed = {
  clientId: string;
  clientName: string;
  apiKey: string;
  apiSecret: string;
  scopes: Scope[];
  rateLimitPerMinute: number;
  allowedIps: string[];
  encryptionKey: string;
};

type IndexModel = {
  key: Record<string, 1 | -1 | "text">;
  name: string;
  unique?: boolean;
  sparse?: boolean;
  /** Text indexes only. */
  weights?: Record<string, number>;
  default_language?: string;
  /**
   * Retention for the index. Applied through `collMod` after index creation rather than through
   * `createIndexes`, so that an index which already exists without a TTL is converted in place
   * instead of failing with an index-options conflict.
   */
  expireAfterSeconds?: number;
};

type RetainedIndexModel = IndexModel & { expireAfterSeconds: number };

/**
 * Audit logs are written once per authenticated API request and are only used for operational
 * forensics, so they are capped rather than kept forever.
 */
const auditLogRetentionSeconds = 30 * 24 * 60 * 60;

/**
 * The `jobs` collection mirrors BullMQ state, which prunes itself through `removeOnComplete`.
 * A job document whose `updatedAt` has not moved for this long is terminal: running jobs keep
 * bumping `updatedAt` on every state transition.
 */
const jobRetentionSeconds = 7 * 24 * 60 * 60;

/**
 * A worker that stopped reporting is gone. The record is kept well past the point where the health
 * view calls it stale, so an operator can still see that a worker existed and when it was last
 * seen, rather than finding an empty list after a crash.
 */
const workerHeartbeatRetentionSeconds = 24 * 60 * 60;

type MongoSchema = Record<string, unknown>;

type CollectionDefinition = {
  validator: {
    $jsonSchema: MongoSchema;
  };
  validationAction: "error";
  validationLevel: "moderate";
};

const integerLikeBsonTypes = ["int", "long", "double", "decimal"];
const httpMethods = ["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"] as const;

const supportedRemoteUriPattern = "^(https?://|ipfs://|ar://)";
const supportedRemoteOrDataUriPattern = "^(https?://|ipfs://|ar://|data:)";
const httpUrlPattern = "^https?://";
const nonNegativeIntegerStringPattern = "^(0|[1-9][0-9]*)$";
const sha256HexPattern = "^[a-fA-F0-9]{64}$";
const queueJobIdPattern = "^[a-z0-9-]+-[a-fA-F0-9]{64}$";

function nonEmptyStringField(): MongoSchema {
  return {
    bsonType: "string",
    minLength: 1
  };
}

function nullableField(schema: MongoSchema): MongoSchema {
  return {
    anyOf: [schema, { bsonType: "null" }]
  };
}

function enumStringField(values: readonly string[]): MongoSchema {
  return {
    bsonType: "string",
    enum: [...values]
  };
}

function patternedStringField(pattern: string, options?: { minLength?: number; maxLength?: number }): MongoSchema {
  const schema: MongoSchema = {
    bsonType: "string",
    pattern
  };

  if (options?.minLength !== undefined) {
    schema.minLength = options.minLength;
  }

  if (options?.maxLength !== undefined) {
    schema.maxLength = options.maxLength;
  }

  return schema;
}

const addressField: MongoSchema = {
  bsonType: "string",
  pattern: "^0x[a-f0-9]{40}$"
};

const objectIdField: MongoSchema = {
  bsonType: "objectId"
};

const dateField: MongoSchema = {
  bsonType: "date"
};

const booleanField: MongoSchema = {
  bsonType: "bool"
};

const nonNegativeNumberField: MongoSchema = {
  bsonType: integerLikeBsonTypes,
  minimum: 0
};

const positiveNumberField: MongoSchema = {
  bsonType: integerLikeBsonTypes,
  minimum: 1
};

const nonNegativeIntegerStringField = patternedStringField(nonNegativeIntegerStringPattern, {
  minLength: 1
});

const sha256HexField = patternedStringField(sha256HexPattern, {
  minLength: 64,
  maxLength: 64
});

const supportedRemoteUriField = patternedStringField(supportedRemoteUriPattern, {
  minLength: 1
});

const supportedRemoteOrDataUriField = patternedStringField(supportedRemoteOrDataUriPattern, {
  minLength: 1
});

const httpUrlField = patternedStringField(httpUrlPattern, {
  minLength: 1
});

const queueJobIdField = patternedStringField(queueJobIdPattern, {
  minLength: 1
});

const apiKeyPrefixField = {
  bsonType: "string",
  minLength: 1,
  maxLength: 12
} satisfies MongoSchema;

const pathField = {
  bsonType: "string",
  minLength: 1,
  pattern: "^/"
} satisfies MongoSchema;

const tokenAttributeField: MongoSchema = {
  bsonType: "object",
  properties: {
    trait_type: nonEmptyStringField(),
    value: {
      anyOf: [
        nonEmptyStringField(),
        { bsonType: integerLikeBsonTypes },
        { bsonType: "bool" }
      ]
    },
    display_type: nonEmptyStringField()
  }
};

const collectionDefinitions: Record<MongoCollectionName, CollectionDefinition> = {
  collections: {
    validator: {
      $jsonSchema: {
        bsonType: "object",
        required: [
          "chainId",
          "contractAddress",
          "standard",
          "syncStatus",
          "createdAt",
          "updatedAt"
        ],
        properties: {
          _id: objectIdField,
          chainId: positiveNumberField,
          contractAddress: addressField,
          standard: enumStringField(nftStandardSchema.options),
          name: nullableField(nonEmptyStringField()),
          symbol: nullableField(nonEmptyStringField()),
          baseUri: nullableField(supportedRemoteUriField),
          contractUriRaw: nullableField(supportedRemoteUriField),
          contractUriResolved: nullableField(supportedRemoteUriField),
          creatorName: nullableField(nonEmptyStringField()),
          creatorAddress: nullableField(addressField),
          contractOwnerAddress: nullableField(addressField),
          royaltyRecipientAddress: nullableField(addressField),
          royaltyBasisPoints: nullableField(nonNegativeNumberField),
          collectionMetadataPayload: nullableField({ bsonType: "object" }),
          collectionMetadataHash: nullableField(nonEmptyStringField()),
          lastCollectionMetadataFetchAt: nullableField(dateField),
          lastCollectionMetadataError: nullableField(nonEmptyStringField()),
          description: nullableField(nonEmptyStringField()),
          externalUrl: nullableField(supportedRemoteUriField),
          imageOriginalUrl: nullableField(supportedRemoteOrDataUriField),
          bannerImageOriginalUrl: nullableField(supportedRemoteOrDataUriField),
          featuredImageOriginalUrl: nullableField(supportedRemoteOrDataUriField),
          animationOriginalUrl: nullableField(supportedRemoteOrDataUriField),
          audioOriginalUrl: nullableField(supportedRemoteOrDataUriField),
          interactiveOriginalUrl: nullableField(supportedRemoteOrDataUriField),
          totalSupply: nullableField(nonNegativeIntegerStringField),
          indexedTokenCount: nonNegativeNumberField,
          holderCount: nonNegativeNumberField,
          previewTokenId: nullableField(objectIdField),
          deployBlock: nullableField(nonNegativeNumberField),
          lastObservedBlock: nullableField(nonNegativeNumberField),
          lastIndexedBlock: nullableField(nonNegativeNumberField),
          syncStatus: enumStringField(syncStatusSchema.options),
          lastSyncAt: nullableField(dateField),
          createdAt: dateField,
          updatedAt: dateField
        }
      }
    },
    validationAction: "error",
    validationLevel: "moderate"
  },
  tokens: {
    validator: {
      $jsonSchema: {
        bsonType: "object",
        required: [
          "chainId",
          "contractAddress",
          "tokenId",
          "standard",
          "metadataStatus",
          "metadataVersion",
          "attributes",
          "mediaStatus",
          "ownerStateVersion",
          "createdAt",
          "updatedAt"
        ],
        properties: {
          _id: objectIdField,
          chainId: positiveNumberField,
          contractAddress: addressField,
          tokenId: nonEmptyStringField(),
          standard: enumStringField(nftStandardSchema.options),
          metadataUriRaw: nullableField(supportedRemoteOrDataUriField),
          metadataUriResolved: nullableField(supportedRemoteOrDataUriField),
          supplyQuantity: nullableField(nonNegativeIntegerStringField),
          metadataStatus: enumStringField(metadataStatusSchema.options),
          metadataVersion: nonNegativeNumberField,
          metadataHash: nullableField(sha256HexField),
          metadataPayload: nullableField({ bsonType: "object" }),
          lastMetadataError: nullableField(nonEmptyStringField()),
          name: nullableField(nonEmptyStringField()),
          description: nullableField(nonEmptyStringField()),
          externalUrl: nullableField(supportedRemoteUriField),
          imageOriginalUrl: nullableField(supportedRemoteOrDataUriField),
          imageAssetId: nullableField(objectIdField),
          animationOriginalUrl: nullableField(supportedRemoteOrDataUriField),
          animationAssetId: nullableField(objectIdField),
          audioOriginalUrl: nullableField(supportedRemoteOrDataUriField),
          audioAssetId: nullableField(objectIdField),
          interactiveOriginalUrl: nullableField(supportedRemoteOrDataUriField),
          interactiveMediaType: nullableField(enumStringField(interactiveMediaTypeSchema.options)),
          attributes: {
            bsonType: "array",
            items: tokenAttributeField
          },
          mediaStatus: enumStringField(mediaStatusSchema.options),
          ownerStateVersion: nonNegativeNumberField,
          lastMetadataFetchAt: nullableField(dateField),
          lastMediaProcessAt: nullableField(dateField),
          createdAt: dateField,
          updatedAt: dateField
        }
      }
    },
    validationAction: "error",
    validationLevel: "moderate"
  },
  erc721_ownership: {
    validator: {
      $jsonSchema: {
        bsonType: "object",
        required: ["chainId", "contractAddress", "tokenId", "ownerAddress", "updatedAt"],
        properties: {
          _id: objectIdField,
          chainId: positiveNumberField,
          contractAddress: addressField,
          tokenId: nonEmptyStringField(),
          ownerAddress: addressField,
          updatedAt: dateField
        }
      }
    },
    validationAction: "error",
    validationLevel: "moderate"
  },
  erc1155_balances: {
    validator: {
      $jsonSchema: {
        bsonType: "object",
        required: ["chainId", "contractAddress", "tokenId", "ownerAddress", "balance", "updatedAt"],
        properties: {
          _id: objectIdField,
          chainId: positiveNumberField,
          contractAddress: addressField,
          tokenId: nonEmptyStringField(),
          ownerAddress: addressField,
          balance: nonNegativeIntegerStringField,
          updatedAt: dateField
        }
      }
    },
    validationAction: "error",
    validationLevel: "moderate"
  },
  metadata_versions: {
    validator: {
      $jsonSchema: {
        bsonType: "object",
        required: ["tokenRef", "version", "sourceUri", "payload", "payloadHash", "fetchedAt"],
        properties: {
          _id: objectIdField,
          tokenRef: objectIdField,
          version: positiveNumberField,
          sourceUri: nonEmptyStringField(),
          payload: {
            bsonType: "object"
          },
          payloadHash: sha256HexField,
          fetchedAt: dateField
        }
      }
    },
    validationAction: "error",
    validationLevel: "moderate"
  },
  media_assets: {
    validator: {
      $jsonSchema: {
        bsonType: "object",
        required: [
          "tokenRef",
          "kind",
          "sourceUrl",
          "storageKeyOriginal",
          "status",
          "createdAt",
          "updatedAt"
        ],
        properties: {
          _id: objectIdField,
          tokenRef: objectIdField,
          kind: enumStringField(mediaKindSchema.options),
          sourceUrl: supportedRemoteOrDataUriField,
          storageKeyOriginal: nonEmptyStringField(),
          storageKeyOptimized: nullableField(nonEmptyStringField()),
          storageKeyThumbnail: nullableField(nonEmptyStringField()),
          cdnUrlOriginal: nullableField(httpUrlField),
          cdnUrlOptimized: nullableField(httpUrlField),
          cdnUrlThumbnail: nullableField(httpUrlField),
          mimeType: nullableField(nonEmptyStringField()),
          sizeBytes: nullableField(nonNegativeNumberField),
          checksumSha256: nullableField(sha256HexField),
          width: nullableField(positiveNumberField),
          height: nullableField(positiveNumberField),
          durationSec: nullableField(nonNegativeNumberField),
          status: enumStringField(mediaStatusSchema.options),
          statusDetail: nullableField(nonEmptyStringField()),
          createdAt: dateField,
          updatedAt: dateField
        }
      }
    },
    validationAction: "error",
    validationLevel: "moderate"
  },
  jobs: {
    validator: {
      $jsonSchema: {
        bsonType: "object",
        required: ["type", "payload", "status", "attempts", "createdAt", "updatedAt"],
        properties: {
          _id: objectIdField,
          queueJobId: nullableField(queueJobIdField),
          type: enumStringField(jobTypeSchema.options),
          payload: {
            bsonType: "object"
          },
          status: enumStringField(jobStatusSchema.options),
          attempts: nonNegativeNumberField,
          lastError: nullableField(nonEmptyStringField()),
          createdAt: dateField,
          updatedAt: dateField
        }
      }
    },
    validationAction: "error",
    validationLevel: "moderate"
  },
  api_clients: {
    validator: {
      $jsonSchema: {
        bsonType: "object",
        required: [
          "clientId",
          "clientName",
          "keyPrefix",
          "keyHash",
          "scopes",
          "rateLimitPerMinute",
          "allowedIps",
          "status",
          "createdAt",
          "updatedAt"
        ],
        properties: {
          _id: objectIdField,
          clientId: nonEmptyStringField(),
          clientName: nonEmptyStringField(),
          keyPrefix: apiKeyPrefixField,
          keyHash: sha256HexField,
          secretEncrypted: nullableField(nonEmptyStringField()),
          scopes: {
            bsonType: "array",
            items: enumStringField(scopeSchema.options)
          },
          rateLimitPerMinute: positiveNumberField,
          allowedIps: {
            bsonType: "array",
            items: {
              bsonType: "string"
            }
          },
          status: enumStringField(apiClientStatusSchema.options),
          lastUsedAt: nullableField(dateField),
          createdAt: dateField,
          updatedAt: dateField
        }
      }
    },
    validationAction: "error",
    validationLevel: "moderate"
  },
  audit_logs: {
    validator: {
      $jsonSchema: {
        bsonType: "object",
        required: [
          "clientId",
          "method",
          "path",
          "statusCode",
          "responseTimeMs",
          "timestamp",
          "rateLimitDecision"
        ],
        properties: {
          _id: objectIdField,
          clientId: nonEmptyStringField(),
          scope: nullableField(enumStringField(scopeSchema.options)),
          method: enumStringField(httpMethods),
          path: pathField,
          statusCode: {
            bsonType: integerLikeBsonTypes,
            minimum: 100,
            maximum: 599
          },
          responseTimeMs: nonNegativeNumberField,
          ip: nullableField(nonEmptyStringField()),
          timestamp: dateField,
          rateLimitDecision: enumStringField(auditRateLimitDecisionSchema.options)
        }
      }
    },
    validationAction: "error",
    validationLevel: "moderate"
  },
  worker_heartbeats: {
    validator: {
      $jsonSchema: {
        bsonType: "object",
        required: ["instanceId", "startedAt", "lastSeenAt", "chainIndexingEnabled", "metadataSweepEnabled"],
        properties: {
          _id: objectIdField,
          instanceId: nonEmptyStringField(),
          startedAt: dateField,
          lastSeenAt: dateField,
          chainIndexingEnabled: booleanField,
          chainIndexingPollIntervalMs: positiveNumberField,
          chainIndexingAllowlistSize: nonNegativeNumberField,
          metadataSweepEnabled: booleanField,
          metadataSweepIntervalMs: positiveNumberField
        }
      }
    },
    validationAction: "error",
    validationLevel: "moderate"
  }
};

const collectionIndexes: Record<MongoCollectionName, IndexModel[]> = {
  collections: [
    { key: { chainId: 1, contractAddress: 1 }, name: "uniq_chain_contract", unique: true },
    { key: { syncStatus: 1, updatedAt: -1 }, name: "sync_status_updated_at" },
    { key: { syncStatus: 1, standard: 1, lastSyncAt: 1, updatedAt: 1 }, name: "auto_index_scan" },
    // Collection-level counterpart to the token staleness sweep.
    { key: { lastCollectionMetadataFetchAt: 1, _id: 1 }, name: "collection_metadata_fetch_age" }
  ],
  tokens: [
    {
      key: { chainId: 1, contractAddress: 1, tokenId: 1 },
      name: "uniq_chain_contract_token",
      unique: true
    },
    { key: { metadataStatus: 1, updatedAt: -1 }, name: "metadata_status_updated_at" },
    { key: { mediaStatus: 1, updatedAt: -1 }, name: "media_status_updated_at" },
    { key: { updatedAt: -1 }, name: "updated_at_desc" },
    // Serves "newest tokens of one collection" without a blocking in-memory sort, which is the
    // access pattern behind collection previews and contract-filtered token listings.
    { key: { chainId: 1, contractAddress: 1, updatedAt: -1, _id: -1 }, name: "collection_updated_at" },
    // Drives the staleness sweep: oldest metadata fetch first, with never-fetched tokens (null)
    // sorting ahead of everything else.
    { key: { lastMetadataFetchAt: 1, _id: 1 }, name: "metadata_fetch_age" },
    { key: { metadataStatus: 1, lastMetadataFetchAt: 1 }, name: "metadata_status_fetch_age" },
    { key: { "attributes.trait_type": 1, "attributes.value": 1 }, name: "trait_value_lookup" },
    // Token search. A case-insensitive regex over name and description cannot use any index and
    // scanned the whole collection on every query. Word matching, not substrings: "drag" no longer
    // finds "Dragon". No stemming or stop words ("none"), because names and trait values are
    // proper nouns far more often than English prose.
    {
      key: { name: "text", description: "text", "attributes.trait_type": "text", "attributes.value": "text" },
      name: "token_text_search",
      weights: { name: 10, "attributes.value": 3, "attributes.trait_type": 2, description: 1 },
      default_language: "none"
    },
    // A token id typed into search matches across every collection. A $text query can only be
    // combined with another clause under $or when that clause is indexed too.
    { key: { tokenId: 1 }, name: "token_id_lookup" }
  ],
  erc721_ownership: [
    { key: { chainId: 1, contractAddress: 1, tokenId: 1 }, name: "uniq_token_owner", unique: true },
    { key: { ownerAddress: 1, contractAddress: 1 }, name: "owner_contract_lookup" },
    // Covers the wallet-inventory sort pattern: filter by owner+chain, return in updatedAt order without
    // a blocking in-memory sort.
    { key: { ownerAddress: 1, chainId: 1, updatedAt: -1, _id: -1 }, name: "owner_chain_sort" }
  ],
  erc1155_balances: [
    {
      key: { chainId: 1, contractAddress: 1, tokenId: 1, ownerAddress: 1 },
      name: "uniq_balance_owner_token",
      unique: true
    },
    { key: { chainId: 1, contractAddress: 1, tokenId: 1, updatedAt: -1 }, name: "token_updated_at_desc" },
    { key: { ownerAddress: 1, contractAddress: 1 }, name: "owner_contract_balance_lookup" },
    // Same sort-covering index for the wallet-inventory pattern on balances.
    { key: { ownerAddress: 1, chainId: 1, updatedAt: -1, _id: -1 }, name: "owner_chain_sort" }
  ],
  metadata_versions: [
    { key: { tokenRef: 1, version: -1 }, name: "token_version_desc", unique: true },
    { key: { payloadHash: 1 }, name: "payload_hash_lookup" }
  ],
  media_assets: [
    { key: { tokenRef: 1, kind: 1 }, name: "token_kind_lookup", unique: true },
    { key: { checksumSha256: 1 }, name: "checksum_lookup", sparse: true }
  ],
  jobs: [
    { key: { queueJobId: 1 }, name: "uniq_queue_job_id", unique: true, sparse: true },
    { key: { status: 1, createdAt: -1 }, name: "status_created_at" },
    { key: { type: 1, status: 1, updatedAt: -1 }, name: "type_status_updated_at" },
    { key: { updatedAt: 1 }, name: "updated_at_ttl", expireAfterSeconds: jobRetentionSeconds }
  ],
  api_clients: [
    { key: { clientId: 1 }, name: "uniq_client_id", unique: true },
    { key: { keyHash: 1 }, name: "uniq_key_hash", unique: true },
    { key: { status: 1, updatedAt: -1 }, name: "status_updated_at" }
  ],
  audit_logs: [
    { key: { clientId: 1, timestamp: -1 }, name: "client_timestamp_desc" },
    { key: { timestamp: -1 }, name: "timestamp_desc", expireAfterSeconds: auditLogRetentionSeconds }
  ],
  worker_heartbeats: [
    { key: { instanceId: 1 }, name: "uniq_instance_id", unique: true },
    { key: { lastSeenAt: -1 }, name: "last_seen_ttl", expireAfterSeconds: workerHeartbeatRetentionSeconds }
  ]
};

const defaultMongoClientOptions: MongoClientOptions = {
  ignoreUndefined: true,
  connectTimeoutMS: 10000,
  serverSelectionTimeoutMS: 5000,
  maxIdleTimeMS: 300000
};

const globalMongoRegistry = globalThis as typeof globalThis & {
  __nftPlatformMongoClients__?: Map<string, MongoClient>;
};

export function getMongoCollectionNames(): MongoCollectionName[] {
  return Object.values(mongoCollectionNames);
}

export function createMongoClient(params: {
  uri: string;
  appName: string;
  options?: MongoClientOptions;
}): MongoClient {
  return new MongoClient(params.uri, {
    appName: params.appName,
    ...defaultMongoClientOptions,
    ...params.options
  });
}

export function getMongoClientSingleton(params: {
  uri: string;
  appName: string;
  options?: MongoClientOptions;
}): MongoClient {
  const registry = (globalMongoRegistry.__nftPlatformMongoClients__ ??= new Map());
  const cacheKey = `${params.appName}:${params.uri}`;
  const existingClient = registry.get(cacheKey);

  if (existingClient) {
    return existingClient;
  }

  const client = createMongoClient(params);
  registry.set(cacheKey, client);
  return client;
}

export async function closeMongoClientSingleton(params: {
  uri: string;
  appName: string;
}): Promise<void> {
  const registry = globalMongoRegistry.__nftPlatformMongoClients__;

  if (!registry) {
    return;
  }

  const cacheKey = `${params.appName}:${params.uri}`;
  const client = registry.get(cacheKey);

  if (!client) {
    return;
  }

  registry.delete(cacheKey);
  await client.close();
}

export async function closeAllMongoClients(): Promise<void> {
  const registry = globalMongoRegistry.__nftPlatformMongoClients__;

  if (!registry) {
    return;
  }

  const clients = [...registry.values()];
  registry.clear();
  await Promise.all(clients.map((client) => client.close()));
}

export function getMongoDatabase(params: {
  uri: string;
  databaseName: string;
  appName: string;
  options?: MongoClientOptions;
}): Db {
  const clientParams: {
    uri: string;
    appName: string;
    options?: MongoClientOptions;
  } = {
    uri: params.uri,
    appName: params.appName
  };

  if (params.options) {
    clientParams.options = params.options;
  }

  return getMongoClientSingleton(clientParams).db(params.databaseName);
}

export function getMongoCollections(database: Db): MongoCollections {
  return {
    collections: database.collection<CollectionDocument>(mongoCollectionNames.collections),
    tokens: database.collection<TokenDocument>(mongoCollectionNames.tokens),
    erc721Ownership: database.collection<Erc721OwnershipDocument>(mongoCollectionNames.erc721Ownership),
    erc1155Balances: database.collection<Erc1155BalanceDocument>(mongoCollectionNames.erc1155Balances),
    metadataVersions: database.collection<MetadataVersionDocument>(mongoCollectionNames.metadataVersions),
    mediaAssets: database.collection<MediaAssetDocument>(mongoCollectionNames.mediaAssets),
    jobs: database.collection<JobDocument>(mongoCollectionNames.jobs),
    apiClients: database.collection<ApiClientDocument>(mongoCollectionNames.apiClients),
    auditLogs: database.collection<AuditLogDocument>(mongoCollectionNames.auditLogs),
    workerHeartbeats: database.collection<WorkerHeartbeatDocument>(mongoCollectionNames.workerHeartbeats)
  };
}

export async function ensureCoreCollections(database: Db): Promise<void> {
  const existingCollections = new Set(
    (await database.listCollections({}, { nameOnly: true }).toArray()).map((collection) => collection.name)
  );

  for (const [collectionName, definition] of Object.entries(collectionDefinitions) as [
    MongoCollectionName,
    CollectionDefinition
  ][]) {
    if (!existingCollections.has(collectionName)) {
      await database.createCollection(collectionName, definition);
      existingCollections.add(collectionName);
      continue;
    }

    await database.command({
      collMod: collectionName,
      validator: definition.validator,
      validationAction: definition.validationAction,
      validationLevel: definition.validationLevel
    });
  }
}

export async function ensureCoreIndexes(database: Db): Promise<void> {
  await Promise.all(
    Object.entries(collectionIndexes).map(async ([collectionName, indexes]) => {
      const collection = database.collection(collectionName);
      const plainIndexes = indexes.filter((index) => index.expireAfterSeconds === undefined);
      const retainedIndexes = indexes.reduce<RetainedIndexModel[]>((retained, index) => {
        const { expireAfterSeconds } = index;

        return expireAfterSeconds === undefined
          ? retained
          : [...retained, { ...index, expireAfterSeconds }];
      }, []);

      if (plainIndexes.length > 0) {
        await collection.createIndexes(plainIndexes);
      }

      for (const index of retainedIndexes) {
        await ensureRetainedIndex({ database, collection, collectionName, index });
      }
    })
  );
}

/**
 * Reconciles a single TTL index.
 *
 * A TTL cannot simply be declared through `createIndexes`: an index that already exists with a
 * different retention (including none at all) makes the request fail with an index-options
 * conflict, and for single-field indexes `{ field: 1 }` and `{ field: -1 }` count as the same
 * index, so the retention cannot be side-stepped by adding a second one under a new name.
 * `collMod` is the operation that changes an existing index in place, and it also converts a
 * non-TTL single-field index into a TTL index.
 */
async function ensureRetainedIndex(params: {
  database: Db;
  collection: Collection;
  collectionName: string;
  index: RetainedIndexModel;
}): Promise<void> {
  const existingIndex = await findExistingIndex(params.collection, params.index.name);

  if (!existingIndex) {
    await params.collection.createIndex(params.index.key, {
      name: params.index.name,
      expireAfterSeconds: params.index.expireAfterSeconds
    });
    return;
  }

  if (existingIndex.expireAfterSeconds === params.index.expireAfterSeconds) {
    return;
  }

  try {
    await params.database.command({
      collMod: params.collectionName,
      index: {
        name: params.index.name,
        expireAfterSeconds: params.index.expireAfterSeconds
      }
    });
  } catch (error) {
    throw new Error(
      `Failed to apply retention to index "${params.index.name}" on "${params.collectionName}". ` +
        "Changing the retention of an existing index uses the collMod command, which requires " +
        "dbAdmin privileges on the database; a readWrite-only user is not sufficient.",
      { cause: error }
    );
  }
}

async function findExistingIndex(
  collection: Collection,
  indexName: string
): Promise<{ expireAfterSeconds?: number } | null> {
  try {
    const existingIndexes = await collection.indexes();
    return existingIndexes.find((index) => index.name === indexName) ?? null;
  } catch {
    // The collection does not exist yet, so neither does the index.
    return null;
  }
}

/**
 * Gives collections written before the materialized counters existed a defined starting value.
 *
 * Without this a pre-existing document reads back as `undefined` for these fields and serves that
 * straight into an API response. `indexedTokenCount` is included because it has the same gap on
 * older documents; it used to be masked by the read path recounting tokens on every request, which
 * the materialized counters removed. The real values arrive the first time the worker refreshes
 * each collection - this only guarantees the shape.
 */
export async function backfillCollectionMaterializedDefaults(database: Db): Promise<number> {
  const collections = getMongoCollections(database).collections;
  const defaults: Array<{ field: string; value: number | null }> = [
    { field: "indexedTokenCount", value: 0 },
    { field: "holderCount", value: 0 },
    { field: "previewTokenId", value: null }
  ];

  const results = await Promise.all(
    defaults.map((entry) =>
      collections.updateMany({ [entry.field]: { $exists: false } }, { $set: { [entry.field]: entry.value } })
    )
  );

  return results.reduce((total, result) => total + result.modifiedCount, 0);
}

export async function initializePlatformDatabase(params: {
  database: Db;
  bootstrapApiClient?: BootstrapApiClientSeed;
}): Promise<void> {
  await ensureCoreCollections(params.database);
  await ensureCoreIndexes(params.database);
  await backfillCollectionMaterializedDefaults(params.database);

  if (params.bootstrapApiClient) {
    await ensureBootstrapApiClient(params.database, params.bootstrapApiClient);
  }
}

export async function listCollections(params: {
  database: Db;
  limit?: number;
  chainId?: number;
  contractAddress?: string;
  queryText?: string;
  cursor?: {
    updatedAt: Date;
    id: ObjectId;
  };
}): Promise<CollectionDocument[]> {
  const query: Filter<CollectionDocument> = {};

  if (params.chainId !== undefined) {
    query.chainId = params.chainId;
  }

  if (params.contractAddress) {
    query.contractAddress = normalizeContractAddress(params.contractAddress);
  }

  const searchQuery = buildCollectionSearchQuery(params.queryText);

  if (searchQuery) {
    query.$or = searchQuery;
  }

  const cursorQuery: Filter<CollectionDocument> | null = params.cursor
    ? {
        $or: [
          {
            updatedAt: {
              $lt: params.cursor.updatedAt
            }
          },
          {
            updatedAt: params.cursor.updatedAt,
            _id: {
              $lt: params.cursor.id
            }
          }
        ]
      }
    : null;

  const finalQuery = cursorQuery
    ? Object.keys(query).length > 0
      ? ({
          $and: [query, cursorQuery]
        } satisfies Filter<CollectionDocument>)
      : cursorQuery
    : query;

  return getMongoCollections(params.database)
    .collections.find(finalQuery)
    .sort({ updatedAt: -1, _id: -1 })
    .limit(params.limit ?? 100)
    .toArray();
}

export async function listCollectionsForAutoIndexing(params: {
  database: Db;
  collectionAllowlist?: Array<{
    chainId: number;
    contractAddress: string;
  }>;
  limit?: number;
}): Promise<CollectionDocument[]> {
  const query: Filter<CollectionDocument> = {
    syncStatus: "active",
    deployBlock: {
      $ne: null
    }
  };

  if (params.collectionAllowlist && params.collectionAllowlist.length > 0) {
    query.$or = params.collectionAllowlist.map((identity) => ({
      chainId: identity.chainId,
      contractAddress: normalizeContractAddress(identity.contractAddress)
    }));
  }

  return getMongoCollections(params.database)
    .collections.find(query)
    .sort({ lastSyncAt: 1, updatedAt: 1, _id: 1 })
    .limit(params.limit ?? 25)
    .toArray();
}

function buildCollectionSearchQuery(queryText: string | undefined): Filter<CollectionDocument>["$or"] | null {
  if (!queryText?.trim()) {
    return null;
  }

  const normalized = queryText.trim();
  const escaped = escapeRegExp(normalized);
  const containsPattern = new RegExp(escaped, "i");
  const normalizedAddress = /^0x[a-fA-F0-9]{40}$/.test(normalized)
    ? normalizeContractAddress(normalized)
    : null;
  const clauses: Filter<CollectionDocument>[] = [
    { name: containsPattern },
    { symbol: containsPattern },
    { contractAddress: containsPattern }
  ];

  if (normalizedAddress) {
    clauses.push({ contractAddress: normalizedAddress });
  }

  return clauses;
}

export async function findCollectionByIdentity(params: {
  database: Db;
  chainId: number;
  contractAddress: string;
}): Promise<CollectionDocument | null> {
  return getMongoCollections(params.database).collections.findOne({
    chainId: params.chainId,
    contractAddress: normalizeContractAddress(params.contractAddress)
  });
}

export async function findLatestTokenForCollection(params: {
  database: Db;
  chainId: number;
  contractAddress: string;
}): Promise<TokenDocument | null> {
  return getMongoCollections(params.database).tokens.findOne(
    {
      chainId: params.chainId,
      contractAddress: normalizeContractAddress(params.contractAddress)
    },
    {
      sort: { updatedAt: -1 }
    }
  );
}

export async function findRecentTokensForCollections(params: {
  database: Db;
  collections: Array<{ chainId: number; contractAddress: string }>;
  limitPerCollection?: number;
}): Promise<TokenDocument[]> {
  if (params.collections.length === 0) {
    return [];
  }

  const limitPerCollection = params.limitPerCollection ?? 6;
  const identities = dedupeCollectionIdentities(params.collections);
  const [firstIdentity, ...remainingIdentities] = identities;

  if (!firstIdentity) {
    return [];
  }

  // One bounded branch per collection instead of grouping every token of every collection into a
  // single array and slicing afterwards. Each branch is served by the `collection_updated_at`
  // index, so a collection with many tokens no longer pushes the whole set through the
  // aggregation memory limit.
  const buildCollectionBranch = (identity: { chainId: number; contractAddress: string }) => [
    { $match: identity },
    { $sort: { updatedAt: -1, _id: -1 } },
    { $limit: limitPerCollection }
  ];

  return getMongoCollections(params.database).tokens.aggregate<TokenDocument>([
    ...buildCollectionBranch(firstIdentity),
    ...remainingIdentities.map((identity) => ({
      $unionWith: {
        coll: mongoCollectionNames.tokens,
        pipeline: buildCollectionBranch(identity)
      }
    }))
  ]).toArray();
}

function dedupeCollectionIdentities(
  collections: Array<{ chainId: number; contractAddress: string }>
): Array<{ chainId: number; contractAddress: string }> {
  return [
    ...new Map(
      collections.map((collection) => {
        const identity = {
          chainId: collection.chainId,
          contractAddress: normalizeContractAddress(collection.contractAddress)
        };

        return [`${identity.chainId}:${identity.contractAddress}`, identity] as const;
      })
    ).values()
  ];
}

export async function findTokensByIdentities(params: {
  database: Db;
  identities: Array<{ chainId: number; contractAddress: string; tokenId: string }>;
}): Promise<TokenDocument[]> {
  if (params.identities.length === 0) {
    return [];
  }

  const identities = params.identities.map((identity) => ({
    chainId: identity.chainId,
    contractAddress: normalizeContractAddress(identity.contractAddress),
    tokenId: identity.tokenId
  }));

  return getMongoCollections(params.database).tokens.find({
    $or: identities
  }).toArray();
}

/**
 * `holderCount` and `previewTokenId` are deliberately not part of the input: they are derived
 * state owned by `refreshCollectionMaterializedStats`, and letting a general collection upsert
 * carry them would mean every caller has to recompute them just to write an unrelated field.
 */
export async function findTokensByIds(params: {
  database: Db;
  tokenIds: ObjectId[];
}): Promise<TokenDocument[]> {
  if (params.tokenIds.length === 0) {
    return [];
  }

  return getMongoCollections(params.database)
    .tokens.find({ _id: { $in: params.tokenIds } })
    .toArray();
}

/**
 * Every collection write goes through here, which makes it the one place where a disabled
 * collection can be protected from being silently switched back on. Refresh and reindex both write
 * `syncStatus: "active"` unconditionally, so without this guard an operator's shutdown would be
 * undone by the next refresh - and refreshes are also triggered internally by the metadata sweep
 * and by read-path revalidation, not just by an explicit API call.
 *
 * The status filter sits in the upsert itself rather than in a preceding read so that a shutdown
 * landing between read and write cannot slip through. A disabled document fails the filter, the
 * upsert then attempts an insert, and the unique index on (chainId, contractAddress) turns that
 * into a duplicate key error - which is the signal to write everything except the status.
 */
export async function upsertCollection(
  database: Db,
  document: Omit<CollectionDocument, "_id" | "holderCount" | "previewTokenId">
): Promise<void> {
  const { createdAt, ...updatableFields } = document;
  const { syncStatus, ...fieldsWithoutSyncStatus } = updatableFields;
  const contractAddress = normalizeContractAddress(document.contractAddress);
  const identity = {
    chainId: document.chainId,
    contractAddress
  };

  try {
    await getMongoCollections(database).collections.updateOne(
      {
        ...identity,
        syncStatus: { $ne: "disabled" }
      },
      {
        $set: {
          ...updatableFields,
          contractAddress,
          updatedAt: document.updatedAt
        },
        $setOnInsert: {
          createdAt,
          holderCount: 0,
          previewTokenId: null
        }
      },
      { upsert: true }
    );
  } catch (error) {
    if (!isDuplicateKeyError(error)) {
      throw error;
    }

    await getMongoCollections(database).collections.updateOne(identity, {
      $set: {
        ...fieldsWithoutSyncStatus,
        contractAddress,
        updatedAt: document.updatedAt
      }
    });
  }
}

/**
 * Sets the lifecycle status of a single collection and returns the stored document, so the caller
 * can report the transition it actually caused rather than the one it asked for.
 */
export async function setCollectionSyncStatus(params: {
  database: Db;
  chainId: number;
  contractAddress: string;
  syncStatus: SyncStatus;
  updatedAt: Date;
}): Promise<CollectionDocument | null> {
  return getMongoCollections(params.database).collections.findOneAndUpdate(
    {
      chainId: params.chainId,
      contractAddress: normalizeContractAddress(params.contractAddress)
    },
    {
      $set: {
        syncStatus: params.syncStatus,
        updatedAt: params.updatedAt
      }
    },
    { returnDocument: "after" }
  );
}

/**
 * The collections collection carries a single unique index, on (chainId, contractAddress), so a
 * duplicate key error here can only mean that the identity already exists.
 */
function isDuplicateKeyError(error: unknown): boolean {
  return typeof error === "object" && error !== null && "code" in error && error.code === 11000;
}

export async function findTokenByIdentity(params: {
  database: Db;
  chainId: number;
  contractAddress: string;
  tokenId: string;
}): Promise<TokenDocument | null> {
  return getMongoCollections(params.database).tokens.findOne({
    chainId: params.chainId,
    contractAddress: normalizeContractAddress(params.contractAddress),
    tokenId: params.tokenId
  });
}

export async function listTokens(params: {
  database: Db;
  limit?: number;
  chainId?: number;
  contractAddress?: string;
  metadataStatus?: MetadataStatus;
  mediaStatus?: MediaStatus;
  traitType?: string;
  traitValue?: string | number | boolean;
  queryText?: string;
  cursor?: {
    updatedAt: Date;
    id: ObjectId;
  };
}): Promise<TokenDocument[]> {
  const query = buildTokenFilterQuery(params);

  const cursorQuery: Filter<TokenDocument> | null = params.cursor
    ? {
        $or: [
          {
            updatedAt: {
              $lt: params.cursor.updatedAt
            }
          },
          {
            updatedAt: params.cursor.updatedAt,
            _id: {
              $lt: params.cursor.id
            }
          }
        ]
      }
    : null;

  const finalQuery = cursorQuery
    ? Object.keys(query).length > 0
      ? ({
          $and: [query, cursorQuery]
        } satisfies Filter<TokenDocument>)
      : cursorQuery
    : query;

  return getMongoCollections(params.database)
    .tokens.find(finalQuery)
    .sort({ updatedAt: -1, _id: -1 })
    .limit(params.limit ?? 100)
    .toArray();
}

export type TokenPage = {
  items: TokenDocument[];
  total: number;
  page: number;
  pageSize: number;
  pageCount: number;
};

/**
 * One page of tokens, newest first, with the total so the UI can render page numbers.
 *
 * Uses skip rather than the cursor that listTokens takes: a cursor cannot express
 * "jump to page 7", and an operator browsing the archive wants to. Skip degrades on
 * very large offsets, which is acceptable for a tool where the operator walks pages
 * rather than deep-linking into the tail.
 */
export async function listTokenPage(params: {
  database: Db;
  page: number;
  pageSize: number;
  chainId?: number;
  contractAddress?: string;
  excludeUnfetchableMetadata?: boolean;
}): Promise<TokenPage> {
  const pageSize = Math.max(1, Math.trunc(params.pageSize));
  const baseQuery = buildTokenFilterQuery({
    ...(params.chainId !== undefined ? { chainId: params.chainId } : {}),
    ...(params.contractAddress ? { contractAddress: params.contractAddress } : {})
  });
  // Everything whose metadata is not usable, not only what is beyond repair. The
  // archive answers "is this worth looking at", which a token throttled behind a 429
  // currently is not, even though a later refresh may well fix it. "stale" is left
  // visible on purpose: that metadata did load once, so the card still shows a token.
  const query: Filter<TokenDocument> = params.excludeUnfetchableMetadata
    ? { ...baseQuery, $nor: [missingMetadataStatusFilter] }
    : baseQuery;
  const collection = getMongoCollections(params.database).tokens;
  const total = await collection.countDocuments(query);
  const pageCount = Math.max(1, Math.ceil(total / pageSize));
  // Clamp rather than return an empty page, so a stale or hand-edited page number
  // still shows something instead of a blank grid.
  const page = Math.min(Math.max(1, Math.trunc(params.page)), pageCount);

  const items = total === 0
    ? []
    : await collection
        .find(query)
        .sort({ updatedAt: -1, _id: -1 })
        .skip((page - 1) * pageSize)
        .limit(pageSize)
        .toArray();

  return { items, total, page, pageSize, pageCount };
}

/**
 * Recomputes the derived collection counters and stores them on the collection document.
 *
 * This is worker-side work on purpose. Computing it per request meant grouping every ownership row
 * and sorting every token of the collection on each read; doing it once per refresh trades a small
 * amount of staleness for a read that is a single indexed lookup.
 */
export async function refreshCollectionMaterializedStats(params: {
  database: Db;
  chainId: number;
  contractAddress: string;
  standard: NftStandard;
  updatedAt: Date;
  previewCandidateScanLimit?: number;
}): Promise<{ indexedTokenCount: number; holderCount: number; previewTokenId: ObjectId | null }> {
  const contractAddress = normalizeContractAddress(params.contractAddress);
  const identity = { chainId: params.chainId, contractAddress };

  const [indexedTokenCount, holderCount, previewTokenId] = await Promise.all([
    getMongoCollections(params.database).tokens.countDocuments(identity),
    countDistinctHolders({ database: params.database, identity, standard: params.standard }),
    resolvePreviewTokenId({
      database: params.database,
      identity,
      scanLimit: params.previewCandidateScanLimit ?? 100
    })
  ]);

  await getMongoCollections(params.database).collections.updateOne(identity, {
    $set: {
      indexedTokenCount,
      holderCount,
      previewTokenId,
      updatedAt: params.updatedAt
    }
  });

  return { indexedTokenCount, holderCount, previewTokenId };
}

/**
 * Counts distinct owners inside MongoDB rather than shipping one document per holder to the
 * application. Ownership lives in a different collection per standard, so only the one matching
 * the collection's standard is consulted.
 */
async function countDistinctHolders(params: {
  database: Db;
  identity: { chainId: number; contractAddress: string };
  standard: NftStandard;
}): Promise<number> {
  const collections = getMongoCollections(params.database);
  const ownershipCollection =
    params.standard === "erc1155" ? collections.erc1155Balances : collections.erc721Ownership;

  const [result] = await ownershipCollection
    .aggregate<{ holders: number }>([
      { $match: params.identity },
      { $group: { _id: "$ownerAddress" } },
      { $count: "holders" }
    ])
    .toArray();

  return result?.holders ?? 0;
}

/**
 * Picks the token that best represents the collection: one with an image, else an animation, else
 * audio, preferring tokens whose media is already usable.
 *
 * The candidate set is capped at the most recently updated tokens instead of ranking the entire
 * collection, because the ranking keys off field nullability and cannot be served by an index. A
 * collection whose only illustrated tokens are older than the cap keeps whatever preview it had.
 */
async function resolvePreviewTokenId(params: {
  database: Db;
  identity: { chainId: number; contractAddress: string };
  scanLimit: number;
}): Promise<ObjectId | null> {
  const candidates = await getMongoCollections(params.database)
    .tokens.find(params.identity, {
      projection: {
        _id: 1,
        imageAssetId: 1,
        imageOriginalUrl: 1,
        animationAssetId: 1,
        animationOriginalUrl: 1,
        audioAssetId: 1,
        audioOriginalUrl: 1,
        mediaStatus: 1
      }
    })
    .sort({ updatedAt: -1, _id: -1 })
    .limit(params.scanLimit)
    .toArray();

  const ranked = candidates
    .map((candidate) => ({
      id: candidate._id,
      mediaRank: resolvePreviewMediaRank(candidate),
      stateRank: resolvePreviewStateRank(candidate.mediaStatus)
    }))
    .filter((candidate) => candidate.mediaRank < 3)
    .sort((left, right) => left.mediaRank - right.mediaRank || left.stateRank - right.stateRank);

  return ranked[0]?.id ?? null;
}

function resolvePreviewMediaRank(
  token: Pick<
    TokenDocument,
    | "imageAssetId"
    | "imageOriginalUrl"
    | "animationAssetId"
    | "animationOriginalUrl"
    | "audioAssetId"
    | "audioOriginalUrl"
  >
): number {
  if (token.imageAssetId || token.imageOriginalUrl) {
    return 0;
  }

  if (token.animationAssetId || token.animationOriginalUrl) {
    return 1;
  }

  if (token.audioAssetId || token.audioOriginalUrl) {
    return 2;
  }

  return 3;
}

function resolvePreviewStateRank(mediaStatus: MediaStatus): number {
  if (mediaStatus === "ready" || mediaStatus === "partial") {
    return 0;
  }

  if (mediaStatus === "processing") {
    return 1;
  }

  return mediaStatus === "pending" ? 2 : 3;
}

export type StaleTokenCandidate = Pick<
  TokenDocument,
  "chainId" | "contractAddress" | "tokenId" | "metadataStatus" | "lastMetadataFetchAt"
>;

export type StaleCollectionCandidate = Pick<
  CollectionDocument,
  "chainId" | "contractAddress" | "standard" | "lastCollectionMetadataFetchAt"
>;

/**
 * Returns the tokens whose materialized metadata is oldest, so that a sweep can refresh them in
 * bounded batches. Tokens that have never been fetched sort first, because a null
 * `lastMetadataFetchAt` orders ahead of any date in an ascending index scan.
 *
 * Tokens in `failed` state get their own, typically longer, retry window: without that they would
 * monopolise every batch, since a permanently broken metadata URI never updates its fetch
 * timestamp past the point where it stops looking stale.
 */
export async function listStaleTokensForRefresh(params: {
  database: Db;
  staleBefore: Date;
  failureRetryBefore: Date;
  limit: number;
  excludedCollections?: CollectionIdentity[];
}): Promise<StaleTokenCandidate[]> {
  const query: Filter<TokenDocument> = {
    $or: [
      buildStaleClause({ metadataStatus: { $ne: "failed" } }, "lastMetadataFetchAt", params.staleBefore),
      buildStaleClause({ metadataStatus: "failed" }, "lastMetadataFetchAt", params.failureRetryBefore)
    ],
    ...buildCollectionExclusionClause(params.excludedCollections)
  };

  return getMongoCollections(params.database)
    .tokens.find<StaleTokenCandidate>(query, {
      projection: {
        _id: 0,
        chainId: 1,
        contractAddress: 1,
        tokenId: 1,
        metadataStatus: 1,
        lastMetadataFetchAt: 1
      }
    })
    .sort({ lastMetadataFetchAt: 1, _id: 1 })
    .limit(params.limit)
    .toArray();
}

export async function listStaleCollectionsForRefresh(params: {
  database: Db;
  staleBefore: Date;
  limit: number;
  excludedCollections?: CollectionIdentity[];
}): Promise<StaleCollectionCandidate[]> {
  const query = {
    ...buildStaleClause({}, "lastCollectionMetadataFetchAt", params.staleBefore),
    ...buildCollectionExclusionClause(params.excludedCollections)
  } as Filter<CollectionDocument>;

  return getMongoCollections(params.database)
    .collections.find<StaleCollectionCandidate>(query, {
      projection: {
        _id: 0,
        chainId: 1,
        contractAddress: 1,
        standard: 1,
        lastCollectionMetadataFetchAt: 1
      }
    })
    .sort({ lastCollectionMetadataFetchAt: 1, _id: 1 })
    .limit(params.limit)
    .toArray();
}

/**
 * The staleness sweep would otherwise keep refreshing metadata and media for collections an
 * operator has switched off. Those documents never age out, so without an exclusion they sit at the
 * front of the oldest-first sweep order forever and consume the whole batch.
 */
export async function listDisabledCollectionIdentities(params: {
  database: Db;
}): Promise<CollectionIdentity[]> {
  const disabledCollections = await getMongoCollections(params.database)
    .collections.find(
      { syncStatus: "disabled" },
      { projection: { _id: 0, chainId: 1, contractAddress: 1 } }
    )
    .toArray();

  return disabledCollections.map((collection) => ({
    chainId: collection.chainId,
    contractAddress: collection.contractAddress
  }));
}

function buildCollectionExclusionClause(
  excludedCollections: CollectionIdentity[] | undefined
): Record<string, unknown> {
  if (!excludedCollections || excludedCollections.length === 0) {
    return {};
  }

  return {
    $nor: excludedCollections.map((identity) => ({
      chainId: identity.chainId,
      contractAddress: normalizeContractAddress(identity.contractAddress)
    }))
  };
}

/**
 * A date comparison never matches a null, so "never fetched" has to be spelled out next to
 * "fetched too long ago" rather than relying on `$lt` alone.
 */
function buildStaleClause(
  statusFilter: Record<string, unknown>,
  fetchedAtField: string,
  before: Date
): Record<string, unknown> {
  return {
    $and: [
      statusFilter,
      {
        $or: [{ [fetchedAtField]: null }, { [fetchedAtField]: { $lt: before } }]
      }
    ]
  };
}

export async function listErc1155Balances(params: {
  database: Db;
  chainId: number;
  contractAddress: string;
  tokenId: string;
  ownerAddress?: string;
  limit?: number;
  cursor?: {
    updatedAt: Date;
    id: ObjectId;
  };
}): Promise<Erc1155BalanceDocument[]> {
  const query: Filter<Erc1155BalanceDocument> = {
    chainId: params.chainId,
    contractAddress: normalizeContractAddress(params.contractAddress),
    tokenId: params.tokenId,
    balance: { $ne: "0" }
  };

  if (params.ownerAddress) {
    query.ownerAddress = normalizeWalletAddress(params.ownerAddress);
  }

  const cursorQuery: Filter<Erc1155BalanceDocument> | null = params.cursor
    ? {
        $or: [
          {
            updatedAt: {
              $lt: params.cursor.updatedAt
            }
          },
          {
            updatedAt: params.cursor.updatedAt,
            _id: {
              $lt: params.cursor.id
            }
          }
        ]
      }
    : null;

  const finalQuery = cursorQuery
    ? ({
        $and: [query, cursorQuery]
      } satisfies Filter<Erc1155BalanceDocument>)
    : query;

  return getMongoCollections(params.database)
    .erc1155Balances.find(finalQuery)
    .sort({ updatedAt: -1, _id: -1 })
    .limit(params.limit ?? 100)
    .toArray();
}

export async function findAllErc1155BalancesForToken(params: {
  database: Db;
  chainId: number;
  contractAddress: string;
  tokenId: string;
}): Promise<Erc1155BalanceDocument[]> {
  return getMongoCollections(params.database)
    .erc1155Balances.find({
      chainId: params.chainId,
      contractAddress: normalizeContractAddress(params.contractAddress),
      tokenId: params.tokenId,
      balance: { $ne: "0" }
    })
    .toArray();
}

export async function listErc1155BalancesByOwner(params: {
  database: Db;
  chainId: number;
  ownerAddress: string;
  contractAddress?: string;
  metadataStatus?: MetadataStatus;
  mediaStatus?: MediaStatus;
  traitType?: string;
  traitValue?: string | number | boolean;
  queryText?: string;
  limit?: number;
  cursor?: {
    updatedAt: Date;
    id: ObjectId;
  };
}): Promise<Erc1155BalanceDocument[]> {
  const query: Filter<Erc1155BalanceDocument> = {
    chainId: params.chainId,
    ownerAddress: normalizeWalletAddress(params.ownerAddress),
    balance: { $ne: "0" }
  };

  if (params.contractAddress) {
    query.contractAddress = normalizeContractAddress(params.contractAddress);
  }

  const tokenFilterParams: {
    metadataStatus?: MetadataStatus;
    mediaStatus?: MediaStatus;
    traitType?: string;
    traitValue?: string | number | boolean;
    queryText?: string;
  } = {};

  if (params.metadataStatus) {
    tokenFilterParams.metadataStatus = params.metadataStatus;
  }

  if (params.mediaStatus) {
    tokenFilterParams.mediaStatus = params.mediaStatus;
  }

  if (params.traitType) {
    tokenFilterParams.traitType = params.traitType;
  }

  if (params.traitValue !== undefined) {
    tokenFilterParams.traitValue = params.traitValue;
  }

  if (params.queryText) {
    tokenFilterParams.queryText = params.queryText;
  }

  const tokenQuery = buildTokenFilterQuery(tokenFilterParams, { search: "scan" });
  const requiresTokenMatch = Object.keys(tokenQuery).length > 0;

  const cursorQuery: Filter<Erc1155BalanceDocument> | null = params.cursor
    ? {
        $or: [
          {
            updatedAt: {
              $lt: params.cursor.updatedAt
            }
          },
          {
            updatedAt: params.cursor.updatedAt,
            _id: {
              $lt: params.cursor.id
            }
          }
        ]
      }
    : null;

  const finalQuery = cursorQuery
    ? ({
        $and: [query, cursorQuery]
      } satisfies Filter<Erc1155BalanceDocument>)
    : query;

  if (!requiresTokenMatch) {
    return getMongoCollections(params.database)
      .erc1155Balances.find(finalQuery)
      .sort({ updatedAt: -1, _id: -1 })
      .limit(params.limit ?? 100)
      .toArray();
  }

  const lookupPipeline: Array<Record<string, unknown>> = [
    {
      $match: {
        $expr: {
          $and: [
            { $eq: ["$chainId", "$$chainId"] },
            { $eq: ["$contractAddress", "$$contractAddress"] },
            { $eq: ["$tokenId", "$$tokenId"] }
          ]
        }
      }
    }
  ];

  if (Object.keys(tokenQuery).length > 0) {
    lookupPipeline.push({
      $match: tokenQuery as unknown as Record<string, unknown>
    });
  }

  // Same guard as the ERC-721 variant: bound the candidate set before the per-document $lookup.
  const preLimit = Math.min((params.limit ?? 100) * 10, 5000);

  return getMongoCollections(params.database).erc1155Balances.aggregate<Erc1155BalanceDocument>([
    {
      $match: finalQuery
    },
    {
      $sort: {
        updatedAt: -1,
        _id: -1
      }
    },
    {
      $limit: preLimit
    },
    {
      $lookup: {
        from: mongoCollectionNames.tokens,
        let: {
          chainId: "$chainId",
          contractAddress: "$contractAddress",
          tokenId: "$tokenId"
        },
        pipeline: lookupPipeline,
        as: "matchingTokens"
      }
    },
    {
      $match: {
        matchingTokens: {
          $ne: []
        }
      }
    },
    {
      $project: {
        matchingTokens: 0
      }
    },
    {
      $limit: params.limit ?? 100
    }
  ]).toArray();
}

export async function listErc721OwnershipByOwner(params: {
  database: Db;
  chainId: number;
  ownerAddress: string;
  contractAddress?: string;
  metadataStatus?: MetadataStatus;
  mediaStatus?: MediaStatus;
  traitType?: string;
  traitValue?: string | number | boolean;
  queryText?: string;
  limit?: number;
  cursor?: {
    updatedAt: Date;
    id: ObjectId;
  };
}): Promise<Erc721OwnershipDocument[]> {
  const query: Filter<Erc721OwnershipDocument> = {
    chainId: params.chainId,
    ownerAddress: normalizeWalletAddress(params.ownerAddress)
  };

  if (params.contractAddress) {
    query.contractAddress = normalizeContractAddress(params.contractAddress);
  }

  const tokenFilterParams: {
    metadataStatus?: MetadataStatus;
    mediaStatus?: MediaStatus;
    traitType?: string;
    traitValue?: string | number | boolean;
    queryText?: string;
  } = {};

  if (params.metadataStatus) {
    tokenFilterParams.metadataStatus = params.metadataStatus;
  }

  if (params.mediaStatus) {
    tokenFilterParams.mediaStatus = params.mediaStatus;
  }

  if (params.traitType) {
    tokenFilterParams.traitType = params.traitType;
  }

  if (params.traitValue !== undefined) {
    tokenFilterParams.traitValue = params.traitValue;
  }

  if (params.queryText) {
    tokenFilterParams.queryText = params.queryText;
  }

  const tokenQuery = buildTokenFilterQuery(tokenFilterParams, { search: "scan" });
  const requiresTokenMatch = Object.keys(tokenQuery).length > 0;

  const cursorQuery: Filter<Erc721OwnershipDocument> | null = params.cursor
    ? {
        $or: [
          {
            updatedAt: {
              $lt: params.cursor.updatedAt
            }
          },
          {
            updatedAt: params.cursor.updatedAt,
            _id: {
              $lt: params.cursor.id
            }
          }
        ]
      }
    : null;

  const finalQuery = cursorQuery
    ? ({
        $and: [query, cursorQuery]
      } satisfies Filter<Erc721OwnershipDocument>)
    : query;

  if (!requiresTokenMatch) {
    return getMongoCollections(params.database)
      .erc721Ownership.find(finalQuery)
      .sort({ updatedAt: -1, _id: -1 })
      .limit(params.limit ?? 100)
      .toArray();
  }

  const lookupPipeline: Array<Record<string, unknown>> = [
    {
      $match: {
        $expr: {
          $and: [
            { $eq: ["$chainId", "$$chainId"] },
            { $eq: ["$contractAddress", "$$contractAddress"] },
            { $eq: ["$tokenId", "$$tokenId"] }
          ]
        }
      }
    }
  ];

  if (Object.keys(tokenQuery).length > 0) {
    lookupPipeline.push({
      $match: tokenQuery as unknown as Record<string, unknown>
    });
  }

  // Bound the number of ownership records examined before the per-document $lookup to prevent
  // unbounded scans on large wallets when token filters are active.  Heavily selective filters
  // (e.g. a rare trait on a huge wallet) may return underfull pages as a trade-off.
  const preLimit = Math.min((params.limit ?? 100) * 10, 5000);

  return getMongoCollections(params.database).erc721Ownership.aggregate<Erc721OwnershipDocument>([
    {
      $match: finalQuery
    },
    {
      $sort: {
        updatedAt: -1,
        _id: -1
      }
    },
    {
      $limit: preLimit
    },
    {
      $lookup: {
        from: mongoCollectionNames.tokens,
        let: {
          chainId: "$chainId",
          contractAddress: "$contractAddress",
          tokenId: "$tokenId"
        },
        pipeline: lookupPipeline,
        as: "matchingTokens"
      }
    },
    {
      $match: {
        matchingTokens: {
          $ne: []
        }
      }
    },
    {
      $project: {
        matchingTokens: 0
      }
    },
    {
      $limit: params.limit ?? 100
    }
  ]).toArray();
}

export async function listErc721OwnedTokenIdsForCollection(params: {
  database: Db;
  chainId: number;
  contractAddress: string;
}): Promise<string[]> {
  return getMongoCollections(params.database).erc721Ownership.distinct("tokenId", {
    chainId: params.chainId,
    contractAddress: normalizeContractAddress(params.contractAddress)
  });
}

function buildTokenFilterQuery(params: {
  chainId?: number;
  contractAddress?: string;
  metadataStatus?: MetadataStatus;
  mediaStatus?: MediaStatus;
  traitType?: string;
  traitValue?: string | number | boolean;
  queryText?: string;
}, options: { search: "text" | "scan" } = { search: "text" }): Filter<TokenDocument> {
  const query: Filter<TokenDocument> = {};

  if (params.chainId !== undefined) {
    query.chainId = params.chainId;
  }

  if (params.contractAddress) {
    query.contractAddress = normalizeContractAddress(params.contractAddress);
  }

  // A $text query must be the first stage of whatever runs it, which the owner inventory's
  // per-document $lookup is not. That path is bounded by the owner's holdings, so it keeps the
  // regex scan; every other token query uses the text index.
  const scanClauses = options.search === "scan" ? buildTokenScanSearchClauses(params.queryText) : null;
  const searchFilter = options.search === "scan"
    ? scanClauses ? ({ $or: scanClauses } satisfies Filter<TokenDocument>) : null
    : buildTokenSearchFilter(params.queryText);

  if (searchFilter) {
    // Under $and rather than merged in: an address search names contractAddress too, and must not
    // overwrite an explicit contractAddress filter.
    query.$and = [searchFilter];
  }

  if (params.metadataStatus) {
    query.metadataStatus = params.metadataStatus;
  }

  if (params.mediaStatus) {
    query.mediaStatus = params.mediaStatus;
  }

  if (params.traitType && params.traitValue !== undefined) {
    query.attributes = {
      $elemMatch: {
        trait_type: params.traitType,
        value: params.traitValue
      }
    };
  } else if (params.traitType) {
    query["attributes.trait_type"] = params.traitType;
  } else if (params.traitValue !== undefined) {
    query["attributes.value"] = params.traitValue;
  }

  return query;
}

/**
 * The search clause for a token query, or null for an empty query.
 *
 * - A contract address matches that contract exactly.
 * - A decimal number matches that token id in any collection, or the number as a word in the text.
 * - Anything else is a phrase search on the `token_text_search` index: every word must appear, in
 *   order, in the name, the description, a trait type or a string trait value.
 */
export function buildTokenSearchFilter(queryText: string | undefined): Filter<TokenDocument> | null {
  const normalized = queryText?.trim().replace(/\s+/g, " ") ?? "";

  if (!normalized) {
    return null;
  }

  if (/^0x[a-fA-F0-9]{40}$/.test(normalized)) {
    return { contractAddress: normalizeContractAddress(normalized) };
  }

  // Quotes would end the phrase early and a leading "-" would negate a term, so neither may reach
  // $search as an operator.
  const phrase = normalized
    .replace(/["\\]/g, " ")
    .replace(/(^|\s)-+/g, "$1")
    .replace(/\s+/g, " ")
    .trim();
  const textClause: Filter<TokenDocument> | null = phrase
    ? { $text: { $search: `"${phrase}"` } }
    : null;

  if (/^\d+$/.test(normalized)) {
    return textClause ? { $or: [{ tokenId: normalized }, textClause] } : { tokenId: normalized };
  }

  return textClause;
}

/** The pre-text-index search, kept for owner inventory queries; see buildTokenFilterQuery. */
function buildTokenScanSearchClauses(queryText: string | undefined): Filter<TokenDocument>["$or"] | null {
  if (!queryText?.trim()) {
    return null;
  }

  const normalized = queryText.trim();
  const escaped = escapeRegExp(normalized);
  const containsPattern = new RegExp(escaped, "i");
  const tokenIdPattern = new RegExp(`^${escaped}$`, "i");
  const normalizedAddress = /^0x[a-fA-F0-9]{40}$/.test(normalized)
    ? normalizeContractAddress(normalized)
    : null;

  const clauses: Filter<TokenDocument>[] = [
    { name: containsPattern },
    { description: containsPattern },
    { tokenId: tokenIdPattern },
    {
      attributes: {
        $elemMatch: {
          $or: [
            { trait_type: containsPattern },
            { value: typeof normalized === "string" ? normalized : containsPattern }
          ]
        }
      }
    }
  ];

  if (normalizedAddress) {
    clauses.push({ contractAddress: normalizedAddress });
  }

  return clauses;
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

export async function findMediaAssetsByIds(params: {
  database: Db;
  assetIds: ObjectId[];
}): Promise<MediaAssetDocument[]> {
  if (params.assetIds.length === 0) {
    return [];
  }

  const uniqueAssetIds = [...new Map(params.assetIds.map((assetId) => [assetId.toHexString(), assetId])).values()];

  return getMongoCollections(params.database).mediaAssets.find({
    _id: { $in: uniqueAssetIds }
  }).toArray();
}

export type TokenMediaMirrorIdentity = {
  chainId: number;
  contractAddress: string;
  tokenId: string;
};

/**
 * Tokens that carry at least one media source but have no media asset mirrored into
 * the given public base URL. Covers both halves of a store migration in one
 * predicate: assets still pointing at a previous host, and tokens that were never
 * mirrored at all. Because the predicate shrinks as work completes, the same query
 * backs both the counter and the batches, and repeated runs converge instead of
 * redoing finished work.
 */
export async function countTokensPendingMediaMirror(params: {
  database: Db;
  currentPublicBaseUrl: string;
}): Promise<number> {
  const [result] = await getMongoCollections(params.database)
    .tokens.aggregate<{ total: number }>([
      ...buildPendingMediaMirrorStages(params.currentPublicBaseUrl),
      { $count: "total" }
    ])
    .toArray();

  return result?.total ?? 0;
}

/**
 * Tokens whose metadata never came through. A media URL only exists once metadata has
 * been read, so these cannot be repaired by a media refresh -- they need the metadata
 * step first, after which the worker queues the media follow-up itself.
 *
 * "stale" is deliberately excluded: that metadata did load once and merely aged out,
 * which is the sweep's job rather than a repair action.
 */
const missingMetadataStatusFilter: Filter<TokenDocument> = {
  metadataStatus: { $in: ["pending", "failed"] }
};

/**
 * A contract that returns no tokenURI leaves resolveMetadata with nothing to fetch.
 * That is not an error, so the job succeeds, no metadataError is recorded, and the
 * token keeps its "pending" status forever. Counting those as repairable made the
 * counter stick at a number no amount of refreshing could move, so the repair list
 * requires a URI to actually exist.
 */
const hasMetadataUriFilter: Filter<TokenDocument> = {
  $or: [{ metadataUriRaw: { $type: "string" } }, { metadataUriResolved: { $type: "string" } }]
};

/**
 * Failures that will not come out differently on a retry: the document is gone, or
 * the host serving it no longer exists.
 *
 * Classified from the recorded message rather than from a stored flag, so the
 * judgement applies to tokens that already failed instead of only to ones refreshed
 * after this shipped. A 404 could in principle turn into a 200 again, which is why
 * these tokens stay queryable and keep a way to be retried on demand -- they are
 * moved out of the repair backlog, not written off.
 */
export const terminalMetadataErrorPatterns = [
  /failed with status 404\./i,
  /failed with status 410\./i,
  /host could not be resolved/i,
  /Unsupported metadata URI/i,
  /blocked private or loopback/i
] as const;

export function isTerminalMetadataError(message: string | null | undefined): boolean {
  if (!message) {
    return false;
  }

  return terminalMetadataErrorPatterns.some((pattern) => pattern.test(message));
}

const deadMetadataSourceFilter: Filter<TokenDocument> = {
  lastMetadataError: { $in: terminalMetadataErrorPatterns.map((pattern) => new RegExp(pattern)) }
};

const pendingMetadataFilter: Filter<TokenDocument> = {
  ...missingMetadataStatusFilter,
  ...hasMetadataUriFilter,
  $nor: [deadMetadataSourceFilter]
};

/**
 * Tokens whose metadata source is gone for good. Counted separately so the repair
 * backlog can reach zero and still account for every token.
 */
export async function countTokensWithDeadMetadataSource(params: { database: Db }): Promise<number> {
  return getMongoCollections(params.database).tokens.countDocuments({
    ...missingMetadataStatusFilter,
    ...hasMetadataUriFilter,
    ...deadMetadataSourceFilter
  });
}

export async function listTokenIdentitiesWithDeadMetadataSource(params: {
  database: Db;
  limit: number;
}): Promise<TokenMediaMirrorIdentity[]> {
  return getMongoCollections(params.database)
    .tokens.find<TokenMediaMirrorIdentity>(
      { ...missingMetadataStatusFilter, ...hasMetadataUriFilter, ...deadMetadataSourceFilter },
      { projection: { _id: 0, chainId: 1, contractAddress: 1, tokenId: 1 } }
    )
    .sort({ lastMetadataFetchAt: 1, _id: 1 })
    .limit(params.limit)
    .toArray();
}

/**
 * The other half: tokens that will never have metadata because their contract does
 * not expose a URI for them. Surfaced separately so the figure is visible as a fact
 * about those contracts rather than disappearing from the operator's view.
 */
export type MetadataErrorGroup = {
  message: string;
  tokenCount: number;
  sampleContractAddress: string;
  sampleChainId: number;
  sampleTokenId: string;
};

/**
 * The most common reasons metadata did not load, with one token each to look at.
 *
 * A failed metadata fetch is caught and recorded rather than thrown, so the job
 * succeeds and the failed-jobs list stays empty while the repair counter refuses to
 * move. Without this grouping the only way to learn why was to open tokens one at a
 * time.
 */
export async function listMetadataErrorGroups(params: {
  database: Db;
  limit: number;
}): Promise<MetadataErrorGroup[]> {
  return getMongoCollections(params.database)
    .tokens.aggregate<MetadataErrorGroup>([
      { $match: { metadataStatus: "failed", lastMetadataError: { $type: "string" } } },
      {
        $group: {
          // Truncated so messages that differ only in a URL or token id still group
          // together; the sample carries the full detail.
          _id: { $substrBytes: ["$lastMetadataError", 0, 120] },
          tokenCount: { $sum: 1 },
          sampleContractAddress: { $first: "$contractAddress" },
          sampleChainId: { $first: "$chainId" },
          sampleTokenId: { $first: "$tokenId" }
        }
      },
      { $sort: { tokenCount: -1, _id: 1 } },
      { $limit: params.limit },
      {
        $project: {
          _id: 0,
          message: "$_id",
          tokenCount: 1,
          sampleContractAddress: 1,
          sampleChainId: 1,
          sampleTokenId: 1
        }
      }
    ])
    .toArray();
}

export async function countTokensWithoutMetadataUri(params: { database: Db }): Promise<number> {
  return getMongoCollections(params.database).tokens.countDocuments({
    ...missingMetadataStatusFilter,
    metadataUriRaw: { $not: { $type: "string" } },
    metadataUriResolved: { $not: { $type: "string" } }
  });
}

export type IndexingLagCollection = {
  chainId: number;
  contractAddress: string;
  standard: NftStandard;
  name: string | null;
  lastIndexedBlock: number | null;
  lastObservedBlock: number | null;
  lagBlocks: number;
};

/**
 * Collections whose indexer checkpoint trails the head, any standard. Separate from
 * the ERC-1155 lag panel, which answers a different question: this one exists so an
 * operator can see a checkpoint that is too far behind for the configured RPC to
 * serve, and act on it.
 */
export async function listCollectionsWithIndexingLag(params: {
  database: Db;
  limit: number;
}): Promise<IndexingLagCollection[]> {
  return getMongoCollections(params.database)
    .collections.aggregate<IndexingLagCollection>([
      { $match: { lastObservedBlock: { $type: "number" } } },
      {
        $addFields: {
          lagBlocks: {
            $max: [
              {
                $subtract: [
                  "$lastObservedBlock",
                  { $ifNull: ["$lastIndexedBlock", { $ifNull: ["$deployBlock", 0] }] }
                ]
              },
              0
            ]
          }
        }
      },
      { $match: { lagBlocks: { $gt: 0 } } },
      { $sort: { lagBlocks: -1, _id: 1 } },
      { $limit: params.limit },
      {
        $project: {
          _id: 0,
          chainId: 1,
          contractAddress: 1,
          standard: 1,
          name: 1,
          lastIndexedBlock: 1,
          lastObservedBlock: 1,
          lagBlocks: 1
        }
      }
    ])
    .toArray();
}

/**
 * Moves a collection's indexer checkpoint up to the head it has already observed,
 * abandoning the blocks in between. The guard against moving backwards matters: the
 * checkpoint is what keeps the indexer from re-reading ranges it has already paid
 * for, so lowering it would be worse than the lag it is meant to cure.
 */
export async function fastForwardCollectionIndexing(params: {
  database: Db;
  chainId: number;
  contractAddress: string;
}): Promise<
  | { outcome: "moved"; skippedFrom: number | null; skippedTo: number; skippedBlocks: number }
  | { outcome: "unknown-collection" }
  | { outcome: "already-current" }
> {
  const contractAddress = normalizeContractAddress(params.contractAddress);
  const collection = await getMongoCollections(params.database).collections.findOne({
    chainId: params.chainId,
    contractAddress
  });

  // Told apart on purpose: "this contract is not indexed here" and "its checkpoint is
  // already at the head" are different answers, and reporting both as the latter sent
  // an operator looking for a problem that was never there.
  if (!collection) {
    return { outcome: "unknown-collection" };
  }

  if (typeof collection.lastObservedBlock !== "number") {
    return { outcome: "already-current" };
  }

  const target = collection.lastObservedBlock;
  const current = collection.lastIndexedBlock ?? null;

  if (current !== null && current >= target) {
    return { outcome: "already-current" };
  }

  await getMongoCollections(params.database).collections.updateOne(
    { chainId: params.chainId, contractAddress },
    { $set: { lastIndexedBlock: target, updatedAt: new Date() } }
  );

  return {
    outcome: "moved",
    skippedFrom: current === null ? collection.deployBlock : current + 1,
    skippedTo: target,
    skippedBlocks: target - (current ?? collection.deployBlock ?? target)
  };
}

export async function countTokensPendingMetadata(params: { database: Db }): Promise<number> {
  return getMongoCollections(params.database).tokens.countDocuments(pendingMetadataFilter);
}

export async function listTokenIdentitiesPendingMetadata(params: {
  database: Db;
  limit: number;
}): Promise<TokenMediaMirrorIdentity[]> {
  return getMongoCollections(params.database)
    .tokens.find<TokenMediaMirrorIdentity>(pendingMetadataFilter, {
      projection: { _id: 0, chainId: 1, contractAddress: 1, tokenId: 1 }
    })
    // Oldest attempt first, so repeated runs work through the backlog instead of
    // retrying the same head of the list.
    .sort({ lastMetadataFetchAt: 1, _id: 1 })
    .limit(params.limit)
    .toArray();
}

export async function listTokenIdentitiesPendingMediaMirror(params: {
  database: Db;
  currentPublicBaseUrl: string;
  limit: number;
}): Promise<TokenMediaMirrorIdentity[]> {
  return getMongoCollections(params.database)
    .tokens.aggregate<TokenMediaMirrorIdentity>([
      ...buildPendingMediaMirrorStages(params.currentPublicBaseUrl),
      { $sort: { _id: 1 } },
      { $limit: params.limit },
      { $project: { _id: 0, chainId: 1, contractAddress: 1, tokenId: 1 } }
    ])
    .toArray();
}

function buildPendingMediaMirrorStages(currentPublicBaseUrl: string): Document[] {
  const normalizedBaseUrl = currentPublicBaseUrl.endsWith("/")
    ? currentPublicBaseUrl.slice(0, -1)
    : currentPublicBaseUrl;

  return [
    {
      $match: {
        $or: [
          { imageOriginalUrl: { $type: "string" } },
          { animationOriginalUrl: { $type: "string" } },
          { audioOriginalUrl: { $type: "string" } }
        ]
      }
    },
    {
      // The tokenRef prefix of the unique token_kind_lookup index serves this join.
      $lookup: {
        from: mongoCollectionNames.mediaAssets,
        let: { tokenObjectId: "$_id" },
        pipeline: [
          { $match: { $expr: { $eq: ["$tokenRef", "$$tokenObjectId"] } } },
          { $match: { cdnUrlOriginal: { $regex: `^${escapeRegExpLiteral(normalizedBaseUrl)}` } } },
          { $limit: 1 },
          { $project: { _id: 1 } }
        ],
        as: "mirroredOnCurrentStore"
      }
    },
    { $match: { mirroredOnCurrentStore: { $size: 0 } } }
  ];
}

function escapeRegExpLiteral(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&");
}

export async function upsertErc721Ownership(
  database: Db,
  document: Omit<Erc721OwnershipDocument, "_id">
): Promise<void> {
  await getMongoCollections(database).erc721Ownership.updateOne(
    {
      chainId: document.chainId,
      contractAddress: normalizeContractAddress(document.contractAddress),
      tokenId: document.tokenId
    },
    {
      $set: {
        chainId: document.chainId,
        contractAddress: normalizeContractAddress(document.contractAddress),
        tokenId: document.tokenId,
        ownerAddress: normalizeWalletAddress(document.ownerAddress),
        updatedAt: document.updatedAt
      }
    },
    { upsert: true }
  );
}

export async function findErc721OwnershipByToken(params: {
  database: Db;
  chainId: number;
  contractAddress: string;
  tokenId: string;
}): Promise<Erc721OwnershipDocument | null> {
  return getMongoCollections(params.database).erc721Ownership.findOne({
    chainId: params.chainId,
    contractAddress: normalizeContractAddress(params.contractAddress),
    tokenId: params.tokenId
  });
}

export async function deleteErc721Ownership(
  database: Db,
  params: { chainId: number; contractAddress: string; tokenId: string }
): Promise<void> {
  await getMongoCollections(database).erc721Ownership.deleteOne({
    chainId: params.chainId,
    contractAddress: normalizeContractAddress(params.contractAddress),
    tokenId: params.tokenId
  });
}

export async function replaceErc721OwnershipForCollection(
  database: Db,
  params: {
    chainId: number;
    contractAddress: string;
    ownerships: Array<Omit<Erc721OwnershipDocument, "_id">>;
  }
): Promise<void> {
  const normalizedContractAddress = normalizeContractAddress(params.contractAddress);
  const normalizedOwnerships = params.ownerships.map((ownership) => ({
    chainId: ownership.chainId,
    contractAddress: normalizedContractAddress,
    tokenId: ownership.tokenId,
    ownerAddress: normalizeWalletAddress(ownership.ownerAddress),
    updatedAt: ownership.updatedAt
  }));
  const collection = getMongoCollections(database).erc721Ownership;

  if (normalizedOwnerships.length > 0) {
    await collection.bulkWrite(
      normalizedOwnerships.map((ownership) => ({
        replaceOne: {
          filter: {
            chainId: ownership.chainId,
            contractAddress: ownership.contractAddress,
            tokenId: ownership.tokenId
          },
          replacement: ownership,
          upsert: true
        }
      })),
      { ordered: false }
    );
  }

  const staleTokenFilters = normalizedOwnerships.map((ownership) => ({ tokenId: ownership.tokenId }));

  await collection.deleteMany(
    staleTokenFilters.length > 0
      ? {
          chainId: params.chainId,
          contractAddress: normalizedContractAddress,
          $nor: staleTokenFilters
        }
      : {
          chainId: params.chainId,
          contractAddress: normalizedContractAddress
        }
  );
}

export async function replaceErc1155BalancesForCollection(
  database: Db,
  params: {
    chainId: number;
    contractAddress: string;
    balances: Array<Omit<Erc1155BalanceDocument, "_id">>;
  }
): Promise<void> {
  const normalizedContractAddress = normalizeContractAddress(params.contractAddress);
  const normalizedBalances = params.balances
    .filter((balance) => BigInt(balance.balance) > 0n)
    .map((balance) => ({
      chainId: balance.chainId,
      contractAddress: normalizedContractAddress,
      tokenId: balance.tokenId,
      ownerAddress: normalizeWalletAddress(balance.ownerAddress),
      balance: balance.balance,
      updatedAt: balance.updatedAt
    }));
  const collection = getMongoCollections(database).erc1155Balances;

  if (normalizedBalances.length > 0) {
    await collection.bulkWrite(
      normalizedBalances.map((balance) => ({
        replaceOne: {
          filter: {
            chainId: balance.chainId,
            contractAddress: balance.contractAddress,
            tokenId: balance.tokenId,
            ownerAddress: balance.ownerAddress
          },
          replacement: balance,
          upsert: true
        }
      })),
      { ordered: false }
    );
  }

  const staleFilters = normalizedBalances.map((balance) => ({
    tokenId: balance.tokenId,
    ownerAddress: balance.ownerAddress
  }));

  await collection.deleteMany(
    staleFilters.length > 0
      ? {
          chainId: params.chainId,
          contractAddress: normalizedContractAddress,
          $nor: staleFilters
        }
      : {
          chainId: params.chainId,
          contractAddress: normalizedContractAddress
        }
  );
}

/**
 * Writes one holder's ERC-1155 balance and leaves every other holder of the token untouched.
 * A zero balance removes that holder's row.
 */
export async function setErc1155BalanceForOwner(
  database: Db,
  params: Omit<Erc1155BalanceDocument, "_id">
): Promise<void> {
  const filter = {
    chainId: params.chainId,
    contractAddress: normalizeContractAddress(params.contractAddress),
    tokenId: params.tokenId,
    ownerAddress: normalizeWalletAddress(params.ownerAddress)
  };
  const collection = getMongoCollections(database).erc1155Balances;

  if (BigInt(params.balance) > 0n) {
    await collection.replaceOne(
      filter,
      { ...filter, balance: params.balance, updatedAt: params.updatedAt },
      { upsert: true }
    );
    return;
  }

  await collection.deleteOne(filter);
}

export async function replaceErc1155BalancesForToken(
  database: Db,
  params: {
    chainId: number;
    contractAddress: string;
    tokenId: string;
    balances: Array<Omit<Erc1155BalanceDocument, "_id">>;
  }
): Promise<void> {
  const normalizedContractAddress = normalizeContractAddress(params.contractAddress);
  const normalizedBalances = params.balances
    .filter((balance) => BigInt(balance.balance) > 0n)
    .map((balance) => ({
      chainId: balance.chainId,
      contractAddress: normalizedContractAddress,
      tokenId: params.tokenId,
      ownerAddress: normalizeWalletAddress(balance.ownerAddress),
      balance: balance.balance,
      updatedAt: balance.updatedAt
    }));
  const collection = getMongoCollections(database).erc1155Balances;

  if (normalizedBalances.length > 0) {
    await collection.bulkWrite(
      normalizedBalances.map((balance) => ({
        replaceOne: {
          filter: {
            chainId: balance.chainId,
            contractAddress: balance.contractAddress,
            tokenId: balance.tokenId,
            ownerAddress: balance.ownerAddress
          },
          replacement: balance,
          upsert: true
        }
      })),
      { ordered: false }
    );
  }

  const staleOwnerFilters = normalizedBalances.map((balance) => ({ ownerAddress: balance.ownerAddress }));

  await collection.deleteMany(
    staleOwnerFilters.length > 0
      ? {
          chainId: params.chainId,
          contractAddress: normalizedContractAddress,
          tokenId: params.tokenId,
          $nor: staleOwnerFilters
        }
      : {
          chainId: params.chainId,
          contractAddress: normalizedContractAddress,
          tokenId: params.tokenId
        }
  );
}

export async function upsertToken(database: Db, document: Omit<TokenDocument, "_id">): Promise<void> {
  const { createdAt, ...updatableFields } = document;

  await getMongoCollections(database).tokens.updateOne(
    {
      chainId: document.chainId,
      contractAddress: normalizeContractAddress(document.contractAddress),
      tokenId: document.tokenId
    },
    {
      $set: {
        ...updatableFields,
        contractAddress: normalizeContractAddress(document.contractAddress),
        updatedAt: document.updatedAt
      },
      $setOnInsert: {
        createdAt
      }
    },
    { upsert: true }
  );
}

export async function deleteTokenAndDependents(params: {
  database: Db;
  chainId: number;
  contractAddress: string;
  tokenId: string;
}): Promise<boolean> {
  const normalizedContractAddress = normalizeContractAddress(params.contractAddress);
  const collections = getMongoCollections(params.database);
  const token = await collections.tokens.findOne({
    chainId: params.chainId,
    contractAddress: normalizedContractAddress,
    tokenId: params.tokenId
  });

  await Promise.all([
    collections.erc721Ownership.deleteMany({
      chainId: params.chainId,
      contractAddress: normalizedContractAddress,
      tokenId: params.tokenId
    }),
    collections.erc1155Balances.deleteMany({
      chainId: params.chainId,
      contractAddress: normalizedContractAddress,
      tokenId: params.tokenId
    }),
    token
      ? collections.metadataVersions.deleteMany({ tokenRef: token._id })
      : Promise.resolve(),
    token
      ? collections.mediaAssets.deleteMany({ tokenRef: token._id })
      : Promise.resolve(),
    token
      ? collections.tokens.deleteOne({ _id: token._id })
      : Promise.resolve()
  ]);

  return Boolean(token);
}

export async function createJob(database: Db, input: Omit<JobDocument, "_id">): Promise<ObjectId> {
  if (input.queueJobId) {
    const document = await getMongoCollections(database).jobs.findOneAndUpdate(
      { queueJobId: input.queueJobId },
      {
        $set: {
          queueJobId: input.queueJobId,
          type: input.type,
          payload: input.payload,
          status: input.status,
          attempts: input.attempts,
          lastError: input.lastError,
          updatedAt: input.updatedAt
        },
        $setOnInsert: {
          createdAt: input.createdAt
        }
      },
      {
        upsert: true,
        returnDocument: "after"
      }
    );

    if (!document) {
      throw new Error("Failed to upsert queue-backed job document.");
    }

    return document._id;
  }

  const result = await getMongoCollections(database).jobs.insertOne(
    input as OptionalUnlessRequiredId<JobDocument>
  );
  return result.insertedId;
}

export async function findJobByQueueJobId(params: {
  database: Db;
  queueJobId: string;
}): Promise<JobDocument | null> {
  return getMongoCollections(params.database).jobs.findOne({ queueJobId: params.queueJobId });
}

export async function upsertQueueBackedJobState(database: Db, input: {
  queueJobId: string;
  type: JobType;
  payload: Record<string, unknown>;
  status: JobStatus;
  attempts: number;
  lastError: string | null;
  updatedAt: Date;
}): Promise<void> {
  await getMongoCollections(database).jobs.updateOne(
    { queueJobId: input.queueJobId },
    {
      $set: {
        queueJobId: input.queueJobId,
        type: input.type,
        payload: input.payload,
        status: input.status,
        attempts: input.attempts,
        lastError: input.lastError,
        updatedAt: input.updatedAt
      },
      $setOnInsert: {
        createdAt: input.updatedAt
      }
    },
    { upsert: true }
  );
}

export async function findApiClientByKeyHash(params: {
  database: Db;
  keyHash: string;
}): Promise<ApiClientDocument | null> {
  return getMongoCollections(params.database).apiClients.findOne({ keyHash: params.keyHash });
}

export async function findApiClientByClientId(params: {
  database: Db;
  clientId: string;
}): Promise<ApiClientDocument | null> {
  return getMongoCollections(params.database).apiClients.findOne({ clientId: params.clientId });
}

export async function upsertApiClient(
  database: Db,
  document: Omit<ApiClientDocument, "_id">
): Promise<void> {
  const { createdAt, ...updatableFields } = document;

  await getMongoCollections(database).apiClients.updateOne(
    { clientId: document.clientId },
    {
      $set: {
        ...updatableFields,
        updatedAt: document.updatedAt
      },
      $setOnInsert: {
        createdAt
      }
    },
    { upsert: true }
  );
}

export async function markApiClientUsed(params: {
  database: Db;
  clientId: string;
  usedAt: Date;
}): Promise<void> {
  await getMongoCollections(params.database).apiClients.updateOne(
    { clientId: params.clientId },
    {
      $set: {
        lastUsedAt: params.usedAt,
        updatedAt: params.usedAt
      }
    }
  );
}

export async function insertAuditLog(
  database: Db,
  document: Omit<AuditLogDocument, "_id">
): Promise<void> {
  await getMongoCollections(database).auditLogs.insertOne(
    document as OptionalUnlessRequiredId<AuditLogDocument>
  );
}

export async function upsertMediaAsset(
  database: Db,
  document: Omit<MediaAssetDocument, "_id">
): Promise<MediaAssetDocument> {
  const { createdAt, ...updatableFields } = document;
  const result = await getMongoCollections(database).mediaAssets.findOneAndUpdate(
    {
      tokenRef: document.tokenRef,
      kind: document.kind
    },
    {
      $set: {
        ...updatableFields,
        updatedAt: document.updatedAt
      },
      $setOnInsert: {
        createdAt
      }
    },
    {
      upsert: true,
      returnDocument: "after"
    }
  );

  if (!result) {
    throw new Error("Failed to upsert media asset document.");
  }

  return result;
}

export async function createMetadataVersion(
  database: Db,
  document: Omit<MetadataVersionDocument, "_id">
): Promise<ObjectId> {
  const result = await getMongoCollections(database).metadataVersions.insertOne(
    document as OptionalUnlessRequiredId<MetadataVersionDocument>
  );

  return result.insertedId;
}

export async function ensureBootstrapApiClient(
  database: Db,
  input: BootstrapApiClientSeed
): Promise<void> {
  const timestamp = new Date();

  await upsertApiClient(database, {
    clientId: input.clientId,
    clientName: input.clientName,
    keyPrefix: buildApiKeyPrefix(input.apiKey),
    keyHash: sha256Hex(input.apiKey),
    secretEncrypted: encryptSecret({
      plaintext: input.apiSecret,
      encryptionKey: input.encryptionKey
    }),
    scopes: input.scopes,
    rateLimitPerMinute: input.rateLimitPerMinute,
    allowedIps: input.allowedIps,
    status: "active",
    lastUsedAt: null,
    createdAt: timestamp,
    updatedAt: timestamp
  });
}

/**
 * Records that this worker process is alive and what background work it is configured to do.
 *
 * The switches themselves live in the worker's environment, which the web service cannot read.
 * Without this record an instance with chain indexing turned off looks exactly like a healthy one:
 * the worker runs, the API answers, and nothing is ever indexed.
 */
export async function upsertWorkerHeartbeat(params: {
  database: Db;
  instanceId: string;
  startedAt: Date;
  lastSeenAt: Date;
  chainIndexingEnabled: boolean;
  chainIndexingPollIntervalMs: number;
  chainIndexingAllowlistSize: number;
  metadataSweepEnabled: boolean;
  metadataSweepIntervalMs: number;
}): Promise<void> {
  const { database, instanceId, startedAt, ...heartbeatFields } = params;

  await getMongoCollections(database).workerHeartbeats.updateOne(
    { instanceId },
    {
      $set: heartbeatFields,
      $setOnInsert: { startedAt }
    },
    { upsert: true }
  );
}

export async function listWorkerHeartbeats(params: {
  database: Db;
  limit?: number;
}): Promise<WorkerHeartbeatDocument[]> {
  return getMongoCollections(params.database)
    .workerHeartbeats.find({})
    .sort({ lastSeenAt: -1, _id: -1 })
    .limit(params.limit ?? 10)
    .toArray();
}

export async function deleteWorkerHeartbeat(params: {
  database: Db;
  instanceId: string;
}): Promise<void> {
  await getMongoCollections(params.database).workerHeartbeats.deleteOne({
    instanceId: params.instanceId
  });
}

export function serializeWorkerHeartbeatDocument(document: WorkerHeartbeatDocument) {
  return {
    ...document,
    _id: document._id.toHexString(),
    startedAt: document.startedAt.toISOString(),
    lastSeenAt: document.lastSeenAt.toISOString()
  };
}

export function serializeObjectId(value: ObjectId | null | undefined): string | null {
  return value ? value.toHexString() : null;
}

export function serializeCollectionDocument(document: CollectionDocument) {
  return {
    ...document,
    _id: document._id.toHexString()
  };
}

export function serializeTokenDocument(document: TokenDocument) {
  return {
    ...document,
    _id: document._id.toHexString(),
    imageAssetId: serializeObjectId(document.imageAssetId),
    animationAssetId: serializeObjectId(document.animationAssetId),
    audioAssetId: serializeObjectId(document.audioAssetId)
  };
}

export function serializeErc721OwnershipDocument(document: Erc721OwnershipDocument) {
  return {
    ...document,
    _id: document._id.toHexString()
  };
}

export function serializeErc1155BalanceDocument(document: Erc1155BalanceDocument) {
  return {
    ...document,
    _id: document._id.toHexString()
  };
}

export function serializeMediaAssetDocument(document: MediaAssetDocument) {
  return {
    ...document,
    _id: document._id.toHexString(),
    tokenRef: document.tokenRef.toHexString()
  };
}

export function serializeJobDocument(document: JobDocument) {
  return {
    ...document,
    _id: document._id.toHexString()
  };
}
