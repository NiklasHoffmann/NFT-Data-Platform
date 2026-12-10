/**
 * Fills a database with synthetic collections, tokens and ERC-721 owners for a load test.
 * Refuses to run against a database that already holds tokens, so it cannot mix fake documents
 * into real data. Run `npm run db:init` against the same database first (validators, indexes).
 *
 *   MONGODB_URI=... MONGODB_DATABASE=nft_load_test npx tsx scripts/load-test/seed.ts
 *
 * Shape: LOAD_SEED_COLLECTIONS collections (default 5) on chain 8453, LOAD_SEED_TOKENS tokens each
 * (default 10000), owned by LOAD_SEED_OWNERS wallets (default 2000). Prints the addresses the load
 * test needs.
 */
import process from "node:process";
import { createHash } from "node:crypto";
import { ObjectId } from "mongodb";
import { closeMongoClientSingleton, getMongoCollections, getMongoDatabase } from "@nft-platform/db";

const uri = process.env.MONGODB_URI ?? "mongodb://localhost:27017";
const databaseName = process.env.MONGODB_DATABASE ?? "nft_load_test";
const collectionCount = Number(process.env.LOAD_SEED_COLLECTIONS ?? 5);
const tokensPerCollection = Number(process.env.LOAD_SEED_TOKENS ?? 10_000);
const ownerCount = Number(process.env.LOAD_SEED_OWNERS ?? 2_000);
const chainId = 8453;

const words = ["Ember", "Drift", "Signal", "Orbit", "Prism", "Tidal", "Quartz", "Nova", "Echo", "Ridge"];
const colors = ["Red", "Blue", "Green", "Gold", "Black", "White"];

function hexAddress(seed: number, prefix: string): string {
  return `0x${prefix}${seed.toString(16).padStart(40 - prefix.length, "0")}`;
}

async function main(): Promise<void> {
  const database = getMongoDatabase({ uri, databaseName, appName: "nft-platform-load-seed" });
  const collections = getMongoCollections(database);

  if ((await collections.tokens.estimatedDocumentCount()) > 0) {
    throw new Error(`Database "${databaseName}" already holds tokens; seed only an empty load-test database.`);
  }

  const now = new Date();
  const owners = Array.from({ length: ownerCount }, (_, index) => hexAddress(index + 1, "ab"));
  const contracts: string[] = [];

  for (let c = 0; c < collectionCount; c += 1) {
    const contractAddress = hexAddress(c + 1, "c0");
    contracts.push(contractAddress);
    const tokenIds: ObjectId[] = [];

    for (let offset = 0; offset < tokensPerCollection; offset += 1_000) {
      const tokens = [];
      const ownership = [];

      for (let i = offset; i < Math.min(offset + 1_000, tokensPerCollection); i += 1) {
        const _id = new ObjectId();
        tokenIds.push(_id);
        const name = `${words[(c + i) % words.length]} ${words[i % 7]} #${i}`;
        tokens.push({
          _id,
          chainId,
          contractAddress,
          tokenId: String(i),
          standard: "erc721" as const,
          metadataUriRaw: `ipfs://bafyloadtest/${i}.json`,
          metadataUriResolved: `https://ipfs.io/ipfs/bafyloadtest/${i}.json`,
          supplyQuantity: "1",
          metadataStatus: "ok" as const,
          metadataVersion: 1,
          metadataHash: createHash("sha256").update(`${c}-${i}`).digest("hex"),
          metadataPayload: {
            name,
            description: `Synthetic token ${i} of load-test collection ${c}.`,
            image: `ipfs://bafyloadtest/${i}.png`,
            attributes: [
              { trait_type: "Color", value: colors[i % colors.length] },
              { trait_type: "Level", value: i % 50 }
            ]
          },
          lastMetadataError: null,
          name,
          description: `Synthetic token ${i} of load-test collection ${c}.`,
          externalUrl: null,
          imageOriginalUrl: `ipfs://bafyloadtest/${i}.png`,
          imageAssetId: null,
          animationOriginalUrl: null,
          animationAssetId: null,
          audioOriginalUrl: null,
          audioAssetId: null,
          interactiveOriginalUrl: null,
          interactiveMediaType: null,
          attributes: [
            { trait_type: "Color", value: colors[i % colors.length] },
            { trait_type: "Level", value: i % 50, display_type: "number" }
          ],
          mediaStatus: "pending" as const,
          ownerStateVersion: 1,
          lastMetadataFetchAt: now,
          lastMediaProcessAt: null,
          createdAt: now,
          updatedAt: new Date(now.getTime() - i * 1_000)
        });
        ownership.push({
          _id: new ObjectId(),
          chainId,
          contractAddress,
          tokenId: String(i),
          ownerAddress: owners[(i * 7 + c) % owners.length]!,
          updatedAt: now
        });
      }

      await collections.tokens.insertMany(tokens as never, { ordered: false });
      await collections.erc721Ownership.insertMany(ownership as never, { ordered: false });
    }

    await collections.collections.insertOne({
      _id: new ObjectId(),
      chainId,
      contractAddress,
      standard: "erc721",
      name: `Load Test ${words[c % words.length]}`,
      symbol: `LT${c}`,
      baseUri: "ipfs://bafyloadtest/",
      contractUriRaw: null,
      contractUriResolved: null,
      creatorName: null,
      creatorAddress: null,
      contractOwnerAddress: null,
      royaltyRecipientAddress: null,
      royaltyBasisPoints: null,
      collectionMetadataPayload: null,
      collectionMetadataHash: null,
      lastCollectionMetadataFetchAt: null,
      lastCollectionMetadataError: null,
      description: "Synthetic collection for load tests.",
      externalUrl: null,
      imageOriginalUrl: null,
      bannerImageOriginalUrl: null,
      featuredImageOriginalUrl: null,
      animationOriginalUrl: null,
      audioOriginalUrl: null,
      interactiveOriginalUrl: null,
      totalSupply: String(tokensPerCollection),
      indexedTokenCount: tokensPerCollection,
      holderCount: Math.min(ownerCount, tokensPerCollection),
      previewTokenId: tokenIds[0] ?? null,
      deployBlock: null,
      lastObservedBlock: null,
      lastIndexedBlock: null,
      syncStatus: "active",
      lastSyncAt: now,
      createdAt: now,
      updatedAt: now
    } as never);

    console.log(`[load-seed] collection ${contractAddress}: ${tokensPerCollection} tokens`);
  }

  console.log(
    JSON.stringify({ chainId, contracts, owners: owners.slice(0, 50), tokensPerCollection }, null, 2)
  );
  await closeMongoClientSingleton({ uri, appName: "nft-platform-load-seed" });
}

main().catch((error) => {
  console.error("[load-seed] failed", error);
  process.exit(1);
});
