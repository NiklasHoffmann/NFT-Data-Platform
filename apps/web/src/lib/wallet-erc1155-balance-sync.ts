import { randomBytes } from "node:crypto";
import { getChainPublicClient, isSupportedChainId, readErc1155BalanceOf } from "@nft-platform/chain";
import { getMongoCollections, setErc1155BalanceForOwner } from "@nft-platform/db";
import { normalizeAddress } from "@nft-platform/domain";
import type { Db } from "mongodb";
import { buildRpcUrlsFromEnv } from "./contract-address-guard";
import { logger } from "./logger";
import { invalidateCollectionReadCache } from "./read-cache";
import { buildHoldingKey } from "./wallet-holding-guard";

type HoldingIdentity = {
  chainId: number;
  contractAddress: string;
  tokenId: string;
};

type ReadBalance = (params: HoldingIdentity & { ownerAddress: string }) => Promise<bigint | null>;

const maxConcurrentReads = 8;

/**
 * Reads the wallet's on-chain ERC-1155 balance for each item and returns the ones it really holds.
 *
 * A contract that also reports a balance for a random unused address is skipped, the same spam
 * rule wallet discover applies to new tokens. An RPC failure skips the item: it is retried on the
 * next discover call, and a flaky RPC never writes a wrong balance.
 */
export async function readHeldErc1155Balances(params: {
  ownerAddress: string;
  items: HoldingIdentity[];
  readBalance?: ReadBalance;
  probeAddress?: string;
}): Promise<Map<string, bigint>> {
  const readBalance = params.readBalance ?? readBalanceFromRpc;
  const probeAddress = params.probeAddress ?? `0x${randomBytes(20).toString("hex")}`;
  const held = new Map<string, bigint>();
  let nextIndex = 0;

  async function runWorker(): Promise<void> {
    while (nextIndex < params.items.length) {
      const item = params.items[nextIndex];
      nextIndex += 1;

      if (!item) {
        continue;
      }

      try {
        const balance = await readBalance({ ...item, ownerAddress: params.ownerAddress });

        if (balance === null || balance <= 0n) {
          continue;
        }

        const probeBalance = await readBalance({ ...item, ownerAddress: probeAddress });

        if (probeBalance !== null && probeBalance > 0n) {
          continue;
        }

        held.set(buildHoldingKey(item), balance);
      } catch (error) {
        logger.warn("wallet_erc1155_balance_read_failed", {
          chainId: item.chainId,
          contractAddress: item.contractAddress,
          tokenId: item.tokenId,
          error: error instanceof Error ? error.message : String(error)
        });
      }
    }
  }

  await Promise.all(
    Array.from({ length: Math.min(maxConcurrentReads, params.items.length) }, () => runWorker())
  );

  return held;
}

/**
 * Wallet discover answers "ready" for a token the platform already knows and queues nothing. For
 * ERC-1155 that left the wallet without a balance row whenever the token had been indexed before
 * the wallet asked (by a collection sync, or by a refresh whose Transfer-log replay the public RPC
 * refused), so the owner inventory never listed it. This fills in the missing rows for the known
 * ERC-1155 items of one discover call. Items that already have a balance row are left alone; the
 * worker keeps those current.
 */
export async function syncMissingErc1155Balances(params: {
  database: Db;
  ownerAddress: string;
  items: HoldingIdentity[];
  now: Date;
  readBalance?: ReadBalance;
}): Promise<number> {
  if (params.items.length === 0) {
    return 0;
  }

  const ownerAddress = normalizeAddress(params.ownerAddress);
  const existingRows = await getMongoCollections(params.database)
    .erc1155Balances.find(
      {
        ownerAddress,
        balance: { $ne: "0" },
        $or: params.items.map((item) => ({
          chainId: item.chainId,
          contractAddress: normalizeAddress(item.contractAddress),
          tokenId: item.tokenId
        }))
      },
      { projection: { chainId: 1, contractAddress: 1, tokenId: 1 } }
    )
    .toArray();
  const existingKeys = new Set(existingRows.map((row) => buildHoldingKey(row)));
  const missingItems = params.items.filter((item) => !existingKeys.has(buildHoldingKey(item)));

  if (missingItems.length === 0) {
    return 0;
  }

  const heldBalances = await readHeldErc1155Balances({
    ownerAddress,
    items: missingItems,
    ...(params.readBalance ? { readBalance: params.readBalance } : {})
  });
  const touchedCollections = new Map<string, { chainId: number; contractAddress: string }>();

  for (const item of missingItems) {
    const balance = heldBalances.get(buildHoldingKey(item));

    if (balance === undefined) {
      continue;
    }

    await setErc1155BalanceForOwner(params.database, {
      chainId: item.chainId,
      contractAddress: item.contractAddress,
      tokenId: item.tokenId,
      ownerAddress,
      balance: balance.toString(),
      updatedAt: params.now
    });
    touchedCollections.set(`${item.chainId}:${normalizeAddress(item.contractAddress)}`, {
      chainId: item.chainId,
      contractAddress: item.contractAddress
    });
  }

  // The owner inventory is cached in the global scope, which every collection bump also bumps.
  await Promise.all(
    [...touchedCollections.values()].map((collection) =>
      invalidateCollectionReadCache(collection.chainId, collection.contractAddress)
    )
  );

  return heldBalances.size;
}

async function readBalanceFromRpc(params: HoldingIdentity & { ownerAddress: string }): Promise<bigint | null> {
  if (!isSupportedChainId(params.chainId)) {
    return null;
  }

  const rpcUrl = buildRpcUrlsFromEnv()[params.chainId];

  if (!rpcUrl) {
    return null;
  }

  return readErc1155BalanceOf({
    client: getChainPublicClient({ chainId: params.chainId, rpcUrl }),
    contractAddress: params.contractAddress,
    tokenId: params.tokenId,
    ownerAddress: params.ownerAddress
  });
}
