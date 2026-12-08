import { getChainPublicClient, isSupportedChainId, readTokenHeldByOwner } from "@nft-platform/chain";
import { buildRpcUrlsFromEnv } from "./contract-address-guard";
import { logger } from "./logger";

type HoldingIdentity = {
  chainId: number;
  contractAddress: string;
  tokenId: string;
};

type ReadHolding = (params: HoldingIdentity & { ownerAddress: string }) => Promise<boolean | null>;

const maxConcurrentChecks = 8;

export const notHeldByWalletMessage =
  "The wallet does not hold this token on-chain, so it was not indexed. Event-only airdrops (spam) look like this.";

/**
 * Returns the identities that the wallet provably does not hold on-chain.
 *
 * Wallet discover runs on lists from event-based indexers, which count spam airdrops that only
 * emit a Transfer event as holdings. Indexing those would fill the read model with contracts nobody
 * owns. A token is only rejected on a definite on-chain "no"; an unknown standard or an RPC error
 * keeps the old path (queue the refresh), so a flaky RPC never hides a real holding.
 */
export async function findTokensNotHeldByWallet(params: {
  ownerAddress: string;
  items: HoldingIdentity[];
  readHolding?: ReadHolding;
}): Promise<Set<string>> {
  const readHolding = params.readHolding ?? readHoldingFromRpc;
  const notHeld = new Set<string>();
  let nextIndex = 0;

  async function runWorker(): Promise<void> {
    while (nextIndex < params.items.length) {
      const item = params.items[nextIndex];
      nextIndex += 1;

      if (!item) {
        continue;
      }

      let held: boolean | null = null;

      try {
        held = await readHolding({ ...item, ownerAddress: params.ownerAddress });
      } catch (error) {
        logger.warn("wallet_holding_check_failed", {
          chainId: item.chainId,
          contractAddress: item.contractAddress,
          tokenId: item.tokenId,
          error: error instanceof Error ? error.message : String(error)
        });
      }

      if (held === false) {
        notHeld.add(buildHoldingKey(item));
      }
    }
  }

  await Promise.all(
    Array.from({ length: Math.min(maxConcurrentChecks, params.items.length) }, () => runWorker())
  );

  return notHeld;
}

export function buildHoldingKey(item: HoldingIdentity): string {
  return `${item.chainId}:${item.contractAddress.toLowerCase()}:${item.tokenId}`;
}

async function readHoldingFromRpc(params: HoldingIdentity & { ownerAddress: string }): Promise<boolean | null> {
  if (!isSupportedChainId(params.chainId)) {
    return null;
  }

  const rpcUrl = buildRpcUrlsFromEnv()[params.chainId];

  if (!rpcUrl) {
    return null;
  }

  return readTokenHeldByOwner({
    client: getChainPublicClient({ chainId: params.chainId, rpcUrl }),
    contractAddress: params.contractAddress,
    tokenId: params.tokenId,
    ownerAddress: params.ownerAddress
  });
}
