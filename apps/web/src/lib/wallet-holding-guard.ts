import { randomBytes } from "node:crypto";
import {
  getChainPublicClient,
  inspectWalletTokenHolding,
  isSupportedChainId,
  type WalletTokenHoldingVerdict
} from "@nft-platform/chain";
import { buildRpcUrlsFromEnv } from "./contract-address-guard";
import { logger } from "./logger";

type HoldingIdentity = {
  chainId: number;
  contractAddress: string;
  tokenId: string;
};

type ReadHolding = (
  params: HoldingIdentity & { ownerAddress: string; probeAddress: string }
) => Promise<WalletTokenHoldingVerdict>;

export type RejectedHoldingVerdict = Exclude<WalletTokenHoldingVerdict, "held" | "unknown">;

const maxConcurrentChecks = 8;

export const rejectedHoldingMessages: Record<RejectedHoldingVerdict, string> = {
  not_held:
    "The wallet does not hold this token on-chain, so it was not indexed. Event-only airdrops (spam) look like this.",
  fake_balance:
    "The contract reports a balance for any address, including a random unused one, so it was treated as spam and not indexed.",
  not_nft:
    "The contract answers neither ownerOf nor balanceOf, so it is no ERC-721/1155 token and was not indexed."
};

/**
 * Returns the identities that wallet discover must not index, with the reason.
 *
 * Wallet discover runs on lists from event-based indexers, which count spam airdrops that only
 * emit a Transfer event as holdings. A token is rejected when the chain says the wallet does not
 * hold it, when its contract also claims a balance for a random unused address, or when the
 * contract is no NFT at all. An RPC failure keeps the old path (queue the refresh), so a flaky RPC
 * never hides a real holding.
 */
export async function findRejectedWalletTokens(params: {
  ownerAddress: string;
  items: HoldingIdentity[];
  readHolding?: ReadHolding;
  probeAddress?: string;
}): Promise<Map<string, RejectedHoldingVerdict>> {
  const readHolding = params.readHolding ?? readHoldingFromRpc;
  // Fresh per request, so a contract cannot whitelist the probe.
  const probeAddress = params.probeAddress ?? `0x${randomBytes(20).toString("hex")}`;
  const rejected = new Map<string, RejectedHoldingVerdict>();
  let nextIndex = 0;

  async function runWorker(): Promise<void> {
    while (nextIndex < params.items.length) {
      const item = params.items[nextIndex];
      nextIndex += 1;

      if (!item) {
        continue;
      }

      let verdict: WalletTokenHoldingVerdict = "unknown";

      try {
        verdict = await readHolding({ ...item, ownerAddress: params.ownerAddress, probeAddress });
      } catch (error) {
        logger.warn("wallet_holding_check_failed", {
          chainId: item.chainId,
          contractAddress: item.contractAddress,
          tokenId: item.tokenId,
          error: error instanceof Error ? error.message : String(error)
        });
      }

      if (verdict !== "held" && verdict !== "unknown") {
        rejected.set(buildHoldingKey(item), verdict);
      }
    }
  }

  await Promise.all(
    Array.from({ length: Math.min(maxConcurrentChecks, params.items.length) }, () => runWorker())
  );

  return rejected;
}

export function buildHoldingKey(item: HoldingIdentity): string {
  return `${item.chainId}:${item.contractAddress.toLowerCase()}:${item.tokenId}`;
}

async function readHoldingFromRpc(
  params: HoldingIdentity & { ownerAddress: string; probeAddress: string }
): Promise<WalletTokenHoldingVerdict> {
  if (!isSupportedChainId(params.chainId)) {
    return "unknown";
  }

  const rpcUrl = buildRpcUrlsFromEnv()[params.chainId];

  if (!rpcUrl) {
    return "unknown";
  }

  return inspectWalletTokenHolding({
    client: getChainPublicClient({ chainId: params.chainId, rpcUrl }),
    contractAddress: params.contractAddress,
    tokenId: params.tokenId,
    ownerAddress: params.ownerAddress,
    probeAddress: params.probeAddress
  });
}
