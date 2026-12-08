import { describe, expect, it } from "vitest";
import { inspectWalletTokenHolding, type WalletTokenHoldingVerdict } from "@nft-platform/chain";
import { buildHoldingKey, findRejectedWalletTokens } from "./wallet-holding-guard";

const wallet = "0xf034e8ad11f249c8081d9da94852be1734bc11a4";
const probe = "0x1111111111111111111111111111111111111111";
const spam = { chainId: 8453, contractAddress: "0x7dbd85ad38cae4242e1a08ac56cd2cd60b5618ff", tokenId: "275" };
const real = { chainId: 8453, contractAddress: "0x41655ae49482de69eec8f6875c34a8ada01965e2", tokenId: "11" };
const unknown = { chainId: 8453, contractAddress: "0x8485a580a9975def42f8c7c5c63e9a0ff058561d", tokenId: "1" };
const fake = { chainId: 8453, contractAddress: "0x9999999999999999999999999999999999999999", tokenId: "2" };
const notNft = { chainId: 8453, contractAddress: "0x8888888888888888888888888888888888888888", tokenId: "3" };

describe("findRejectedWalletTokens", () => {
  it("rejects not-held, fake-balance and non-NFT tokens and keeps held and unknown ones", async () => {
    const answers = new Map<string, WalletTokenHoldingVerdict>([
      [buildHoldingKey(spam), "not_held"],
      [buildHoldingKey(real), "held"],
      [buildHoldingKey(unknown), "unknown"],
      [buildHoldingKey(fake), "fake_balance"],
      [buildHoldingKey(notNft), "not_nft"]
    ]);

    const rejected = await findRejectedWalletTokens({
      ownerAddress: wallet,
      items: [spam, real, unknown, fake, notNft],
      readHolding: async (item) => answers.get(buildHoldingKey(item)) ?? "unknown"
    });

    expect(Object.fromEntries(rejected)).toEqual({
      [buildHoldingKey(spam)]: "not_held",
      [buildHoldingKey(fake)]: "fake_balance",
      [buildHoldingKey(notNft)]: "not_nft"
    });
  });

  it("keeps the normal path when the RPC check throws", async () => {
    const rejected = await findRejectedWalletTokens({
      ownerAddress: wallet,
      items: [spam],
      readHolding: async () => {
        throw new Error("rpc down");
      }
    });

    expect(rejected.size).toBe(0);
  });

  it("uses one random probe address per call and the requested wallet for every check", async () => {
    const seenOwners = new Set<string>();
    const seenProbes = new Set<string>();
    const items = Array.from({ length: 30 }, (_, index) => ({ ...spam, tokenId: String(index) }));

    const rejected = await findRejectedWalletTokens({
      ownerAddress: wallet,
      items,
      readHolding: async (item) => {
        seenOwners.add(item.ownerAddress);
        seenProbes.add(item.probeAddress);
        return Number(item.tokenId) % 2 === 0 ? "held" : "not_held";
      }
    });

    expect(seenOwners).toEqual(new Set([wallet]));
    expect(seenProbes.size).toBe(1);
    expect([...seenProbes][0]).toMatch(/^0x[0-9a-f]{40}$/);
    expect([...seenProbes][0]).not.toBe(wallet);
    expect(rejected.size).toBe(15);
  });

  it("matches contract addresses case-insensitively", () => {
    expect(buildHoldingKey({ ...spam, contractAddress: spam.contractAddress.toUpperCase().replace("0X", "0x") }))
      .toBe(buildHoldingKey(spam));
  });
});

describe("inspectWalletTokenHolding", () => {
  function fakeClient(answers: {
    ownerOf?: string;
    balanceOf?: (owner: string) => bigint;
    rpcDown?: boolean;
  }) {
    return {
      readContract: async ({ functionName, args }: { functionName: string; args: unknown[] }) => {
        if (functionName === "ownerOf" && answers.ownerOf) {
          return answers.ownerOf;
        }

        if (functionName === "balanceOf" && answers.balanceOf) {
          return answers.balanceOf(String(args[0]).toLowerCase());
        }

        throw new Error("execution reverted");
      },
      getBytecode: async () => {
        if (answers.rpcDown) {
          throw new Error("fetch failed");
        }

        return "0x6080";
      }
    } as unknown as Parameters<typeof inspectWalletTokenHolding>[0]["client"];
  }

  const base = { contractAddress: spam.contractAddress, tokenId: "275", ownerAddress: wallet, probeAddress: probe };

  it("uses ownerOf for ERC-721", async () => {
    await expect(inspectWalletTokenHolding({ ...base, client: fakeClient({ ownerOf: "0x5937E647404aeE51634652292e618D3A14D62dDc" }) }))
      .resolves.toBe("not_held");
    await expect(inspectWalletTokenHolding({ ...base, client: fakeClient({ ownerOf: "0xF034e8ad11F249c8081d9da94852bE1734bc11a4" }) }))
      .resolves.toBe("held");
  });

  it("checks ERC-1155 balances against a random probe address", async () => {
    await expect(inspectWalletTokenHolding({ ...base, client: fakeClient({ balanceOf: () => 0n }) }))
      .resolves.toBe("not_held");
    await expect(inspectWalletTokenHolding({ ...base, client: fakeClient({ balanceOf: (owner) => (owner === wallet ? 3n : 0n) }) }))
      .resolves.toBe("held");
    await expect(inspectWalletTokenHolding({ ...base, client: fakeClient({ balanceOf: () => 1n }) }))
      .resolves.toBe("fake_balance");
  });

  it("tells a contract that is no NFT from an RPC failure", async () => {
    await expect(inspectWalletTokenHolding({ ...base, client: fakeClient({}) })).resolves.toBe("not_nft");
    await expect(inspectWalletTokenHolding({ ...base, client: fakeClient({ rpcDown: true }) })).resolves.toBe("unknown");
  });
});
