import { describe, expect, it } from "vitest";
import { readTokenHeldByOwner } from "@nft-platform/chain";
import { buildHoldingKey, findTokensNotHeldByWallet } from "./wallet-holding-guard";

const wallet = "0xf034e8ad11f249c8081d9da94852be1734bc11a4";
const spam = { chainId: 8453, contractAddress: "0x7dbd85ad38cae4242e1a08ac56cd2cd60b5618ff", tokenId: "275" };
const real = { chainId: 8453, contractAddress: "0x41655ae49482de69eec8f6875c34a8ada01965e2", tokenId: "11" };
const unknown = { chainId: 8453, contractAddress: "0x8485a580a9975def42f8c7c5c63e9a0ff058561d", tokenId: "1" };

describe("findTokensNotHeldByWallet", () => {
  it("rejects only tokens the chain says the wallet does not hold", async () => {
    const answers = new Map<string, boolean | null>([
      [buildHoldingKey(spam), false],
      [buildHoldingKey(real), true],
      [buildHoldingKey(unknown), null]
    ]);

    const notHeld = await findTokensNotHeldByWallet({
      ownerAddress: wallet,
      items: [spam, real, unknown],
      readHolding: async (item) => answers.get(buildHoldingKey(item)) ?? null
    });

    expect([...notHeld]).toEqual([buildHoldingKey(spam)]);
  });

  it("keeps the normal path when the RPC check throws", async () => {
    const notHeld = await findTokensNotHeldByWallet({
      ownerAddress: wallet,
      items: [spam],
      readHolding: async () => {
        throw new Error("rpc down");
      }
    });

    expect(notHeld.size).toBe(0);
  });

  it("passes the requested wallet to every check and handles many items", async () => {
    const seenOwners = new Set<string>();
    const items = Array.from({ length: 30 }, (_, index) => ({ ...spam, tokenId: String(index) }));

    const notHeld = await findTokensNotHeldByWallet({
      ownerAddress: wallet,
      items,
      readHolding: async (item) => {
        seenOwners.add(item.ownerAddress);
        return Number(item.tokenId) % 2 === 0;
      }
    });

    expect(seenOwners).toEqual(new Set([wallet]));
    expect(notHeld.size).toBe(15);
  });

  it("matches contract addresses case-insensitively", () => {
    expect(buildHoldingKey({ ...spam, contractAddress: spam.contractAddress.toUpperCase().replace("0X", "0x") }))
      .toBe(buildHoldingKey(spam));
  });
});

describe("readTokenHeldByOwner", () => {
  function fakeClient(answers: { ownerOf?: string; balanceOf?: bigint }) {
    return {
      readContract: async ({ functionName }: { functionName: string }) => {
        const value = answers[functionName as keyof typeof answers];

        if (value === undefined) {
          throw new Error("execution reverted");
        }

        return value;
      }
    } as unknown as Parameters<typeof readTokenHeldByOwner>[0]["client"];
  }

  const base = { contractAddress: spam.contractAddress, tokenId: "275", ownerAddress: wallet };

  it("uses ownerOf for ERC-721 and spots a fake airdrop", async () => {
    await expect(readTokenHeldByOwner({ ...base, client: fakeClient({ ownerOf: "0x5937E647404aeE51634652292e618D3A14D62dDc" }) }))
      .resolves.toBe(false);
    await expect(readTokenHeldByOwner({ ...base, client: fakeClient({ ownerOf: "0xF034e8ad11F249c8081d9da94852bE1734bc11a4" }) }))
      .resolves.toBe(true);
  });

  it("falls back to ERC-1155 balanceOf", async () => {
    await expect(readTokenHeldByOwner({ ...base, client: fakeClient({ balanceOf: 0n }) })).resolves.toBe(false);
    await expect(readTokenHeldByOwner({ ...base, client: fakeClient({ balanceOf: 3n }) })).resolves.toBe(true);
  });

  it("returns null when neither standard answers", async () => {
    await expect(readTokenHeldByOwner({ ...base, client: fakeClient({}) })).resolves.toBeNull();
  });
});
