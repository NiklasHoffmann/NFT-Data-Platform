import { describe, expect, it } from "vitest";
import { buildHoldingKey } from "./wallet-holding-guard";
import { readHeldErc1155Balances } from "./wallet-erc1155-balance-sync";

const wallet = "0xf034e8ad11f249c8081d9da94852be1734bc11a4";
const probe = "0x1111111111111111111111111111111111111111";
const pass = { chainId: 11155111, contractAddress: "0x2f2a217caa0948bca6df8de110ce41720c51028e", tokenId: "1" };
const sold = { chainId: 11155111, contractAddress: "0x2f2a217caa0948bca6df8de110ce41720c51028e", tokenId: "3" };
const fake = { chainId: 8453, contractAddress: "0x9999999999999999999999999999999999999999", tokenId: "2" };
const broken = { chainId: 8453, contractAddress: "0x8888888888888888888888888888888888888888", tokenId: "3" };

describe("readHeldErc1155Balances", () => {
  it("returns the held balances and skips zero, fake and unreadable ones", async () => {
    const held = await readHeldErc1155Balances({
      ownerAddress: wallet,
      probeAddress: probe,
      items: [pass, sold, fake, broken],
      readBalance: async (item) => {
        if (item.contractAddress === broken.contractAddress) {
          throw new Error("rpc down");
        }

        if (item.contractAddress === fake.contractAddress) {
          return 5n;
        }

        if (item.ownerAddress === probe) {
          return 0n;
        }

        return item.tokenId === pass.tokenId ? 2n : 0n;
      }
    });

    expect(Object.fromEntries(held)).toEqual({ [buildHoldingKey(pass)]: 2n });
  });
});
