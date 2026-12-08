import { describe, expect, it } from "vitest";
import { detectSpamText } from "./spam-heuristic";

describe("detectSpamText", () => {
  it.each([
    [{ tokenName: "$5,000 USDC Reward" , description: "Claim your reward at usdc-bonus.com" }, "amount_in_name"],
    [{ tokenName: "Visit eth-drop.xyz to claim" }, "link_in_name"],
    [{ collectionName: "www.base-rewards.live" }, "link_in_name"],
    [{ tokenName: "Airdrop Voucher", description: "Redeem at https://claim-now.app" }, "bait_with_link"],
    [{ tokenName: "1000 USDT Airdrop" }, "bait_with_amount"],
    [{ collectionSymbol: "CLAIM", tokenName: "$2500 bonus" }, "amount_in_name"],
    [{ tokenName: "2500 USDC bonus" }, "bait_with_amount"],
    [{ collectionName: "Visit blazeETH.us to claim rewards" }, "link_in_name"],
    [{ collectionName: "ze 𝙚𝙫𝙢𝙚𝙣𝙩𝙧𝙮.𝙘𝙤𝙢" }, "link_in_name"],
    [{ collectionName: "🎁 10ETH Reward at eeth.lat" }, "link_in_name"],
    [{ collectionName: "# UP $5,000 TO $50,000" }, "amount_in_name"],
    [{ tokenName: "claim\u200B-now.com" }, "link_in_name"]
  ])("flags %o", (input, signal) => {
    expect(detectSpamText(input)).toBe(signal);
  });

  it.each([
    { tokenName: "Bored Ape #1234", collectionName: "BoredApeYachtClub", description: "See https://boredapeyachtclub.com" },
    { tokenName: "Onchain Summer 2024", description: "Commemorative mint. Learn more at base.org" },
    { tokenName: "Reward Pass #12", description: "Holders get early access." },
    { tokenName: "Ideation #7", collectionName: "Ideation", collectionSymbol: "IDEA" },
    { tokenName: "Vol.II #3", collectionName: "vitalik.eth Portraits" },
    { tokenName: "Battle Coin Arena Founder", collectionName: "Octant SQF Voter" },
    { tokenName: "Price $5", collectionName: "Tago World" },
    { tokenName: null, collectionName: null, description: null }
  ])("keeps %o", (input) => {
    expect(detectSpamText(input)).toBeNull();
  });
});
