import { describe, expect, it } from "vitest";
import { detectSpamText } from "./spam-heuristic";

describe("detectSpamText", () => {
  it.each([
    [{ tokenName: "$5,000 USDC Reward" , description: "Claim your reward at usdc-bonus.com" }, "bait_with_link"],
    [{ tokenName: "Visit eth-drop.xyz to claim" }, "link_in_name"],
    [{ collectionName: "www.base-rewards.live" }, "link_in_name"],
    [{ tokenName: "Airdrop Voucher", description: "Redeem at https://claim-now.app" }, "bait_with_link"],
    [{ tokenName: "1000 USDT Airdrop" }, "bait_with_amount"],
    [{ collectionSymbol: "CLAIM", tokenName: "$2500 bonus" }, "bait_with_amount"]
  ])("flags %o", (input, signal) => {
    expect(detectSpamText(input)).toBe(signal);
  });

  it.each([
    { tokenName: "Bored Ape #1234", collectionName: "BoredApeYachtClub", description: "See https://boredapeyachtclub.com" },
    { tokenName: "Onchain Summer 2024", description: "Commemorative mint. Learn more at base.org" },
    { tokenName: "Reward Pass #12", description: "Holders get early access." },
    { tokenName: "Ideation #7", collectionName: "Ideation", collectionSymbol: "IDEA" },
    { tokenName: null, collectionName: null, description: null }
  ])("keeps %o", (input) => {
    expect(detectSpamText(input)).toBeNull();
  });
});
