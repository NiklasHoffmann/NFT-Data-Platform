/**
 * Recognises the text of scam airdrops ("$5,000 USDC Reward – claim at x-bonus.com").
 *
 * The wallet holding check cannot catch tokens a wallet really holds: scammers transfer real
 * ERC-1155 tokens to thousands of wallets, and the bait is in the name. The rules are kept
 * conservative: a link alone in a description is normal for real art, so descriptions only count
 * together with bait words.
 */

const urlPattern = /\bhttps?:\/\/|\bwww\./i;
const domainPattern =
  /\b[a-z0-9][a-z0-9-]*\.(?:com|io|xyz|net|org|app|site|top|live|gift|fun|pro|vip|club|me|co|cc|link|online|website|lol|info|shop|biz|claims?|rewards?|bonus|cash|finance|network|events?)\b/i;
const baitPattern =
  /\b(?:claim(?:able|ed)?|airdrop(?:ped)?|reward(?:s)?|voucher|bonus|giveaway|redeem|eligible|congratulations|free\s+mint)\b/i;
const amountPattern =
  /\$\s?\d|\b\d[\d,.]*\s?k?\s?(?:usd|usdc|usdt|eth|weth|btc|dollars?)\b/i;

export type SpamTextSignal = "link_in_name" | "bait_with_link" | "bait_with_amount";

export function detectSpamText(params: {
  tokenName?: string | null;
  collectionName?: string | null;
  collectionSymbol?: string | null;
  description?: string | null;
}): SpamTextSignal | null {
  const titles = [params.tokenName, params.collectionName, params.collectionSymbol]
    .filter((value): value is string => typeof value === "string" && value.trim().length > 0);
  const allText = [...titles, params.description ?? ""].join("\n");

  if (titles.some((title) => urlPattern.test(title) || domainPattern.test(title))) {
    return "link_in_name";
  }

  if (!baitPattern.test(allText)) {
    return null;
  }

  if (urlPattern.test(allText) || domainPattern.test(allText)) {
    return "bait_with_link";
  }

  if (titles.some((title) => amountPattern.test(title))) {
    return "bait_with_amount";
  }

  return null;
}
