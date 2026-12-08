/**
 * Recognises the text of scam airdrops ("$5,000 USDC Reward – claim at x-bonus.com").
 *
 * The wallet holding check cannot catch tokens a wallet really holds: scammers transfer real
 * ERC-1155 tokens to thousands of wallets, and the bait is in the name. The rules are kept
 * conservative: a link alone in a description is normal for real art, so descriptions only count
 * together with bait words.
 */

const urlPattern = /\bhttps?:\/\/|\bwww\./i;
// Explicit TLDs instead of "any .xx", so names like "Vol.II" or "vitalik.eth" stay clean.
const domainPattern =
  /\b[a-z0-9][a-z0-9-]*\.(?:com|io|xyz|net|org|app|site|top|live|gift|fun|pro|vip|club|me|co|cc|link|online|website|lol|info|shop|biz|claims?|rewards?|bonus|cash|finance|network|events?|us|lat|ru|gg|to|ai|ws|tv|so|cx|in|de|uk|eu|ly|sh|my|one|world|today|space|tech|store|digital|zone|life|best|click|win|bet|ltd|pw|su|cfd|sbs|icu|buzz|cyou|monster|rest|bond|homes|quest|ink|wiki|run|tips|money|gold|exchange|market|games?|global|center)\b/i;
// "$5,000" or "$50000" in a title: real collections do not name prices.
const bigAmountPattern = /\$\s?\d{1,3}(?:[,.]\d{3})+|\$\s?\d{4,}/;
const baitPattern =
  /\b(?:claim(?:able|ed)?|airdrop(?:ped)?|reward(?:s)?|voucher|bonus|giveaway|redeem|eligible|congratulations|free\s+mint)\b/i;
const amountPattern =
  /\$\s?\d|\b\d[\d,.]*\s?k?\s?(?:usd|usdc|usdt|eth|weth|btc|dollars?)\b/i;

export type SpamTextSignal = "link_in_name" | "amount_in_name" | "bait_with_link" | "bait_with_amount";

export function detectSpamText(params: {
  tokenName?: string | null;
  collectionName?: string | null;
  collectionSymbol?: string | null;
  description?: string | null;
}): SpamTextSignal | null {
  const titles = [params.tokenName, params.collectionName, params.collectionSymbol]
    .map(normalizeText)
    .filter((value) => value.length > 0);
  const allText = [...titles, normalizeText(params.description)].join("\n");

  if (titles.some((title) => urlPattern.test(title) || domainPattern.test(title))) {
    return "link_in_name";
  }

  if (titles.some((title) => bigAmountPattern.test(title))) {
    return "amount_in_name";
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

/**
 * Scammers write domains in look-alike letters ("𝙚𝙫𝙢𝙚𝙣𝙩𝙧𝙮.𝙘𝙤𝙢") or split them with invisible
 * characters. NFKC folds the styled letters back to ASCII.
 */
function normalizeText(value: string | null | undefined): string {
  if (typeof value !== "string") {
    return "";
  }

  return value.normalize("NFKC").replace(/[\u0000\u200B-\u200D\u2060\uFEFF]/g, "").trim();
}
