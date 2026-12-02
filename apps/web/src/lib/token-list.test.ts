import { ObjectId, type Db } from "mongodb";
import { buildTokenSearchFilter, type TokenDocument } from "@nft-platform/db";
import { describe, expect, it } from "vitest";
import { parseTokenListInclude, serializeTokenListItems } from "./token-response";

describe("buildTokenSearchFilter", () => {
  it("returns nothing for an empty or blank query", () => {
    expect(buildTokenSearchFilter(undefined)).toBeNull();
    expect(buildTokenSearchFilter("   ")).toBeNull();
  });

  it("searches words as one phrase on the text index", () => {
    expect(buildTokenSearchFilter("  Blue   Dragon ")).toEqual({ $text: { $search: '"Blue Dragon"' } });
  });

  it("matches a contract address exactly, in normalized form", () => {
    expect(buildTokenSearchFilter("0xABCDEFabcdefABCDEFabcdefABCDEFabcdefABCD")).toEqual({
      contractAddress: "0xabcdefabcdefabcdefabcdefabcdefabcdefabcd"
    });
  });

  it("matches a number as a token id or as a word", () => {
    expect(buildTokenSearchFilter("42")).toEqual({
      $or: [{ tokenId: "42" }, { $text: { $search: '"42"' } }]
    });
  });

  it("keeps quotes and negation out of the $search expression", () => {
    // A quote would end the phrase early and "-word" outside a phrase excludes that word.
    expect(buildTokenSearchFilter('dragon" -blue \\')).toEqual({ $text: { $search: '"dragon blue"' } });
    expect(buildTokenSearchFilter('"""')).toBeNull();
  });
});

describe("parseTokenListInclude", () => {
  it("is off unless metadataPayload is named", () => {
    expect(parseTokenListInclude([])).toEqual({ metadataPayload: false });
    expect(parseTokenListInclude(["media"])).toEqual({ metadataPayload: false });
  });

  it("accepts a comma-separated or repeated parameter", () => {
    expect(parseTokenListInclude(["media, metadataPayload"])).toEqual({ metadataPayload: true });
    expect(parseTokenListInclude(["media", "metadataPayload"])).toEqual({ metadataPayload: true });
  });
});

describe("serializeTokenListItems", () => {
  const token = {
    _id: new ObjectId(),
    chainId: 1,
    contractAddress: "0x1111111111111111111111111111111111111111",
    tokenId: "1",
    name: "Token",
    metadataPayload: { name: "Token", artist: "Ada" },
    imageAssetId: null,
    animationAssetId: null,
    audioAssetId: null
  } as unknown as TokenDocument;

  it("drops the raw payload but still derives creator from it", async () => {
    const [item] = await serializeTokenListItems({} as Db, [token], { metadataPayload: false });

    expect(item).not.toHaveProperty("metadataPayload");
    expect(item?.creator).toMatchObject({ name: "Ada", source: "metadata.artist" });
    expect(item?.name).toBe("Token");
  });

  it("keeps the payload when it is asked for", async () => {
    const [item] = await serializeTokenListItems({} as Db, [token], { metadataPayload: true });

    expect(item).toHaveProperty("metadataPayload", { name: "Token", artist: "Ada" });
  });
});
