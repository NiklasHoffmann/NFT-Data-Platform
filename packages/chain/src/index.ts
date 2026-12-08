import process from "node:process";
import {
  normalizeContractAddress,
  normalizeWalletAddress,
  supportedChainIds,
  type NftStandard
} from "@nft-platform/domain";
import {
  getAddress,
  createPublicClient,
  http,
  parseAbi,
  parseAbiItem,
  toHex,
  type Address,
  type Chain,
  type PublicClient
} from "viem";
import { mainnet, optimism, polygon, base, arbitrum, zora, sepolia, baseSepolia, polygonAmoy } from "viem/chains";

const erc165Abi = parseAbi([
  "function supportsInterface(bytes4 interfaceId) view returns (bool)"
]);

const erc721MetadataAbi = parseAbi([
  "function name() view returns (string)",
  "function symbol() view returns (string)",
  "function tokenURI(uint256 tokenId) view returns (string)",
  "function ownerOf(uint256 tokenId) view returns (address)"
]);

const collectionMetadataAbi = parseAbi([
  "function name() view returns (string)",
  "function symbol() view returns (string)",
  "function contractURI() view returns (string)"
]);

const ownableAbi = parseAbi(["function owner() view returns (address)"]);

const erc2981Abi = parseAbi([
  "function royaltyInfo(uint256 tokenId, uint256 salePrice) view returns (address receiver, uint256 royaltyAmount)"
]);

const erc721SupplyAbi = parseAbi([
  "function totalSupply() view returns (uint256)"
]);

const erc1155MetadataAbi = parseAbi([
  "function uri(uint256 id) view returns (string)"
]);

const erc1155SupplyAbi = parseAbi([
  "function totalSupply(uint256 id) view returns (uint256)"
]);

const erc1155ExistsAbi = parseAbi([
  "function exists(uint256 id) view returns (bool)"
]);

const erc1155BalanceAbi = parseAbi([
  "function balanceOf(address account, uint256 id) view returns (uint256)"
]);

const erc1155TransferSingleEvent = parseAbiItem(
  "event TransferSingle(address indexed operator, address indexed from, address indexed to, uint256 id, uint256 value)"
);

const erc1155TransferBatchEvent = parseAbiItem(
  "event TransferBatch(address indexed operator, address indexed from, address indexed to, uint256[] ids, uint256[] values)"
);

const erc721TransferEvent = parseAbiItem(
  "event Transfer(address indexed from, address indexed to, uint256 indexed tokenId)"
);

const erc721TransferEventTopic = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

const zeroWalletAddress = normalizeWalletAddress("0x0000000000000000000000000000000000000000");

const supportedChainsById = {
  1: mainnet,
  10: optimism,
  137: polygon,
  8453: base,
  42161: arbitrum,
  7777777: zora,
  11155111: sepolia,
  84532: baseSepolia,
  80002: polygonAmoy
} as const;

const globalChainRegistry = globalThis as typeof globalThis & {
  __nftPlatformPublicClients__?: Map<string, PublicClient>;
};

export function isSupportedChainId(chainId: number): boolean {
  return supportedChainIds.includes(chainId as (typeof supportedChainIds)[number]);
}

export function expandErc1155UriTemplate(template: string, tokenId: string): string {
  const paddedTokenId = BigInt(tokenId).toString(16).padStart(64, "0");
  return template.replace(/\{id\}/gi, paddedTokenId);
}

/**
 * Public IPFS gateways, in the order they are tried. The previously hardcoded
 * ipfs.io and dweb.link are deliberately absent: both now answer server-side
 * requests with "This IPFS gateway is switching to a service worker gateway only",
 * and cloudflare-ipfs.com was discontinued and no longer accepts connections.
 *
 * Open gateways throttle, so a deployment with real volume should point
 * IPFS_GATEWAY_URLS at its own dedicated gateway and keep these as the fallback.
 */
export const defaultIpfsGatewayHosts = ["gateway.pinata.cloud", "ipfs.filebase.io"] as const;

/**
 * Identifies this client to gateways. Without it Node sends "User-Agent: node",
 * which bot protection in front of several gateways treats as a crawler.
 */
export const assetFetchUserAgent = "nft-data-platform/0.1 (+https://github.com/NiklasHoffmann/NFT-Data-Platform)";

let memoizedGatewayHosts: string[] | null = null;

/**
 * Gateway hosts from IPFS_GATEWAY_URLS, falling back to the public defaults.
 * Accepts bare hosts or full origins, comma separated. Memoized, because the value
 * cannot change without a restart.
 */
export function resolveIpfsGatewayHosts(): string[] {
  if (memoizedGatewayHosts) {
    return memoizedGatewayHosts;
  }

  memoizedGatewayHosts = parseIpfsGatewayHosts(process.env.IPFS_GATEWAY_URLS);
  return memoizedGatewayHosts;
}

export function parseIpfsGatewayHosts(rawValue: string | undefined): string[] {
  const configuredHosts = (rawValue ?? "")
    .split(",")
    .map((entry) => normalizeGatewayHost(entry))
    .filter((host): host is string => Boolean(host));

  return configuredHosts.length > 0 ? [...new Set(configuredHosts)] : [...defaultIpfsGatewayHosts];
}

// A loop instead of /\/+$/: that regex backtracks quadratically on long runs of slashes.
function stripTrailingSlashes(value: string): string {
  let end = value.length;

  while (end > 0 && value[end - 1] === "/") {
    end -= 1;
  }

  return value.slice(0, end);
}

function normalizeGatewayHost(value: string): string | null {
  const trimmed = stripTrailingSlashes(value.trim());

  if (!trimmed) {
    return null;
  }

  try {
    // Tolerates both "example.com" and "https://example.com/" in configuration.
    return new URL(trimmed.includes("://") ? trimmed : `https://${trimmed}`).host;
  } catch {
    return null;
  }
}

export function normalizeAssetUri(uri: string, options?: { gatewayHosts?: readonly string[] }): string {
  if (uri.startsWith("ipfs://")) {
    const [gatewayUrl] = buildIpfsGatewayUrls(uri, options?.gatewayHosts);
    return gatewayUrl ?? uri;
  }

  if (uri.startsWith("ar://")) {
    return uri.replace("ar://", "https://arweave.net/");
  }

  return uri;
}

/**
 * Every gateway URL an ipfs:// or ipns:// URI can be fetched from, one per
 * configured host. Returns an empty array for anything that is not an IPFS URI, so
 * callers can concatenate without branching.
 */
export function buildIpfsGatewayUrls(uri: string, gatewayHosts?: readonly string[]): string[] {
  if (!uri.startsWith("ipfs://")) {
    return [];
  }

  const remainder = uri.slice("ipfs://".length).replace(/^\/+/u, "");

  if (!remainder) {
    return [];
  }

  const hosts = gatewayHosts && gatewayHosts.length > 0 ? gatewayHosts : resolveIpfsGatewayHosts();
  const paths = buildIpfsGatewayPaths(remainder);

  // Host-major order: try every path on one gateway before moving to the next, so a
  // single reachable gateway resolves the URI without touching the others.
  return [...new Set(hosts.flatMap((host) => paths.map((path) => `https://${host}/${path}`)))];
}

function buildIpfsGatewayPaths(remainder: string): string[] {
  if (remainder.startsWith("ipfs/") || remainder.startsWith("ipns/")) {
    return [remainder];
  }

  const [namespace = "", ...pathSegments] = remainder.split("/");
  const normalizedPath = pathSegments.join("/");
  const suffix = normalizedPath ? `/${normalizedPath}` : "";

  if (looksLikeIpfsCid(namespace)) {
    return [`ipfs/${namespace}${suffix}`];
  }

  // Not recognisably a CID: most likely IPNS, but some contracts store a bare CID in
  // a format this check does not cover, so both routes are tried.
  return [`ipns/${namespace}${suffix}`, `ipfs/${namespace}${suffix}`];
}

export function looksLikeIpfsCid(value: string): boolean {
  return /^Qm[1-9A-HJ-NP-Za-km-z]{44}$/.test(value) || /^b[a-z2-7]{20,}$/i.test(value);
}

export type IpfsGatewayReference = {
  namespace: "ipfs" | "ipns";
  /** Everything after the namespace: the CID or IPNS name plus any sub-path. */
  path: string;
  /** Preserved because some gateways rely on it, notably ?filename=. */
  search: string;
};

/**
 * Recognises both gateway URL shapes. Path style keeps the namespace in the path
 * (https://gw/ipfs/<cid>/file.png). Subdomain style moves it into the host
 * (https://<cid>.ipfs.gw/file.png), which is what dweb.link redirects to and what
 * many stored URLs therefore look like. Missing the second shape leaves such a URL
 * pinned to its original gateway with no way to retry it elsewhere.
 */
export function parseIpfsGatewayUrl(value: string): IpfsGatewayReference | null {
  let url: URL;

  try {
    url = new URL(value);
  } catch {
    return null;
  }

  const pathname = url.pathname.replace(/\/+/gu, "/");
  const pathStyle = /^\/(ipfs|ipns)\/(.+)$/u.exec(pathname);

  if (pathStyle) {
    const [, namespace = "", path = ""] = pathStyle;
    return { namespace: namespace as "ipfs" | "ipns", path, search: url.search };
  }

  const [identifier, namespace] = url.hostname.split(".");

  if (!identifier || (namespace !== "ipfs" && namespace !== "ipns")) {
    return null;
  }

  // Hostnames are case-insensitive, so the identifier arrives lowercased. Subdomain
  // gateways therefore only ever carry base32 CIDv1, which is unaffected.
  const suffix = pathname === "/" ? "" : pathname;
  return { namespace, path: `${identifier}${suffix}`, search: url.search };
}

/**
 * Every gateway URL a given IPFS gateway URL can be retried as, whichever shape it
 * arrived in. Empty for anything that does not reference IPFS content.
 */
export function buildIpfsRetryUrls(value: string, gatewayHosts?: readonly string[]): string[] {
  const reference = parseIpfsGatewayUrl(value);

  if (!reference) {
    return [];
  }

  const hosts = gatewayHosts && gatewayHosts.length > 0 ? gatewayHosts : resolveIpfsGatewayHosts();

  return [
    ...new Set(
      hosts.map((host) => `https://${host}/${reference.namespace}/${reference.path}${reference.search}`)
    )
  ];
}

export function createChainPublicClient(params: {
  chainId: number;
  rpcUrl: string;
}): PublicClient {
  const chain = supportedChainsById[params.chainId as keyof typeof supportedChainsById] as Chain;

  if (!chain) {
    throw new Error(`Unsupported chainId ${params.chainId}.`);
  }

  return createPublicClient({
    chain,
    transport: http(params.rpcUrl, {
      timeout: 15_000,
      retryCount: 3,
      retryDelay: 2_000
    })
  });
}

export function getChainPublicClient(params: {
  chainId: number;
  rpcUrl: string;
}): PublicClient {
  const registry = (globalChainRegistry.__nftPlatformPublicClients__ ??= new Map());
  const cacheKey = `${params.chainId}:${params.rpcUrl}`;
  const existingClient = registry.get(cacheKey);

  if (existingClient) {
    return existingClient;
  }

  const client = createChainPublicClient(params);
  registry.set(cacheKey, client);
  return client;
}

export async function detectNftStandard(params: {
  client: PublicClient;
  contractAddress: string;
  tokenIdHint?: string;
}): Promise<NftStandard | null> {
  const address = getAddress(params.contractAddress);
  const supportsErc721 = await safeReadContract<boolean>({
    client: params.client,
    address,
    abi: erc165Abi,
    functionName: "supportsInterface",
    args: ["0x80ac58cd"]
  });

  if (supportsErc721) {
    return "erc721";
  }

  const supportsErc1155 = await safeReadContract<boolean>({
    client: params.client,
    address,
    abi: erc165Abi,
    functionName: "supportsInterface",
    args: ["0xd9b67a26"]
  });

  if (supportsErc1155) {
    return "erc1155";
  }

  if (params.tokenIdHint) {
    const tokenId = BigInt(params.tokenIdHint);
    const [erc721TokenUri, erc721Owner, erc1155Uri] = await Promise.all([
      safeReadContract<string>({
        client: params.client,
        address,
        abi: erc721MetadataAbi,
        functionName: "tokenURI",
        args: [tokenId]
      }),
      safeReadContract<Address>({
        client: params.client,
        address,
        abi: erc721MetadataAbi,
        functionName: "ownerOf",
        args: [tokenId]
      }),
      safeReadContract<string>({
        client: params.client,
        address,
        abi: erc1155MetadataAbi,
        functionName: "uri",
        args: [tokenId]
      })
    ]);

    if (sanitizeOptionalString(erc721TokenUri) || erc721Owner) {
      return "erc721";
    }

    if (sanitizeOptionalString(erc1155Uri)) {
      return "erc1155";
    }
  }

  return null;
}

export async function readCollectionOnChain(params: {
  client: PublicClient;
  contractAddress: string;
  standard: NftStandard;
}): Promise<{
  name: string | null;
  symbol: string | null;
  contractUriRaw: string | null;
  contractUriResolved: string | null;
  totalSupply: string | null;
  latestBlock: number | null;
}> {
  const address = getAddress(params.contractAddress);
  const [name, symbol, contractUri, totalSupply, blockNumber] = await Promise.all([
    safeReadContract<string>({
      client: params.client,
      address,
      abi: collectionMetadataAbi,
      functionName: "name"
    }),
    safeReadContract<string>({
      client: params.client,
      address,
      abi: collectionMetadataAbi,
      functionName: "symbol"
    }),
    safeReadContract<string>({
      client: params.client,
      address,
      abi: collectionMetadataAbi,
      functionName: "contractURI"
    }),
    params.standard === "erc721"
      ? safeReadContract<bigint>({
          client: params.client,
          address,
          abi: erc721SupplyAbi,
          functionName: "totalSupply"
        })
      : Promise.resolve(null),
    params.client.getBlockNumber().then((value) => Number(value)).catch(() => null)
  ]);

  const sanitizedContractUri = sanitizeOptionalString(contractUri);

  return {
    name: sanitizeOptionalString(name),
    symbol: sanitizeOptionalString(symbol),
    contractUriRaw: sanitizedContractUri,
    contractUriResolved: sanitizedContractUri ? normalizeAssetUri(sanitizedContractUri) : null,
    totalSupply: totalSupply !== null ? totalSupply.toString() : null,
    latestBlock: blockNumber
  };
}

export async function readCollectionSignalsOnChain(params: {
  client: PublicClient;
  contractAddress: string;
  royaltyTokenIdHint?: string | null;
}): Promise<{
  contractOwnerAddress: string | null;
  royaltyRecipientAddress: string | null;
  royaltyBasisPoints: number | null;
}> {
  const address = getAddress(params.contractAddress);
  const [contractOwner, supportsErc2981] = await Promise.all([
    safeReadContract<Address>({
      client: params.client,
      address,
      abi: ownableAbi,
      functionName: "owner"
    }),
    safeReadContract<boolean>({
      client: params.client,
      address,
      abi: erc165Abi,
      functionName: "supportsInterface",
      args: ["0x2a55205a"]
    })
  ]);

  let royaltyRecipientAddress: string | null = null;
  let royaltyBasisPoints: number | null = null;

  if (supportsErc2981) {
    const royaltyInfo = await safeReadContract<readonly [Address, bigint]>({
      client: params.client,
      address,
      abi: erc2981Abi,
      functionName: "royaltyInfo",
      args: [BigInt(params.royaltyTokenIdHint ?? "0"), 10_000n]
    });

    if (royaltyInfo) {
      royaltyRecipientAddress = normalizeWalletAddress(royaltyInfo[0]);
      royaltyBasisPoints = Number(royaltyInfo[1]);
    }
  }

  return {
    contractOwnerAddress: contractOwner ? normalizeWalletAddress(contractOwner) : null,
    royaltyRecipientAddress,
    royaltyBasisPoints
  };
}

export async function findContractDeploymentBlock(params: {
  client: PublicClient;
  contractAddress: string;
  latestBlock?: number | null;
}): Promise<number | null> {
  const address = getAddress(params.contractAddress);
  const latestBlock = params.latestBlock ?? Number(await params.client.getBlockNumber());
  const latestBytecode = await params.client.getBytecode({
    address,
    blockNumber: BigInt(latestBlock)
  }).catch(() => null);

  if (!latestBytecode || latestBytecode === "0x") {
    return null;
  }

  let low = 0n;
  let high = BigInt(latestBlock);
  let found = high;

  while (low <= high) {
    const mid = (low + high) / 2n;
    const bytecode = await params.client.getBytecode({
      address,
      blockNumber: mid
    }).catch(() => null);

    if (bytecode && bytecode !== "0x") {
      found = mid;

      if (mid === 0n) {
        break;
      }

      high = mid - 1n;
    } else {
      low = mid + 1n;
    }
  }

  return Number(found);
}

export async function hasContractBytecode(params: {
  client: PublicClient;
  contractAddress: string;
}): Promise<boolean> {
  const address = getAddress(params.contractAddress);
  const bytecode = await params.client.getBytecode({ address }).catch(() => null);
  return Boolean(bytecode && bytecode !== "0x");
}

export async function readTokenOnChain(params: {
  client: PublicClient;
  contractAddress: string;
  standard: NftStandard;
  tokenId: string;
}): Promise<{
  metadataUriRaw: string | null;
  metadataUriResolved: string | null;
  ownerAddress: string | null;
  supplyQuantity: string | null;
}> {
  const address = getAddress(params.contractAddress);
  const tokenIdBigInt = BigInt(params.tokenId);

  if (params.standard === "erc721") {
    const [rawTokenUri, ownerAddress] = await Promise.all([
      safeReadContract<string>({
        client: params.client,
        address,
        abi: erc721MetadataAbi,
        functionName: "tokenURI",
        args: [tokenIdBigInt]
      }),
      safeReadContract<Address>({
        client: params.client,
        address,
        abi: erc721MetadataAbi,
        functionName: "ownerOf",
        args: [tokenIdBigInt]
      })
    ]);

    return {
      metadataUriRaw: sanitizeOptionalString(rawTokenUri),
      metadataUriResolved: rawTokenUri ? normalizeAssetUri(rawTokenUri) : null,
      ownerAddress: ownerAddress ? normalizeWalletAddress(ownerAddress) : null,
      supplyQuantity: null
    };
  }

  const [rawTokenUri, totalSupply] = await Promise.all([
    safeReadContract<string>({
      client: params.client,
      address,
      abi: erc1155MetadataAbi,
      functionName: "uri",
      args: [tokenIdBigInt]
    }),
    safeReadContract<bigint>({
      client: params.client,
      address,
      abi: erc1155SupplyAbi,
      functionName: "totalSupply",
      args: [tokenIdBigInt]
    })
  ]);

  return {
    metadataUriRaw: sanitizeOptionalString(rawTokenUri),
    metadataUriResolved: rawTokenUri
      ? normalizeAssetUri(expandErc1155UriTemplate(rawTokenUri, params.tokenId))
      : null,
    ownerAddress: null,
    supplyQuantity: totalSupply !== null ? totalSupply.toString() : null
  };
}

/**
 * Answers whether `ownerAddress` holds the token right now, read from the contract itself rather
 * than from Transfer events: spam airdrops emit Transfer events to wallets whose `ownerOf` or
 * `balanceOf` never changes, so event-based indexers report holdings that do not exist.
 *
 * Tries ERC-721 `ownerOf` first, then ERC-1155 `balanceOf`. Returns null when neither call answers
 * (unknown standard, reverting contract, RPC trouble), so callers can fall back to their normal path.
 */
export async function readTokenHeldByOwner(params: {
  client: PublicClient;
  contractAddress: string;
  tokenId: string;
  ownerAddress: string;
}): Promise<boolean | null> {
  const address = getAddress(params.contractAddress);
  const tokenIdBigInt = BigInt(params.tokenId);
  const owner = normalizeWalletAddress(params.ownerAddress);

  const erc721Owner = await safeReadContract<Address>({
    client: params.client,
    address,
    abi: erc721MetadataAbi,
    functionName: "ownerOf",
    args: [tokenIdBigInt]
  });

  if (erc721Owner) {
    return normalizeWalletAddress(erc721Owner) === owner;
  }

  const erc1155Balance = await readErc1155BalanceOf({
    client: params.client,
    contractAddress: params.contractAddress,
    tokenId: params.tokenId,
    ownerAddress: owner
  });

  if (erc1155Balance !== null) {
    return erc1155Balance > 0n;
  }

  return null;
}

export type WalletTokenHoldingVerdict =
  | "held"
  | "not_held"
  | "fake_balance"
  | "not_nft"
  | "unknown";

/**
 * Like `readTokenHeldByOwner`, but also catches the two spam tricks that pass a plain holding check:
 *
 * - `fake_balance`: an ERC-1155 contract that reports a balance for any address. It is asked for
 *   `probeAddress` too, a fresh random address that can never have received a token.
 * - `not_nft`: the RPC answers, but the contract answers neither `ownerOf` nor `balanceOf`, so it is
 *   no ERC-721/1155 token at all (or has no code).
 *
 * `unknown` means the RPC itself failed, so callers keep their normal path.
 */
export async function inspectWalletTokenHolding(params: {
  client: PublicClient;
  contractAddress: string;
  tokenId: string;
  ownerAddress: string;
  probeAddress: string;
}): Promise<WalletTokenHoldingVerdict> {
  const address = getAddress(params.contractAddress);
  const owner = normalizeWalletAddress(params.ownerAddress);

  const erc721Owner = await safeReadContract<Address>({
    client: params.client,
    address,
    abi: erc721MetadataAbi,
    functionName: "ownerOf",
    args: [BigInt(params.tokenId)]
  });

  if (erc721Owner) {
    return normalizeWalletAddress(erc721Owner) === owner ? "held" : "not_held";
  }

  const ownerBalance = await readErc1155BalanceOf({
    client: params.client,
    contractAddress: params.contractAddress,
    tokenId: params.tokenId,
    ownerAddress: owner
  });

  if (ownerBalance !== null) {
    if (ownerBalance === 0n) {
      return "not_held";
    }

    const probeBalance = await readErc1155BalanceOf({
      client: params.client,
      contractAddress: params.contractAddress,
      tokenId: params.tokenId,
      ownerAddress: params.probeAddress
    });

    return probeBalance !== null && probeBalance > 0n ? "fake_balance" : "held";
  }

  try {
    await params.client.getBytecode({ address });
  } catch {
    return "unknown";
  }

  return "not_nft";
}

/**
 * ERC-1155 `balanceOf(owner, id)` at the latest block. One plain eth_call, so it works on RPCs that
 * refuse historical log queries. Returns null when the contract does not answer.
 */
export async function readErc1155BalanceOf(params: {
  client: PublicClient;
  contractAddress: string;
  tokenId: string;
  ownerAddress: string;
}): Promise<bigint | null> {
  return safeReadContract<bigint>({
    client: params.client,
    address: getAddress(params.contractAddress),
    abi: erc1155BalanceAbi,
    functionName: "balanceOf",
    args: [getAddress(normalizeWalletAddress(params.ownerAddress)), BigInt(params.tokenId)]
  });
}

export async function readErc1155TokenExists(params: {
  client: PublicClient;
  contractAddress: string;
  tokenId: string;
}): Promise<boolean | null> {
  const address = getAddress(params.contractAddress);
  const tokenIdBigInt = BigInt(params.tokenId);

  return safeReadContract<boolean>({
    client: params.client,
    address,
    abi: erc1155ExistsAbi,
    functionName: "exists",
    args: [tokenIdBigInt]
  });
}

export async function readErc1155TransfersInRange(params: {
  client: PublicClient;
  contractAddress: string;
  fromBlock: number;
  toBlock: number;
  maxBlockRange?: number;
}): Promise<Array<{
  fromAddress: string | null;
  toAddress: string | null;
  tokenId: string;
  value: string;
  blockNumber: number;
  logIndex: number;
}>> {
  if (params.fromBlock > params.toBlock) {
    return [];
  }

  const address = getAddress(params.contractAddress);
  const chunkSize = BigInt(params.maxBlockRange ?? 2_000);
  const startBlock = BigInt(params.fromBlock);
  const endBlock = BigInt(params.toBlock);
  const transfers: Array<{
    fromAddress: string | null;
    toAddress: string | null;
    tokenId: string;
    value: string;
    blockNumber: number;
    logIndex: number;
  }> = [];

  for (let chunkStart = startBlock; chunkStart <= endBlock; chunkStart += chunkSize) {
    const chunkEnd = chunkStart + chunkSize - 1n > endBlock ? endBlock : chunkStart + chunkSize - 1n;
    const { singleLogs, batchLogs } = await readErc1155LogsForWindowWithFallback({
      client: params.client,
      address,
      fromBlock: chunkStart,
      toBlock: chunkEnd
    });

    for (const log of singleLogs) {
      const args = log.args as {
        from?: Address;
        to?: Address;
        id?: bigint;
        value?: bigint;
      };

      if (args.id === undefined || args.value === undefined) {
        continue;
      }

      transfers.push({
        fromAddress: normalizeTransferAddress(args.from),
        toAddress: normalizeTransferAddress(args.to),
        tokenId: args.id.toString(),
        value: args.value.toString(),
        blockNumber: Number(log.blockNumber ?? 0n),
        logIndex: Number(log.logIndex ?? 0)
      });
    }

    for (const log of batchLogs) {
      const args = log.args as {
        from?: Address;
        to?: Address;
        ids?: bigint[];
        values?: bigint[];
      };

      if (!args.ids || !args.values || args.ids.length !== args.values.length) {
        continue;
      }

      for (let index = 0; index < args.ids.length; index += 1) {
        const tokenId = args.ids[index];
        const value = args.values[index];

        if (tokenId === undefined || value === undefined) {
          continue;
        }

        transfers.push({
          fromAddress: normalizeTransferAddress(args.from),
          toAddress: normalizeTransferAddress(args.to),
          tokenId: tokenId.toString(),
          value: value.toString(),
          blockNumber: Number(log.blockNumber ?? 0n),
          logIndex: Number(log.logIndex ?? 0)
        });
      }
    }
  }

  return transfers.sort((left, right) => {
    if (left.blockNumber !== right.blockNumber) {
      return left.blockNumber - right.blockNumber;
    }

    return left.logIndex - right.logIndex;
  });
}

export async function readErc721TransfersInRange(params: {
  client: PublicClient;
  contractAddress: string;
  fromBlock: number;
  toBlock: number;
  maxBlockRange?: number;
}): Promise<Array<{
  fromAddress: string | null;
  toAddress: string | null;
  tokenId: string;
  blockNumber: number;
  logIndex: number;
}>> {
  if (params.fromBlock > params.toBlock) {
    return [];
  }

  const address = getAddress(params.contractAddress);
  const chunkSize = BigInt(params.maxBlockRange ?? 1_000);
  const startBlock = BigInt(params.fromBlock);
  const endBlock = BigInt(params.toBlock);
  const transfers: Array<{
    fromAddress: string | null;
    toAddress: string | null;
    tokenId: string;
    blockNumber: number;
    logIndex: number;
  }> = [];

  for (let chunkStart = startBlock; chunkStart <= endBlock; chunkStart += chunkSize) {
    const chunkEnd = chunkStart + chunkSize - 1n > endBlock ? endBlock : chunkStart + chunkSize - 1n;
    const logs = (await params.client.request({
      method: "eth_getLogs",
      params: [
        {
          address,
          fromBlock: toHex(chunkStart),
          toBlock: toHex(chunkEnd),
          topics: [erc721TransferEventTopic]
        }
      ]
    })) as Array<{
      topics?: string[];
      blockNumber?: string;
      logIndex?: string;
    }>;

    for (const log of logs) {
      const [, fromTopic, toTopic, tokenIdTopic] = log.topics ?? [];

      if (!fromTopic || !toTopic || !tokenIdTopic) {
        continue;
      }

      transfers.push({
        fromAddress: normalizeTransferAddress(topicToAddress(fromTopic)),
        toAddress: normalizeTransferAddress(topicToAddress(toTopic)),
        tokenId: BigInt(tokenIdTopic).toString(),
        blockNumber: Number(BigInt(log.blockNumber ?? "0x0")),
        logIndex: Number(BigInt(log.logIndex ?? "0x0"))
      });
    }
  }

  return transfers.sort((left, right) => {
    if (left.blockNumber !== right.blockNumber) {
      return left.blockNumber - right.blockNumber;
    }

    return left.logIndex - right.logIndex;
  });
}

export async function hasErc1155TokenTransferActivity(params: {
  client: PublicClient;
  contractAddress: string;
  tokenId: string;
  fromBlock: number;
  toBlock: number;
  maxBlockRange?: number;
}): Promise<boolean | null> {
  if (params.fromBlock > params.toBlock) {
    return false;
  }

  const address = getAddress(params.contractAddress);
  const targetTokenId = BigInt(params.tokenId);
  const chunkSize = BigInt(params.maxBlockRange ?? 2_000);
  const startBlock = BigInt(params.fromBlock);
  const endBlock = BigInt(params.toBlock);

  try {
    for (let chunkStart = startBlock; chunkStart <= endBlock; chunkStart += chunkSize) {
      const chunkEnd = chunkStart + chunkSize - 1n > endBlock ? endBlock : chunkStart + chunkSize - 1n;
      const { singleLogs, batchLogs } = await readErc1155LogsForWindowWithFallback({
        client: params.client,
        address,
        fromBlock: chunkStart,
        toBlock: chunkEnd
      });

      for (const log of singleLogs) {
        const args = log.args as {
          id?: bigint;
        };

        if (args.id === targetTokenId) {
          return true;
        }
      }

      for (const log of batchLogs) {
        const args = log.args as {
          ids?: bigint[];
        };

        if (args.ids?.some((tokenId) => tokenId === targetTokenId)) {
          return true;
        }
      }
    }
  } catch {
    return null;
  }

  return false;
}

export async function readErc1155TransfersForTokenInRange(params: {
  client: PublicClient;
  contractAddress: string;
  tokenId: string;
  fromBlock: number;
  toBlock: number;
  maxBlockRange?: number;
}): Promise<Array<{
  fromAddress: string | null;
  toAddress: string | null;
  tokenId: string;
  value: string;
  blockNumber: number;
  logIndex: number;
}>> {
  if (params.fromBlock > params.toBlock) {
    return [];
  }

  const address = getAddress(params.contractAddress);
  const targetTokenId = BigInt(params.tokenId);
  const chunkSize = BigInt(params.maxBlockRange ?? 2_000);
  const startBlock = BigInt(params.fromBlock);
  const endBlock = BigInt(params.toBlock);
  const transfers: Array<{
    fromAddress: string | null;
    toAddress: string | null;
    tokenId: string;
    value: string;
    blockNumber: number;
    logIndex: number;
  }> = [];

  for (let chunkStart = startBlock; chunkStart <= endBlock; chunkStart += chunkSize) {
    const chunkEnd = chunkStart + chunkSize - 1n > endBlock ? endBlock : chunkStart + chunkSize - 1n;
    const { singleLogs, batchLogs } = await readErc1155LogsForWindowWithFallback({
      client: params.client,
      address,
      fromBlock: chunkStart,
      toBlock: chunkEnd
    });

    for (const log of singleLogs) {
      const args = log.args as {
        from?: Address;
        to?: Address;
        id?: bigint;
        value?: bigint;
      };

      if (args.id !== targetTokenId || args.value === undefined) {
        continue;
      }

      transfers.push({
        fromAddress: normalizeTransferAddress(args.from),
        toAddress: normalizeTransferAddress(args.to),
        tokenId: params.tokenId,
        value: args.value.toString(),
        blockNumber: Number(log.blockNumber ?? 0n),
        logIndex: Number(log.logIndex ?? 0)
      });
    }

    for (const log of batchLogs) {
      const args = log.args as {
        from?: Address;
        to?: Address;
        ids?: bigint[];
        values?: bigint[];
      };

      if (!args.ids || !args.values || args.ids.length !== args.values.length) {
        continue;
      }

      for (let index = 0; index < args.ids.length; index += 1) {
        const tokenId = args.ids[index];
        const value = args.values[index];

        if (tokenId !== targetTokenId || value === undefined) {
          continue;
        }

        transfers.push({
          fromAddress: normalizeTransferAddress(args.from),
          toAddress: normalizeTransferAddress(args.to),
          tokenId: params.tokenId,
          value: value.toString(),
          blockNumber: Number(log.blockNumber ?? 0n),
          logIndex: Number(log.logIndex ?? 0)
        });
      }
    }
  }

  return transfers.sort((left, right) => {
    if (left.blockNumber !== right.blockNumber) {
      return left.blockNumber - right.blockNumber;
    }

    return left.logIndex - right.logIndex;
  });
}

export function getRpcUrlForChain(params: {
  chainId: number;
  rpcUrls: Record<number, string>;
}): string {
  const url = params.rpcUrls[params.chainId];

  if (!url) {
    throw new Error(`No RPC URL configured for chainId ${params.chainId}. Set RPC_URL_${params.chainId} in the environment.`);
  }

  return url;
}

async function safeReadContract<T>(params: {
  client: PublicClient;
  address: Address;
  abi: ReturnType<typeof parseAbi>;
  functionName: string;
  args?: readonly unknown[];
}): Promise<T | null> {
  try {
    return (await params.client.readContract({
      address: params.address,
      abi: params.abi,
      functionName: params.functionName,
      args: params.args
    })) as T;
  } catch {
    return null;
  }
}

function sanitizeOptionalString(value: string | null): string | null {
  if (!value) {
    return null;
  }

  const trimmed = value.trim();
  return trimmed ? trimmed : null;
}

function normalizeTransferAddress(address: Address | undefined): string | null {
  if (!address) {
    return null;
  }

  const normalized = normalizeWalletAddress(address);
  return normalized === zeroWalletAddress ? null : normalized;
}

function topicToAddress(topic: string): Address | undefined {
  if (!topic.startsWith("0x") || topic.length !== 66) {
    return undefined;
  }

  return getAddress(`0x${topic.slice(-40)}`);
}

type Erc1155SingleLogs = Awaited<ReturnType<typeof fetchErc1155TransferSingleLogs>>;
type Erc1155BatchLogs = Awaited<ReturnType<typeof fetchErc1155TransferBatchLogs>>;

const erc1155RateLimitMaxRetries = 4;
const erc1155RateLimitInitialBackoffMs = 1_000;
const erc1155RateLimitMaxBackoffMs = 12_000;

async function fetchErc1155TransferSingleLogs(params: {
  client: PublicClient;
  address: Address;
  fromBlock: bigint;
  toBlock: bigint;
}) {
  return params.client.getLogs({
    address: params.address,
    event: erc1155TransferSingleEvent,
    fromBlock: params.fromBlock,
    toBlock: params.toBlock
  });
}

async function fetchErc1155TransferBatchLogs(params: {
  client: PublicClient;
  address: Address;
  fromBlock: bigint;
  toBlock: bigint;
}) {
  return params.client.getLogs({
    address: params.address,
    event: erc1155TransferBatchEvent,
    fromBlock: params.fromBlock,
    toBlock: params.toBlock
  });
}

async function readErc1155LogsForWindowWithFallback(params: {
  client: PublicClient;
  address: Address;
  fromBlock: bigint;
  toBlock: bigint;
  rateLimitRetryAttempt?: number;
}): Promise<{
  singleLogs: Erc1155SingleLogs;
  batchLogs: Erc1155BatchLogs;
}> {
  try {
    // Query transfer events sequentially to reduce peak request bursts per range.
    const singleLogs = await fetchErc1155TransferSingleLogs(params);
    const batchLogs = await fetchErc1155TransferBatchLogs(params);

    return {
      singleLogs,
      batchLogs
    };
  } catch (error) {
    if (isRateLimitedRpcError(error)) {
      const retryAttempt = params.rateLimitRetryAttempt ?? 0;

      if (retryAttempt < erc1155RateLimitMaxRetries) {
        const backoffMs = Math.min(
          erc1155RateLimitInitialBackoffMs * 2 ** retryAttempt,
          erc1155RateLimitMaxBackoffMs
        );

        await delay(backoffMs);

        return readErc1155LogsForWindowWithFallback({
          ...params,
          rateLimitRetryAttempt: retryAttempt + 1
        });
      }

      throw error;
    }

    if (params.fromBlock >= params.toBlock) {
      console.warn("[chain] failed to read ERC-1155 logs for block", {
        blockNumber: Number(params.fromBlock),
        address: params.address,
        error
      });

      return {
        singleLogs: [],
        batchLogs: []
      };
    }

    const middleBlock = params.fromBlock + (params.toBlock - params.fromBlock) / 2n;
    const leftWindow = await readErc1155LogsForWindowWithFallback({
      client: params.client,
      address: params.address,
      fromBlock: params.fromBlock,
      toBlock: middleBlock
    });
    const rightWindow = await readErc1155LogsForWindowWithFallback({
      client: params.client,
      address: params.address,
      fromBlock: middleBlock + 1n,
      toBlock: params.toBlock
    });

    return {
      singleLogs: [...leftWindow.singleLogs, ...rightWindow.singleLogs],
      batchLogs: [...leftWindow.batchLogs, ...rightWindow.batchLogs]
    };
  }
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

function isRateLimitedRpcError(error: unknown): boolean {
  if (!error || typeof error !== "object") {
    return false;
  }

  const maybeStatus = "status" in error ? (error as { status?: unknown }).status : undefined;

  if (maybeStatus === 429) {
    return true;
  }

  const message = "message" in error ? String((error as { message?: unknown }).message ?? "") : "";
  const details = "details" in error ? String((error as { details?: unknown }).details ?? "") : "";
  const combined = `${message} ${details}`.toLowerCase();

  return combined.includes("429") || combined.includes("too many requests");
}
