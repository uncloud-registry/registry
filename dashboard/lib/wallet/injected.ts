import { BrowserProvider, Interface, getAddress } from "ethers";
import { WalletError, WalletUsageError, toWalletError } from "./types";
import type { TxHandle, TxReceipt, WalletProvider, WalletState } from "./types";

export const EIP1193_FALLBACK_ID = "injected-eip1193";

const ANNOUNCE_EVENT = "eip6963:announceProvider";
const REQUEST_EVENT = "eip6963:requestProvider";
const ADDRESS_PATTERN = /^0x[0-9a-fA-F]{40}$/;
const HASH_PATTERN = /^0x[0-9a-fA-F]{64}$/;
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const MAX_SAFE_BLOCK = BigInt(Number.MAX_SAFE_INTEGER);
const UINT256_MAX = (1n << 256n) - 1n;

const ERC20_INTERFACE = new Interface([
  "function transfer(address to, uint256 amount) returns (bool)",
]);

export interface Eip1193Provider {
  request(args: { method: string; params?: unknown }): Promise<unknown>;
  on?(event: string, listener: (...args: unknown[]) => void): void;
  removeListener?(event: string, listener: (...args: unknown[]) => void): void;
}

export interface Eip6963ProviderInfo {
  readonly uuid: string;
  readonly name: string;
  readonly icon?: string;
  readonly rdns?: string;
}

export interface Eip6963ProviderDetail {
  readonly info: Eip6963ProviderInfo;
  readonly provider: Eip1193Provider;
}

export interface Eip6963Target {
  addEventListener(type: string, listener: (event: Event) => void): void;
  removeEventListener(type: string, listener: (event: Event) => void): void;
  dispatchEvent(event: Event): boolean;
}

export interface WalletWindow {
  readonly ethereum?: Eip1193Provider;
}

export interface ProviderDiscovery {
  providers(): Eip6963ProviderDetail[];
  subscribe(listener: (providers: Eip6963ProviderDetail[]) => void): () => void;
  dispose(): void;
}

export interface ProviderDiscoveryOptions {
  readonly target?: Eip6963Target;
  readonly window?: WalletWindow;
}

/**
 * EIP-6963 discovery with UUID validation, first-valid-wins deduplication, and
 * `window.ethereum` fallback. Invalid or duplicate announcements are ignored so
 * a late announcer cannot impersonate a known wallet UUID. The announce listener
 * is removed on dispose; the request event is dispatched synchronously so wallets
 * answer immediately.
 */
export function createProviderDiscovery(
  options: ProviderDiscoveryOptions = {},
): ProviderDiscovery {
  const target =
    options.target ?? (globalThis.window as unknown as Eip6963Target | undefined);
  const walletWindow =
    options.window ?? (globalThis.window as unknown as WalletWindow | undefined);
  const announced = new Map<string, Eip6963ProviderDetail>();
  const listeners = new Set<(providers: Eip6963ProviderDetail[]) => void>();
  let disposed = false;

  const snapshot = (): Eip6963ProviderDetail[] => {
    const providers = [...announced.values()];
    const fallback = walletWindow?.ethereum;
    if (providers.length === 0 && fallback !== undefined) {
      providers.push({
        info: { uuid: EIP1193_FALLBACK_ID, name: "Injected wallet" },
        provider: fallback,
      });
    }
    return providers;
  };

  const notify = (): void => {
    const providers = snapshot();
    for (const listener of [...listeners]) listener(providers);
  };

  const onAnnounce = (event: Event): void => {
    if (disposed) return;
    const detail = (event as CustomEvent<Eip6963ProviderDetail | undefined>).detail;
    if (typeof detail !== "object" || detail === null) return;
    const { info, provider } = detail;
    if (typeof info?.uuid !== "string" || !UUID_PATTERN.test(info.uuid)) return;
    if (typeof info.name !== "string" || info.name.length === 0) return;
    if (typeof provider?.request !== "function") return;
    const key = info.uuid.toLowerCase();
    if (announced.has(key)) return;
    announced.set(key, detail);
    notify();
  };

  if (target === undefined) {
    return {
      providers: snapshot,
      subscribe() {
        return () => undefined;
      },
      dispose() {
        disposed = true;
      },
    };
  }

  target.addEventListener(ANNOUNCE_EVENT, onAnnounce);
  target.dispatchEvent(new Event(REQUEST_EVENT));

  return {
    providers: snapshot,
    subscribe(listener) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    dispose() {
      if (disposed) return;
      disposed = true;
      target.removeEventListener(ANNOUNCE_EVENT, onAnnounce);
      listeners.clear();
    },
  };
}

export interface InjectedWalletOptions {
  readonly receiptPollIntervalMs?: number;
}

export function createInjectedWalletProvider(
  detail: Eip6963ProviderDetail,
  options: InjectedWalletOptions = {},
): WalletProvider {
  return new InjectedWalletProvider(detail, options);
}

/**
 * The only ethers integration point. Account and chain reads go through
 * `BrowserProvider`; transfers are fixed native/ERC-20 calls built here, never
 * arbitrary calldata supplied by the API.
 */
class InjectedWalletProvider implements WalletProvider {
  readonly id: string;
  readonly name: string;
  private readonly ethereum: Eip1193Provider;
  private readonly browser: BrowserProvider;
  private readonly receiptPollIntervalMs: number;
  private state: WalletState = { address: null, chainId: null };

  constructor(detail: Eip6963ProviderDetail, options: InjectedWalletOptions) {
    this.id = detail.info.uuid;
    this.name = detail.info.name;
    this.ethereum = detail.provider;
    this.browser = new BrowserProvider(detail.provider);
    this.receiptPollIntervalMs = options.receiptPollIntervalMs ?? 1000;
  }

  async connect(): Promise<{ address: string; chainId: bigint }> {
    try {
      const accounts = await this.ethereum.request({ method: "eth_requestAccounts" });
      if (firstAddress(accounts) === null) throw new WalletError("unavailable", false);
      const signer = await this.browser.getSigner();
      const address = await signer.getAddress();
      const chainId = await this.readChainId();
      this.state = { address, chainId };
      return { address, chainId };
    } catch (error) {
      throw toWalletError(error);
    }
  }

  async switchChain(chainId: bigint): Promise<void> {
    if (typeof chainId !== "bigint" || chainId <= 0n) throw new WalletUsageError();
    try {
      await this.ethereum.request({
        method: "wallet_switchEthereumChain",
        params: [{ chainId: `0x${chainId.toString(16)}` }],
      });
    } catch (error) {
      throw toWalletError(error);
    }
  }

  async sendToken(token: string, to: string, amount: bigint): Promise<TxHandle> {
    const tokenAddress = normalizeAddress(token);
    const recipient = normalizeAddress(to);
    const value = normalizeAmount(amount);
    const data = ERC20_INTERFACE.encodeFunctionData("transfer", [recipient, value]);
    return this.submit({ to: tokenAddress, value: "0x0", data });
  }

  async sendNative(to: string, amount: bigint): Promise<TxHandle> {
    const recipient = normalizeAddress(to);
    const value = normalizeAmount(amount);
    return this.submit({ to: recipient, value: `0x${value.toString(16)}` });
  }

  onChange(cb: (state: WalletState) => void): () => void {
    const onAccounts = (accounts: unknown): void => {
      this.state = { ...this.state, address: firstAddress(accounts) };
      cb(this.state);
    };
    const onChain = (rawChainId: unknown): void => {
      try {
        this.state = { ...this.state, chainId: parseChainId(rawChainId) };
      } catch {
        return;
      }
      cb(this.state);
    };
    const onDisconnect = (): void => {
      this.state = { ...this.state, address: null };
      cb(this.state);
    };

    this.ethereum.on?.("accountsChanged", onAccounts);
    this.ethereum.on?.("chainChanged", onChain);
    this.ethereum.on?.("disconnect", onDisconnect);
    return () => {
      this.ethereum.removeListener?.("accountsChanged", onAccounts);
      this.ethereum.removeListener?.("chainChanged", onChain);
      this.ethereum.removeListener?.("disconnect", onDisconnect);
    };
  }

  private async readChainId(): Promise<bigint> {
    return parseChainId(await this.ethereum.request({ method: "eth_chainId" }));
  }

  private async currentAddress(): Promise<string> {
    if (this.state.address !== null) return this.state.address;
    const accounts = await this.ethereum.request({ method: "eth_accounts" });
    const address = firstAddress(accounts);
    if (address === null) throw new WalletError("unavailable", false);
    this.state = { ...this.state, address };
    return address;
  }

  private async submit(transaction: {
    readonly to: string;
    readonly value: string;
    readonly data?: string;
  }): Promise<TxHandle> {
    try {
      const from = await this.currentAddress();
      const rawHash = await this.ethereum.request({
        method: "eth_sendTransaction",
        params: [{ from, ...transaction }],
      });
      return this.track(rawHash);
    } catch (error) {
      throw toWalletError(error);
    }
  }

  private track(rawHash: unknown): TxHandle {
    if (typeof rawHash !== "string" || !HASH_PATTERN.test(rawHash)) {
      throw new WalletError("failed", false);
    }
    const hash = rawHash;
    const ethereum = this.ethereum;
    const pollIntervalMs = this.receiptPollIntervalMs;

    return {
      hash,
      async wait(): Promise<TxReceipt> {
        for (;;) {
          let raw: unknown;
          try {
            raw = await ethereum.request({
              method: "eth_getTransactionReceipt",
              params: [hash],
            });
          } catch (error) {
            throw toWalletError(error);
          }
          const receipt = toReceipt(hash, raw);
          if (receipt !== null) return receipt;
          await delay(pollIntervalMs);
        }
      },
    };
  }
}

function firstAddress(value: unknown): string | null {
  if (!Array.isArray(value)) return null;
  const first: unknown = value[0];
  if (typeof first !== "string" || !ADDRESS_PATTERN.test(first)) return null;
  return first;
}

function parseChainId(value: unknown): bigint {
  if (typeof value === "bigint") {
    if (value <= 0n) throw new WalletUsageError();
    return value;
  }
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value) || value <= 0) throw new WalletUsageError();
    return BigInt(value);
  }
  if (typeof value === "string") {
    if (/^0x[0-9a-fA-F]+$/.test(value)) {
      const parsed = BigInt(value);
      if (parsed <= 0n) throw new WalletUsageError();
      return parsed;
    }
    if (/^[1-9][0-9]*$/.test(value)) return BigInt(value);
  }
  throw new WalletUsageError();
}

export function normalizeAddress(value: string): string {
  if (typeof value !== "string") throw new WalletUsageError();
  try {
    return getAddress(value);
  } catch {
    throw new WalletUsageError();
  }
}

function normalizeAmount(value: bigint): bigint {
  if (typeof value !== "bigint" || value < 0n || value > UINT256_MAX) {
    throw new WalletUsageError();
  }
  return value;
}

function toReceipt(hash: string, raw: unknown): TxReceipt | null {
  if (raw === null) return null;
  if (raw === undefined) throw new WalletError("failed", true);
  if (typeof raw !== "object") throw new WalletError("failed", true);
  const record = raw as { status?: unknown; blockNumber?: unknown; error?: unknown };
  if ("error" in record) {
    if (record.error === undefined || record.error === null) {
      throw new WalletError("failed", true);
    }
    throw toWalletError(record.error);
  }
  const status = receiptStatus(record.status);
  if (status === null) throw new WalletError("failed", true);
  const blockNumber = parseBlockNumber(record.blockNumber);
  if (blockNumber === null) throw new WalletError("failed", true);
  return { hash, status, blockNumber };
}

function receiptStatus(value: unknown): TxReceipt["status"] | null {
  if (value === "0x0" || value === 0 || value === 0n) return "reverted";
  if (value === "0x1" || value === 1 || value === 1n) return "success";
  return null;
}

function parseBlockNumber(value: unknown): number | null {
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value) || value < 0) return null;
    return value;
  }
  if (typeof value === "bigint") {
    if (value < 0n || value > MAX_SAFE_BLOCK) return null;
    return Number(value);
  }
  if (typeof value === "string" && /^0x[0-9a-fA-F]+$/.test(value)) {
    const parsed = BigInt(value);
    if (parsed > MAX_SAFE_BLOCK) return null;
    return Number(parsed);
  }
  return null;
}

function delay(ms: number): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => setTimeout(resolve, ms));
}
