import { BrowserProvider, Interface, getAddress } from "ethers";
import { WalletError, WalletUsageError, toWalletError } from "./types";
import type { TxHandle, TxReceipt, WalletProvider, WalletState } from "./types";

export const EIP1193_FALLBACK_ID = "injected-eip1193";

const ANNOUNCE_EVENT = "eip6963:announceProvider";
const REQUEST_EVENT = "eip6963:requestProvider";
const ADDRESS_PATTERN = /^0x[0-9a-fA-F]{40}$/;
const HASH_PATTERN = /^0x[0-9a-fA-F]{64}$/;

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
 * EIP-6963 discovery with UUID deduplication and `window.ethereum` fallback.
 * The announce listener is removed on dispose; the request event is dispatched
 * synchronously so wallets answer immediately.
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
    if (typeof info?.uuid !== "string" || info.uuid.length === 0) return;
    if (typeof provider?.request !== "function") return;
    announced.set(info.uuid, detail);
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

function normalizeAddress(value: string): string {
  if (typeof value !== "string") throw new WalletUsageError();
  try {
    return getAddress(value);
  } catch {
    throw new WalletUsageError();
  }
}

function normalizeAmount(value: bigint): bigint {
  if (typeof value !== "bigint" || value < 0n) throw new WalletUsageError();
  return value;
}

function toReceipt(hash: string, raw: unknown): TxReceipt | null {
  if (typeof raw !== "object" || raw === null) return null;
  const record = raw as { status?: unknown; blockNumber?: unknown };
  const reverted =
    record.status === "0x0" || record.status === 0 || record.status === 0n;
  return {
    hash,
    status: reverted ? "reverted" : "success",
    blockNumber: parseBlockNumber(record.blockNumber),
  };
}

function parseBlockNumber(value: unknown): number {
  if (typeof value === "number" && Number.isSafeInteger(value)) return value;
  if (typeof value === "bigint") return Number(value);
  if (typeof value === "string" && /^0x[0-9a-fA-F]+$/.test(value)) {
    return Number(BigInt(value));
  }
  return 0;
}

function delay(ms: number): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => setTimeout(resolve, ms));
}
