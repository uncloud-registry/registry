import { WalletError, WalletUsageError } from "./types";
import type { TxHandle, TxReceipt, WalletProvider, WalletState } from "./types";

const ADDRESS_PATTERN = /^0x[0-9a-fA-F]{40}$/;
const UINT256_MAX = (1n << 256n) - 1n;

function assertAddress(value: unknown): asserts value is string {
  if (typeof value !== "string" || !ADDRESS_PATTERN.test(value)) {
    throw new WalletUsageError();
  }
}

function assertAmount(value: unknown): asserts value is bigint {
  if (typeof value !== "bigint" || value < 0n || value > UINT256_MAX) {
    throw new WalletUsageError();
  }
}

function assertChainId(value: unknown): asserts value is bigint {
  if (typeof value !== "bigint" || value <= 0n) throw new WalletUsageError();
}

export type FakeSendBehavior = "approve" | "reject" | "fail" | "revert";

type QueuedBehavior = FakeSendBehavior | { readonly hold: Promise<void> };

export interface FakeTransaction {
  readonly kind: "token" | "native";
  readonly token: string | undefined;
  readonly to: string;
  readonly amount: bigint;
  readonly hash: string;
}

export interface FakeWalletProviderOptions {
  readonly id?: string;
  readonly name?: string;
  readonly address?: string | null;
  readonly chainId?: bigint;
  readonly confirmations?: number;
}

/**
 * Deterministic provider for unit and mocked-e2e tests. Transactions resolve
 * without real time, hashes are sequential, and rejection/failure/account/
 * chain transitions are driven explicitly by the test.
 */
export class FakeWalletProvider implements WalletProvider {
  readonly id: string;
  readonly name: string;
  readonly sent: FakeTransaction[] = [];

  private addressValue: string | null;
  private chainIdValue: bigint;
  private readonly confirmations: number;
  private readonly listeners = new Set<(state: WalletState) => void>();
  private readonly behaviors: QueuedBehavior[] = [];
  private nextSwitchError: WalletError | null = null;
  private transactionCount = 0;
  private startedCount = 0;
  private activeSends = 0;
  private peakActiveSends = 0;

  constructor(options: FakeWalletProviderOptions = {}) {
    const chainId = options.chainId ?? 1n;
    assertChainId(chainId);
    const address = options.address === undefined ? null : options.address;
    if (address !== null) assertAddress(address);
    this.id = options.id ?? "fake-wallet";
    this.name = options.name ?? "Fake Wallet";
    this.addressValue = address;
    this.chainIdValue = chainId;
    this.confirmations = options.confirmations ?? 1;
  }

  get address(): string | null {
    return this.addressValue;
  }

  get chainId(): bigint {
    return this.chainIdValue;
  }

  get started(): number {
    return this.startedCount;
  }

  get maxActiveSends(): number {
    return this.peakActiveSends;
  }

  async connect(): Promise<{ address: string; chainId: bigint }> {
    if (this.addressValue === null) throw new WalletError("unavailable", false);
    return { address: this.addressValue, chainId: this.chainIdValue };
  }

  async switchChain(chainId: bigint): Promise<void> {
    assertChainId(chainId);
    if (this.nextSwitchError !== null) {
      const error = this.nextSwitchError;
      this.nextSwitchError = null;
      throw error;
    }
    this.chainIdValue = chainId;
    this.notify();
  }

  async sendToken(token: string, to: string, amount: bigint): Promise<TxHandle> {
    assertAddress(token);
    assertAddress(to);
    assertAmount(amount);
    return this.send("token", token, to, amount);
  }

  async sendNative(to: string, amount: bigint): Promise<TxHandle> {
    assertAddress(to);
    assertAmount(amount);
    return this.send("native", undefined, to, amount);
  }

  onChange(cb: (state: WalletState) => void): () => void {
    this.listeners.add(cb);
    return () => {
      this.listeners.delete(cb);
    };
  }

  queueBehavior(behavior: FakeSendBehavior): void {
    this.behaviors.push(behavior);
  }

  holdNextSend(gate: Promise<void>): void {
    this.behaviors.push({ hold: gate });
  }

  failNextSwitch(error: WalletError): void {
    this.nextSwitchError = error;
  }

  setAccount(address: string | null): void {
    if (address !== null) assertAddress(address);
    this.addressValue = address;
    this.notify();
  }

  setChainId(chainId: bigint): void {
    assertChainId(chainId);
    this.chainIdValue = chainId;
    this.notify();
  }

  disconnect(): void {
    this.setAccount(null);
  }

  private notify(): void {
    const state: WalletState = { address: this.addressValue, chainId: this.chainIdValue };
    for (const listener of [...this.listeners]) listener(state);
  }

  private async send(
    kind: "token" | "native",
    token: string | undefined,
    to: string,
    amount: bigint,
  ): Promise<TxHandle> {
    if (this.addressValue === null) throw new WalletError("unavailable", false);

    this.startedCount += 1;
    this.activeSends += 1;
    this.peakActiveSends = Math.max(this.peakActiveSends, this.activeSends);
    try {
      const behavior = this.behaviors.shift() ?? "approve";
      if (behavior === "reject") throw new WalletError("rejected", true);
      if (typeof behavior === "object") await behavior.hold;

      const hash = this.nextHash();
      this.sent.push({ kind, token, to, amount, hash });

      const receipt: TxReceipt = {
        hash,
        status: behavior === "revert" ? "reverted" : "success",
        blockNumber: this.confirmations,
      };
      const failed = behavior === "fail";

      return {
        hash,
        async wait() {
          if (failed) throw new WalletError("failed", true);
          return receipt;
        },
      };
    } finally {
      this.activeSends -= 1;
    }
  }

  private nextHash(): string {
    this.transactionCount += 1;
    return `0x${this.transactionCount.toString(16).padStart(64, "0")}`;
  }
}
