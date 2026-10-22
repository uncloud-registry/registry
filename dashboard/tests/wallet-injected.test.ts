import { describe, expect, it } from "vitest";
import {
  EIP1193_FALLBACK_ID,
  createInjectedWalletProvider,
  createProviderDiscovery,
} from "../lib/wallet/injected";
import type { Eip1193Provider, Eip6963ProviderDetail } from "../lib/wallet/injected";
import { WalletUsageError } from "../lib/wallet/types";
import type { WalletState } from "../lib/wallet/types";

const ADDRESS = "0x1111111111111111111111111111111111111111";
const SECOND_ADDRESS = "0x2222222222222222222222222222222222222222";
const TOKEN = "0x3333333333333333333333333333333333333333";
const RECIPIENT = "0x4444444444444444444444444444444444444444";
const TRANSFER_SELECTOR = "a9059cbb";
const WALLET_A = "11111111-1111-4111-8111-111111111111";
const WALLET_B = "22222222-2222-4222-9222-222222222222";
const WALLET_C = "33333333-3333-4333-a333-333333333333";

type Listener = (...args: unknown[]) => void;

interface Call {
  readonly method: string;
  readonly params?: unknown;
}

class FakeEip1193 implements Eip1193Provider {
  readonly calls: Call[] = [];
  accounts: string[] = [ADDRESS];
  chainIdHex = "0x1";
  txHash = `0x${"ab".repeat(32)}`;
  receipt: unknown = {
    status: "0x1",
    blockNumber: "0x10",
  };
  receiptSequence: unknown[] | null = null;
  sendError: unknown = null;
  switchError: unknown = null;
  private readonly listeners = new Map<string, Set<Listener>>();

  async request(args: { method: string; params?: unknown }): Promise<unknown> {
    this.calls.push({ method: args.method, params: args.params });
    switch (args.method) {
      case "eth_accounts":
      case "eth_requestAccounts":
        return [...this.accounts];
      case "eth_chainId":
        return this.chainIdHex;
      case "eth_sendTransaction":
        if (this.sendError !== null) throw this.sendError;
        return this.txHash;
      case "eth_getTransactionReceipt":
        if (this.receiptSequence !== null) {
          return this.receiptSequence.length > 0
            ? this.receiptSequence.shift()
            : this.receipt;
        }
        return this.receipt;
      case "wallet_switchEthereumChain":
        if (this.switchError !== null) throw this.switchError;
        return null;
      default:
        throw new Error(`unexpected method ${args.method}`);
    }
  }

  on(event: string, listener: Listener): void {
    const set = this.listeners.get(event) ?? new Set<Listener>();
    set.add(listener);
    this.listeners.set(event, set);
  }

  removeListener(event: string, listener: Listener): void {
    this.listeners.get(event)?.delete(listener);
  }

  emit(event: string, ...args: unknown[]): void {
    for (const listener of [...(this.listeners.get(event) ?? [])]) listener(...args);
  }

  listenerCount(event: string): number {
    return this.listeners.get(event)?.size ?? 0;
  }

  lastCall(method: string): Call | undefined {
    return [...this.calls].reverse().find((call) => call.method === method);
  }
}

function detail(uuid: string, provider: Eip1193Provider, name = uuid): Eip6963ProviderDetail {
  return { info: { uuid, name }, provider };
}

interface FakeTarget {
  addEventListener(type: string, listener: (event: Event) => void): void;
  removeEventListener(type: string, listener: (event: Event) => void): void;
  dispatchEvent(event: Event): boolean;
  emit(type: string, detail?: unknown): void;
  listenerCount(type: string): number;
}

function fakeTarget(): FakeTarget {
  const listeners = new Map<string, Set<(event: Event) => void>>();
  const invoke = (type: string, event: Event): void => {
    for (const listener of [...(listeners.get(type) ?? [])]) listener(event);
  };
  return {
    addEventListener(type, listener) {
      const set = listeners.get(type) ?? new Set();
      set.add(listener);
      listeners.set(type, set);
    },
    removeEventListener(type, listener) {
      listeners.get(type)?.delete(listener);
    },
    dispatchEvent(event) {
      invoke(event.type, event);
      return true;
    },
    emit(type, eventDetail) {
      invoke(type, { type, detail: eventDetail } as unknown as Event);
    },
    listenerCount(type) {
      return listeners.get(type)?.size ?? 0;
    },
  };
}

describe("EIP-6963 discovery", () => {
  it("deduplicates by UUID and keeps the first valid provider", () => {
    const target = fakeTarget();
    const first = new FakeEip1193();
    const impostor = new FakeEip1193();
    const discovery = createProviderDiscovery({ target, window: {} });

    target.emit("eip6963:announceProvider", detail(WALLET_A, first, "Wallet A"));
    target.emit(
      "eip6963:announceProvider",
      detail(WALLET_A, impostor, "Wallet A impostor"),
    );
    target.emit("eip6963:announceProvider", detail(WALLET_B, first));

    const providers = discovery.providers();
    expect(providers.map((entry) => entry.info.uuid)).toEqual([WALLET_A, WALLET_B]);
    expect(providers[0].provider).toBe(first);
    expect(providers[0].info.name).toBe("Wallet A");
    expect(target.listenerCount("eip6963:announceProvider")).toBe(1);
    discovery.dispose();
  });

  it("ignores malformed announcements and invalid UUIDs", () => {
    const target = fakeTarget();
    const discovery = createProviderDiscovery({ target, window: {} });
    target.emit("eip6963:announceProvider", undefined);
    target.emit("eip6963:announceProvider", { info: {}, provider: {} });
    target.emit("eip6963:announceProvider", {
      info: { uuid: "" },
      provider: new FakeEip1193(),
    });
    for (const uuid of [
      "wallet-a",
      "not-a-uuid",
      "11111111-1111-1111-1111-111111111111",
      "11111111-1111-4111-c111-111111111111",
    ]) {
      target.emit("eip6963:announceProvider", detail(uuid, new FakeEip1193()));
    }
    expect(discovery.providers()).toEqual([]);
    discovery.dispose();
  });

  it("dispatches the request event synchronously and captures the announcement", () => {
    const target = fakeTarget();
    const ethereum = new FakeEip1193();
    target.addEventListener("eip6963:requestProvider", () => {
      target.emit("eip6963:announceProvider", detail(WALLET_A, ethereum));
    });

    const discovery = createProviderDiscovery({ target, window: {} });

    const providers = discovery.providers();
    expect(providers).toHaveLength(1);
    expect(providers[0].info.uuid).toBe(WALLET_A);
    expect(providers[0].provider).toBe(ethereum);
    discovery.dispose();
  });

  it("falls back to window.ethereum when nothing announces", () => {
    const ethereum = new FakeEip1193();
    const discovery = createProviderDiscovery({ target: fakeTarget(), window: { ethereum } });
    const providers = discovery.providers();
    expect(providers).toHaveLength(1);
    expect(providers[0].provider).toBe(ethereum);
    expect(providers[0].info.uuid).toBe(EIP1193_FALLBACK_ID);
    discovery.dispose();
  });

  it("prefers announced providers over the fallback", () => {
    const target = fakeTarget();
    const announced = new FakeEip1193();
    const fallback = new FakeEip1193();
    const discovery = createProviderDiscovery({ target, window: { ethereum: fallback } });
    target.emit("eip6963:announceProvider", detail(WALLET_A, announced));
    expect(discovery.providers().map((entry) => entry.info.uuid)).toEqual([WALLET_A]);
    discovery.dispose();
  });

  it("notifies subscribers and stops after unsubscribe and dispose", () => {
    const target = fakeTarget();
    const discovery = createProviderDiscovery({ target, window: {} });
    const counts: number[] = [];
    const unsubscribe = discovery.subscribe((providers) => counts.push(providers.length));

    target.emit("eip6963:announceProvider", detail(WALLET_A, new FakeEip1193()));
    expect(counts).toEqual([1]);

    unsubscribe();
    target.emit("eip6963:announceProvider", detail(WALLET_B, new FakeEip1193()));
    expect(counts).toEqual([1]);

    discovery.dispose();
    expect(target.listenerCount("eip6963:announceProvider")).toBe(0);
    target.emit("eip6963:announceProvider", detail(WALLET_C, new FakeEip1193()));
    expect(discovery.providers()).toHaveLength(2);
  });
});

describe("injected wallet provider", () => {
  it("connects through the wrapped EIP-1193 provider", async () => {
    const ethereum = new FakeEip1193();
    ethereum.chainIdHex = "0xaa36a7";
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum, "Wallet A"));

    expect(wallet.id).toBe("wallet-a");
    expect(wallet.name).toBe("Wallet A");
    await expect(wallet.connect()).resolves.toEqual({ address: ADDRESS, chainId: 11155111n });
    expect(ethereum.lastCall("eth_accounts")).toBeDefined();
  });

  it("requests accounts when the wallet is locked", async () => {
    const ethereum = new FakeEip1193();
    ethereum.accounts = [];
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));
    await expect(wallet.connect()).rejects.toMatchObject({ category: "unavailable" });
    expect(ethereum.lastCall("eth_requestAccounts")).toBeDefined();
  });

  it("reports account, disconnect, and chain changes and cleans up listeners", async () => {
    const ethereum = new FakeEip1193();
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));
    const states: WalletState[] = [];
    const unsubscribe = wallet.onChange((state) => states.push(state));

    await wallet.connect();
    ethereum.emit("accountsChanged", [SECOND_ADDRESS]);
    ethereum.emit("chainChanged", "0x89");
    ethereum.emit("accountsChanged", []);

    expect(states).toEqual([
      { address: SECOND_ADDRESS, chainId: 1n },
      { address: SECOND_ADDRESS, chainId: 137n },
      { address: null, chainId: 137n },
    ]);

    unsubscribe();
    expect(ethereum.listenerCount("accountsChanged")).toBe(0);
    expect(ethereum.listenerCount("chainChanged")).toBe(0);
  });

  it("switches chain with an explicit hexadecimal chain id", async () => {
    const ethereum = new FakeEip1193();
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));
    await wallet.switchChain(11155111n);
    expect(ethereum.lastCall("wallet_switchEthereumChain")?.params).toEqual([
      { chainId: "0xaa36a7" },
    ]);
  });

  it("maps a wrong-chain switch failure to a bounded category", async () => {
    const ethereum = new FakeEip1193();
    ethereum.switchError = { code: 4902, message: "Unrecognized chain 0x89" };
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));
    await expect(wallet.switchChain(137n)).rejects.toMatchObject({
      category: "wrong-chain",
      message: "wallet request failed",
    });
  });

  it("rejects invalid switch inputs before contacting the wallet", async () => {
    const ethereum = new FakeEip1193();
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));
    await expect(wallet.switchChain(0n)).rejects.toBeInstanceOf(WalletUsageError);
    expect(ethereum.lastCall("wallet_switchEthereumChain")).toBeUndefined();
  });

  it("sends a native transfer with an explicit recipient and base-unit value", async () => {
    const ethereum = new FakeEip1193();
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));
    const handle = await wallet.sendNative(RECIPIENT, 123n);

    const transaction = ethereum.lastCall("eth_sendTransaction")?.params as [
      { from: string; to: string; value: string; data?: string },
    ];
    expect(transaction[0]).toEqual({ from: ADDRESS, to: RECIPIENT, value: "0x7b" });
    expect(transaction[0].data).toBeUndefined();

    await expect(handle.wait()).resolves.toEqual({
      hash: ethereum.txHash,
      status: "success",
      blockNumber: 16,
    });
  });

  it("sends only a fixed ERC-20 transfer call with explicit recipient and amount", async () => {
    const ethereum = new FakeEip1193();
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));
    const amount = 1000n;
    const handle = await wallet.sendToken(TOKEN, RECIPIENT, amount);

    const expectedData =
      `0x${TRANSFER_SELECTOR}` +
      RECIPIENT.slice(2).padStart(64, "0") +
      amount.toString(16).padStart(64, "0");

    const transaction = ethereum.lastCall("eth_sendTransaction")?.params as [
      { from: string; to: string; value: string; data: string },
    ];
    expect(transaction[0]).toEqual({
      from: ADDRESS,
      to: TOKEN,
      value: "0x0",
      data: expectedData,
    });
    await expect(handle.wait()).resolves.toMatchObject({ status: "success" });
  });

  it("maps a rejected request as retryable without retaining provider details", async () => {
    const ethereum = new FakeEip1193();
    ethereum.sendError = { code: 4001, message: "User denied secret 0xdeadbeef" };
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));

    await expect(wallet.sendNative(RECIPIENT, 1n)).rejects.toMatchObject({
      category: "rejected",
      retryable: true,
      message: "wallet request failed",
    });
  });

  it("rejects invalid transfer inputs before contacting the wallet", async () => {
    const ethereum = new FakeEip1193();
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));
    const oversized = 1n << 256n;

    await expect(wallet.sendNative("not-an-address", 1n)).rejects.toBeInstanceOf(
      WalletUsageError,
    );
    await expect(wallet.sendNative(RECIPIENT, -1n)).rejects.toBeInstanceOf(WalletUsageError);
    await expect(wallet.sendNative(RECIPIENT, oversized)).rejects.toBeInstanceOf(
      WalletUsageError,
    );
    await expect(wallet.sendToken("not-an-address", RECIPIENT, 1n)).rejects.toBeInstanceOf(
      WalletUsageError,
    );
    await expect(wallet.sendToken(TOKEN, "not-an-address", 1n)).rejects.toBeInstanceOf(
      WalletUsageError,
    );
    await expect(wallet.sendToken(TOKEN, RECIPIENT, oversized)).rejects.toBeInstanceOf(
      WalletUsageError,
    );
    expect(ethereum.lastCall("eth_sendTransaction")).toBeUndefined();
  });

  it("rejects sends when the wallet is disconnected", async () => {
    const ethereum = new FakeEip1193();
    ethereum.accounts = [];
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));
    await expect(wallet.sendNative(RECIPIENT, 1n)).rejects.toMatchObject({
      category: "unavailable",
    });
  });

  it("maps a reverted receipt", async () => {
    const ethereum = new FakeEip1193();
    ethereum.receipt = { status: "0x0", blockNumber: "0x11" };
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));
    const handle = await wallet.sendNative(RECIPIENT, 1n);
    await expect(handle.wait()).resolves.toMatchObject({
      status: "reverted",
      blockNumber: 17,
    });
  });

  it("polls through an initial null receipt before returning a mined receipt", async () => {
    const ethereum = new FakeEip1193();
    ethereum.receiptSequence = [null, { status: "0x1", blockNumber: "0x10" }];
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum), {
      receiptPollIntervalMs: 0,
    });

    const handle = await wallet.sendNative(RECIPIENT, 1n);
    await expect(handle.wait()).resolves.toEqual({
      hash: ethereum.txHash,
      status: "success",
      blockNumber: 16,
    });

    const receiptCalls = ethereum.calls.filter(
      (call) => call.method === "eth_getTransactionReceipt",
    );
    expect(receiptCalls).toHaveLength(2);
  });

  it("rejects undefined instead of polling it as a pending receipt", async () => {
    const ethereum = new FakeEip1193();
    ethereum.receiptSequence = [undefined, { status: "0x1", blockNumber: "0x10" }];
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum), {
      receiptPollIntervalMs: 0,
    });

    const handle = await wallet.sendNative(RECIPIENT, 1n);
    await expect(handle.wait()).rejects.toMatchObject({ category: "failed" });
    const receiptCalls = ethereum.calls.filter(
      (call) => call.method === "eth_getTransactionReceipt",
    );
    expect(receiptCalls).toHaveLength(1);
  });

  it("accepts only valid success and revert receipt status encodings", async () => {
    for (const [status, expected] of [
      ["0x1", "success"],
      ["0x0", "reverted"],
      [1, "success"],
      [0, "reverted"],
      [1n, "success"],
      [0n, "reverted"],
    ] as const) {
      const ethereum = new FakeEip1193();
      ethereum.receipt = { status, blockNumber: 16 };
      const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));
      const handle = await wallet.sendNative(RECIPIENT, 1n);
      await expect(handle.wait()).resolves.toEqual({
        hash: ethereum.txHash,
        status: expected,
        blockNumber: 16,
      });
    }
  });

  it("rejects malformed, unknown-status, and invalid-block receipts", async () => {
    const badReceipts: unknown[] = [
      {},
      { status: "0x2", blockNumber: "0x10" },
      { status: "1", blockNumber: "0x10" },
      { status: null, blockNumber: "0x10" },
      { status: true, blockNumber: "0x10" },
      { status: "0x1" },
      { status: "0x1", blockNumber: null },
      { status: "0x1", blockNumber: "not-hex" },
      { status: "0x1", blockNumber: -1 },
      { status: "0x1", blockNumber: 1.5 },
    ];

    for (const receipt of badReceipts) {
      const ethereum = new FakeEip1193();
      ethereum.receipt = receipt;
      const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));
      const handle = await wallet.sendNative(RECIPIENT, 1n);
      await expect(handle.wait()).rejects.toMatchObject({ category: "failed" });
    }
  });

  it("maps an error-shaped receipt to a bounded category", async () => {
    const ethereum = new FakeEip1193();
    ethereum.receipt = { error: { code: 4001, message: "secret 0xdeadbeef" } };
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));
    const handle = await wallet.sendNative(RECIPIENT, 1n);
    await expect(handle.wait()).rejects.toMatchObject({
      category: "rejected",
      message: "wallet request failed",
    });
  });
});
