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
  receipt: { status: string; blockNumber: string } | null = {
    status: "0x1",
    blockNumber: "0x10",
  };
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
  it("announces the request, deduplicates by UUID, and keeps the latest provider", () => {
    const target = fakeTarget();
    const first = new FakeEip1193();
    const second = new FakeEip1193();
    const discovery = createProviderDiscovery({ target, window: {} });

    target.emit("eip6963:announceProvider", detail("wallet-a", first));
    target.emit("eip6963:announceProvider", detail("wallet-a", second, "wallet-a-renamed"));
    target.emit("eip6963:announceProvider", detail("wallet-b", first));

    const providers = discovery.providers();
    expect(providers.map((entry) => entry.info.uuid)).toEqual(["wallet-a", "wallet-b"]);
    expect(providers[0].provider).toBe(second);
    expect(providers[0].info.name).toBe("wallet-a-renamed");
    expect(target.listenerCount("eip6963:announceProvider")).toBe(1);
    discovery.dispose();
  });

  it("ignores malformed announcements", () => {
    const target = fakeTarget();
    const discovery = createProviderDiscovery({ target, window: {} });
    target.emit("eip6963:announceProvider", undefined);
    target.emit("eip6963:announceProvider", { info: {}, provider: {} });
    target.emit("eip6963:announceProvider", { info: { uuid: "" }, provider: new FakeEip1193() });
    expect(discovery.providers()).toEqual([]);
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
    target.emit("eip6963:announceProvider", detail("announced", announced));
    expect(discovery.providers().map((entry) => entry.info.uuid)).toEqual(["announced"]);
    discovery.dispose();
  });

  it("notifies subscribers and stops after unsubscribe and dispose", () => {
    const target = fakeTarget();
    const discovery = createProviderDiscovery({ target, window: {} });
    const counts: number[] = [];
    const unsubscribe = discovery.subscribe((providers) => counts.push(providers.length));

    target.emit("eip6963:announceProvider", detail("a", new FakeEip1193()));
    expect(counts).toEqual([1]);

    unsubscribe();
    target.emit("eip6963:announceProvider", detail("b", new FakeEip1193()));
    expect(counts).toEqual([1]);

    discovery.dispose();
    expect(target.listenerCount("eip6963:announceProvider")).toBe(0);
    target.emit("eip6963:announceProvider", detail("c", new FakeEip1193()));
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

  it("maps a rejected request without retaining provider details", async () => {
    const ethereum = new FakeEip1193();
    ethereum.sendError = { code: 4001, message: "User denied secret 0xdeadbeef" };
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));

    await expect(wallet.sendNative(RECIPIENT, 1n)).rejects.toMatchObject({
      category: "rejected",
      message: "wallet request failed",
    });
  });

  it("rejects invalid transfer inputs before contacting the wallet", async () => {
    const ethereum = new FakeEip1193();
    const wallet = createInjectedWalletProvider(detail("wallet-a", ethereum));

    await expect(wallet.sendNative("not-an-address", 1n)).rejects.toBeInstanceOf(
      WalletUsageError,
    );
    await expect(wallet.sendNative(RECIPIENT, -1n)).rejects.toBeInstanceOf(WalletUsageError);
    await expect(wallet.sendToken("not-an-address", RECIPIENT, 1n)).rejects.toBeInstanceOf(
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
});
