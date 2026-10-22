import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { FakeWalletProvider } from "../lib/wallet/fake";
import { createWalletStore, setDefaultWalletProvider } from "../lib/stores/wallet";
import { WalletAbortError, WalletError, WalletUsageError } from "../lib/wallet/types";
import type { WalletState } from "../lib/wallet/types";

const ADDRESS = "0x1111111111111111111111111111111111111111";
const SECOND_ADDRESS = "0x2222222222222222222222222222222222222222";
const TOKEN = "0x3333333333333333333333333333333333333333";
const RECIPIENT = "0x4444444444444444444444444444444444444444";

function deferred<T>(): {
  readonly promise: Promise<T>;
  readonly resolve: (value: T) => void;
  readonly reject: (reason: unknown) => void;
} {
  let resolve!: (value: T) => void;
  let reject!: (reason: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

async function flush(): Promise<void> {
  for (let index = 0; index < 10; index += 1) await Promise.resolve();
}

interface StorageWatch {
  readonly calls: string[];
}

function watchStorage(): StorageWatch {
  const calls: string[] = [];
  for (const method of ["getItem", "setItem", "removeItem", "clear", "key"] as const) {
    vi.spyOn(Storage.prototype, method).mockImplementation(() => {
      calls.push(method);
      throw new Error(`storage.${method} must never be called`);
    });
  }
  return { calls };
}

function fakeWallet(
  options: { address?: string | null; chainId?: bigint; confirmations?: number } = {},
): FakeWalletProvider {
  return new FakeWalletProvider({
    address: options.address === undefined ? ADDRESS : options.address,
    chainId: options.chainId ?? 1n,
    confirmations: options.confirmations,
  });
}

describe("wallet store", () => {
  beforeEach(() => {
    setDefaultWalletProvider(null);
  });

  afterEach(() => {
    setDefaultWalletProvider(null);
  });

  it("connects a provider and keeps wallet state in memory only", async () => {
    const storage = watchStorage();
    const store = createWalletStore();
    const wallet = fakeWallet();

    await store.getState().connect(wallet);

    expect(store.getState()).toMatchObject({
      status: "connected",
      address: ADDRESS,
      chainId: 1n,
      error: "none",
    });
    expect(storage.calls).toEqual([]);
  });

  it("rejects connect when no provider is available", async () => {
    const store = createWalletStore();
    await expect(store.getState().connect()).rejects.toMatchObject({ category: "unavailable" });
    expect(store.getState().status).toBe("disconnected");
    expect(store.getState().error).toBe("unavailable");
  });

  it("tracks account, chain, and disconnect events", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);

    wallet.setChainId(137n);
    expect(store.getState().chainId).toBe(137n);

    wallet.setAccount(SECOND_ADDRESS);
    expect(store.getState().address).toBe(SECOND_ADDRESS);

    wallet.disconnect();
    expect(store.getState()).toMatchObject({
      status: "disconnected",
      address: null,
      chainId: null,
    });
  });

  it("removes the provider listener on disconnect", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);
    store.getState().disconnect();

    wallet.setAccount(SECOND_ADDRESS);
    expect(store.getState().address).toBeNull();
    expect(store.getState().status).toBe("disconnected");
  });

  it("switches chain explicitly and updates the chain from the provider", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);

    await store.getState().switchChain(11155111n);

    expect(wallet.chainId).toBe(11155111n);
    expect(store.getState().chainId).toBe(11155111n);
    expect(store.getState().error).toBe("none");
  });

  it("maps a failed chain switch to a bounded category", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);
    wallet.failNextSwitch(new WalletError("wrong-chain", true));

    await expect(store.getState().switchChain(137n)).rejects.toMatchObject({
      category: "wrong-chain",
    });
    expect(store.getState().error).toBe("wrong-chain");
  });

  it("ignores a stale chain-switch completion after provider replacement", async () => {
    const store = createWalletStore();
    const first = fakeWallet({ chainId: 1n });
    await store.getState().connect(first);

    const gate = deferred<void>();
    const originalSwitch = first.switchChain.bind(first);
    first.switchChain = async (chainId) => {
      await gate.promise;
      await originalSwitch(chainId);
    };

    const pending = store.getState().switchChain(137n);
    await flush();

    const second = fakeWallet({ address: SECOND_ADDRESS, chainId: 1n });
    await store.getState().connect(second);

    gate.resolve();
    await expect(pending).resolves.toBeUndefined();
    expect(store.getState().chainId).toBe(1n);
    expect(store.getState().error).toBe("none");
  });

  it("ignores a stale chain-switch failure after provider replacement", async () => {
    const store = createWalletStore();
    const first = fakeWallet({ chainId: 1n });
    await store.getState().connect(first);

    const gate = deferred<void>();
    first.switchChain = async () => {
      await gate.promise;
      throw new WalletError("wrong-chain", true);
    };

    const pending = store.getState().switchChain(137n);
    await flush();

    const second = fakeWallet({ address: SECOND_ADDRESS, chainId: 1n });
    await store.getState().connect(second);

    gate.resolve();
    await expect(pending).resolves.toBeUndefined();
    expect(store.getState().error).toBe("none");
  });

  it("ignores stale provider event callbacks after provider replacement", async () => {
    const store = createWalletStore();
    const first = fakeWallet();
    let staleCallback: ((state: WalletState) => void) | null = null;
    const realOnChange = first.onChange.bind(first);
    first.onChange = (callback) => {
      staleCallback = callback;
      return realOnChange(callback);
    };
    await store.getState().connect(first);

    const second = fakeWallet({ address: SECOND_ADDRESS, chainId: 1n });
    await store.getState().connect(second);

    expect(staleCallback).not.toBeNull();
    staleCallback!({ address: "0x9999999999999999999999999999999999999999", chainId: 137n });

    expect(store.getState().address).toBe(SECOND_ADDRESS);
    expect(store.getState().chainId).toBe(1n);
  });

  it("sends a token transfer with a decimal string amount converted to bigint", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);

    const result = await store.getState().sendToken({
      token: TOKEN,
      to: RECIPIENT,
      amount: "1000000000000000000",
      chainId: 1n,
    });

    expect(result.hash).toMatch(/^0x[0-9a-f]{64}$/);
    expect(result.receipt.status).toBe("success");
    expect(wallet.sent[0]).toMatchObject({
      kind: "token",
      token: TOKEN,
      to: RECIPIENT,
      amount: 1000000000000000000n,
    });
  });

  it("sends a native transfer without precision loss", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);

    await store.getState().sendNative({
      to: RECIPIENT,
      amount: "9007199254740993",
      chainId: 1n,
    });

    expect(wallet.sent[0]).toMatchObject({ kind: "native", to: RECIPIENT });
    expect(wallet.sent[0].amount).toBe(9007199254740993n);
  });

  it("rejects a wrong-chain send before queueing any transaction", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet({ chainId: 1n });
    await store.getState().connect(wallet);

    await expect(
      store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 137n }),
    ).rejects.toMatchObject({ category: "wrong-chain" });

    expect(wallet.started).toBe(0);
    expect(store.getState().error).toBe("wrong-chain");
  });

  it("requires an expected chain before queueing a send", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);

    await expect(
      store.getState().sendNative({
        to: RECIPIENT,
        amount: "1",
      } as unknown as { to: string; amount: string; chainId: bigint }),
    ).rejects.toBeInstanceOf(WalletUsageError);
    await expect(
      store.getState().sendToken({
        token: TOKEN,
        to: RECIPIENT,
        amount: "1",
      } as unknown as { token: string; to: string; amount: string; chainId: bigint }),
    ).rejects.toBeInstanceOf(WalletUsageError);

    expect(wallet.started).toBe(0);
    expect(wallet.sent).toHaveLength(0);
  });

  it("re-checks the expected chain inside the serialized task immediately before sending", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet({ chainId: 1n });
    await store.getState().connect(wallet);
    const gate = deferred<void>();
    wallet.holdNextSend(gate.promise);

    const first = store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 1n });
    const second = store.getState().sendNative({ to: RECIPIENT, amount: "2", chainId: 1n });
    await flush();
    expect(wallet.started).toBe(1);

    wallet.setChainId(137n);
    expect(store.getState().chainId).toBe(137n);

    gate.resolve();
    await expect(first).resolves.toMatchObject({ receipt: { status: "success" } });
    await expect(second).rejects.toMatchObject({ category: "wrong-chain" });

    expect(wallet.started).toBe(1);
    expect(wallet.sent).toHaveLength(1);
    expect(store.getState().error).toBe("wrong-chain");
  });

  it("rejects invalid amounts before touching the provider", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);

    await expect(
      store.getState().sendNative({ to: RECIPIENT, amount: "1.5", chainId: 1n }),
    ).rejects.toBeInstanceOf(WalletUsageError);

    expect(wallet.started).toBe(0);
    expect(store.getState().error).toBe("none");
  });

  it("surfaces a rejected transaction as a bounded error", async () => {
    const storage = watchStorage();
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);
    wallet.queueBehavior("reject");

    await expect(
      store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 1n }),
    ).rejects.toMatchObject({ category: "rejected", retryable: true });

    expect(store.getState().error).toBe("rejected");
    expect(store.getState().sending).toBe(false);
    expect(storage.calls).toEqual([]);
  });

  it("surfaces a failed transaction as a bounded error", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);
    wallet.queueBehavior("fail");

    await expect(
      store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 1n }),
    ).rejects.toMatchObject({ category: "failed" });
    expect(store.getState().error).toBe("failed");
  });

  it("surfaces a reverted receipt as a failed transaction", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);
    wallet.queueBehavior("revert");

    await expect(
      store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 1n }),
    ).rejects.toMatchObject({ category: "failed" });
    expect(store.getState().error).toBe("failed");
  });

  it("serializes store sends so exactly one transaction is in flight", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);
    const gate = deferred<void>();
    wallet.holdNextSend(gate.promise);

    const first = store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 1n });
    const second = store.getState().sendNative({ to: RECIPIENT, amount: "2", chainId: 1n });
    await flush();

    expect(wallet.started).toBe(1);
    expect(wallet.maxActiveSends).toBe(1);
    expect(store.getState().sending).toBe(true);

    gate.resolve();
    await first;
    await second;

    expect(wallet.started).toBe(2);
    expect(wallet.maxActiveSends).toBe(1);
    expect(store.getState().sending).toBe(false);
  });

  it("continues with queued sends after one is rejected", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);
    wallet.queueBehavior("reject");

    const first = store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 1n });
    const second = store.getState().sendNative({ to: RECIPIENT, amount: "2", chainId: 1n });

    await expect(first).rejects.toMatchObject({ category: "rejected" });
    await expect(second).resolves.toMatchObject({ receipt: { status: "success" } });
    expect(wallet.sent).toHaveLength(1);
    expect(wallet.sent[0].amount).toBe(2n);
  });

  it("rejects queued work and detaches on logout", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);
    const gate = deferred<void>();
    wallet.holdNextSend(gate.promise);

    const inFlight = store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 1n });
    const queued = store.getState().sendNative({ to: RECIPIENT, amount: "2", chainId: 1n });
    await flush();

    store.getState().disconnect();

    await expect(queued).rejects.toBeInstanceOf(WalletAbortError);
    expect(store.getState().error).toBe("none");
    expect(store.getState()).toMatchObject({
      status: "disconnected",
      address: null,
      chainId: null,
      sending: false,
    });

    gate.resolve();
    await expect(inFlight).resolves.toMatchObject({ receipt: { status: "success" } });
  });

  it("rejects queued work and rebinds on provider replacement", async () => {
    const store = createWalletStore();
    const first = fakeWallet();
    await store.getState().connect(first);
    const gate = deferred<void>();
    first.holdNextSend(gate.promise);

    const inFlight = store
      .getState()
      .sendNative({ to: RECIPIENT, amount: "1", chainId: 1n });
    const queued = store.getState().sendNative({ to: RECIPIENT, amount: "2", chainId: 1n });
    await flush();

    const second = fakeWallet({ address: SECOND_ADDRESS, chainId: 1n });
    await store.getState().connect(second);

    await expect(queued).rejects.toBeInstanceOf(WalletAbortError);
    expect(store.getState().address).toBe(SECOND_ADDRESS);

    gate.resolve();
    await expect(inFlight).resolves.toMatchObject({ receipt: { status: "success" } });
  });

  it("does not start replacement-provider sends until old in-flight work settles", async () => {
    const store = createWalletStore();
    const first = fakeWallet();
    await store.getState().connect(first);
    const gate = deferred<void>();
    first.holdNextSend(gate.promise);

    const inFlight = store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 1n });
    await flush();
    expect(first.started).toBe(1);

    const second = fakeWallet({ address: SECOND_ADDRESS, chainId: 1n });
    await store.getState().connect(second);

    const replacement = store
      .getState()
      .sendNative({ to: RECIPIENT, amount: "2", chainId: 1n });
    await flush();
    expect(second.started).toBe(0);

    gate.resolve();
    await expect(inFlight).resolves.toMatchObject({ receipt: { status: "success" } });
    await expect(replacement).resolves.toMatchObject({ receipt: { status: "success" } });

    expect(second.started).toBe(1);
    expect(second.maxActiveSends).toBe(1);
    expect(second.sent[0]).toMatchObject({ amount: 2n });
  });

  it("invalidates queued work and blocks sends when the provider disconnects", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);
    const gate = deferred<void>();
    wallet.holdNextSend(gate.promise);

    const inFlight = store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 1n });
    const queued = store.getState().sendNative({ to: RECIPIENT, amount: "2", chainId: 1n });
    await flush();

    wallet.disconnect();

    await expect(queued).rejects.toBeInstanceOf(WalletAbortError);
    expect(store.getState()).toMatchObject({
      status: "disconnected",
      address: null,
      chainId: null,
      sending: false,
    });
    await expect(
      store.getState().sendNative({ to: RECIPIENT, amount: "3", chainId: 1n }),
    ).rejects.toMatchObject({ category: "unavailable" });
    expect(wallet.started).toBe(1);

    gate.resolve();
    await expect(inFlight).resolves.toMatchObject({ receipt: { status: "success" } });
  });

  it("ignores an in-flight failure after the provider disconnects", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);
    const gate = deferred<void>();
    wallet.holdNextSend(gate.promise);

    const inFlight = store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 1n });
    await flush();
    wallet.disconnect();
    gate.reject(new Error("stale provider failure"));

    await expect(inFlight).rejects.toMatchObject({ category: "failed" });
    expect(store.getState()).toMatchObject({
      status: "disconnected",
      error: "none",
      sending: false,
    });
  });

  it("allows sends again after the provider reconnects", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);

    wallet.disconnect();
    expect(store.getState().status).toBe("disconnected");
    await expect(
      store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 1n }),
    ).rejects.toMatchObject({ category: "unavailable" });

    wallet.setAccount(ADDRESS);
    expect(store.getState().status).toBe("connected");

    await expect(
      store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 1n }),
    ).resolves.toMatchObject({ receipt: { status: "success" } });
    expect(wallet.sent).toHaveLength(1);
  });

  it("clears the last bounded error on request", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);
    wallet.queueBehavior("reject");

    await expect(
      store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 1n }),
    ).rejects.toBeInstanceOf(WalletError);
    expect(store.getState().error).toBe("rejected");

    store.getState().clearError();
    expect(store.getState().error).toBe("none");
  });

  it("recognizes aborted queued work as a cancellation rather than a UI error", async () => {
    const store = createWalletStore();
    const wallet = fakeWallet();
    await store.getState().connect(wallet);
    const gate = deferred<void>();
    wallet.holdNextSend(gate.promise);

    const inFlight = store.getState().sendNative({ to: RECIPIENT, amount: "1", chainId: 1n });
    const queued = store.getState().sendNative({ to: RECIPIENT, amount: "2", chainId: 1n });
    await flush();
    store.getState().disconnect();

    await expect(queued).rejects.toBeInstanceOf(WalletAbortError);
    gate.resolve();
    await inFlight;
  });
});
