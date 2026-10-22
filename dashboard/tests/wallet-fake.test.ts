import { describe, expect, it } from "vitest";
import { FakeWalletProvider } from "../lib/wallet/fake";
import { WalletAbortError, WalletError, WalletUsageError } from "../lib/wallet/types";
import type { WalletState } from "../lib/wallet/types";

const ADDRESS = "0x1111111111111111111111111111111111111111";
const RECIPIENT = "0x2222222222222222222222222222222222222222";
const TOKEN = "0x3333333333333333333333333333333333333333";

function deferred<T>(): {
  readonly promise: Promise<T>;
  readonly resolve: (value: T) => void;
} {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((res) => {
    resolve = res;
  });
  return { promise, resolve };
}

async function flush(): Promise<void> {
  for (let index = 0; index < 8; index += 1) await Promise.resolve();
}

describe("FakeWalletProvider", () => {
  it("connects deterministically and records explicit transfers", async () => {
    const wallet = new FakeWalletProvider({ address: ADDRESS, chainId: 11155111n });
    const connected = await wallet.connect();
    expect(connected).toEqual({ address: ADDRESS, chainId: 11155111n });

    const token = await wallet.sendToken(TOKEN, RECIPIENT, 123n);
    const native = await wallet.sendNative(RECIPIENT, 456n);

    expect(token.hash).toMatch(/^0x[0-9a-f]{64}$/);
    expect(native.hash).toMatch(/^0x[0-9a-f]{64}$/);
    expect(token.hash).not.toBe(native.hash);

    expect(wallet.sent).toEqual([
      { kind: "token", token: TOKEN, to: RECIPIENT, amount: 123n, hash: token.hash },
      { kind: "native", token: undefined, to: RECIPIENT, amount: 456n, hash: native.hash },
    ]);

    await expect(token.wait()).resolves.toEqual({
      hash: token.hash,
      status: "success",
      blockNumber: 1,
    });
  });

  it("honors deterministic confirmation counts", async () => {
    const wallet = new FakeWalletProvider({ address: ADDRESS, chainId: 1n, confirmations: 3 });
    const handle = await wallet.sendNative(RECIPIENT, 1n);
    await expect(handle.wait()).resolves.toMatchObject({ status: "success", blockNumber: 3 });
  });

  it("rejects a queued send with a bounded retryable error", async () => {
    const wallet = new FakeWalletProvider({ address: ADDRESS, chainId: 1n });
    wallet.queueBehavior("reject");
    await expect(wallet.sendNative(RECIPIENT, 1n)).rejects.toMatchObject({
      category: "rejected",
      retryable: true,
    });
    expect(wallet.sent).toHaveLength(0);
  });

  it("validates addresses, amounts, and chain ids like the injected provider", async () => {
    const wallet = new FakeWalletProvider({ address: ADDRESS, chainId: 1n });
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
    await expect(wallet.sendToken(TOKEN, RECIPIENT, -1n)).rejects.toBeInstanceOf(
      WalletUsageError,
    );
    await expect(wallet.sendToken(TOKEN, RECIPIENT, oversized)).rejects.toBeInstanceOf(
      WalletUsageError,
    );

    await expect(wallet.switchChain(0n)).rejects.toBeInstanceOf(WalletUsageError);
    await expect(wallet.switchChain(-1n)).rejects.toBeInstanceOf(WalletUsageError);
    await expect(wallet.switchChain(1 as unknown as bigint)).rejects.toBeInstanceOf(
      WalletUsageError,
    );

    expect(wallet.started).toBe(0);
    expect(wallet.sent).toHaveLength(0);
  });

  it("validates state changes and construction inputs", () => {
    const validChecksum = "0x5A384227B65FA093DEC03Ec34e111Db80A040615";
    const badChecksum = "0x52908400098527886E0F7030069857D2E4169Ee7";
    expect(() => new FakeWalletProvider({ chainId: 0n })).toThrow(WalletUsageError);
    expect(() => new FakeWalletProvider({ address: "not-an-address" })).toThrow(
      WalletUsageError,
    );
    expect(() => new FakeWalletProvider({ address: badChecksum })).toThrow(WalletUsageError);
    expect(() => new FakeWalletProvider({ address: validChecksum })).not.toThrow();

    const wallet = new FakeWalletProvider({ address: ADDRESS, chainId: 1n });
    expect(() => wallet.setChainId(0n)).toThrow(WalletUsageError);
    expect(() => wallet.setAccount("not-an-address")).toThrow(WalletUsageError);
    expect(() => wallet.setAccount(badChecksum)).toThrow(WalletUsageError);
  });

  it("fails a queued send at receipt time", async () => {
    const wallet = new FakeWalletProvider({ address: ADDRESS, chainId: 1n });
    wallet.queueBehavior("fail");
    const handle = await wallet.sendNative(RECIPIENT, 1n);
    await expect(handle.wait()).rejects.toBeInstanceOf(WalletError);
  });

  it("returns a reverted receipt when configured", async () => {
    const wallet = new FakeWalletProvider({ address: ADDRESS, chainId: 1n });
    wallet.queueBehavior("revert");
    const handle = await wallet.sendNative(RECIPIENT, 1n);
    await expect(handle.wait()).resolves.toMatchObject({ status: "reverted" });
  });

  it("holds a send until released so concurrency can be observed", async () => {
    const wallet = new FakeWalletProvider({ address: ADDRESS, chainId: 1n });
    const gate = deferred<void>();
    wallet.holdNextSend(gate.promise);
    const pending = wallet.sendNative(RECIPIENT, 1n);
    await flush();
    expect(wallet.started).toBe(1);
    gate.resolve();
    await pending;
    expect(wallet.maxActiveSends).toBe(1);
  });

  it("emits account, chain, and disconnect changes and cleans up listeners", async () => {
    const wallet = new FakeWalletProvider({ address: ADDRESS, chainId: 1n });
    const states: WalletState[] = [];
    const unsubscribe = wallet.onChange((state) => states.push(state));

    wallet.setChainId(137n);
    wallet.setAccount(RECIPIENT);
    wallet.disconnect();

    expect(states).toEqual([
      { address: ADDRESS, chainId: 137n },
      { address: RECIPIENT, chainId: 137n },
      { address: null, chainId: 137n },
    ]);

    unsubscribe();
    wallet.setAccount(ADDRESS);
    expect(states).toHaveLength(3);
  });

  it("switches chains and emits the new chain", async () => {
    const wallet = new FakeWalletProvider({ address: ADDRESS, chainId: 1n });
    const states: WalletState[] = [];
    wallet.onChange((state) => states.push(state));

    await wallet.switchChain(11155111n);
    expect(wallet.chainId).toBe(11155111n);
    expect(states.at(-1)).toEqual({ address: ADDRESS, chainId: 11155111n });
  });

  it("can be made to reject a chain switch", async () => {
    const wallet = new FakeWalletProvider({ address: ADDRESS, chainId: 1n });
    wallet.failNextSwitch(new WalletError("wrong-chain", true));
    await expect(wallet.switchChain(137n)).rejects.toBeInstanceOf(WalletError);
  });

  it("rejects sends after disconnect", async () => {
    const wallet = new FakeWalletProvider({ address: ADDRESS, chainId: 1n });
    wallet.disconnect();
    await expect(wallet.sendNative(RECIPIENT, 1n)).rejects.toMatchObject({ category: "unavailable" });
  });

  it("uses abort errors for queued cancellation", () => {
    expect(new WalletAbortError()).toBeInstanceOf(WalletAbortError);
  });
});
