import { describe, expect, it } from "vitest";
import { SerializedTransactionExecutor } from "../lib/wallet/transactionExecutor";
import { WalletAbortError, WalletError } from "../lib/wallet/types";
import type { TxHandle, WalletProvider, WalletState } from "../lib/wallet/types";

function stubProvider(id = "stub"): WalletProvider {
  return {
    id,
    name: `Provider ${id}`,
    async connect() {
      return { address: "0x1111111111111111111111111111111111111111", chainId: 1n };
    },
    async switchChain() {
      return undefined;
    },
    async sendToken(): Promise<TxHandle> {
      return { hash: "0x", wait: async () => ({ hash: "0x", status: "success", blockNumber: 1 }) };
    },
    async sendNative(): Promise<TxHandle> {
      return { hash: "0x", wait: async () => ({ hash: "0x", status: "success", blockNumber: 1 }) };
    },
    onChange(_cb: (state: WalletState) => void) {
      return () => undefined;
    },
  };
}

function deferred<T>(): {
  readonly promise: Promise<T>;
  readonly resolve: (value: T) => void;
  readonly reject: (reason?: unknown) => void;
} {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

async function flush(): Promise<void> {
  for (let index = 0; index < 8; index += 1) await Promise.resolve();
}

describe("SerializedTransactionExecutor", () => {
  it("runs tasks FIFO with exactly one in flight", async () => {
    const executor = new SerializedTransactionExecutor(stubProvider());
    const order: string[] = [];
    let active = 0;
    let maxActive = 0;
    const first = deferred<void>();
    const second = deferred<void>();

    const task = (name: string, gate: { promise: Promise<void> }) => async () => {
      active += 1;
      maxActive = Math.max(maxActive, active);
      order.push(name);
      await gate.promise;
      active -= 1;
      return name;
    };

    const firstResult = executor.enqueue(task("first", first));
    const secondResult = executor.enqueue(task("second", second));
    await flush();

    expect(order).toEqual(["first"]);
    expect(maxActive).toBe(1);

    first.resolve();
    await flush();
    expect(order).toEqual(["first", "second"]);
    expect(maxActive).toBe(1);

    second.resolve();
    await expect(firstResult).resolves.toBe("first");
    await expect(secondResult).resolves.toBe("second");
  });

  it("continues with later work after an individual rejection", async () => {
    const executor = new SerializedTransactionExecutor(stubProvider());
    const completed: string[] = [];

    const rejected = executor.enqueue(async () => {
      throw new WalletError("rejected", false);
    });
    const next = executor.enqueue(async () => {
      completed.push("next");
      return 2;
    });

    await expect(rejected).rejects.toBeInstanceOf(WalletError);
    await expect(next).resolves.toBe(2);
    expect(completed).toEqual(["next"]);
  });

  it("passes the current provider to each task", async () => {
    const executor = new SerializedTransactionExecutor(stubProvider("one"));
    await expect(executor.enqueue(async (provider) => provider.id)).resolves.toBe("one");
  });

  it("rejects queued work on dispose while letting in-flight work settle", async () => {
    const executor = new SerializedTransactionExecutor(stubProvider());
    const gate = deferred<void>();

    const inFlight = executor.enqueue(async () => {
      await gate.promise;
      return "in-flight";
    });
    const queued = executor.enqueue(async () => "queued");
    await flush();

    executor.dispose();

    await expect(queued).rejects.toBeInstanceOf(WalletAbortError);
    gate.resolve();
    await expect(inFlight).resolves.toBe("in-flight");
    await expect(executor.enqueue(async () => "late")).rejects.toBeInstanceOf(WalletAbortError);
  });

  it("rejects queued work and switches provider on replacement", async () => {
    const executor = new SerializedTransactionExecutor(stubProvider("old"));
    const gate = deferred<void>();
    const seen: string[] = [];

    const inFlight = executor.enqueue(async (provider) => {
      seen.push(provider.id);
      await gate.promise;
      return provider.id;
    });
    const queued = executor.enqueue(async (provider) => {
      seen.push(provider.id);
      return provider.id;
    });
    await flush();

    executor.setProvider(stubProvider("new"));

    await expect(queued).rejects.toBeInstanceOf(WalletAbortError);
    gate.resolve();
    await expect(inFlight).resolves.toBe("old");
    await expect(executor.enqueue(async (provider) => provider.id)).resolves.toBe("new");
    expect(seen).toEqual(["old"]);
  });

  it("keeps one serialization boundary so replacement work waits for old in-flight work", async () => {
    const executor = new SerializedTransactionExecutor(stubProvider("old"));
    const gate = deferred<void>();
    const started: string[] = [];

    const inFlight = executor.enqueue(async (provider) => {
      started.push(provider.id);
      await gate.promise;
      return provider.id;
    });
    await flush();

    executor.setProvider(stubProvider("new"));
    const replacement = executor.enqueue(async (provider) => {
      started.push(provider.id);
      return provider.id;
    });
    await flush();

    expect(started).toEqual(["old"]);

    gate.resolve();
    await expect(inFlight).resolves.toBe("old");
    await expect(replacement).resolves.toBe("new");
    expect(started).toEqual(["old", "new"]);
  });

  it("cancels queued work without disposing or breaking the serialization boundary", async () => {
    const executor = new SerializedTransactionExecutor(stubProvider());
    const gate = deferred<void>();
    const started: string[] = [];

    const inFlight = executor.enqueue(async () => {
      started.push("in-flight");
      await gate.promise;
      return "in-flight";
    });
    const queued = executor.enqueue(async () => {
      started.push("queued");
      return "queued";
    });
    await flush();

    executor.cancelQueued();

    await expect(queued).rejects.toBeInstanceOf(WalletAbortError);
    expect(started).toEqual(["in-flight"]);

    gate.resolve();
    await expect(inFlight).resolves.toBe("in-flight");
    await expect(executor.enqueue(async () => "next")).resolves.toBe("next");
  });

  it("rejects new work after dispose", async () => {
    const executor = new SerializedTransactionExecutor(stubProvider());
    executor.dispose();
    await expect(executor.enqueue(async () => 1)).rejects.toBeInstanceOf(WalletAbortError);
  });
});
