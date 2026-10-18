import { describe, expect, it, vi } from "vitest";
import { registryDetail } from "../lib/api/fixtures";
import { ApiAbortError, ApiError, ApiNetworkError, ApiUsageError } from "../lib/api/errors";
import {
  DEFAULT_POLL_INTERVAL_MS,
  MAX_POLL_INTERVAL_MS,
  MIN_POLL_INTERVAL_MS,
  createRegistryStore,
} from "../lib/stores/registry";
import type { ApiClient } from "../lib/api/client";
import type {
  LifecycleState,
  Operation,
  OperationState,
  RegistryDetail,
} from "../lib/api/types";

function detail(registryId: number, state: LifecycleState): RegistryDetail {
  return {
    ...registryDetail,
    registry: { ...registryDetail.registry, id: registryId },
    lifecycle: { ...registryDetail.lifecycle, registryId, state },
  };
}

function operation(registryId: number, state: OperationState): Operation {
  return {
    id: registryId,
    registryId,
    kind: "topup",
    state,
    createdAt: "2026-10-01T00:00:00Z",
    updatedAt: "2026-10-01T00:00:00Z",
  };
}

function detailWithOperation(
  registryId: number,
  state: LifecycleState,
  operationState: OperationState | null,
): RegistryDetail {
  return {
    ...detail(registryId, state),
    operation: operationState === null ? null : operation(registryId, operationState),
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

interface ManualRuntime {
  readonly runtime: {
    setTimeout: (handler: () => void, ms: number) => unknown;
    clearTimeout: (handle: unknown) => void;
  };
  readonly delays: number[];
  runNext(): void;
  pending(): number;
}

function manualRuntime(): ManualRuntime {
  let nextHandle = 1;
  const timers = new Map<number, () => void>();
  const delays: number[] = [];
  return {
    runtime: {
      setTimeout: (handler: () => void, ms: number) => {
        const handle = nextHandle++;
        delays.push(ms);
        timers.set(handle, handler);
        return handle;
      },
      clearTimeout: (handle: unknown) => {
        timers.delete(handle as number);
      },
    },
    delays,
    runNext() {
      const entry = timers.entries().next();
      if (entry.done) throw new Error("no scheduled timer to run");
      const [handle, handler] = entry.value;
      timers.delete(handle);
      handler();
    },
    pending() {
      return timers.size;
    },
  };
}

async function flush(): Promise<void> {
  for (let index = 0; index < 6; index += 1) await Promise.resolve();
}

describe("registry poller timing", () => {
  it("uses a deterministic default interval inside the 3-5 second band", () => {
    expect(DEFAULT_POLL_INTERVAL_MS).toBe(4000);
    expect(DEFAULT_POLL_INTERVAL_MS).toBeGreaterThanOrEqual(MIN_POLL_INTERVAL_MS);
    expect(DEFAULT_POLL_INTERVAL_MS).toBeLessThanOrEqual(MAX_POLL_INTERVAL_MS);
  });

  it("polls while nonterminal and stops once the lifecycle is terminal", async () => {
    const runtime = manualRuntime();
    const client = { call: vi.fn(async () => detail(1, "created")) } as unknown as ApiClient;
    const store = createRegistryStore();

    store.getState().start({ registryId: 1, client, runtime: runtime.runtime });
    runtime.runNext();
    await flush();

    expect(client.call).toHaveBeenCalledTimes(1);
    expect(store.getState().polling).toBe(true);
    expect(store.getState().detail?.registry.id).toBe(1);
    expect(runtime.delays.at(-1)).toBe(DEFAULT_POLL_INTERVAL_MS);
    expect(runtime.pending()).toBe(1);

    (client.call as ReturnType<typeof vi.fn>).mockResolvedValue(detail(1, "ready"));
    runtime.runNext();
    await flush();

    expect(store.getState().polling).toBe(false);
    expect(store.getState().detail?.lifecycle.state).toBe("ready");
    expect(runtime.pending()).toBe(0);
  });

  it("honors a test-provided interval", async () => {
    const runtime = manualRuntime();
    const client = { call: vi.fn(async () => detail(2, "buying")) } as unknown as ApiClient;
    const store = createRegistryStore();

    store.getState().start({ registryId: 2, client, runtime: runtime.runtime, intervalMs: 3500 });
    runtime.runNext();
    await flush();

    expect(runtime.delays.at(-1)).toBe(3500);
  });
});

describe("registry poller cancellation", () => {
  it("cancels the in-flight request and timers on stop, suppressing the late response", async () => {
    const runtime = manualRuntime();
    const pending = deferred<RegistryDetail>();
    let signal: AbortSignal | undefined;
    const client = {
      call: vi.fn((_id: string, options: { signal?: AbortSignal }) => {
        signal = options.signal;
        return pending.promise;
      }),
    } as unknown as ApiClient;
    const store = createRegistryStore();

    store.getState().start({ registryId: 1, client, runtime: runtime.runtime });
    runtime.runNext();

    expect(signal).toBeDefined();
    expect(store.getState().polling).toBe(true);

    store.getState().stop();
    expect(signal?.aborted).toBe(true);
    expect(runtime.pending()).toBe(0);
    expect(store.getState().polling).toBe(false);

    pending.resolve(detail(1, "created"));
    await flush();
    expect(store.getState().detail).toBeNull();
  });

  it("suppresses a stale response from a superseded poller", async () => {
    const runtime = manualRuntime();
    const first = deferred<RegistryDetail>();
    const second = deferred<RegistryDetail>();
    const client = {
      call: vi
        .fn()
        .mockReturnValueOnce(first.promise)
        .mockReturnValueOnce(second.promise),
    } as unknown as ApiClient;
    const store = createRegistryStore();

    store.getState().start({ registryId: 1, client, runtime: runtime.runtime });
    runtime.runNext();
    store.getState().start({ registryId: 2, client, runtime: runtime.runtime });
    runtime.runNext();

    first.resolve(detail(1, "created"));
    await flush();
    expect(store.getState().detail).toBeNull();

    second.resolve(detail(2, "publishing"));
    await flush();
    expect(store.getState().detail?.registry.id).toBe(2);
  });

  it("keeps exactly one active poller under a StrictMode double-mount", async () => {
    const runtime = manualRuntime();
    const client = { call: vi.fn(async () => detail(1, "created")) } as unknown as ApiClient;
    const store = createRegistryStore();

    store.getState().start({ registryId: 1, client, runtime: runtime.runtime });
    runtime.runNext();
    await flush();
    expect(runtime.pending()).toBe(1);

    store.getState().stop();
    expect(runtime.pending()).toBe(0);

    store.getState().start({ registryId: 1, client, runtime: runtime.runtime });
    store.getState().start({ registryId: 1, client, runtime: runtime.runtime });
    expect(runtime.pending()).toBe(1);

    runtime.runNext();
    await flush();
    expect(runtime.pending()).toBe(1);
  });
});

describe("registry poller visibility and auth", () => {
  it("cancels timers and requests when visibility is lost and resumes a single poller", async () => {
    const runtime = manualRuntime();
    const client = { call: vi.fn(async () => detail(3, "funded")) } as unknown as ApiClient;
    const store = createRegistryStore();

    store.getState().start({ registryId: 3, client, runtime: runtime.runtime });
    runtime.runNext();
    await flush();
    expect(runtime.pending()).toBe(1);

    store.getState().setHidden(true);
    expect(runtime.pending()).toBe(0);
    expect(store.getState().polling).toBe(false);

    store.getState().setHidden(false);
    expect(store.getState().polling).toBe(true);
    expect(runtime.pending()).toBe(1);
    runtime.runNext();
    await flush();
    expect(runtime.pending()).toBe(1);
  });

  it("aborts an in-flight request when visibility is lost", async () => {
    const runtime = manualRuntime();
    const pending = deferred<RegistryDetail>();
    let signal: AbortSignal | undefined;
    const client = {
      call: vi.fn((_id: string, options: { signal?: AbortSignal }) => {
        signal = options.signal;
        return pending.promise;
      }),
    } as unknown as ApiClient;
    const store = createRegistryStore();

    store.getState().start({ registryId: 1, client, runtime: runtime.runtime });
    runtime.runNext();
    store.getState().setHidden(true);

    expect(signal?.aborted).toBe(true);
    expect(runtime.pending()).toBe(0);
  });

  it("stops and reports unauthenticated after a 401", async () => {
    const runtime = manualRuntime();
    const client = {
      call: vi.fn(async () => {
        throw new ApiError("unauthenticated", 401, false);
      }),
    } as unknown as ApiClient;
    const store = createRegistryStore();

    store.getState().start({ registryId: 1, client, runtime: runtime.runtime });
    runtime.runNext();
    await flush();

    expect(store.getState().lastError).toBe("unauthenticated");
    expect(store.getState().polling).toBe(false);
    expect(runtime.pending()).toBe(0);
  });

  it("treats an abort as silent cancellation", async () => {
    const runtime = manualRuntime();
    const client = {
      call: vi.fn(async () => {
        throw new ApiAbortError();
      }),
    } as unknown as ApiClient;
    const store = createRegistryStore();

    store.getState().start({ registryId: 1, client, runtime: runtime.runtime });
    runtime.runNext();
    await flush();

    expect(store.getState().lastError).toBe("none");
    expect(store.getState().polling).toBe(true);
    expect(runtime.pending()).toBe(1);
  });

  it("keeps polling after a transient error and clears it on recovery", async () => {
    const runtime = manualRuntime();
    const client = {
      call: vi
        .fn()
        .mockRejectedValueOnce(new ApiNetworkError())
        .mockResolvedValue(detail(1, "created")),
    } as unknown as ApiClient;
    const store = createRegistryStore();

    store.getState().start({ registryId: 1, client, runtime: runtime.runtime });
    runtime.runNext();
    await flush();
    expect(store.getState().lastError).toBe("error");
    expect(runtime.pending()).toBe(1);

    runtime.runNext();
    await flush();
    expect(store.getState().lastError).toBe("none");
    expect(store.getState().detail?.registry.id).toBe(1);
  });

  it("is a no-op to stop or hide before starting", () => {
    const store = createRegistryStore();
    expect(() => store.getState().stop()).not.toThrow();
    expect(() => store.getState().setHidden(true)).not.toThrow();
    expect(store.getState().polling).toBe(false);
  });
});

describe("registry poller interval validation", () => {
  const runtime = manualRuntime();
  const client = { call: vi.fn(async () => detail(1, "created")) } as unknown as ApiClient;

  it("rejects intervals outside the inclusive 3-5 second band or non-integer values", () => {
    for (const intervalMs of [
      MIN_POLL_INTERVAL_MS - 1,
      MAX_POLL_INTERVAL_MS + 1,
      0,
      -1,
      1.5,
      Number.NaN,
      Infinity,
      -Infinity,
    ]) {
      const store = createRegistryStore();
      expect(() =>
        store.getState().start({ registryId: 1, client, runtime: runtime.runtime, intervalMs }),
      ).toThrow(ApiUsageError);
      expect(store.getState().polling).toBe(false);
      expect(runtime.pending()).toBe(0);
    }
  });

  it("accepts the inclusive band bounds and the default", () => {
    for (const intervalMs of [MIN_POLL_INTERVAL_MS, MAX_POLL_INTERVAL_MS, DEFAULT_POLL_INTERVAL_MS]) {
      const store = createRegistryStore();
      expect(() =>
        store.getState().start({ registryId: 1, client, runtime: runtime.runtime, intervalMs }),
      ).not.toThrow();
      expect(store.getState().polling).toBe(true);
      expect(runtime.pending()).toBe(1);
      store.getState().stop();
      expect(runtime.pending()).toBe(0);
    }
  });
});

describe("registry poller top-up operation lifecycle", () => {
  it.each([
    ["ready", "pending"],
    ["ready", "running"],
    ["created", null],
  ] as const)(
    "keeps polling for lifecycle=%s operation=%s",
    async (lifecycleState, operationState) => {
      const runtime = manualRuntime();
      const client = {
        call: vi.fn(async () => detailWithOperation(1, lifecycleState, operationState)),
      } as unknown as ApiClient;
      const store = createRegistryStore();

      store.getState().start({ registryId: 1, client, runtime: runtime.runtime });
      runtime.runNext();
      await flush();

      expect(store.getState().polling).toBe(true);
      expect(runtime.pending()).toBe(1);
    },
  );

  it.each([
    ["ready", "succeeded"],
    ["ready", "failed"],
    ["ready", null],
    ["failed", "succeeded"],
  ] as const)(
    "stops polling for lifecycle=%s operation=%s",
    async (lifecycleState, operationState) => {
      const runtime = manualRuntime();
      const client = {
        call: vi.fn(async () => detailWithOperation(1, lifecycleState, operationState)),
      } as unknown as ApiClient;
      const store = createRegistryStore();

      store.getState().start({ registryId: 1, client, runtime: runtime.runtime });
      runtime.runNext();
      await flush();

      expect(store.getState().polling).toBe(false);
      expect(runtime.pending()).toBe(0);
    },
  );
});

describe("registry poller non-cooperative late responses", () => {
  it("ignores a late response and schedules nothing after visibility loss", async () => {
    const runtime = manualRuntime();
    const pending = deferred<RegistryDetail>();
    const client = { call: vi.fn(() => pending.promise) } as unknown as ApiClient;
    const store = createRegistryStore();

    store.getState().start({ registryId: 1, client, runtime: runtime.runtime });
    runtime.runNext();
    expect(client.call).toHaveBeenCalledTimes(1);

    store.getState().setHidden(true);
    expect(store.getState().polling).toBe(false);
    expect(runtime.pending()).toBe(0);

    pending.resolve(detail(1, "created"));
    await flush();

    expect(store.getState().detail).toBeNull();
    expect(runtime.pending()).toBe(0);
    expect(client.call).toHaveBeenCalledTimes(1);

    store.getState().setHidden(false);
    expect(store.getState().polling).toBe(true);
    expect(runtime.pending()).toBe(1);
    runtime.runNext();
    await flush();
    expect(store.getState().detail?.registry.id).toBe(1);
  });
});
