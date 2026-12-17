import { afterEach, describe, expect, it, vi } from "vitest";
import { errorFixtures, registryNamingWithEns } from "../lib/api/fixtures";
import {
  MockAbortError,
  MockApiClient,
  MockApiError,
  MockUsageError,
  mockSuccessOperationIds,
} from "../lib/api/mock";
import type { MockBehaviorMap } from "../lib/api/mock";
import { errorStatusFor, operationIds } from "../lib/api/types";
import type { OperationId } from "../lib/api/types";

describe("MockApiClient", () => {
  it("returns the configured registry naming fixture", async () => {
    const client = new MockApiClient();
    expect(await client.call("getRegistryNaming")).toEqual(registryNamingWithEns);
  });
  it("simulates the declared repository-list storage error", async () => {
    const client = new MockApiClient({ behaviors: {
      listRepositories: { type: "error", code: "chain_unavailable" },
    } });
    await expect(client.call("listRepositories")).rejects.toMatchObject({
      code: "chain_unavailable", status: 503, retryable: true,
    });
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("is keyed by exactly the 22 contract operationIds", () => {
    expect(operationIds).toHaveLength(22);
    expect([...mockSuccessOperationIds].sort()).toEqual([...operationIds].sort());
  });

  it("returns the canonical fixture for every operation deterministically", async () => {
    const client = new MockApiClient();
    for (const operationId of operationIds) {
      const first = await client.call(operationId);
      const second = await client.call(operationId);
      expect(first).toBeDefined();
      expect(first).toEqual(second);
    }
  });

  it("applies deterministic latency through the injected clock", async () => {
    const sleep = vi.fn(async (_ms: number, _signal?: AbortSignal) => {});
    const client = new MockApiClient({ defaultLatencyMs: 250, sleep });

    await client.call("getSession");
    expect(sleep).toHaveBeenCalledWith(250, undefined);

    await client.call("getChain", { latencyMs: 5 });
    expect(sleep).toHaveBeenLastCalledWith(5, undefined);
  });

  it("rejects with an AbortError when the signal is already aborted", async () => {
    const client = new MockApiClient();
    const controller = new AbortController();
    controller.abort();

    await expect(
      client.call("getSession", { signal: controller.signal }),
    ).rejects.toBeInstanceOf(MockAbortError);
  });

  it("cancels an in-flight hanging operation on abort", async () => {
    const client = new MockApiClient({
      behaviors: { listRegistries: { type: "hang" } },
    });
    const controller = new AbortController();
    const pending = client.call("listRegistries", { signal: controller.signal });
    controller.abort();

    await expect(pending).rejects.toBeInstanceOf(MockAbortError);
  });

  it("clears the default latency timer on abort (no leaked handles)", async () => {
    vi.useFakeTimers();
    const client = new MockApiClient({ defaultLatencyMs: 60_000 });
    const controller = new AbortController();

    const pending = client.call("getSession", { signal: controller.signal });
    expect(vi.getTimerCount()).toBe(1);

    controller.abort();
    await expect(pending).rejects.toBeInstanceOf(MockAbortError);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("raises retryable and terminal errors from canonical fixtures with mapped statuses", async () => {
    const client = new MockApiClient({
      behaviors: {
        startTopUp: { type: "error", code: "insufficient_funds" },
        createRegistry: { type: "error", code: "validation_failed" },
      },
    });

    const retryable = await captureError(client.call("startTopUp"));
    expect(retryable).toBeInstanceOf(MockApiError);
    expect(retryable.retryable).toBe(true);
    expect(retryable.status).toBe(402);
    expect(retryable.message).toBe(errorFixtures.insufficientFunds.error.message);

    const terminal = await captureError(client.call("createRegistry"));
    expect(terminal.retryable).toBe(false);
    expect(terminal.status).toBe(400);
    expect(terminal.code).toBe("validation_failed");
  });

  it("only raises operation-valid errors and maps their exact statuses", async () => {
    const client = new MockApiClient({
      behaviors: {
        startTopUp: { type: "error", code: "quote_expired" },
        createInvite: { type: "error", code: "transaction_failed" },
      },
    });

    expect(errorStatusFor("startTopUp", "quote_expired")).toBe(410);
    expect(errorStatusFor("createInvite", "transaction_failed")).toBe(502);

    expect((await captureError(client.call("startTopUp"))).status).toBe(410);
    expect((await captureError(client.call("createInvite"))).status).toBe(502);
  });

  it("rejects impossible operation/error combinations at compile time", () => {
    void new MockApiClient({ behaviors: { startTopUp: { type: "success" } } });
    void new MockApiClient({
      behaviors: { startTopUp: { type: "error", code: "insufficient_funds" } },
    });
    // @ts-expect-error insufficient_funds is not a valid error for createRegistry
    void new MockApiClient({ behaviors: { createRegistry: { type: "error", code: "insufficient_funds" } } });
    // @ts-expect-error quote_expired is not a valid error for listRegistries
    void new MockApiClient({ behaviors: { listRegistries: { type: "error", code: "quote_expired" } } });
  });

  it("defends at runtime against untyped impossible errors", async () => {
    const behaviors = {
      createRegistry: { type: "error", code: "insufficient_funds" },
    } as unknown as MockBehaviorMap;
    const client = new MockApiClient({ behaviors });

    await expect(client.call("createRegistry")).rejects.toBeInstanceOf(MockUsageError);
  });

  it("defends at runtime against unknown operationIds", async () => {
    const client = new MockApiClient();
    await expect(client.call("notAnOperation" as OperationId)).rejects.toBeInstanceOf(
      MockUsageError,
    );
  });
});

async function captureError(promise: Promise<unknown>): Promise<MockApiError> {
  try {
    await promise;
  } catch (error) {
    if (error instanceof MockApiError) return error;
    throw error;
  }
  throw new Error("expected the call to reject");
}
