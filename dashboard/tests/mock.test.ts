import { describe, expect, it, vi } from "vitest";
import { errorFixtures } from "../lib/api/fixtures";
import {
  MockAbortError,
  MockApiClient,
  MockApiError,
  mockSuccessOperationIds,
} from "../lib/api/mock";
import { operationIds } from "../lib/api/types";

describe("MockApiClient", () => {
  it("is keyed by exactly the 18 frozen operationIds", () => {
    expect(operationIds).toHaveLength(18);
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
