// @vitest-environment node
import { describe, expect, it } from "vitest";
import { FetchApiClient } from "../lib/api/client";
import { ApiUsageError } from "../lib/api/errors";
import { topUpQuote } from "../lib/api/fixtures";
import { parseRoute } from "../lib/routing";
import { createActivationCoordinator } from "../lib/activation-coordinator";

const batchId = "a".repeat(64);

describe("Task 5.5 correction acceptance", () => {
  it("serializes and validates the closed top-up days query", async () => {
    const calls: string[] = [];
    const client = new FetchApiClient({
      fetch: async (input) => {
        calls.push(String(input));
        return new Response(JSON.stringify(topUpQuote), { status: 200 });
      },
    });
    await client.call("getTopUpQuote", {
      pathParams: { registryId: 42, batchId },
      query: { days: 30 },
    });
    expect(calls[0]).toContain("/topup-quote?days=30");
    await expect(
      (client.call as unknown as Function)("getTopUpQuote", { pathParams: { registryId: 42, batchId } }),
    ).rejects.toBeInstanceOf(ApiUsageError);
    await expect(
      (client.call as unknown as Function)("getTopUpQuote", {
        pathParams: { registryId: 42, batchId },
        query: { days: 0, extra: 1 },
      }),
    ).rejects.toBeInstanceOf(ApiUsageError);
  });

  it("accepts exactly one canonical trailing slash on registry routes", () => {
    expect(parseRoute("/registries/42/repositories/")).toEqual({
      kind: "registry-repositories",
      registryId: 42,
    });
    expect(parseRoute("/registries/42/repositories//").kind).toBe("not-found");
  });

  it("serializes cross-flow activation in the same turn and recovers after failure", async () => {
    const coordinator = createActivationCoordinator();
    let release!: () => void;
    const first = coordinator.run(() => new Promise<void>((resolve) => { release = resolve; }));
    const second = coordinator.run(async () => undefined);
    expect((await second).accepted).toBe(false);
    release();
    expect((await first).accepted).toBe(true);
    expect((await coordinator.run(async () => undefined)).accepted).toBe(true);
  });
});
