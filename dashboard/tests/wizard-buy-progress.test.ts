import { createElement } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { BuyProgress } from "../components/wizard/BuyProgress";
import { registryDetail, retryResult } from "../lib/api/fixtures";
import type { ApiClient } from "../lib/api/client";
import type { LifecycleState, RegistryDetail } from "../lib/api/types";
import { act, query, render } from "./support/react";

const cleanups: Array<() => void> = [];

afterEach(() => {
  while (cleanups.length > 0) cleanups.pop()?.();
  document.body.innerHTML = "";
  vi.unstubAllGlobals();
});

function detail(state: LifecycleState, retryable = false): RegistryDetail {
  return {
    ...registryDetail,
    registry: { ...registryDetail.registry, lifecycleState: state },
    lifecycle: {
      ...registryDetail.lifecycle,
      state,
      retryable,
      operationState: state === "ready" ? "succeeded" : state === "failed" ? "failed" : "running",
    },
    operation: null,
  };
}

function manualRuntime() {
  let nextHandle = 1;
  const timers = new Map<number, () => void>();
  return {
    runtime: {
      setTimeout: (handler: () => void) => {
        const handle = nextHandle++;
        timers.set(handle, handler);
        return handle;
      },
      clearTimeout: (handle: unknown) => {
        timers.delete(handle as number);
      },
    },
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

function mount(
  client: ApiClient,
  onReady = vi.fn(),
) {
  const runtime = manualRuntime();
  const view = render(
    createElement(BuyProgress, {
      registryId: 42,
      client,
      onReady,
      intervalMs: 4000,
      runtime: runtime.runtime,
    }),
  );
  cleanups.push(view.unmount);
  return { view, runtime, onReady };
}

function stepStatus(container: HTMLElement, id: string): string | null {
  const step = container.querySelector<HTMLElement>(`[data-step="${id}"]`);
  return step?.getAttribute("data-status") ?? null;
}

describe("BuyProgress", () => {
  it("polls the registry and maps the lifecycle state onto the progress list", async () => {
    const client = { call: vi.fn(async () => detail("buying")) } as unknown as ApiClient;
    const { view, runtime } = mount(client);

    await act(async () => {
      runtime.runNext();
    });
    await flush();

    expect(client.call).toHaveBeenCalledWith("getRegistry", expect.objectContaining({
      pathParams: { registryId: 42 },
    }));
    expect(query(view.container, '[data-testid="wizard-buy-progress"]')).toBeTruthy();
    expect(stepStatus(view.container, "created")).toBe("done");
    expect(stepStatus(view.container, "awaiting_funds")).toBe("done");
    expect(stepStatus(view.container, "funded")).toBe("done");
    expect(stepStatus(view.container, "buying")).toBe("current");
    expect(stepStatus(view.container, "publishing")).toBe("pending");
  });

  it("keeps polling while the lifecycle is nonterminal", async () => {
    const client = { call: vi.fn(async () => detail("awaiting_funds")) } as unknown as ApiClient;
    const { runtime } = mount(client);
    await act(async () => {
      runtime.runNext();
    });
    await flush();
    expect(runtime.pending()).toBe(1);
  });

  it("stops polling and fires onReady once the lifecycle is ready", async () => {
    const client = { call: vi.fn(async () => detail("ready")) } as unknown as ApiClient;
    const { view, runtime, onReady } = mount(client);
    await act(async () => {
      runtime.runNext();
    });
    await flush();

    expect(onReady).toHaveBeenCalledTimes(1);
    expect(query(view.container, '[data-testid="wizard-buy-ready"]')).toBeTruthy();
    expect(runtime.pending()).toBe(0);
    for (const id of ["created", "awaiting_funds", "funded", "buying", "publishing", "ready"]) {
      expect(stepStatus(view.container, id)).toBe("done");
    }
  });

  it("shows a terminal failure with a retry action and recovers", async () => {
    const calls: string[] = [];
    const client = {
      call: vi.fn((operationId: string) => {
        calls.push(operationId);
        if (operationId === "getRegistry") return Promise.resolve(detail("failed", true));
        if (operationId === "retryRegistry") return Promise.resolve(retryResult);
        throw new Error("unexpected operation");
      }),
    } as unknown as ApiClient;
    const { view, runtime } = mount(client);
    await act(async () => {
      runtime.runNext();
    });
    await flush();

    const failure = query(view.container, '[data-testid="wizard-buy-failed"]');
    expect(failure.textContent).toContain("could not be provisioned");
    const retry = query<HTMLButtonElement>(view.container, '[data-testid="wizard-buy-retry"]');
    expect(retry).toBeTruthy();

    await act(async () => {
      retry.click();
    });
    await flush();

    expect(calls).toContain("retryRegistry");
    expect(runtime.pending()).toBe(1);
  });

  it("renders a terminal failure without a retry action when not retryable", async () => {
    const client = { call: vi.fn(async () => detail("failed", false)) } as unknown as ApiClient;
    const { view, runtime } = mount(client);
    await act(async () => {
      runtime.runNext();
    });
    await flush();

    expect(query(view.container, '[data-testid="wizard-buy-failed"]')).toBeTruthy();
    expect(view.container.querySelector('[data-testid="wizard-buy-retry"]')).toBeNull();
  });
});
