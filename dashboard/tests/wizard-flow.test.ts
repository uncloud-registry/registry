import { createElement } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { RegistryWizard } from "../components/wizard/RegistryWizard";
import {
  registryDetail,
  registryQuote,
  registryNamingWithEns,
  retryResult,
  sepoliaChain,
} from "../lib/api/fixtures";
import type { ApiClient } from "../lib/api/client";
import { ApiError } from "../lib/api/errors";
import type { LifecycleState } from "../lib/api/types";
import { useWalletStore } from "../lib/stores/wallet";
import { FakeWalletProvider } from "../lib/wallet/fake";
import { act, query, render, setInputValue, submitForm } from "./support/react";

const FUNDING = registryDetail.registry.fundingAddress;
const FRESH_NOW = Date.parse("2026-10-17T09:30:00Z");

const cleanups: Array<() => void> = [];

afterEach(() => {
  while (cleanups.length > 0) cleanups.pop()?.();
  useWalletStore.getState().disconnect();
  document.body.innerHTML = "";
  vi.unstubAllGlobals();
});

function detail(state: LifecycleState, id = 42) {
  return {
    ...registryDetail,
    registry: { ...registryDetail.registry, id, lifecycleState: state },
    lifecycle: {
      ...registryDetail.lifecycle,
      state,
      operationState: state === "ready" ? "succeeded" : state === "failed" ? "failed" : "running",
    },
    operation: null,
  };
}

function summary(id: number, slug: string, state: LifecycleState) {
  return { ...registryDetail.registry, id, slug, lifecycleState: state };
}

function readyDetail() {
  return detail("ready");
}

function wizardClient() {
  const call = vi.fn((operationId: string) => {
    switch (operationId) {
      case "getRegistryNaming":
        return Promise.resolve(registryNamingWithEns);
      case "getStorageQuote":
        return Promise.resolve({ ...registryQuote, totalBzz: "1" });
      case "getChain":
        return Promise.resolve(sepoliaChain);
      case "listRegistries":
        return Promise.resolve({ registries: [] });
      case "createRegistry":
        return Promise.resolve(registryDetail);
      case "getRegistryQuote":
        return Promise.resolve(registryQuote);
      case "getRegistry":
        return Promise.resolve(readyDetail());
      case "retryRegistry":
        return Promise.resolve(retryResult);
      default:
        return Promise.reject(new Error(`unexpected operation: ${operationId}`));
    }
  });
  return { client: { call } as unknown as ApiClient, call };
}

async function flush(delay = 0): Promise<void> {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, delay));
  });
}

function fillName(view: ReturnType<typeof render>): void {
  setInputValue(
    query<HTMLInputElement>(view.container, '[data-testid="wizard-name-input"]'),
    "team-docs",
  );
}

describe("RegistryWizard", () => {
  it("returns a create conflict to Name and preserves storage", async () => {
    let createCalls = 0;
    const call = vi.fn((operationId: string) => {
      if (operationId === "createRegistry") return ++createCalls === 1
        ? Promise.reject(new ApiError("conflict", 409, false))
        : Promise.resolve(registryDetail);
      if (operationId === "getRegistryNaming") return Promise.resolve(registryNamingWithEns);
      if (operationId === "getChain") return Promise.resolve(sepoliaChain);
      if (operationId === "listRegistries") return Promise.resolve({ registries: [] });
      if (operationId === "getStorageQuote") return Promise.resolve(registryQuote);
      return Promise.reject(new Error(`unexpected ${operationId}`));
    });
    const client = { call } as unknown as ApiClient;
    const view = render(createElement(RegistryWizard, { client, now: () => FRESH_NOW }));
    cleanups.push(view.unmount);
    await flush();
    act(() => fillName(view));
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    await act(async () => query<HTMLButtonElement>(view.container, '[aria-label="Storage size"] button:nth-child(3)').click());
    await act(async () => query<HTMLButtonElement>(view.container, '[aria-label="Storage duration"] button:nth-child(3)').click());
    await flush(300);
    await act(async () => query<HTMLButtonElement>(view.container, '[data-testid="wizard-storage-continue"]').click());
    await flush();
    expect(query(view.container, '[data-testid="wizard-name-error"]')).toBeTruthy();
    act(() => fillName(view));
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    expect(view.container.querySelector('[aria-label="Storage size"] button:nth-child(3)')?.getAttribute("aria-pressed")).toBe("true");
    expect(view.container.querySelector('[aria-label="Storage duration"] button:nth-child(3)')?.getAttribute("aria-pressed")).toBe("true");
    await flush(300);
    await act(async () => query<HTMLButtonElement>(view.container, '[data-testid="wizard-storage-continue"]').click());
    expect(call).toHaveBeenLastCalledWith("createRegistry", { body: {
      slug: "team-docs", storage: { sizeBytes: 10737418240, durationDays: 90, redundancy: "medium" },
    } });
  });

  it("ignores a stale quote after storage changes", async () => {
    let resolveFirst: ((value: typeof registryQuote) => void) | undefined;
    let requests = 0;
    const call = vi.fn((operationId: string) => {
      if (operationId === "getStorageQuote") return ++requests === 1
        ? new Promise<typeof registryQuote>((resolve) => { resolveFirst = resolve; })
        : Promise.resolve({ ...registryQuote, sizeBytes: 10737418240 });
      if (operationId === "getRegistryNaming") return Promise.resolve(registryNamingWithEns);
      if (operationId === "getChain") return Promise.resolve(sepoliaChain);
      if (operationId === "listRegistries") return Promise.resolve({ registries: [] });
      return Promise.reject(new Error(`unexpected ${operationId}`));
    });
    const client = { call } as unknown as ApiClient;
    const view = render(createElement(RegistryWizard, { client, now: () => FRESH_NOW }));
    cleanups.push(view.unmount);
    await flush();
    act(() => fillName(view));
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    await flush(300);
    await act(async () => query<HTMLButtonElement>(view.container, '[aria-label="Storage size"] button:nth-child(3)').click());
    await flush(300);
    await act(async () => resolveFirst?.(registryQuote));
    expect(query(view.container, '[data-testid="wizard-quote-size"]').textContent).toBe("10 GiB");
  });

  it("creates a registry from a validated name and advances to storage", async () => {
    const { client, call } = wizardClient();
    const view = render(
      createElement(RegistryWizard, {
        client,
        provider: null,
        onNavigate: vi.fn(),
        now: () => FRESH_NOW,
      }),
    );
    cleanups.push(view.unmount);

    await flush();
    act(() => fillName(view));
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    await flush();

    expect(call).not.toHaveBeenCalledWith("createRegistry", expect.anything());
    expect(query(view.container, '[data-testid="wizard-storage-step"]')).toBeTruthy();
    await flush(300);
    expect(call).toHaveBeenCalledWith("getStorageQuote", expect.objectContaining({ query: { sizeBytes: 1073741824, durationDays: 30, redundancy: "medium" } }));
    await act(async () => query<HTMLButtonElement>(view.container, '[data-testid="wizard-storage-continue"]').click());
    await flush();
    expect(call).toHaveBeenCalledWith("createRegistry", { body: { slug: "team-docs", storage: { sizeBytes: 1073741824, durationDays: 30, redundancy: "medium" } } });
    await act(async () => query<HTMLButtonElement>(view.container, '[data-testid="wizard-fund-back"]').click());
    expect(query(view.container, '[data-testid="wizard-quote-total-bzz-base"]').textContent).toBe(registryQuote.totalBzz);
    expect(view.container.querySelector('[aria-label="Storage size"]')).toBeNull();
  });

  it("advances from storage to the funding step", async () => {
    const { client } = wizardClient();
    const view = render(
      createElement(RegistryWizard, {
        client,
        provider: null,
        onNavigate: vi.fn(),
        now: () => FRESH_NOW,
      }),
    );
    cleanups.push(view.unmount);

    await flush();
    act(() => fillName(view));
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    await flush(300);

    await act(async () => {
      query<HTMLButtonElement>(
        view.container,
        '[data-testid="wizard-storage-continue"]',
      ).click();
    });
    await flush();

    expect(query(view.container, '[data-testid="wizard-fund-step"]')).toBeTruthy();
    expect(query(view.container, '[data-testid="wizard-custody"]')).toBeTruthy();
  });

  it("funds, polls the server lifecycle, and navigates to the new registry", async () => {
    const { client } = wizardClient();
    const fake = new FakeWalletProvider({ address: FUNDING, chainId: 11155111n });
    const onNavigate = vi.fn();
    const view = render(
      createElement(RegistryWizard, {
        client,
        provider: fake,
        onNavigate,
        now: () => FRESH_NOW,
      }),
    );
    cleanups.push(view.unmount);

    await flush();
    act(() => fillName(view));
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    await flush(300);
    await act(async () => {
      query<HTMLButtonElement>(
        view.container,
        '[data-testid="wizard-storage-continue"]',
      ).click();
    });
    await flush();

    await act(async () => {
      query<HTMLButtonElement>(view.container, '[data-testid="wizard-wallet-connect"]').click();
    });
    await flush();

    await act(async () => {
      query<HTMLButtonElement>(view.container, '[data-testid="wizard-fund-send"]').click();
    });
    await flush();
    await flush();
    await flush();

    expect(fake.sent.map((tx) => tx.kind)).toEqual(["token", "native"]);
    expect(onNavigate).toHaveBeenCalledWith("/registries/42/repositories");
  });

  it("surfaces a chain load failure and recovers on retry", async () => {
    let chainCalls = 0;
    const call = vi.fn((operationId: string) => {
      switch (operationId) {
        case "getRegistryNaming":
        return Promise.resolve(registryNamingWithEns);
      case "getStorageQuote":
        return Promise.resolve(registryQuote);
      case "getChain":
          chainCalls += 1;
          return chainCalls === 1
            ? Promise.reject(new Error("chain unavailable"))
            : Promise.resolve(sepoliaChain);
        case "createRegistry":
          return Promise.resolve(registryDetail);
        case "getRegistryQuote":
          return Promise.resolve(registryQuote);
        case "getRegistry":
          return Promise.resolve(readyDetail());
        case "retryRegistry":
          return Promise.resolve(retryResult);
        default:
          return Promise.reject(new Error(`unexpected operation: ${operationId}`));
      }
    });
    const view = render(
      createElement(RegistryWizard, {
        client: { call } as unknown as ApiClient,
        provider: null,
        onNavigate: vi.fn(),
        now: () => FRESH_NOW,
      }),
    );
    cleanups.push(view.unmount);

    await flush();
    act(() => fillName(view));
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    await flush(300);
    await act(async () => {
      query<HTMLButtonElement>(
        view.container,
        '[data-testid="wizard-storage-continue"]',
      ).click();
    });
    await flush();

    // The chain failed to load: no enabled send control, only a recovery callout.
    expect(query(view.container, '[data-testid="wizard-chain-error"]')).toBeTruthy();
    expect(view.container.querySelector('[data-testid="wizard-fund-send"]')).toBeNull();

    await act(async () => {
      query<HTMLButtonElement>(view.container, '[data-testid="wizard-chain-retry"]').click();
    });
    await flush();

    // Retry succeeded: the connect action is now available for the recovered chain.
    expect(chainCalls).toBe(2);
    expect(query(view.container, '[data-testid="wizard-wallet-connect"]')).toBeTruthy();
  });

  it("resumes a single in-flight registry from server state without replaying wallet sends", async () => {
    const fake = new FakeWalletProvider({ address: FUNDING, chainId: 11155111n });
    const call = vi.fn((operationId: string) => {
      switch (operationId) {
        case "getRegistryNaming":
        return Promise.resolve(registryNamingWithEns);
      case "getStorageQuote":
        return Promise.resolve(registryQuote);
      case "getChain":
          return Promise.resolve(sepoliaChain);
        case "listRegistries":
          return Promise.resolve({ registries: [summary(42, "team-docs", "buying")] });
        case "getRegistry":
          return Promise.resolve(detail("buying", 42));
        default:
          return Promise.reject(new Error(`unexpected operation: ${operationId}`));
      }
    });
    const view = render(
      createElement(RegistryWizard, {
        client: { call } as unknown as ApiClient,
        provider: fake,
        onNavigate: vi.fn(),
        now: () => FRESH_NOW,
      }),
    );
    cleanups.push(view.unmount);

    await flush();
    await flush();

    // Resumed straight into the buy-progress step; creation is not restarted.
    expect(view.container.querySelector('[data-testid="wizard-buy-step"]')).not.toBeNull();
    expect(view.container.querySelector('[data-testid="wizard-name-step"]')).toBeNull();
    // No wallet send may occur automatically on resume.
    expect(fake.sent).toHaveLength(0);
    expect(call).toHaveBeenCalledWith("getRegistry", { pathParams: { registryId: 42 } });
  });

  it("does not hijack creation when only terminal registries exist", async () => {
    const call = vi.fn((operationId: string) => {
      switch (operationId) {
        case "getRegistryNaming":
        return Promise.resolve(registryNamingWithEns);
      case "getStorageQuote":
        return Promise.resolve(registryQuote);
      case "getChain":
          return Promise.resolve(sepoliaChain);
        case "listRegistries":
          return Promise.resolve({ registries: [summary(42, "team-docs", "failed")] });
        default:
          return Promise.reject(new Error(`unexpected operation: ${operationId}`));
      }
    });
    const view = render(
      createElement(RegistryWizard, {
        client: { call } as unknown as ApiClient,
        provider: null,
        onNavigate: vi.fn(),
        now: () => FRESH_NOW,
      }),
    );
    cleanups.push(view.unmount);

    await flush();
    await flush();

    expect(view.container.querySelector('[data-testid="wizard-name-step"]')).not.toBeNull();
    expect(view.container.querySelector('[data-testid="wizard-buy-step"]')).toBeNull();
    expect(call).not.toHaveBeenCalledWith("getRegistry", expect.anything());
  });

  it("ignores a superseded resume that resolves after the current one", async () => {
    const OTHER_FUNDING = "0x1111111111111111111111111111111111111111";
    let resolveFirst: ((value: ReturnType<typeof detail>) => void) | undefined;
    const call = vi.fn((operationId: string, options?: { pathParams?: { registryId?: number } }) => {
      if (operationId === "getRegistryNaming") return Promise.resolve(registryNamingWithEns);
      if (operationId === "getChain") return Promise.resolve(sepoliaChain);
      if (operationId === "getRegistryQuote") return Promise.resolve(registryQuote);
      if (operationId === "getRegistry") {
        if (options?.pathParams?.registryId === 42) return new Promise((resolve) => { resolveFirst = resolve; });
        const other = detail("awaiting_funds", 43);
        return Promise.resolve({ ...other, registry: { ...other.registry, fundingAddress: OTHER_FUNDING } });
      }
      return Promise.reject(new Error(`unexpected ${operationId}`));
    });
    const props = { client: { call } as unknown as ApiClient, now: () => FRESH_NOW,
      provider: new FakeWalletProvider({ address: "0x2222222222222222222222222222222222222222", chainId: 11155111n }) };
    const view = render(createElement(RegistryWizard, { ...props, resumeRegistryId: 42 }));
    cleanups.push(view.unmount);
    await flush();
    view.rerender(createElement(RegistryWizard, { ...props, resumeRegistryId: 43 }));
    await flush();
    await flush();
    await act(async () => query<HTMLButtonElement>(view.container, '[data-testid="wizard-wallet-connect"]').click());
    await flush();
    expect(view.container.textContent).toContain(OTHER_FUNDING);
    await act(async () => resolveFirst?.(detail("awaiting_funds", 42)));
    await flush();
    expect(view.container.textContent).toContain(OTHER_FUNDING);
    expect(view.container.textContent).not.toContain(FUNDING);
  });

  it("keeps a refreshed funding quote when the earlier resume quote resolves last", async () => {
    let resolveInitial: ((value: typeof registryQuote) => void) | undefined;
    let quoteCalls = 0;
    const refreshed = { ...registryQuote, totalBzz: "5000000000000000000000" };
    const call = vi.fn((operationId: string) => {
      if (operationId === "getRegistryNaming") return Promise.resolve(registryNamingWithEns);
      if (operationId === "getChain") return Promise.resolve(sepoliaChain);
      if (operationId === "getRegistry") return Promise.resolve(detail("awaiting_funds"));
      if (operationId === "getRegistryQuote") return ++quoteCalls === 1
        ? new Promise<typeof registryQuote>((resolve) => { resolveInitial = resolve; })
        : Promise.resolve(refreshed);
      return Promise.reject(new Error(`unexpected ${operationId}`));
    });
    const view = render(createElement(RegistryWizard, {
      client: { call } as unknown as ApiClient,
      provider: new FakeWalletProvider({ address: FUNDING, chainId: 11155111n }),
      resumeRegistryId: 42, now: () => FRESH_NOW,
    }));
    cleanups.push(view.unmount);
    await flush();
    await act(async () => query<HTMLButtonElement>(view.container, '[data-testid="wizard-fund-back"]').click());
    await act(async () => query<HTMLButtonElement>(view.container, '[data-testid="wizard-quote-refresh"]').click());
    await flush();
    await act(async () => query<HTMLButtonElement>(view.container, '[data-testid="wizard-storage-continue"]').click());
    await act(async () => query<HTMLButtonElement>(view.container, '[data-testid="wizard-wallet-connect"]').click());
    await flush();
    const refreshedBzz = query(view.container, '[data-testid="wizard-fund-bzz-base"]').textContent;
    await act(async () => resolveInitial?.(registryQuote));
    await flush();
    expect(quoteCalls).toBe(2);
    expect(query(view.container, '[data-testid="wizard-fund-bzz-base"]').textContent).toBe(refreshedBzz);
  });

  it("explicitly resumes a failed registry in Activate with retry", async () => {
    const call = vi.fn((operationId: string) => {
      if (operationId === "getRegistryNaming") return Promise.resolve(registryNamingWithEns);
      if (operationId === "getChain") return Promise.resolve(sepoliaChain);
      if (operationId === "getRegistry") return Promise.resolve({
        ...detail("failed"), lifecycle: { ...detail("failed").lifecycle, retryable: true },
      });
      if (operationId === "retryRegistry") return Promise.resolve(retryResult);
      return Promise.reject(new Error(`unexpected ${operationId}`));
    });
    const view = render(createElement(RegistryWizard, {
      client: { call } as unknown as ApiClient, resumeRegistryId: 42, now: () => FRESH_NOW,
    }));
    cleanups.push(view.unmount);
    await flush();
    await flush();
    expect(query(view.container, '[data-testid="wizard-buy-failed"]')).toBeTruthy();
    await act(async () => query<HTMLButtonElement>(view.container, '[data-testid="wizard-buy-retry"]').click());
    expect(call).toHaveBeenCalledWith("retryRegistry", { pathParams: { registryId: 42 } });
    expect(call).not.toHaveBeenCalledWith("listRegistries");
  });

  it("blocks funding until a resumed quote refresh succeeds after retry", async () => {
    let rejectQuote: ((error: Error) => void) | undefined;
    let quoteCalls = 0;
    const call = vi.fn((operationId: string) => {
      if (operationId === "getRegistryNaming") return Promise.resolve(registryNamingWithEns);
      if (operationId === "getChain") return Promise.resolve(sepoliaChain);
      if (operationId === "getRegistry") return Promise.resolve(detail("awaiting_funds"));
      if (operationId === "getRegistryQuote") return ++quoteCalls === 1
        ? new Promise<typeof registryQuote>((_resolve, reject) => { rejectQuote = reject; })
        : Promise.resolve(registryQuote);
      return Promise.reject(new Error(`unexpected ${operationId}`));
    });
    const fake = new FakeWalletProvider({ address: FUNDING, chainId: 11155111n });
    const view = render(createElement(RegistryWizard, {
      client: { call } as unknown as ApiClient, provider: fake,
      resumeRegistryId: 42, now: () => FRESH_NOW,
    }));
    cleanups.push(view.unmount);
    await flush();
    await act(async () => query<HTMLButtonElement>(view.container, '[data-testid="wizard-wallet-connect"]').click());
    expect(view.container.querySelector('[data-testid="wizard-fund-send"]')).toBeNull();
    await act(async () => rejectQuote?.(new Error("unavailable")));
    expect(query(view.container, '[data-testid="wizard-resume-quote-error"]')).toBeTruthy();
    expect(view.container.querySelector('[data-testid="wizard-fund-send"]')).toBeNull();
    await act(async () => query<HTMLButtonElement>(view.container, '[data-testid="wizard-resume-quote-retry"]').click());
    await flush();
    expect(quoteCalls).toBe(2);
    expect(query<HTMLButtonElement>(view.container, '[data-testid="wizard-fund-send"]').disabled).toBe(false);
    expect(fake.sent).toHaveLength(0);
  });

  it("offers an explicit choice when multiple registries are resumable", async () => {
    const getRegistry = vi.fn(
      async (_operationId: string, options?: { pathParams?: { registryId?: number } }) =>
        detail("created", options?.pathParams?.registryId ?? 42),
    );
    const call = vi.fn((operationId: string, options?: { pathParams?: { registryId?: number } }) => {
      switch (operationId) {
        case "getRegistryNaming":
        return Promise.resolve(registryNamingWithEns);
      case "getStorageQuote":
        return Promise.resolve(registryQuote);
      case "getChain":
          return Promise.resolve(sepoliaChain);
        case "listRegistries":
          return Promise.resolve({
            registries: [summary(42, "alpha", "created"), summary(43, "beta", "created")],
          });
        case "getRegistry":
          return getRegistry(operationId, options);
        default:
          return Promise.reject(new Error(`unexpected operation: ${operationId}`));
      }
    });
    const view = render(
      createElement(RegistryWizard, {
        client: { call } as unknown as ApiClient,
        provider: null,
        onNavigate: vi.fn(),
        now: () => FRESH_NOW,
      }),
    );
    cleanups.push(view.unmount);

    await flush();

    const choice = view.container.querySelector('[data-testid="wizard-resume-choice"]');
    expect(choice).not.toBeNull();
    expect(choice?.textContent).toContain("alpha");
    expect(choice?.textContent).toContain("beta");
    // Nothing is chosen silently: getRegistry must not have been called yet.
    expect(getRegistry).not.toHaveBeenCalled();

    await act(async () => {
      const buttons = view.container.querySelectorAll<HTMLButtonElement>(
        '[data-testid="wizard-resume-select"]',
      );
      buttons[0]?.click();
    });
    await flush();
    await flush();

    expect(getRegistry).toHaveBeenCalledWith("getRegistry", { pathParams: { registryId: 42 } });
    expect(query(view.container, '[data-testid="wizard-fund-step"]')).toBeTruthy();
  });
});
