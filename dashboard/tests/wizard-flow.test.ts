import { createElement } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { RegistryWizard } from "../components/wizard/RegistryWizard";
import {
  registryDetail,
  registryQuote,
  retryResult,
  sepoliaChain,
} from "../lib/api/fixtures";
import type { ApiClient } from "../lib/api/client";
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

async function flush(): Promise<void> {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, 0));
  });
}

function fillName(view: ReturnType<typeof render>): void {
  setInputValue(
    query<HTMLInputElement>(view.container, '[data-testid="wizard-name-input"]'),
    "team-docs",
  );
  setInputValue(
    query<HTMLInputElement>(view.container, '[data-testid="wizard-host-input"]'),
    "docs.example.com",
  );
  setInputValue(
    query<HTMLInputElement>(view.container, '[data-testid="wizard-ens-input"]'),
    "team-docs.eth",
  );
}

describe("RegistryWizard", () => {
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
    fillName(view);
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    await flush();

    expect(call).toHaveBeenCalledWith("createRegistry", {
      body: { slug: "team-docs", host: "docs.example.com", ensName: "team-docs.eth" },
    });
    expect(query(view.container, '[data-testid="wizard-storage-step"]')).toBeTruthy();
    expect(query(view.container, '[data-testid="wizard-quote"]')).toBeTruthy();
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
    fillName(view);
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    await flush();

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
    fillName(view);
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    await flush();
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
    fillName(view);
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    await flush();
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
        case "getChain":
          return Promise.resolve(sepoliaChain);
        case "listRegistries":
          return Promise.resolve({ registries: [summary(42, "team-docs", "ready")] });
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
  });

  it("offers an explicit choice when multiple registries are resumable", async () => {
    const getRegistry = vi.fn(
      async (_operationId: string, options?: { pathParams?: { registryId?: number } }) =>
        detail("created", options?.pathParams?.registryId ?? 42),
    );
    const call = vi.fn((operationId: string, options?: { pathParams?: { registryId?: number } }) => {
      switch (operationId) {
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
    expect(query(view.container, '[data-testid="wizard-storage-step"]')).toBeTruthy();
  });
});
