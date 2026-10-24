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

function readyDetail() {
  return {
    ...registryDetail,
    registry: { ...registryDetail.registry, lifecycleState: "ready" as const },
    lifecycle: { ...registryDetail.lifecycle, state: "ready" as const, operationState: "succeeded" as const },
    operation: null,
  };
}

function wizardClient() {
  const call = vi.fn((operationId: string) => {
    switch (operationId) {
      case "getChain":
        return Promise.resolve(sepoliaChain);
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

    setInputValue(
      query<HTMLInputElement>(view.container, '[data-testid="wizard-name-input"]'),
      "team-docs",
    );
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    await flush();

    expect(call).toHaveBeenCalledWith("createRegistry", {
      body: { slug: "team-docs", host: "team-docs.example.com", ensName: "team-docs.eth" },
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

    setInputValue(
      query<HTMLInputElement>(view.container, '[data-testid="wizard-name-input"]'),
      "team-docs",
    );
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

    setInputValue(
      query<HTMLInputElement>(view.container, '[data-testid="wizard-name-input"]'),
      "team-docs",
    );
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
});
