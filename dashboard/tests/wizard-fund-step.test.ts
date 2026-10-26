import { createElement } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { FundStep } from "../components/wizard/FundStep";
import { registryDetail, registryQuote, sepoliaChain } from "../lib/api/fixtures";
import { useWalletStore } from "../lib/stores/wallet";
import { FakeWalletProvider } from "../lib/wallet/fake";
import { activationCoordinator } from "../lib/activation-coordinator";
import { act, deferred, query, render } from "./support/react";

const CHAIN = sepoliaChain;
const QUOTE = registryQuote;
const FUNDING = registryDetail.registry.fundingAddress;
const FRESH_NOW = Date.parse("2026-10-17T09:30:00Z");

const cleanups: Array<() => void> = [];

afterEach(() => {
  while (cleanups.length > 0) cleanups.pop()?.();
  useWalletStore.getState().disconnect();
  document.body.innerHTML = "";
  vi.unstubAllGlobals();
});

async function flush(): Promise<void> {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, 0));
  });
}

function mount(
  provider: FakeWalletProvider | null,
  onFunded = vi.fn(),
  now: () => number = () => FRESH_NOW,
  overrides: Partial<
    Omit<Parameters<typeof FundStep>[0], "onFunded" | "onBack" | "provider" | "now">
  > = {},
) {
  const view = render(
    createElement(FundStep, {
      chain: CHAIN,
      chainState: "ready",
      quote: QUOTE,
      fundingAddress: FUNDING,
      onFunded,
      onBack: vi.fn(),
      provider,
      now,
      ...overrides,
    }),
  );
  cleanups.push(view.unmount);
  return { view, onFunded };
}

async function connect(view: ReturnType<typeof render>): Promise<void> {
  await act(async () => {
    query<HTMLButtonElement>(view.container, '[data-testid="wizard-wallet-connect"]').click();
  });
  await flush();
}

async function send(view: ReturnType<typeof render>): Promise<void> {
  await act(async () => {
    query<HTMLButtonElement>(view.container, '[data-testid="wizard-fund-send"]').click();
  });
  await flush();
  await flush();
}

describe("FundStep", () => {
  it("shows the custody statement before any wallet send", () => {
    const fake = new FakeWalletProvider({ address: FUNDING, chainId: BigInt(CHAIN.chainId) });
    const { view } = mount(fake);
    expect(query(view.container, '[data-testid="wizard-custody"]').textContent).toContain(
      "held by the control plane",
    );
    expect(fake.sent).toHaveLength(0);
  });

  it("offers an explicit switch action on the wrong network", async () => {
    const fake = new FakeWalletProvider({ address: FUNDING, chainId: 1n });
    const { view } = mount(fake);
    await connect(view);

    const wrongNetwork = query(view.container, '[data-testid="wizard-wrong-network"]');
    expect(wrongNetwork.textContent).toContain("Switch to sepolia");
    expect(view.container.querySelector('[data-testid="wizard-fund-send"]')).toBeNull();

    await act(async () => {
      query<HTMLButtonElement>(view.container, '[data-testid="wizard-switch-chain"]').click();
    });
    await flush();

    expect(fake.chainId).toBe(11155111n);
    expect(query(view.container, '[data-testid="wizard-fund-send"]')).toBeTruthy();
  });

  it("sends BZZ first then native to the funding address in serialized order", async () => {
    const fake = new FakeWalletProvider({ address: FUNDING, chainId: 11155111n });
    const { view, onFunded } = mount(fake);
    await connect(view);
    await send(view);

    expect(fake.sent.map((tx) => tx.kind)).toEqual(["token", "native"]);
    expect(fake.sent[0]?.token).toBe(CHAIN.bzzContractAddress);
    expect(fake.sent[0]?.to).toBe(FUNDING);
    expect(fake.sent[0]?.amount).toBe(3400000000000000000000n);
    expect(fake.sent[1]?.to).toBe(FUNDING);
    expect(fake.sent[1]?.amount).toBe(4200000000000000n);
    expect(onFunded).toHaveBeenCalledTimes(1);
  });

  it("does not let FundStep activate during an unresolved top-up send, then releases", async () => {
    const fake = new FakeWalletProvider({ address: FUNDING, chainId: 11155111n });
    await useWalletStore.getState().connect(fake);
    const gate = deferred<void>();
    fake.holdNextSend(gate.promise);
    const topUpSend = activationCoordinator.run(() => useWalletStore.getState().sendToken({
      token: CHAIN.bzzContractAddress,
      to: FUNDING,
      amount: "1",
      chainId: 11155111n,
    }));
    const { view } = mount(fake);
    await act(async () => { query<HTMLButtonElement>(view.container, '[data-testid="wizard-fund-send"]').click(); await Promise.resolve(); });
    expect(fake.started).toBe(1);
    gate.resolve();
    await topUpSend;
    await send(view);
    expect(fake.sent.map((tx) => tx.kind)).toEqual(["token", "token", "native"]);
  });

  it("surfaces a wallet rejection as a bounded, recoverable error", async () => {
    const fake = new FakeWalletProvider({ address: FUNDING, chainId: 11155111n });
    fake.queueBehavior("reject");
    const { view, onFunded } = mount(fake);
    await connect(view);
    await send(view);

    const error = query(view.container, '[data-testid="wizard-fund-error"]');
    expect(error.textContent).toContain("rejected");
    expect(onFunded).not.toHaveBeenCalled();
    expect(fake.sent).toHaveLength(0);

    await send(view);
    expect(onFunded).toHaveBeenCalledTimes(1);
    expect(fake.sent.map((tx) => tx.kind)).toEqual(["token", "native"]);
  });

  it("reports a bounded no-wallet state when no provider is available", async () => {
    const { view } = mount(null);
    await connect(view);
    const unavailable = query(view.container, '[data-testid="wizard-wallet-unavailable"]');
    expect(unavailable.textContent).toContain("No wallet");
  });

  it("renders a loading indicator instead of money controls while the chain loads", () => {
    const { view } = mount(null, vi.fn(), () => FRESH_NOW, {
      chain: null,
      chainState: "loading",
    });
    expect(view.container.querySelector('[data-testid="wizard-chain-loading"]')).not.toBeNull();
    expect(view.container.querySelector('[data-testid="wizard-fund-send"]')).toBeNull();
    expect(view.container.querySelector('[data-testid="wizard-wallet-connect"]')).toBeNull();
  });

  it("renders a recovery callout and retry action when the chain fails to load", async () => {
    const onRetryChain = vi.fn();
    const { view } = mount(null, vi.fn(), () => FRESH_NOW, {
      chain: null,
      chainState: "error",
      onRetryChain,
    });
    expect(view.container.querySelector('[data-testid="wizard-chain-error"]')).not.toBeNull();
    expect(view.container.querySelector('[data-testid="wizard-fund-send"]')).toBeNull();
    const retry = query<HTMLButtonElement>(view.container, '[data-testid="wizard-chain-retry"]');
    await act(async () => {
      retry.click();
    });
    expect(onRetryChain).toHaveBeenCalledTimes(1);
  });

  it("blocks sending once the quote expires and offers a way back", async () => {
    const fake = new FakeWalletProvider({ address: FUNDING, chainId: 11155111n });
    const expiredNow = Date.parse("2026-10-17T09:36:00Z");
    const { view } = mount(fake, vi.fn(), () => expiredNow);
    await connect(view);

    expect(query(view.container, '[data-testid="wizard-fund-expired"]').textContent).toContain(
      "expired",
    );
    expect(view.container.querySelector('[data-testid="wizard-fund-send"]')).toBeNull();
    expect(query(view.container, '[data-testid="wizard-fund-back"]')).toBeTruthy();
  });

  it("never sends when the quote expires between the displayed tick and the submit click", async () => {
    const fake = new FakeWalletProvider({ address: FUNDING, chainId: 11155111n });
    // The live clock is mutable: the displayed tick stays fresh, then expires
    // only at submit time, reproducing the once-per-second display race.
    let current = FRESH_NOW;
    const { view, onFunded } = mount(fake, vi.fn(), () => current);
    await connect(view);

    // The displayed tick is still valid, so the Send button is enabled.
    expect(query(view.container, '[data-testid="wizard-fund-send"]')).toBeTruthy();

    // The clock advances past expiry before the click lands.
    current = Date.parse("2026-10-17T09:36:00Z");
    await send(view);

    // No wallet send may occur, and the expired recovery state must be shown.
    expect(fake.sent).toHaveLength(0);
    expect(onFunded).not.toHaveBeenCalled();
    expect(query(view.container, '[data-testid="wizard-fund-expired"]').textContent).toContain(
      "expired",
    );
    expect(view.container.querySelector('[data-testid="wizard-fund-send"]')).toBeNull();
  });
});
