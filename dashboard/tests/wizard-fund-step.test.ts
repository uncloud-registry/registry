import { createElement } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { FundStep } from "../components/wizard/FundStep";
import { registryDetail, registryQuote, sepoliaChain } from "../lib/api/fixtures";
import { useWalletStore } from "../lib/stores/wallet";
import { FakeWalletProvider } from "../lib/wallet/fake";
import { act, query, render } from "./support/react";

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
) {
  const view = render(
    createElement(FundStep, {
      chain: CHAIN,
      quote: QUOTE,
      fundingAddress: FUNDING,
      onFunded,
      onBack: vi.fn(),
      provider,
      now,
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
});
