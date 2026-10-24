import { createElement } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { StorageStep } from "../components/wizard/StorageStep";
import { registryQuote } from "../lib/api/fixtures";
import type { RegistryQuote } from "../lib/api/types";
import { act, query, render } from "./support/react";

const cleanups: Array<() => void> = [];

afterEach(() => {
  while (cleanups.length > 0) cleanups.pop()?.();
  document.body.innerHTML = "";
  vi.unstubAllGlobals();
});

const FRESH_NOW = Date.parse("2026-10-17T09:30:00Z");
const EXPIRED_NOW = Date.parse("2026-10-17T09:36:00Z");

function mount(overrides: Partial<Parameters<typeof StorageStep>[0]> = {}) {
  const props = {
    quote: registryQuote as RegistryQuote | null,
    quoteLoading: false,
    quoteError: null,
    onRefreshQuote: vi.fn(),
    onContinue: vi.fn(),
    now: () => FRESH_NOW,
    ...overrides,
  };
  const view = render(createElement(StorageStep, props));
  cleanups.push(view.unmount);
  return { view, props };
}

describe("StorageStep", () => {
  it("renders no editable size, duration, or redundancy controls", () => {
    const { view } = mount();
    // The server-returned quote is authoritative; no interactive selection exists.
    expect(view.container.querySelectorAll("input")).toHaveLength(0);
    expect(view.container.querySelectorAll("fieldset")).toHaveLength(0);
  });

  it("renders the server-returned size, duration, and redundancy as read-only terms", () => {
    const { view } = mount({
      quote: {
        ...registryQuote,
        sizeBytes: 2147483648,
        durationDays: 90,
        redundancy: "none",
      } as RegistryQuote,
    });
    // The displayed terms come from the server quote, not from any selection state.
    expect(view.container.textContent).toContain("2 GiB");
    expect(view.container.textContent).toContain("90 days");
    expect(view.container.textContent).toContain("None");
    expect(view.container.textContent).not.toContain("30 days");
  });

  it("shows every itemized money line as base units plus a formatted value", () => {
    const { view } = mount();
    const text = (id: string) =>
      query(view.container, `[data-testid="${id}"]`).textContent;
    expect(text("wizard-quote-total-bzz-base")).toBe("3400000000000000000000");
    expect(text("wizard-quote-total-bzz-formatted")).toBe("340000 BZZ");
    expect(text("wizard-quote-native-base")).toBe("4200000000000000");
    expect(text("wizard-quote-native-formatted")).toBe("0.0042");
    expect(text("wizard-quote-price-per-chunk-base")).toBe("3125000000");
    expect(text("wizard-quote-price-per-chunk-formatted")).toBe("0.0000003125 BZZ");
    expect(text("wizard-quote-bzz-per-chunk-base")).toBe("1620000000000000");
    expect(text("wizard-quote-bzz-per-chunk-formatted")).toBe("0.162 BZZ");
  });

  it("shows a validity countdown and enables continue while fresh", () => {
    const { view } = mount();
    expect(query(view.container, '[data-testid="wizard-quote-countdown"]').textContent).toContain(
      "05:00",
    );
    const button = query<HTMLButtonElement>(view.container, '[data-testid="wizard-storage-continue"]');
    expect(button.disabled).toBe(false);
  });

  it("disables continue and marks the quote expired once the window closes", () => {
    const { view } = mount({ now: () => EXPIRED_NOW });
    expect(query(view.container, '[data-testid="wizard-quote-countdown"]').textContent).toContain(
      "expired",
    );
    const button = query<HTMLButtonElement>(view.container, '[data-testid="wizard-storage-continue"]');
    expect(button.disabled).toBe(true);
  });

  it("refreshes the quote on demand", () => {
    const { view, props } = mount();
    act(() =>
      query<HTMLButtonElement>(view.container, '[data-testid="wizard-quote-refresh"]').click(),
    );
    expect(props.onRefreshQuote).toHaveBeenCalledTimes(1);
  });

  it("surfaces a quote failure as an accessible alert", () => {
    const { view } = mount({ quoteError: "Could not reach the chain." });
    const error = query(view.container, '[data-testid="wizard-quote-error"]');
    expect(error.textContent).toContain("Could not reach the chain");
    expect(error.getAttribute("role")).toBe("alert");
  });
});
