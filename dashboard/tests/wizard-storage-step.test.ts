import { createElement } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { StorageStep } from "../components/wizard/StorageStep";
import type { StorageSelection } from "../components/wizard/StorageStep";
import { registryQuote } from "../lib/api/fixtures";
import { act, query, render } from "./support/react";

const cleanups: Array<() => void> = [];

afterEach(() => {
  while (cleanups.length > 0) cleanups.pop()?.();
  document.body.innerHTML = "";
  vi.unstubAllGlobals();
});

const FRESH_NOW = Date.parse("2026-10-17T09:30:00Z");
const EXPIRED_NOW = Date.parse("2026-10-17T09:36:00Z");

const SELECTION: StorageSelection = {
  sizeBytes: 1073741824,
  durationDays: 30,
  redundancy: "medium",
};

function mount(
  overrides: Partial<Parameters<typeof StorageStep>[0]> = {},
) {
  const props = {
    quote: registryQuote,
    quoteLoading: false,
    quoteError: null,
    selection: SELECTION,
    onSelectionChange: vi.fn(),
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
  it("offers only approved size, duration, and redundancy presets", () => {
    const { view } = mount();
    for (const label of ["1 GiB", "2 GiB", "4 GiB", "30 days", "90 days", "180 days", "None", "Medium"]) {
      expect(view.container.textContent).toContain(label);
    }
    expect(query(view.container, 'input[name="wizard-size"][value="1073741824"]')).toBeTruthy();
    expect(query(view.container, 'input[name="wizard-duration"][value="30"]')).toBeTruthy();
    expect(query(view.container, 'input[name="wizard-redundancy"][value="medium"]')).toBeTruthy();
  });

  it("updates the selection when a preset is chosen", () => {
    const { view, props } = mount();
    const radio = query<HTMLInputElement>(
      view.container,
      'input[name="wizard-size"][value="2147483648"]',
    );
    act(() => radio.click());
    expect(props.onSelectionChange).toHaveBeenCalledWith({
      sizeBytes: 2147483648,
      durationDays: 30,
      redundancy: "medium",
    });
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
