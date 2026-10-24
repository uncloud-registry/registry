import { createElement } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { NameStep } from "../components/wizard/NameStep";
import { query, render, setInputValue, submitForm } from "./support/react";

const cleanups: Array<() => void> = [];

afterEach(() => {
  while (cleanups.length > 0) cleanups.pop()?.();
  document.body.innerHTML = "";
  vi.unstubAllGlobals();
});

function mount(onSubmit = vi.fn(), props: { busy?: boolean; error?: string | null } = {}) {
  const view = render(
    createElement(NameStep, {
      busy: props.busy ?? false,
      error: props.error ?? null,
      onSubmit,
    }),
  );
  cleanups.push(view.unmount);
  return { view, onSubmit };
}

function field(view: ReturnType<typeof render>, id: string): HTMLInputElement {
  return query<HTMLInputElement>(view.container, `[data-testid="${id}"]`);
}

describe("NameStep", () => {
  it("renders the contract-required slug, host, and ENS name fields", () => {
    const { view } = mount();
    expect(query(view.container, '[data-testid="wizard-name-step"]')).toBeTruthy();
    expect(view.container.querySelector('[data-testid="wizard-name-input"]')).not.toBeNull();
    expect(view.container.querySelector('[data-testid="wizard-host-input"]')).not.toBeNull();
    expect(view.container.querySelector('[data-testid="wizard-ens-input"]')).not.toBeNull();
    expect(query(view.container, '[data-testid="wizard-name-submit"]')).toBeTruthy();
  });

  it("submits the entered slug, host, and ENS name unchanged", async () => {
    const { view, onSubmit } = mount();
    setInputValue(field(view, "wizard-name-input"), "team-docs");
    setInputValue(field(view, "wizard-host-input"), "docs.example.com");
    setInputValue(field(view, "wizard-ens-input"), "team-docs.eth");
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    expect(onSubmit).toHaveBeenCalledWith({
      slug: "team-docs",
      host: "docs.example.com",
      ensName: "team-docs.eth",
    });
  });

  it("rejects a slug outside the contract grammar without submitting", async () => {
    const { view, onSubmit } = mount();
    setInputValue(field(view, "wizard-name-input"), "Team Docs!");
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    expect(onSubmit).not.toHaveBeenCalled();
    expect(view.container.textContent).toContain("lowercase letters");
  });

  it("rejects an empty host or ENS name without submitting", async () => {
    const { view, onSubmit } = mount();
    setInputValue(field(view, "wizard-name-input"), "team-docs");
    setInputValue(field(view, "wizard-host-input"), "docs.example.com");
    setInputValue(field(view, "wizard-ens-input"), "");
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    expect(onSubmit).not.toHaveBeenCalled();
    expect(view.container.textContent).toContain("ENS");
  });

  it("disables the submit action while a creation is in flight", () => {
    const { view } = mount(vi.fn(), { busy: true });
    const submit = query<HTMLButtonElement>(view.container, '[data-testid="wizard-name-submit"]');
    expect(submit.disabled).toBe(true);
  });

  it("surfaces a submission error as an accessible alert", () => {
    const { view } = mount(vi.fn(), { error: "That name is already taken." });
    const error = query(view.container, '[data-testid="wizard-name-error"]');
    expect(error.textContent).toContain("already taken");
    expect(error.getAttribute("role")).toBe("alert");
  });
});
