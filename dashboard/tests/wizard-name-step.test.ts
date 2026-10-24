import { createElement } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { NameStep } from "../components/wizard/NameStep";
import { act, query, render, setInputValue, submitForm } from "./support/react";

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

function input(view: ReturnType<typeof render>): HTMLInputElement {
  return query<HTMLInputElement>(view.container, '[data-testid="wizard-name-input"]');
}

describe("NameStep", () => {
  it("renders the name field and a submit action", () => {
    const { view } = mount();
    expect(query(view.container, '[data-testid="wizard-name-step"]')).toBeTruthy();
    expect(input(view)).toBeTruthy();
    expect(query(view.container, '[data-testid="wizard-name-submit"]')).toBeTruthy();
  });

  it("submits a valid contract-grammar name", async () => {
    const { view, onSubmit } = mount();
    setInputValue(input(view), "team-docs");
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    expect(onSubmit).toHaveBeenCalledWith("team-docs");
  });

  it("rejects a name outside the contract grammar without submitting", async () => {
    const { view, onSubmit } = mount();
    setInputValue(input(view), "Team Docs!");
    await submitForm(query<HTMLFormElement>(view.container, "form"));
    expect(onSubmit).not.toHaveBeenCalled();
    expect(view.container.textContent).toContain("lowercase letters");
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
