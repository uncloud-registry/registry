// @vitest-environment jsdom
import { describe, expect, it, vi } from "vitest";
import { createElement, render, act } from "./support/react";
import { Dialog } from "../components/ui/Dialog";

describe("shared dialog", () => {
  it("focuses initially, contains Tab, closes on Escape, and restores focus", () => {
    const opener = document.createElement("button");
    document.body.append(opener); opener.focus();
    const close = vi.fn();
    const view = render(createElement(Dialog, { labelledBy: "heading", onClose: close }, createElement("h2", { id: "heading" }, "Dialog"), createElement("button", null, "First"), createElement("button", null, "Last")));
    const buttons = [...view.container.querySelectorAll("button")];
    expect(document.activeElement).toBe(buttons[0]);
    buttons[1].focus();
    act(() => document.dispatchEvent(new KeyboardEvent("keydown", { key: "Tab" })));
    expect(document.activeElement).toBe(buttons[0]);
    buttons[0].focus();
    act(() => document.dispatchEvent(new KeyboardEvent("keydown", { key: "Tab", shiftKey: true })));
    expect(document.activeElement).toBe(buttons[1]);
    act(() => document.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape" })));
    expect(close).toHaveBeenCalledTimes(1);
    view.unmount();
    expect(document.activeElement).toBe(opener);
  });

  it("keeps focus inside while pending and restores the opener only on unmount", () => {
    const opener = document.createElement("button");
    document.body.append(opener); opener.focus();
    const close = vi.fn();
    const view = render(createElement(Dialog, { labelledBy: "heading", onClose: close, pending: false }, createElement("h2", { id: "heading" }, "Dialog"), createElement("button", null, "First"), createElement("button", null, "Last")));
    const buttons = [...view.container.querySelectorAll<HTMLButtonElement>("button")];
    buttons[1].focus();
    view.rerender(createElement(Dialog, { labelledBy: "heading", onClose: close, pending: true }, createElement("h2", { id: "heading" }, "Dialog"), createElement("button", null, "First"), createElement("button", null, "Last")));
    expect(document.activeElement).toBe(buttons[1]);
    act(() => document.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape" })));
    expect(close).not.toHaveBeenCalled();
    view.rerender(createElement(Dialog, { labelledBy: "heading", onClose: close, pending: false }, createElement("h2", { id: "heading" }, "Dialog"), createElement("button", null, "First"), createElement("button", null, "Last")));
    expect(document.activeElement).toBe(buttons[1]);
    expect(document.activeElement).not.toBe(opener);
    view.unmount();
    expect(document.activeElement).toBe(opener);
  });
});
