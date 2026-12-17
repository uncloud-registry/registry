// @vitest-environment jsdom
import { describe, expect, it, vi } from "vitest";
import { createElement, render, act } from "./support/react";
import styles from "../components/ui/Button.module.css";
import { Button } from "../components/ui/Button";
import { DataTable } from "../components/ui/DataTable";
import { Stepper } from "../components/ui/Stepper";
import { CommandBox } from "../components/ui/CommandBox";

describe("design system", () => {
  it("applies a real CSS module class to Button", () => {
    const view = render(createElement(Button, null, "Create"));
    expect(styles.button).toBeTruthy();
    expect(view.container.querySelector("button")?.className).toContain(styles.button);
    view.unmount();
  });

  it("renders table state messages in a spanning cell", () => {
    const RepositoryTable = DataTable<{ name: string }>;
    const props = { columns: [{ key: "name", heading: "Name", cell: (row: { name: string }) => row.name }], rows: [], rowKey: (row: { name: string }) => row.name, emptyMessage: "No repositories yet." };
    const view = render(createElement(RepositoryTable, props));
    expect(view.container.querySelector('td[role="status"]')?.textContent).toBe("No repositories yet.");
    view.rerender(createElement(RepositoryTable, { ...props, loading: true }));
    expect(view.container.querySelector('td[role="status"]')?.textContent).toBe("Loading…");
    view.rerender(createElement(RepositoryTable, { ...props, error: "Load failed" }));
    expect(view.container.querySelector('td[role="alert"]')?.textContent).toBe("Load failed");
    view.unmount();
  });

  it("marks the current step", () => {
    const view = render(createElement(Stepper, { steps: ["Name", "Storage", "Fund"], current: 1 }));
    expect(view.container.querySelector('[aria-current="step"]')?.textContent).toContain("Storage");
    view.unmount();
  });

  it("copies the full command, announces success, and resets on value change", async () => {
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText } });
    const value = "docker pull example.registry/app:latest";
    const view = render(createElement(CommandBox, { label: "Pull", value }));
    expect(view.container.querySelector('[title]')?.getAttribute("title")).toBe(value);
    await act(async () => { view.container.querySelector("button")?.click(); });
    expect(writeText).toHaveBeenCalledWith(value);
    expect(view.container.querySelector('[aria-live="polite"]')?.textContent).toBe("Copied");
    view.rerender(createElement(CommandBox, { label: "Pull", value: "next command" }));
    expect(view.container.querySelector('[aria-live="polite"]')?.textContent).toBe("");
    view.unmount();
  });

  it("announces a rejected copy and leaves the command available to select", async () => {
    const writeText = vi.fn().mockRejectedValue(new Error("Clipboard denied"));
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText } });
    const value = "docker pull example.registry/app:latest";
    const view = render(createElement(CommandBox, { label: "Pull", value }));
    await act(async () => { view.container.querySelector("button")?.click(); });
    expect(writeText).toHaveBeenCalledWith(value);
    expect(view.container.querySelector('[aria-live="polite"]')?.textContent).toBe("Copy failed");
    expect(view.container.textContent).not.toContain("Copied");
    expect(view.container.querySelector('[title]')?.textContent).toBe(value);
    view.unmount();
  });
});
