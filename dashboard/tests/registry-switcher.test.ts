import { useContext, useEffect } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AppShell } from "../components/layout/AppShell";
import { RegistryLabelContext } from "../components/layout/RegistryLabelContext";
import { RegistrySwitcher } from "../components/layout/RegistrySwitcher";
import { registryList } from "../lib/api/fixtures";
import type { ApiClient } from "../lib/api/client";
import { setDefaultClient } from "../lib/stores/session";
import { act, createElement, deferred, query, render } from "./support/react";
import type { Rendered } from "./support/react";

const views: Rendered[] = [];
afterEach(() => { views.splice(0).forEach((view) => view.unmount()); });

async function flush(): Promise<void> {
  await act(async () => { await new Promise((resolve) => setTimeout(resolve, 0)); });
}

function trigger(view: Rendered): HTMLButtonElement {
  return query<HTMLButtonElement>(view.container, '[aria-haspopup="menu"]');
}

describe("RegistrySwitcher", () => {
  it("loads registries only when opened and refetches on reopen", async () => {
    const load = vi.fn(async () => registryList.registries);
    const view = render(createElement(RegistrySwitcher, { loadRegistries: load, label: "team-docs", selectedId: 42, onNavigate: () => undefined }));
    views.push(view);
    await flush();
    expect(load).not.toHaveBeenCalled();
    expect(trigger(view).textContent).toContain("team-docs");
    await act(async () => { trigger(view).click(); });
    await flush();
    expect(load).toHaveBeenCalledTimes(1);
    expect(view.container.querySelectorAll('[role="menuitem"]')).toHaveLength(registryList.registries.length);
    await act(async () => { trigger(view).click(); });
    await act(async () => { trigger(view).click(); });
    await flush();
    expect(load).toHaveBeenCalledTimes(2);
  });

  it("shows loading, then an error state, and Escape still closes", async () => {
    const pending = deferred<readonly (typeof registryList.registries)[number][]>();
    const view = render(createElement(RegistrySwitcher, { loadRegistries: () => pending.promise, label: null, onNavigate: () => undefined }));
    views.push(view);
    await act(async () => { trigger(view).click(); });
    const menu = query<HTMLElement>(view.container, '[role="menu"]');
    expect(menu.getAttribute("aria-busy")).toBe("true");
    expect(menu.textContent).toContain("Loading registries");
    await act(async () => { pending.reject(new Error("offline")); });
    await flush();
    expect(query<HTMLElement>(view.container, '[role="menu"]').textContent).toContain("Couldn’t load registries");
    await act(async () => { trigger(view).dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })); });
    expect(trigger(view).getAttribute("aria-expanded")).toBe("false");
  });
});

describe("AppShell", () => {
  it("labels the switcher from the registry page without listing registries", async () => {
    const call = vi.fn(async () => { throw new Error("unexpected call"); });
    setDefaultClient({ call } as unknown as ApiClient);
    function Page() {
      const report = useContext(RegistryLabelContext);
      useEffect(() => { report("team-docs"); }, [report]);
      return null;
    }
    const view = render(createElement(AppShell, { registryId: 42, section: "members", onNavigate: () => undefined, onLogout: () => undefined, children: createElement(Page) }));
    views.push(view);
    await flush();
    expect(trigger(view).textContent).toContain("team-docs");
    expect(call).not.toHaveBeenCalled();
  });
});
