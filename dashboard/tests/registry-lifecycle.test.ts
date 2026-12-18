import { describe, expect, it, vi } from "vitest";
import { registryDetail } from "../lib/api/fixtures";
import { createRegistryStore } from "../lib/stores/registry";
import {
  attachRegistryPoller,
  registryIdForRoute,
} from "../lib/stores/registry-lifecycle";
import type { ApiClient } from "../lib/api/client";
import type { LifecycleState, RegistryDetail } from "../lib/api/types";
import type { Route } from "../lib/routing";
import { createElement } from "react";
import { RegistryShell } from "../components/registry/RegistryShell";
import { mainnetChain, memberList, stampList } from "../lib/api/fixtures";
import { act, query, render } from "./support/react";

function detail(registryId: number, state: LifecycleState): RegistryDetail {
  return {
    ...registryDetail,
    registry: { ...registryDetail.registry, id: registryId },
    lifecycle: { ...registryDetail.lifecycle, registryId, state },
  };
}

interface ManualRuntime {
  readonly runtime: {
    setTimeout: (handler: () => void, ms: number) => unknown;
    clearTimeout: (handle: unknown) => void;
  };
  runNext(): void;
  pending(): number;
}

function manualRuntime(): ManualRuntime {
  let nextHandle = 1;
  const timers = new Map<number, () => void>();
  return {
    runtime: {
      setTimeout: (handler: () => void) => {
        const handle = nextHandle++;
        timers.set(handle, handler);
        return handle;
      },
      clearTimeout: (handle: unknown) => {
        timers.delete(handle as number);
      },
    },
    runNext() {
      const entry = timers.entries().next();
      if (entry.done) throw new Error("no scheduled timer to run");
      const [handle, handler] = entry.value;
      timers.delete(handle);
      handler();
    },
    pending() {
      return timers.size;
    },
  };
}

async function flush(): Promise<void> {
  for (let index = 0; index < 6; index += 1) await Promise.resolve();
}

function fakeTarget(initialHidden = false) {
  const listeners = new Map<string, Set<() => void>>();
  let hidden = initialHidden;
  return {
    target: {
      addEventListener(type: string, listener: () => void) {
        const set = listeners.get(type) ?? new Set<() => void>();
        set.add(listener);
        listeners.set(type, set);
      },
      removeEventListener(type: string, listener: () => void) {
        listeners.get(type)?.delete(listener);
      },
    },
    fire(type: string) {
      for (const listener of [...(listeners.get(type) ?? [])]) listener();
    },
    count(type: string) {
      return listeners.get(type)?.size ?? 0;
    },
    setHidden(next: boolean) {
      hidden = next;
    },
    isHidden() {
      return hidden;
    },
  };
}

const membersRoute: Route = { kind: "registry-members", registryId: 7 };
const settingsRoute: Route = { kind: "registry-settings", registryId: 9 };

describe("registryIdForRoute", () => {
  it("maps only registry detail routes to their id", () => {
    expect(registryIdForRoute({ kind: "registry-repositories", registryId: 5 })).toBe(5);
    expect(registryIdForRoute({ kind: "registry-repository", registryId: 5, repositoryName: "org/app" })).toBe(5);
    expect(registryIdForRoute({ kind: "registry-members", registryId: 5 })).toBe(5);
    expect(registryIdForRoute({ kind: "registry-storage", registryId: 5 })).toBe(5);
    expect(registryIdForRoute({ kind: "registry-settings", registryId: 5 })).toBe(5);
    for (const route of [
      { kind: "login" },
      { kind: "registries" },
      { kind: "registries-new" },
      { kind: "accept" },
      { kind: "not-found" },
      { kind: "register" },
    ] as Route[]) {
      expect(registryIdForRoute(route)).toBeNull();
    }
  });
});

describe("RegistryShell lifecycle banner", () => {
  it.each([
    ["created", "Continue setup"],
    ["awaiting_funds", "Continue setup"],
    ["failed", "Retry"],
    ["funded", "View progress"],
    ["buying", "View progress"],
    ["publishing", "View progress"],
  ] as const)("links %s to resumable setup", async (state, label) => {
    const onNavigate = vi.fn();
    const client = { call: vi.fn(async (operation: string) => {
      if (operation === "getRegistry") return detail(42, state);
      if (operation === "getChain") return mainnetChain;
      if (operation === "listStamps") return stampList;
      if (operation === "listMembers") return memberList;
      throw new Error(`unexpected operation: ${operation}`);
    }) } as unknown as ApiClient;
    const view = render(createElement(RegistryShell, { registryId: 42, section: "repositories", onNavigate, client }));
    await act(async () => { await Promise.resolve(); });
    const link = query<HTMLAnchorElement>(view.container, `a[href="/registries/new?resume=42"]`);
    expect(link.textContent).toBe(label);
    await act(async () => { link.click(); });
    expect(onNavigate).toHaveBeenCalledWith("/registries/new?resume=42");
    view.unmount();
  });
});

describe("attachRegistryPoller lifecycle", () => {
  it("starts exactly one poller and one visibility listener for an authenticated registry route", async () => {
    const runtime = manualRuntime();
    const client = { call: vi.fn(async () => detail(7, "created")) } as unknown as ApiClient;
    const store = createRegistryStore();
    const t = fakeTarget(false);

    const handle = attachRegistryPoller({
      store,
      route: membersRoute,
      authenticated: true,
      target: t.target,
      isHidden: () => t.isHidden(),
      client,
      runtime: runtime.runtime,
    });

    expect(t.count("visibilitychange")).toBe(1);
    runtime.runNext();
    await flush();
    expect(client.call).toHaveBeenCalledTimes(1);
    expect(store.getState().registryId).toBe(7);
    expect(store.getState().polling).toBe(true);

    handle.dispose();
    expect(t.count("visibilitychange")).toBe(0);
    expect(store.getState().polling).toBe(false);
    expect(runtime.pending()).toBe(0);
  });

  it("never starts for non-registry routes or anonymous sessions", () => {
    const runtime = manualRuntime();
    const client = { call: vi.fn(async () => detail(7, "created")) } as unknown as ApiClient;

    const loginStore = createRegistryStore();
    const loginTarget = fakeTarget(false);
    attachRegistryPoller({
      store: loginStore,
      route: { kind: "login" },
      authenticated: true,
      target: loginTarget.target,
      isHidden: () => false,
      client,
      runtime: runtime.runtime,
    }).dispose();
    expect(loginStore.getState().polling).toBe(false);
    expect(runtime.pending()).toBe(0);

    const anonStore = createRegistryStore();
    attachRegistryPoller({
      store: anonStore,
      route: membersRoute,
      authenticated: false,
      target: fakeTarget(false).target,
      isHidden: () => false,
      client,
      runtime: runtime.runtime,
    }).dispose();
    expect(anonStore.getState().polling).toBe(false);
    expect(runtime.pending()).toBe(0);
    expect(client.call).not.toHaveBeenCalled();
  });

  it("drives hidden/visible state from visibilitychange", () => {
    const runtime = manualRuntime();
    const client = { call: vi.fn(async () => detail(7, "created")) } as unknown as ApiClient;
    const store = createRegistryStore();
    const t = fakeTarget(true);

    const handle = attachRegistryPoller({
      store,
      route: membersRoute,
      authenticated: true,
      target: t.target,
      isHidden: () => t.isHidden(),
      client,
      runtime: runtime.runtime,
    });

    expect(store.getState().polling).toBe(false);
    expect(runtime.pending()).toBe(0);

    t.setHidden(false);
    t.fire("visibilitychange");
    expect(store.getState().polling).toBe(true);
    expect(runtime.pending()).toBe(1);

    t.setHidden(true);
    t.fire("visibilitychange");
    expect(store.getState().polling).toBe(false);
    expect(runtime.pending()).toBe(0);

    handle.dispose();
  });

  it("leaves no listener, timer, or poller under a StrictMode double-mount", () => {
    const runtime = manualRuntime();
    const client = { call: vi.fn(async () => detail(7, "created")) } as unknown as ApiClient;
    const store = createRegistryStore();
    const t = fakeTarget(false);
    const options = {
      store,
      route: membersRoute,
      authenticated: true,
      target: t.target,
      isHidden: () => t.isHidden(),
      client,
      runtime: runtime.runtime,
    };

    const first = attachRegistryPoller(options);
    expect(t.count("visibilitychange")).toBe(1);
    expect(runtime.pending()).toBe(1);

    first.dispose();
    expect(t.count("visibilitychange")).toBe(0);
    expect(store.getState().polling).toBe(false);
    expect(runtime.pending()).toBe(0);

    const second = attachRegistryPoller(options);
    expect(t.count("visibilitychange")).toBe(1);
    expect(runtime.pending()).toBe(1);
    expect(client.call).not.toHaveBeenCalled();
    second.dispose();
  });

  it("stops the previous route's poller when the route changes", async () => {
    const runtime = manualRuntime();
    const calls: number[] = [];
    const client = {
      call: vi.fn((_id: string, options: { pathParams: { registryId: number } }) => {
        calls.push(options.pathParams.registryId);
        return Promise.resolve(detail(options.pathParams.registryId, "created"));
      }),
    } as unknown as ApiClient;
    const store = createRegistryStore();
    const t = fakeTarget(false);
    const base = {
      store,
      authenticated: true,
      target: t.target,
      isHidden: () => t.isHidden(),
      client,
      runtime: runtime.runtime,
    };

    const first = attachRegistryPoller({ ...base, route: membersRoute });
    runtime.runNext();
    await flush();
    expect(calls).toEqual([7]);

    first.dispose();
    expect(store.getState().polling).toBe(false);
    expect(runtime.pending()).toBe(0);

    const second = attachRegistryPoller({ ...base, route: settingsRoute });
    expect(t.count("visibilitychange")).toBe(1);
    expect(store.getState().registryId).toBe(9);
    runtime.runNext();
    await flush();
    expect(calls).toEqual([7, 9]);
    second.dispose();
  });

  it("stops polling when the session becomes anonymous", async () => {
    const runtime = manualRuntime();
    const client = { call: vi.fn(async () => detail(7, "created")) } as unknown as ApiClient;
    const store = createRegistryStore();
    const t = fakeTarget(false);
    const base = {
      store,
      route: membersRoute,
      target: t.target,
      isHidden: () => t.isHidden(),
      client,
      runtime: runtime.runtime,
    };

    const authenticated = attachRegistryPoller({ ...base, authenticated: true });
    runtime.runNext();
    await flush();
    expect(store.getState().polling).toBe(true);
    authenticated.dispose();

    const anonymous = attachRegistryPoller({ ...base, authenticated: false });
    expect(store.getState().polling).toBe(false);
    expect(runtime.pending()).toBe(0);
    expect(client.call).toHaveBeenCalledTimes(1);
    anonymous.dispose();
  });
});
