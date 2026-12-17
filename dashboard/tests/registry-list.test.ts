import { createElement } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { RegistryList } from "../components/registries/RegistryList";
import { ApiError } from "../lib/api/errors";
import { registryList } from "../lib/api/fixtures";
import type { ApiClient } from "../lib/api/client";
import type { RegistryList as RegistryListDto } from "../lib/api/types";
import { act, query, render } from "./support/react";

const registries = registryList.registries;
const first = registries[0];
if (!first) throw new Error("fixture registry missing");

const cleanups: Array<() => void> = [];

afterEach(() => {
  while (cleanups.length > 0) cleanups.pop()?.();
  document.body.innerHTML = "";
  vi.unstubAllGlobals();
});

async function flush(): Promise<void> {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, 0));
  });
}

function clientReturning(value: RegistryListDto): ApiClient {
  return { call: vi.fn(async () => value) } as unknown as ApiClient;
}

function clientThatFails(error: unknown): ApiClient {
  return {
    call: vi.fn(async () => {
      throw error;
    }),
  } as unknown as ApiClient;
}

function mount(client: ApiClient, onNavigate = vi.fn()) {
  const view = render(
    createElement(RegistryList, { client, onNavigate }),
  );
  cleanups.push(view.unmount);
  return { view, onNavigate };
}

function watchStorage(): string[] {
  const calls: string[] = [];
  for (const method of ["getItem", "setItem", "removeItem", "clear", "key"] as const) {
    vi.spyOn(Storage.prototype, method).mockImplementation(() => {
      calls.push(method);
      throw new Error(`storage.${method} must never be called`);
    });
  }
  return calls;
}

describe("RegistryList", () => {
  it("renders the shared loading-state boundary while the registry request is pending", () => {
    const client = {
      call: vi.fn(() => new Promise<never>(() => undefined)),
    } as unknown as ApiClient;

    const { view } = mount(client, vi.fn());

    expect(view.container.querySelector('[data-testid="loading-state"]')).not.toBeNull();
    expect(view.container.querySelector('[data-testid="registries-loading"]')).not.toBeNull();
  });

  it("shows a loading state before the list arrives", async () => {
    let resolve!: (value: RegistryListDto) => void;
    const client = {
      call: vi.fn(
        () => new Promise<RegistryListDto>((res) => {
          resolve = res;
        }),
      ),
    } as unknown as ApiClient;

    const { view } = mount(client);
    await flush();
    expect(query(view.container, '[data-testid="registries-loading"]')).toBeTruthy();

    await act(async () => {
      resolve(registryList);
    });
    await flush();
    expect(query(view.container, '[data-testid="registry-list"]')).toBeTruthy();
  });

  it("renders an empty state with a create action when there are no registries", async () => {
    const storage = watchStorage();
    const { view } = mount(clientReturning({ registries: [] }));
    await flush();

    expect(query(view.container, '[data-testid="registries-empty"]')).toBeTruthy();
    expect(view.container.textContent).toContain("No registries yet");
    expect(storage).toEqual([]);
  });

  it("renders the server lifecycle as text plus icon and links to repositories", async () => {
    const { view, onNavigate } = mount(clientReturning(registryList));
    await flush();

    const card = query(view.container, '[data-testid="registry-card"]');
    expect(card.textContent).toContain(first.slug);
    expect(card.textContent).toContain(first.host);
    expect(card.textContent).toContain(first.ensName);

    const lifecycle = query(card, '[data-testid="lifecycle-state"]');
    expect(lifecycle.getAttribute("data-lifecycle")).toBe(first.lifecycleState);
    expect(lifecycle.textContent).toContain("Ready");
    expect(query(lifecycle, "svg")).toBeTruthy();

    const link = query<HTMLAnchorElement>(card, "a");
    expect(link.getAttribute("href")).toBe(`/registries/${first.id}/repositories`);
    link.dispatchEvent(new MouseEvent("click", { bubbles: true, cancelable: true }));
    expect(onNavigate).toHaveBeenCalledWith(`/registries/${first.id}/repositories`);
  });

  it("omits the ENS line when the server has no ENS suffix", async () => {
    const { view } = mount(clientReturning({ registries: [{ ...first, ensName: null }] }));
    await flush();

    const card = query(view.container, '[data-testid="registry-card"]');
    expect(card.querySelectorAll(".registry-card__meta")).toHaveLength(2);
    expect(card.textContent).toContain(first.host);
  });

  it("shows a retryable error state and recovers on retry", async () => {
    const call = vi
      .fn()
      .mockRejectedValueOnce(new ApiError("chain_unavailable", 503, true))
      .mockResolvedValueOnce(registryList);
    const client = { call } as unknown as ApiClient;
    const storage = watchStorage();

    const { view } = mount(client);
    await flush();
    expect(query(view.container, '[data-testid="registries-error"]')).toBeTruthy();

    const retry = query<HTMLButtonElement>(view.container, '[data-testid="registries-retry"]');
    await act(async () => {
      retry.click();
    });
    await flush();

    expect(query(view.container, '[data-testid="registry-list"]')).toBeTruthy();
    expect(call).toHaveBeenCalledTimes(2);
    expect(storage).toEqual([]);
  });

  it("reports an expired session instead of a generic error on 401", async () => {
    const { view } = mount(clientThatFails(new ApiError("unauthenticated", 401, false)));
    await flush();
    expect(query(view.container, '[data-testid="registries-unauthenticated"]')).toBeTruthy();
  });
});
