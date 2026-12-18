import { createElement } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { RegistryList } from "../components/registries/RegistryList";
import { ApiError } from "../lib/api/errors";
import { registryList, repositoryList } from "../lib/api/fixtures";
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
  return { call: vi.fn(async (operation: string) => operation === "listRepositories" ? repositoryList : value) } as unknown as ApiClient;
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
    const { view, onNavigate } = mount(clientReturning({ registries: [] }));
    await flush();

    expect(query(view.container, '[data-testid="registries-empty"]')).toBeTruthy();
    expect(view.container.textContent).toContain("No registries yet");
    query<HTMLAnchorElement>(view.container, '[data-testid="registries-create"]').click();
    expect(onNavigate).toHaveBeenCalledWith("/registries/new");
    expect(storage).toEqual([]);
  });

  it("renders name, host, status, and fetched repository count in a linked table row", async () => {
    const { view, onNavigate } = mount(clientReturning(registryList));
    await flush();

    const table = query<HTMLTableElement>(view.container, '[data-testid="registry-list"] table');
    expect([...table.querySelectorAll("th")].map((cell) => cell.textContent)).toEqual(["Name", "Host", "Status", "Repositories"]);
    const row = query<HTMLTableRowElement>(table, "tbody tr");
    expect([...row.cells].map((cell) => cell.textContent)).toEqual([first.slug, first.host, "Ready", String(repositoryList.repositories.length)]);
    expect(query(row, '[data-testid="lifecycle-state"]').getAttribute("data-lifecycle")).toBe("ready");
    const link = query<HTMLAnchorElement>(row, '[data-testid="registry-row-link"]');
    expect(link.getAttribute("href")).toBe(`/registries/${first.id}/repositories`);
    link.dispatchEvent(new MouseEvent("click", { bubbles: true, cancelable: true }));
    expect(onNavigate).toHaveBeenCalledWith(`/registries/${first.id}/repositories`);
  });

  it("shows a continue action with the explicit id and no count for resumable states", async () => {
    const client = clientReturning({ registries: [{ ...first, lifecycleState: "awaiting_funds" }] });
    const { view, onNavigate } = mount(client);
    await flush();

    const row = query<HTMLTableRowElement>(view.container, '[data-testid="registry-list"] tbody tr');
    expect([...row.cells].map((cell) => cell.textContent)).toEqual([`${first.slug}Continue setup`, first.host, "Awaiting funds", "—"]);
    const continueLink = query<HTMLAnchorElement>(row, '[data-testid="registry-continue"]');
    expect(continueLink.getAttribute("href")).toBe("/registries/new?resume=42");
    continueLink.click();
    expect(onNavigate).toHaveBeenCalledWith("/registries/new?resume=42");
    expect(client.call).toHaveBeenCalledTimes(1);
  });

  it("keeps the table visible and shows a dash when repository counts fail", async () => {
    const call = vi.fn(async (operation: string) => {
      if (operation === "listRegistries") return registryList;
      throw new ApiError("chain_unavailable", 503, true);
    });
    const { view } = mount({ call } as unknown as ApiClient);
    await flush();
    const row = query<HTMLTableRowElement>(view.container, '[data-testid="registry-list"] tbody tr');
    expect(row.cells[3]?.textContent).toBe("—");
  });

  it("shows the table before a pending repository count settles", async () => {
    let resolve!: (value: typeof repositoryList) => void;
    const call = vi.fn((operation: string) => operation === "listRegistries"
      ? Promise.resolve(registryList)
      : new Promise<typeof repositoryList>((res) => { resolve = res; }));
    const { view } = mount({ call } as unknown as ApiClient);
    await flush();
    const row = query<HTMLTableRowElement>(view.container, '[data-testid="registry-list"] tbody tr');
    expect(row.cells[3]?.textContent).toBe("—");
    await act(async () => { resolve(repositoryList); });
    expect(row.cells[3]?.textContent).toBe(String(repositoryList.repositories.length));
  });

  it("ignores counts from an aborted list after the client changes", async () => {
    let resolveOld!: (value: typeof repositoryList) => void;
    let oldSignal: AbortSignal | undefined;
    const oldClient = { call: vi.fn((operation: string, options?: { signal?: AbortSignal }) => {
      if (operation === "listRegistries") return Promise.resolve(registryList);
      oldSignal = options?.signal;
      return new Promise<typeof repositoryList>((resolve) => { resolveOld = resolve; });
    }) } as unknown as ApiClient;
    const nextRegistry = { ...first, id: 43, slug: "second" };
    const nextClient = clientReturning({ registries: [nextRegistry] });
    const { view, onNavigate } = mount(oldClient);
    await flush();

    await act(async () => {
      view.rerender(createElement(RegistryList, { client: nextClient, onNavigate }));
    });
    await flush();
    expect(oldSignal?.aborted).toBe(true);
    const row = query<HTMLTableRowElement>(view.container, '[data-testid="registry-list"] tbody tr');
    expect(row.cells[0]?.textContent).toBe("second");
    expect(row.cells[3]?.textContent).toBe(String(repositoryList.repositories.length));

    await act(async () => { resolveOld({ ...repositoryList, repositories: [] }); });
    expect(row.cells[3]?.textContent).toBe(String(repositoryList.repositories.length));
  });

  it("shows a retryable error state and recovers on retry", async () => {
    const call = vi.fn()
      .mockRejectedValueOnce(new ApiError("chain_unavailable", 503, true))
      .mockResolvedValueOnce(registryList)
      .mockResolvedValueOnce(repositoryList);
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
    expect(call).toHaveBeenCalledTimes(3);
    expect(storage).toEqual([]);
  });

  it("reports an expired session instead of a generic error on 401", async () => {
    const { view } = mount(clientThatFails(new ApiError("unauthenticated", 401, false)));
    await flush();
    expect(query(view.container, '[data-testid="registries-unauthenticated"]')).toBeTruthy();
  });
});
