// @vitest-environment jsdom
import { formatTimestamp } from "../lib/dates";
import { createElement } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { RepositoryTable } from "../components/repositories/RepositoryTable";
import { RegistryShell } from "../components/registry/RegistryShell";
import { stampList, repositoryList, memberList, authenticatedSession, mainnetChain, registryDetail, topUpOperation, topUpQuote } from "../lib/api/fixtures";
import type { ApiClient } from "../lib/api/client";
import { useSessionStore } from "../lib/stores/session";
import { useWalletStore } from "../lib/stores/wallet";
import { FakeWalletProvider } from "../lib/wallet/fake";
import { TopUpDialog } from "../components/storage/TopUpDialog";
import { StampTable } from "../components/storage/StampTable";
import { formatStampUtilization, selectWorstStamp, stampExpiryCopy } from "../lib/storage";
import { createTopUpActivationLock } from "../lib/top-up-lock";
import { clearTopUpAttempts, saveTopUpAttempt, topUpAttemptKey } from "../lib/top-up-attempt";
import { act, deferred, query, render, setInputValue } from "./support/react";

async function flush(): Promise<void> { await act(async () => { await Promise.resolve(); }); }
function clientFor(values: Record<string, unknown>): ApiClient { return { call: vi.fn(async (operationId: string) => values[operationId]) } as unknown as ApiClient; }
afterEach(() => { document.body.innerHTML = ""; clearTopUpAttempts(); useSessionStore.getState().reset(); useWalletStore.getState().disconnect(); });

describe("repositories and storage helpers", () => {
  it("renders batch cards with clamped capacity, expiry, status, and authorized top-up", async () => {
    const onTopUp = vi.fn();
    const zero = { ...stampList.stamps[0], utilizationBps: 0 };
    const full = { ...stampList.stamps[1], utilizationBps: 10000, status: "expired" as const, expiresInSeconds: 0 };
    const client = clientFor({ listStamps: { ...stampList, stamps: [zero, full] } });
    const view = render(createElement(StampTable, { registryId: 42, client, canTopUp: true, onTopUp }));
    await flush();
    const cards = view.container.querySelectorAll('[data-testid="stamp-table"] [data-stamp-status]');
    expect(cards).toHaveLength(2);
    expect(cards[0].querySelector("progress")?.value).toBe(0);
    expect(cards[1].querySelector("progress")?.value).toBe(100);
    expect(cards[0].textContent).toContain(zero.batchId);
    expect(cards[1].textContent).toContain("expired");
    expect(cards[1].textContent).toContain(full.estimatedExpiryAt);
    await act(async () => { (query(cards[1] as HTMLElement, "button") as HTMLButtonElement).click(); });
    expect(onTopUp).toHaveBeenCalledWith(full);
    view.unmount();

    const reader = render(createElement(StampTable, { registryId: 42, client, canTopUp: false, onTopUp }));
    await flush();
    expect(reader.container.querySelectorAll("button")).toHaveLength(0);
    reader.unmount();
  });
  it("filters repository rows and navigates slash-containing names with server push times", async () => {
    const navigate = vi.fn();
    const pushed = { ...repositoryList.repositories[0], name: "org/app" };
    const never = { ...repositoryList.repositories[1], name: "other/image" };
    const client = clientFor({ listRepositories: { ...repositoryList, repositories: [pushed, never] }, listMembers: memberList, listStamps: stampList });
    const view = render(createElement(RepositoryTable, { registryId: 42, client, canCreateRepo: false, onNavigate: navigate }));
    await flush();
    expect([...view.container.querySelectorAll("th")].map((cell) => cell.textContent)).toEqual(["Repository", "Tags", "Last pushed", "Storage mode"]);
    expect(view.container.textContent).toContain(formatTimestamp(pushed.lastPushAt!));
    expect(view.container.textContent).toContain("Unknown");
    expect(view.container.querySelector('a[href="/registries/42/repositories/org/app"]')).toBeTruthy();
    setInputValue(query(view.container, "#repository-filter"), " ORG ");
    expect(view.container.querySelectorAll("tbody tr")).toHaveLength(1);
    await act(async () => { (query(view.container, 'a[href="/registries/42/repositories/org/app"]') as HTMLAnchorElement).click(); });
    expect(navigate).toHaveBeenCalledWith("/registries/42/repositories/org/app");
    view.unmount();
  });

  it("shows Unknown when a tagged repository has no known push time", async () => {
    const tagged = { ...repositoryList.repositories[0], lastPushAt: null, tagCount: 1 };
    const client = clientFor({ listRepositories: { ...repositoryList, repositories: [tagged] }, listMembers: memberList, listStamps: stampList });
    const view = render(createElement(RepositoryTable, { registryId: 42, client, onNavigate: vi.fn() }));
    await flush();
    expect(view.container.querySelector("tbody")?.textContent).toContain("Unknown");
    view.unmount();
  });

  it("retries a failed repository load", async () => {
    let calls = 0;
    const client = { call: vi.fn(async (operation: string) => {
      if (operation === "listRepositories" && calls++ === 0) throw new Error("temporary");
      return { listRepositories: repositoryList, listMembers: memberList, listStamps: stampList }[operation as "listRepositories" | "listMembers" | "listStamps"];
    }) } as unknown as ApiClient;
    const view = render(createElement(RepositoryTable, { registryId: 42, client, onNavigate: vi.fn() }));
    await flush();
    expect(query(view.container, '[data-testid="repositories-error"]')).toBeTruthy();
    await act(async () => { (query(view.container, "button") as HTMLButtonElement).click(); });
    await flush();
    expect(view.container.querySelectorAll("tbody tr")).toHaveLength(repositoryList.repositories.length);
    view.unmount();
  });

  it("renders the authoritative expiry copy for joined repository stamps", async () => {
    const expired = { ...stampList.stamps[0], status: "expired" as const, expiresInSeconds: 0 };
    const client = clientFor({ listRepositories: { ...repositoryList, repositories: [{ ...repositoryList.repositories[0], batchId: expired.batchId }] }, listMembers: memberList, listStamps: { ...stampList, stamps: [expired] } });
    const view = render(createElement(RepositoryTable, { registryId: 42, client, canCreateRepo: false, onNavigate: vi.fn() }));
    await flush();
    expect(view.container.textContent).toContain(stampExpiryCopy(expired));
    expect(view.container.textContent).not.toContain("about 1 day left");
    view.unmount();
  });

  it("keeps a single page heading when a section renders inside the shell", async () => {
    const client = clientFor({ listStamps: stampList, listMembers: memberList, listRepositories: repositoryList });
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(RegistryShell, { registryId: 42, section: "repositories", onNavigate: vi.fn(), client },
      createElement(RepositoryTable, { registryId: 42, client, onNavigate: vi.fn() })));
    await flush();
    expect(view.container.querySelectorAll("h1")).toHaveLength(1);
    expect(view.container.querySelector('[data-testid="repository-table"] h2')?.textContent).toBe("Repositories");
    view.unmount();
  });

  it("shows a capability-gated worst-stamp top-up action in the shell", async () => {
    const onTopUp = vi.fn();
    const client = clientFor({ listStamps: stampList, listMembers: memberList });
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(RegistryShell, { registryId: 42, section: "repositories", onNavigate: vi.fn(), client }));
    await flush();
    expect(view.container.querySelector('[data-testid="storage-banner-top-up"]')).toBeTruthy();
    expect(view.container.textContent).toContain("Storage needs attention");
    void onTopUp;
    view.unmount();
  });

  it("does not call active storage needs attention", async () => {
    const active = { ...stampList, stamps: stampList.stamps.map((stamp) => ({ ...stamp, status: "active" as const })) };
    const client = clientFor({ listStamps: active, listMembers: memberList });
    const view = render(createElement(RegistryShell, { registryId: 42, section: "repositories", onNavigate: vi.fn(), client }));
    await flush();
    expect(view.container.textContent).toContain("Storage is healthy");
    expect(view.container.textContent).not.toContain("Storage needs attention");
    expect(view.container.querySelector('[data-testid="storage-banner-top-up"]')).toBeNull();
    view.unmount();
  });
  it("selects the worst server-status stamp without reinterpreting timestamps", () => {
    const [managementStamp, expiringStamp] = stampList.stamps;
    expect(selectWorstStamp([managementStamp, expiringStamp])?.batchId).toBe(
      expiringStamp.batchId,
    );
  });

  it("uses a conservative fullest-bucket utilization label and server expiry status", () => {
    const expiringStamp = stampList.stamps[1];
    expect(formatStampUtilization(expiringStamp)).toBe("at least 99% of 2 GiB");
    expect(stampExpiryCopy(expiringStamp)).toBe("about 3 days left (expiring)");
  });

  it("serializes activation synchronously before async work begins", async () => {
    const lock = createTopUpActivationLock();
    const events: string[] = [];
    const first = lock.run(async () => {
      events.push("first-start");
      await Promise.resolve();
      events.push("first-end");
    });
    const second = lock.run(async () => { events.push("second-start"); });
    expect(lock.busy()).toBe(true);
    await expect(second).resolves.toBe(false);
    await first;
    expect(events).toEqual(["first-start", "first-end"]);
    expect(lock.busy()).toBe(false);
  });

  it("renders repository load error separately from an empty result", async () => {
    const failed = { call: vi.fn(async () => { throw new Error("server failure"); }) } as unknown as ApiClient;
    const failedView = render(createElement(RepositoryTable, { registryId: 42, client: failed, canCreateRepo: false, onNavigate: vi.fn() }));
    await flush();
    expect(query(failedView.container, '[data-testid="repositories-error"]')).toBeTruthy();
    failedView.unmount();

    const emptyView = render(createElement(RepositoryTable, { registryId: 42, client: clientFor({ listRepositories: { ...repositoryList, repositories: [] }, listMembers: memberList, listStamps: stampList }), canCreateRepo: false, onNavigate: vi.fn() }));
    await flush();
    expect(query(emptyView.container, '[data-testid="repositories-empty"]')).toBeTruthy();
    emptyView.unmount();
  });

  it("renders server capabilities and focuses the route heading on section changes", async () => {
    await useSessionStore.getState().bootstrap(clientFor({ getSession: authenticatedSession }));
    const client = clientFor({ listRepositories: { ...repositoryList, repositories: [] }, listMembers: memberList, listStamps: stampList });
    const view = render(createElement(RepositoryTable, { registryId: 42, client, onNavigate: vi.fn() }));
    await flush();
    expect(query(view.container, '[data-testid="repository-create"]')).toBeTruthy();
    view.unmount();

    const shellClient = clientFor({ listStamps: stampList });
    const shell = render(createElement(RegistryShell, { registryId: 42, section: "repositories", onNavigate: vi.fn(), client: shellClient }, createElement("p", null, "content")));
    await flush();
    const heading = query<HTMLHeadingElement>(shell.container, "h1");
    expect(document.activeElement).toBe(heading);
    shell.rerender(createElement(RegistryShell, { registryId: 42, section: "storage", onNavigate: vi.fn(), client: shellClient }, createElement("p", null, "content")));
    await flush();
    expect(document.activeElement).toBe(query(shell.container, "h1"));
    shell.unmount();
  });

  it("rejects duplicate same-turn top-up activation before a second wallet send", async () => {
    const wallet = new FakeWalletProvider({ address: "0x1234567890abcdef1234567890abcdef12345678", chainId: 1n });
    await useWalletStore.getState().connect(wallet);
    const client = clientFor({ getTopUpQuote: { ...topUpQuote, expiresAt: new Date(Date.now() + 86_400_000).toISOString() }, startTopUp: topUpOperation, getRegistry: { ...registryDetail, operation: topUpOperation } });
    const view = render(createElement(TopUpDialog, { registryId: 42, stamp: stampList.stamps[0], chain: mainnetChain, fundingAddress: registryDetail.registry.fundingAddress, client, onClose: vi.fn() }));
    await flush();
    const activate = query<HTMLButtonElement>(view.container, "button");
    const fundButton = [...view.container.querySelectorAll<HTMLButtonElement>("button")].find((button) => button.textContent?.includes("Fund and top up"));
    expect(fundButton).toBeTruthy();
    await act(async () => { fundButton?.click(); fundButton?.click(); await Promise.resolve(); });
    expect(query(view.container, '[data-testid="top-up-error"]').textContent).toContain("already in progress");
    expect(wallet.started).toBeLessThanOrEqual(2);
    void activate;
    view.unmount();
  });

  it("claims ownership at click time across mounted dialogs, including after coordinator release", async () => {
    const wallet = new FakeWalletProvider({ address: "0x1234567890abcdef1234567890abcdef12345678", chainId: 1n });
    await useWalletStore.getState().connect(wallet);
    const secondStamp = { ...stampList.stamps[1], batchId: "b".repeat(64) };
    let starts = 0;
    const client = { call: vi.fn(async (operationId: string, request?: { pathParams?: { batchId?: string } }) => {
      if (operationId === "getTopUpQuote") return { ...topUpQuote, batchId: request?.pathParams?.batchId ?? topUpQuote.batchId, expiresAt: new Date(Date.now() + 86_400_000).toISOString() };
      if (operationId === "startTopUp") { starts += 1; return topUpOperation; }
      return { ...registryDetail, operation: topUpOperation };
    }) } as unknown as ApiClient;
    const props = { registryId: 42, chain: mainnetChain, fundingAddress: registryDetail.registry.fundingAddress, client, onClose: vi.fn() };
    const first = render(createElement(TopUpDialog, { ...props, stamp: stampList.stamps[0] }));
    const second = render(createElement(TopUpDialog, { ...props, stamp: secondStamp }));
    await flush();
    const button = (view: typeof first) => [...view.container.querySelectorAll<HTMLButtonElement>("button")].find((item) => item.textContent?.includes("Fund and top up")) as HTMLButtonElement;
    await act(async () => { button(first).click(); await Promise.resolve(); await Promise.resolve(); });
    expect(wallet.sent).toHaveLength(2);
    expect(starts).toBe(1);
    await act(async () => { button(second).click(); await Promise.resolve(); });
    expect(wallet.sent).toHaveLength(2);
    expect(starts).toBe(1);
    expect(query(second.container, '[data-testid="top-up-error"]').textContent).toContain("Another top-up is in progress");
    first.unmount(); second.unmount();
  });

  it("rejects simultaneous clicks from already-mounted different batches", async () => {
    const wallet = new FakeWalletProvider({ address: "0x1234567890abcdef1234567890abcdef12345678", chainId: 1n });
    await useWalletStore.getState().connect(wallet);
    const secondStamp = { ...stampList.stamps[1], batchId: "c".repeat(64) };
    let starts = 0;
    const client = { call: vi.fn(async (operationId: string, request?: { pathParams?: { batchId?: string } }) => {
      if (operationId === "getTopUpQuote") return { ...topUpQuote, batchId: request?.pathParams?.batchId ?? topUpQuote.batchId, expiresAt: new Date(Date.now() + 86_400_000).toISOString() };
      if (operationId === "startTopUp") { starts += 1; return topUpOperation; }
      return { ...registryDetail, operation: topUpOperation };
    }) } as unknown as ApiClient;
    const props = { registryId: 42, chain: mainnetChain, fundingAddress: registryDetail.registry.fundingAddress, client, onClose: vi.fn() };
    const first = render(createElement(TopUpDialog, { ...props, stamp: stampList.stamps[0] }));
    const second = render(createElement(TopUpDialog, { ...props, stamp: secondStamp }));
    await flush();
    const button = (view: typeof first) => [...view.container.querySelectorAll<HTMLButtonElement>("button")].find((item) => item.textContent?.includes("Fund and top up")) as HTMLButtonElement;
    await act(async () => { button(first).click(); button(second).click(); await Promise.resolve(); });
    expect(wallet.sent).toHaveLength(2);
    expect(starts).toBe(1);
    first.unmount(); second.unmount();
  });

  it("releases ownership after permanent operation failure", async () => {
    const wallet = new FakeWalletProvider({ address: "0x1234567890abcdef1234567890abcdef12345678", chainId: 1n });
    await useWalletStore.getState().connect(wallet);
    const failedOperation = { ...topUpOperation, state: "failed" as const };
    const secondStamp = { ...stampList.stamps[1], batchId: "d".repeat(64) };
    let starts = 0;
    const client = { call: vi.fn(async (operationId: string, request?: { pathParams?: { batchId?: string } }) => {
      if (operationId === "getTopUpQuote") return { ...topUpQuote, batchId: request?.pathParams?.batchId ?? topUpQuote.batchId, expiresAt: new Date(Date.now() + 86_400_000).toISOString() };
      if (operationId === "startTopUp") { starts += 1; return topUpOperation; }
      return { ...registryDetail, operation: failedOperation, lifecycle: { ...registryDetail.lifecycle, retryable: false } };
    }) } as unknown as ApiClient;
    const props = { registryId: 42, chain: mainnetChain, fundingAddress: registryDetail.registry.fundingAddress, client, onClose: vi.fn() };
    const first = render(createElement(TopUpDialog, { ...props, stamp: stampList.stamps[0] }));
    await flush();
    const button = (view: typeof first) => [...view.container.querySelectorAll<HTMLButtonElement>("button")].find((item) => item.textContent?.includes("Fund and top up")) as HTMLButtonElement;
    await act(async () => { button(first).click(); await Promise.resolve(); await Promise.resolve(); await Promise.resolve(); });
    await flush();
    expect(query(first.container, '[data-testid="top-up-terminal-failed"]')).toBeTruthy();
    expect(first.container.textContent).not.toContain("Retry submission");
    const second = render(createElement(TopUpDialog, { ...props, stamp: secondStamp }));
    await flush();
    await act(async () => { button(second).click(); await Promise.resolve(); await Promise.resolve(); });
    expect(wallet.sent).toHaveLength(4);
    expect(starts).toBe(2);
    first.unmount(); second.unmount();
  });

  it("retries only the incomplete wallet phase after native rejection", async () => {
    const wallet = new FakeWalletProvider({ address: "0x1234567890abcdef1234567890abcdef12345678", chainId: 1n });
    wallet.queueBehavior("approve"); wallet.queueBehavior("reject"); wallet.queueBehavior("approve");
    await useWalletStore.getState().connect(wallet);
    let starts = 0;
    const client = { call: vi.fn(async (operationId: string) => {
      if (operationId === "getTopUpQuote") return { ...topUpQuote, expiresAt: new Date(Date.now() + 86_400_000).toISOString() };
      if (operationId === "startTopUp") { starts += 1; return topUpOperation; }
      return { ...registryDetail, operation: topUpOperation };
    }) } as unknown as ApiClient;
    const view = render(createElement(TopUpDialog, { registryId: 42, stamp: stampList.stamps[0], chain: mainnetChain, fundingAddress: registryDetail.registry.fundingAddress, client, onClose: vi.fn() }));
    await flush();
    const button = () => [...view.container.querySelectorAll<HTMLButtonElement>("button")].find((item) => item.textContent?.includes("Fund") || item.textContent?.includes("Continue")) as HTMLButtonElement;
    await act(async () => { button().click(); await Promise.resolve(); });
    expect(wallet.sent.map((item) => item.kind)).toEqual(["token"]);
    await act(async () => { button().click(); await Promise.resolve(); });
    expect(wallet.sent.map((item) => item.kind)).toEqual(["token", "native"]);
    expect(starts).toBe(1);
    view.unmount();
  });

  it("does not resend either asset when submission retry is needed", async () => {
    const wallet = new FakeWalletProvider({ address: "0x1234567890abcdef1234567890abcdef12345678", chainId: 1n });
    await useWalletStore.getState().connect(wallet);
    let starts = 0;
    const client = { call: vi.fn(async (operationId: string) => {
      if (operationId === "getTopUpQuote") return { ...topUpQuote, expiresAt: new Date(Date.now() + 86_400_000).toISOString() };
      if (operationId === "startTopUp") { starts += 1; if (starts === 1) throw new Error("temporary server failure"); return topUpOperation; }
      return { ...registryDetail, operation: topUpOperation };
    }) } as unknown as ApiClient;
    const view = render(createElement(TopUpDialog, { registryId: 42, stamp: stampList.stamps[0], chain: mainnetChain, fundingAddress: registryDetail.registry.fundingAddress, client, onClose: vi.fn() }));
    await flush();
    const button = () => [...view.container.querySelectorAll<HTMLButtonElement>("button")].find((item) => item.textContent?.includes("Fund") || item.textContent?.includes("Continue") || item.textContent?.includes("Retry submission")) as HTMLButtonElement;
    await act(async () => { button().click(); await new Promise((resolve) => setTimeout(resolve, 0)); await Promise.resolve(); await Promise.resolve(); });
    expect(wallet.sent.map((item) => item.kind)).toEqual(["token", "native"]);
    await flush();
    const retry = button();
    expect(retry).toBeTruthy();
    expect(retry.textContent).toBe("Retry submission");
    expect(query<HTMLInputElement>(view.container, "#top-up-days").disabled).toBe(true);
    expect(view.container.textContent).not.toContain("Refresh quote");
    await act(async () => { retry?.click(); await Promise.resolve(); });
    expect(wallet.sent.map((item) => item.kind)).toEqual(["token", "native"]);
    expect(starts).toBe(2);
    view.unmount();
  });

  it("reopens a 31-day token-only attempt and resumes with native only", async () => {
    const wallet = new FakeWalletProvider({ address: "0x1234567890abcdef1234567890abcdef12345678", chainId: 1n });
    wallet.queueBehavior("approve"); wallet.queueBehavior("reject"); wallet.queueBehavior("approve");
    await useWalletStore.getState().connect(wallet);
    const quote = { ...topUpQuote, days: 31, expiresAt: new Date(Date.now() + 86_400_000).toISOString() };
    const client = clientFor({ getTopUpQuote: quote, startTopUp: topUpOperation, getRegistry: { ...registryDetail, operation: topUpOperation } });
    const props = { registryId: 42, stamp: stampList.stamps[0], chain: mainnetChain, fundingAddress: registryDetail.registry.fundingAddress, client, onClose: vi.fn() };
    const first = render(createElement(TopUpDialog, props));
    await flush();
    setInputValue(query(first.container, "#top-up-days"), "31");
    await flush();
    const fund = [...first.container.querySelectorAll<HTMLButtonElement>("button")].find((item) => item.textContent?.includes("Fund"));
    await act(async () => { fund?.click(); await Promise.resolve(); });
    expect(wallet.sent.map((item) => item.kind)).toEqual(["token"]);
    first.unmount();

    const reopened = render(createElement(TopUpDialog, props));
    await flush();
    expect(query<HTMLInputElement>(reopened.container, "#top-up-days").value).toBe("31");
    const resume = [...reopened.container.querySelectorAll<HTMLButtonElement>("button")].find((item) => item.textContent?.includes("Continue"));
    await act(async () => { resume?.click(); await Promise.resolve(); });
    expect(wallet.sent.map((item) => item.kind)).toEqual(["token", "native"]);
    reopened.unmount();
  });

  it("keeps recovery blocked after close and reopen without sending or starting", async () => {
    const quote = { ...topUpQuote, days: 31, expiresAt: new Date(Date.now() + 86_400_000).toISOString() };
    saveTopUpAttempt({ version: 1, key: topUpAttemptKey(42, stampList.stamps[0].batchId, 31), registryId: 42, batchId: stampList.stamps[0].batchId, days: 31, quote, token: { hash: "0xtoken", receipt: { hash: "0xtoken", status: "success", blockNumber: 1 } }, native: null, operation: null, status: "recovery" });
    const wallet = new FakeWalletProvider({ address: "0x1234567890abcdef1234567890abcdef12345678", chainId: 1n });
    await useWalletStore.getState().connect(wallet);
    const client = clientFor({ startTopUp: topUpOperation });
    const view = render(createElement(TopUpDialog, { registryId: 42, stamp: stampList.stamps[0], chain: mainnetChain, fundingAddress: registryDetail.registry.fundingAddress, client, onClose: vi.fn() }));
    await flush();
    expect(query(view.container, '[data-testid="top-up-recovery"]')).toBeTruthy();
    expect(wallet.started).toBe(0);
    expect((client.call as ReturnType<typeof vi.fn>).mock.calls.map((call) => call[0])).not.toContain("startTopUp");
    view.unmount();

    const reopened = render(createElement(TopUpDialog, { registryId: 42, stamp: stampList.stamps[0], chain: mainnetChain, fundingAddress: registryDetail.registry.fundingAddress, client, onClose: vi.fn() }));
    await flush();
    expect(query(reopened.container, '[data-testid="top-up-recovery"]')).toBeTruthy();
    expect(wallet.started).toBe(0);
    reopened.unmount();
  });

  it("stops after a deferred token confirmation crosses quote expiry", async () => {
    vi.useFakeTimers();
    const gate = deferred<void>();
    const wallet = new FakeWalletProvider({ address: "0x1234567890abcdef1234567890abcdef12345678", chainId: 1n });
    wallet.holdNextSend(gate.promise);
    await useWalletStore.getState().connect(wallet);
    let starts = 0;
    const client = { call: vi.fn(async (operationId: string) => {
      if (operationId === "getTopUpQuote") return { ...topUpQuote, expiresAt: new Date(Date.now() + 1_000).toISOString() };
      if (operationId === "startTopUp") { starts += 1; return topUpOperation; }
      return { ...registryDetail, operation: topUpOperation };
    }) } as unknown as ApiClient;
    const props = { registryId: 42, stamp: stampList.stamps[0], chain: mainnetChain, fundingAddress: registryDetail.registry.fundingAddress, client, onClose: vi.fn() };
    const view = render(createElement(TopUpDialog, props));
    await flush();
    const fund = [...view.container.querySelectorAll<HTMLButtonElement>("button")].find((item) => item.textContent?.includes("Fund"));
    await act(async () => { fund?.click(); await Promise.resolve(); });
    vi.advanceTimersByTime(2_000);
    gate.resolve();
    await flush();
    expect(wallet.sent.map((item) => item.kind)).toEqual(["token"]);
    expect(wallet.started).toBe(1);
    expect(starts).toBe(0);
    view.unmount();
    const reopened = render(createElement(TopUpDialog, props));
    await flush();
    expect(query(reopened.container, '[data-testid="top-up-recovery"]')).toBeTruthy();
    expect(wallet.started).toBe(1);
    reopened.unmount();
    vi.useRealTimers();
  });

  it("suppresses stale and mismatched quotes and checks the live clock", async () => {
    const first = deferred<unknown>(); const second = deferred<unknown>(); let request = 0;
    const client = { call: vi.fn(async (operationId: string) => {
      if (operationId !== "getTopUpQuote") return topUpOperation;
      request += 1; return request === 1 ? first.promise : second.promise;
    }) } as unknown as ApiClient;
    const view = render(createElement(TopUpDialog, { registryId: 42, stamp: stampList.stamps[0], chain: mainnetChain, fundingAddress: registryDetail.registry.fundingAddress, client, onClose: vi.fn() }));
    await flush();
    setInputValue(query(view.container, "#top-up-days"), "31");
    await flush();
    second.resolve({ ...topUpQuote, days: 31, topUpAmount: "fresh", expiresAt: new Date(Date.now() + 60_000).toISOString() });
    await flush(); first.resolve({ ...topUpQuote, days: 30, topUpAmount: "stale", expiresAt: new Date(Date.now() + 60_000).toISOString() }); await flush();
    expect(view.container.textContent).toContain("fresh"); expect(view.container.textContent).not.toContain("stale");
    vi.setSystemTime(new Date(Date.now() + 120_000));
    const wallet = new FakeWalletProvider({ address: "0x1234567890abcdef1234567890abcdef12345678", chainId: 1n }); await useWalletStore.getState().connect(wallet);
    const fund = [...view.container.querySelectorAll<HTMLButtonElement>("button")].find((item) => item.textContent?.includes("Fund"));
    await act(async () => { fund?.click(); await Promise.resolve(); });
    expect(wallet.sent).toHaveLength(0);
    vi.useRealTimers(); view.unmount();
  });
});
