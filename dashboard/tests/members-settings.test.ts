import { createElement, StrictMode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import Home from "../app/page";
import type { ApiClient } from "../lib/api/client";
import {
  authenticatedSession,
  inviteAcceptResult,
  mainnetChain,
  manualInvite,
  memberList,
  pendingInviteList,
  registryDetail,
} from "../lib/api/fixtures";
import { setDefaultClient, useSessionStore } from "../lib/stores/session";
import { useRegistryStore } from "../lib/stores/registry";
import { ROLE_CAPABILITIES, canEditMember } from "../components/members/roleCapabilities";
import { MemberTable } from "../components/members/MemberTable";
import { InviteDialog } from "../components/members/InviteDialog";
import { AcceptInvite } from "../components/invites/AcceptInvite";
import { RegistrySettings } from "../components/settings/RegistrySettings";
import { MockApiClient } from "../lib/api/mock";
import { act, deferred, render, submitForm, query } from "./support/react";
import { ApiError } from "../lib/api/errors";

describe("members route", () => {
  beforeEach(() => {
    setDefaultClient({
      call: vi.fn(async (operation: string) => {
        if (operation === "getSession") return authenticatedSession;
        if (operation === "getRegistry") return registryDetail;
        if (operation === "getChain") return mainnetChain;
        if (operation === "listMembers") return memberList;
        if (operation === "listInvites") return pendingInviteList;
        throw new Error(`unexpected operation: ${operation}`);
      }),
    } as unknown as ApiClient);
    useSessionStore.getState().reset();
    useRegistryStore.getState().stop();
    window.history.replaceState({}, "", "/registries/42/members");
  });

  afterEach(() => {
    document.body.innerHTML = "";
    setDefaultClient(null);
    useSessionStore.getState().reset();
    useRegistryStore.getState().stop();
    window.history.replaceState({}, "", "/");
  });

  it("renders the canonical member table on direct navigation", async () => {
    let view: ReturnType<typeof render>;
    await act(async () => {
      view = render(createElement(Home));
      await Promise.resolve();
    });
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 0));
    });

    expect(view!.container.querySelector('[data-testid="member-table"]')).not.toBeNull();
    view!.unmount();
  });

  it("derives controls from the session actor and permits admins to edit readers", async () => {
    expect(ROLE_CAPABILITIES.maintainer).toEqual({ canPull: true, canPush: true, canCreateRepo: true, canManageMembers: false, canTopUp: false });
    expect(canEditMember(memberList.members[1], { canManageMembers: true })).toBe(true);
    expect(canEditMember(memberList.members[0], { canManageMembers: true })).toBe(false);
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(MemberTable, { registryId: 42, client: new MockApiClient() }));
    await act(async () => { await Promise.resolve(); });
    expect(view.container.querySelector('[data-testid="member-table"]')).not.toBeNull();
    expect(view.container.textContent).toContain("Invite member");
    expect(view.container.textContent).toContain("Change role");
    expect(view.container.querySelector('[aria-labelledby="pending-invites-heading"]')?.textContent).toContain("carol@example.com");
    expect(view.container.querySelector('[aria-labelledby="pending-invites-heading"]')?.textContent).not.toContain("manual_url");
    view.unmount();
  });

  it("renders pending list records without a token or delivery details", async () => {
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const client = { call: vi.fn(async (operation: string) => operation === "listMembers" ? memberList : operation === "listInvites" ? pendingInviteList : Promise.reject(new Error("unexpected operation"))) } as unknown as ApiClient;
    const view = render(createElement(MemberTable, { registryId: 42, client }));
    await act(async () => { await Promise.resolve(); });
    const pending = view.container.querySelector('[aria-labelledby="pending-invites-heading"]')!;
    expect(pending.textContent).toContain("carol@example.com");
    expect(pending.textContent).toContain(pendingInviteList.invites[0].expiresAt);
    expect(pending.textContent).not.toContain("Manual");
    expect(pending.textContent).not.toContain("token");
    view.unmount();
  });

  it("does not expose member controls to a reader actor", async () => {
    const reader = { ...authenticatedSession.user, id: 4, email: "bob@example.com" };
    useSessionStore.setState({ status: "authenticated", user: reader, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(MemberTable, { registryId: 42, client: new MockApiClient() }));
    await act(async () => { await Promise.resolve(); });
    expect(view.container.textContent).not.toContain("Invite member");
    expect(view.container.textContent).not.toContain("Change role");
    view.unmount();
  });

  it("retains optimistic role intent when current truth has a different role, then settles only on an exact role", async () => {
    vi.useFakeTimers();
    let polls = 0;
    const client: ApiClient = { call: vi.fn(async (operation: string) => {
      if (operation === "listMembers") {
        polls += 1;
        const role = polls < 3 ? "writer" : "reader";
        return { ...memberList, members: [memberList.members[0], { ...memberList.members[1], role, policyState: polls < 3 ? "current" : "current" }] };
      }
      if (operation === "updateMemberRole") return { ...memberList.members[1], role: "reader", policyState: "pending" };
      throw new Error("unexpected operation");
    }) } as unknown as ApiClient;
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(MemberTable, { registryId: 42, client }));
    await act(async () => { await Promise.resolve(); });
    await act(async () => { view.container.querySelector<HTMLButtonElement>('[data-testid="member-table"] tbody tr:nth-child(2) button')?.click(); await Promise.resolve(); });
    const role = view.container.querySelector<HTMLSelectElement>('[data-testid="role-dialog"] select');
    role!.value = "reader"; role!.dispatchEvent(new Event("change", { bubbles: true }));
    await act(async () => { view.container.querySelector<HTMLButtonElement>('[data-testid="role-dialog"] button[type="submit"]')?.click(); await Promise.resolve(); });
    await act(async () => { await vi.advanceTimersByTimeAsync(250); });
    expect(view.container.textContent).toContain("Policy update pending");
    await act(async () => { await vi.advanceTimersByTimeAsync(500); });
    expect(view.container.textContent).toContain("Current");
    view.unmount(); vi.useRealTimers();
  });

  it("restores the latest authoritative row and reports bounded polling exhaustion", async () => {
    vi.useFakeTimers();
    const client: ApiClient = { call: vi.fn(async (operation: string) => {
      if (operation === "listMembers") return { ...memberList, members: [memberList.members[0], { ...memberList.members[1], role: "writer", policyState: "current" }] };
      if (operation === "updateMemberRole") return { ...memberList.members[1], role: "reader", policyState: "pending" };
      throw new ApiError("transaction_failed", 502, false);
    }) } as unknown as ApiClient;
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(MemberTable, { registryId: 42, client })); await act(async () => { await Promise.resolve(); });
    await act(async () => { view.container.querySelector<HTMLButtonElement>('[data-testid="member-table"] tbody tr:nth-child(2) button')?.click(); }); const select = view.container.querySelector<HTMLSelectElement>('[data-testid="role-dialog"] select')!; select.value = "reader"; select.dispatchEvent(new Event("change", { bubbles: true })); await act(async () => { view.container.querySelector<HTMLButtonElement>('[data-testid="role-dialog"] button[type="submit"]')?.click(); await Promise.resolve(); });
    for (let attempt = 0; attempt < 10; attempt += 1) await act(async () => { await vi.advanceTimersByTimeAsync(250); await Promise.resolve(); });
    expect(view.container.textContent).toContain("restored"); expect(view.container.textContent).toContain("writer"); view.unmount(); vi.useRealTimers();
  });

  it("fences a same-member stale poll after a newer optimistic mutation", async () => {
    vi.useFakeTimers();
    const firstPoll = deferred<Awaited<ReturnType<ApiClient["call"]>>>(); let polls = 0; let patches = 0;
    const client: ApiClient = { call: vi.fn((operation: string) => {
      if (operation === "listMembers") { polls += 1; if (polls === 1) return Promise.resolve(memberList); if (polls === 2) return firstPoll.promise; return Promise.resolve({ ...memberList, members: [memberList.members[0], { ...memberList.members[1], role: "admin", policyState: "current" }] }); }
      if (operation === "updateMemberRole") { patches += 1; return Promise.resolve({ ...memberList.members[1], role: patches === 1 ? "reader" : "admin", policyState: "pending" }); }
      throw new Error("unexpected operation");
    }) } as unknown as ApiClient;
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(MemberTable, { registryId: 42, client })); await act(async () => { await Promise.resolve(); });
    const open = () => view.container.querySelector<HTMLButtonElement>('tbody tr:nth-child(2) button')!.click();
    const save = async (role: string) => { const select = view.container.querySelector<HTMLSelectElement>('[data-testid="role-dialog"] select')!; select.value = role; select.dispatchEvent(new Event("change", { bubbles: true })); await act(async () => { view.container.querySelector<HTMLButtonElement>('[data-testid="role-dialog"] button[type="submit"]')!.click(); await Promise.resolve(); }); };
    await act(async () => { open(); }); await save("reader"); await act(async () => { await vi.advanceTimersByTimeAsync(250); });
    await act(async () => { open(); }); await save("admin"); firstPoll.resolve({ ...memberList, members: [memberList.members[0], { ...memberList.members[1], role: "reader", policyState: "current" }] }); await act(async () => { await Promise.resolve(); });
    expect(view.container.textContent).toContain("admin"); expect(view.container.textContent).toContain("Policy update pending");
    await act(async () => { await vi.advanceTimersByTimeAsync(250); await Promise.resolve(); }); expect(view.container.textContent).toContain("Current");
    view.unmount(); vi.useRealTimers();
  });

  it("merges actor capability revocation while preserving another optimistic row", async () => {
    vi.useFakeTimers(); let polls = 0;
    const client: ApiClient = { call: vi.fn(async (operation: string) => {
      if (operation === "listMembers") { polls += 1; return polls === 1 ? memberList : { ...memberList, members: [{ ...memberList.members[0], capabilities: { ...memberList.members[0].capabilities, canManageMembers: false } }, { ...memberList.members[1], role: "writer", policyState: "current" }] }; }
      if (operation === "updateMemberRole") return { ...memberList.members[1], role: "reader", policyState: "pending" };
      throw new Error("unexpected operation");
    }) } as unknown as ApiClient;
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(MemberTable, { registryId: 42, client })); await act(async () => { await Promise.resolve(); });
    await act(async () => { view.container.querySelector<HTMLButtonElement>('tbody tr:nth-child(2) button')!.click(); }); const select = view.container.querySelector<HTMLSelectElement>('[data-testid="role-dialog"] select')!; select.value = "reader"; select.dispatchEvent(new Event("change", { bubbles: true })); await act(async () => { view.container.querySelector<HTMLButtonElement>('[data-testid="role-dialog"] button[type="submit"]')!.click(); await Promise.resolve(); });
    await act(async () => { await vi.advanceTimersByTimeAsync(250); await Promise.resolve(); }); expect(view.container.textContent).not.toContain("Invite member"); expect(view.container.textContent).toContain("reader"); expect(view.container.textContent).toContain("Policy update pending");
    view.unmount(); vi.useRealTimers();
  });

  it("keeps newer full-snapshot capability revocation over an older poll from another pending member", async () => {
    vi.useFakeTimers();
    const memberC = { ...memberList.members[1], id: 9, userId: 5, email: "carol@example.com", role: "writer" as const };
    const initial = { ...memberList, members: [...memberList.members, memberC] };
    const older = deferred<Awaited<ReturnType<ApiClient["call"]>>>();
    let polls = 0;
    const client: ApiClient = { call: vi.fn((operation: string) => {
      if (operation === "listMembers") {
        polls += 1;
        if (polls === 1) return Promise.resolve(initial);
        if (polls === 2) return older.promise;
        return Promise.resolve({ ...initial, members: [{ ...initial.members[0], capabilities: { ...initial.members[0].capabilities, canManageMembers: false } }, ...initial.members.slice(1)] });
      }
      if (operation === "updateMemberRole") return Promise.resolve({ ...memberList.members[1], role: "reader", policyState: "pending" });
      throw new Error("unexpected operation");
    }) } as unknown as ApiClient;
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(MemberTable, { registryId: 42, client }));
    await act(async () => { await Promise.resolve(); });
    const open = (row: number) => view.container.querySelector<HTMLButtonElement>(`tbody tr:nth-child(${row}) button`)!.click();
    const save = async (role: string) => { const select = view.container.querySelector<HTMLSelectElement>('[data-testid="role-dialog"] select')!; select.value = role; select.dispatchEvent(new Event("change", { bubbles: true })); await act(async () => { view.container.querySelector<HTMLButtonElement>('[data-testid="role-dialog"] button[type="submit"]')!.click(); await Promise.resolve(); }); };
    await act(async () => { open(2); }); await save("reader");
    await act(async () => { open(3); }); await save("reader");
    await act(async () => { await vi.advanceTimersByTimeAsync(250); await Promise.resolve(); });
    await act(async () => { older.resolve({ ...initial, members: [initial.members[0], { ...initial.members[1], role: "reader", policyState: "current" }, memberC] }); await Promise.resolve(); });
    expect(view.container.textContent).not.toContain("Invite member");
    expect(view.container.querySelectorAll("button").length).toBe(0);
    const bobRow = [...view.container.querySelectorAll("tbody tr")].find((row) => row.textContent?.includes("bob@example.com"));
    expect(bobRow?.textContent).toContain("reader");
    expect(bobRow?.textContent).toContain("Policy update pending");
    view.unmount(); vi.useRealTimers();
  });

  it("restores the latest polled authority when a delayed role PATCH fails", async () => {
    vi.useFakeTimers();
    const patchResult = deferred<Awaited<ReturnType<ApiClient["call"]>>>();
    const latest = { ...memberList, members: [memberList.members[0], { ...memberList.members[1], role: "maintainer" as const, policyState: "current" as const }] };
    let lists = 0;
    const client: ApiClient = { call: vi.fn((operation: string) => {
      if (operation === "listMembers") return Promise.resolve(++lists === 1 ? memberList : latest);
      if (operation === "updateMemberRole") return patchResult.promise;
      throw new Error("unexpected operation");
    }) } as unknown as ApiClient;
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(MemberTable, { registryId: 42, client }));
    await act(async () => { await Promise.resolve(); });
    await act(async () => { view.container.querySelector<HTMLButtonElement>('tbody tr:nth-child(2) button')!.click(); });
    const select = view.container.querySelector<HTMLSelectElement>('[data-testid="role-dialog"] select')!;
    select.value = "reader"; select.dispatchEvent(new Event("change", { bubbles: true }));
    await act(async () => { view.container.querySelector<HTMLButtonElement>('[data-testid="role-dialog"] button[type="submit"]')!.click(); await Promise.resolve(); });
    await act(async () => { await vi.advanceTimersByTimeAsync(250); await Promise.resolve(); });
    await act(async () => { patchResult.reject(new Error("failed")); await Promise.resolve(); });
    const bobRow = [...view.container.querySelectorAll("tbody tr")].find((row) => row.textContent?.includes("bob@example.com"));
    expect(bobRow?.textContent).toContain("maintainer");
    expect(bobRow?.textContent).toContain("Current");
    expect(view.container.textContent).toContain("latest server state was restored");
    view.unmount(); vi.useRealTimers();
  });

  it("fences delayed role callbacks after switching to a new session user", async () => {
    const roleResult = deferred<Awaited<ReturnType<ApiClient["call"]>>>();
    const newUserList = { ...memberList, members: memberList.members.map((member) => member.id === 8 ? { ...member, policyState: "current" as const, capabilities: { ...member.capabilities, canManageMembers: false } } : member) };
    let listCalls = 0;
    const client: ApiClient = { call: vi.fn((operation: string) => {
      if (operation === "listMembers") return Promise.resolve(++listCalls === 1 ? memberList : newUserList);
      if (operation === "updateMemberRole") return roleResult.promise;
      throw new Error("unexpected operation");
    }) } as unknown as ApiClient;
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(MemberTable, { registryId: 42, client })); await act(async () => { await Promise.resolve(); });
    await act(async () => { view.container.querySelector<HTMLButtonElement>('tbody tr:nth-child(2) button')!.click(); });
    const select = view.container.querySelector<HTMLSelectElement>('[data-testid="role-dialog"] select')!; select.value = "reader"; select.dispatchEvent(new Event("change", { bubbles: true }));
    await act(async () => { view.container.querySelector<HTMLButtonElement>('[data-testid="role-dialog"] button[type="submit"]')!.click(); await Promise.resolve(); });
    useSessionStore.setState({ status: "authenticated", user: { ...authenticatedSession.user, id: 4, email: "bob@example.com" }, csrfToken: authenticatedSession.csrfToken, endReason: null });
    await act(async () => { await Promise.resolve(); });
    roleResult.resolve({ ...memberList.members[1], role: "reader", policyState: "pending" });
    await act(async () => { await Promise.resolve(); });
    expect(view.container.querySelector('[data-testid="role-dialog"]')).toBeNull();
    expect(view.container.textContent).not.toContain("Policy update pending");
    expect(view.container.textContent).not.toContain("Invite member");
    view.unmount();
  });

  it("fences delayed invite callbacks after switching to a new session user", async () => {
    const inviteResult = deferred<Awaited<ReturnType<ApiClient["call"]>>>();
    const newUserList = { ...memberList, members: memberList.members.map((member) => member.id === 8 ? { ...member, policyState: "current" as const, capabilities: { ...member.capabilities, canManageMembers: false } } : member) };
    let listCalls = 0;
    const client: ApiClient = { call: vi.fn((operation: string) => {
      if (operation === "listMembers") return Promise.resolve(++listCalls === 1 ? memberList : newUserList);
      if (operation === "createInvite") return inviteResult.promise;
      throw new Error("unexpected operation");
    }) } as unknown as ApiClient;
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(MemberTable, { registryId: 42, client })); await act(async () => { await Promise.resolve(); });
    await act(async () => { view.container.querySelector<HTMLButtonElement>('button')!.click(); });
    const input = view.container.querySelector<HTMLInputElement>('#invite-email')!; input.value = "late@example.com"; input.dispatchEvent(new Event("input", { bubbles: true }));
    await act(async () => { view.container.querySelector<HTMLButtonElement>('[data-testid="invite-dialog"] button[type="submit"]')!.click(); await Promise.resolve(); });
    useSessionStore.setState({ status: "authenticated", user: { ...authenticatedSession.user, id: 4, email: "bob@example.com" }, csrfToken: authenticatedSession.csrfToken, endReason: null });
    await act(async () => { await Promise.resolve(); });
    inviteResult.resolve({ ...manualInvite, delivery: "sent", id: 900, email: "late@example.com" });
    await act(async () => { await Promise.resolve(); });
    expect(view.container.querySelector('[data-testid="invite-dialog"]')).toBeNull();
    expect(view.container.textContent).not.toContain("late@example.com");
    view.unmount();
  });

  it("discloses manual resend only until acknowledgement and close", async () => {
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText: vi.fn(async () => undefined) } });
    const onCreated = vi.fn(); const client: ApiClient = { call: vi.fn(async () => manualInvite) } as unknown as ApiClient;
    const view = render(createElement(InviteDialog, { registryId: 42, client, resendInviteId: 503, onClose: vi.fn(), onCreated }));
    await submitForm(query(view.container, "form"));
    expect(view.container.textContent).toContain(manualInvite.manual_url);
    expect(onCreated).toHaveBeenCalledWith({ id: manualInvite.id, email: manualInvite.email, role: manualInvite.role, createdAt: manualInvite.createdAt, expiresAt: manualInvite.expiresAt });
    await act(async () => { view.container.querySelector<HTMLButtonElement>("button")?.click(); await Promise.resolve(); });
    expect(view.container.textContent).toContain(manualInvite.manual_url);
    view.unmount(); expect(document.body.textContent).not.toContain(manualInvite.manual_url);
  });

  it("renders an explicit sign-in path for an anonymous recipient without consuming the token", async () => {
    useSessionStore.setState({ status: "anonymous", user: null, csrfToken: null, endReason: "unauthenticated" });
    const client: ApiClient = { call: vi.fn() } as unknown as ApiClient;
    const view = render(createElement(AcceptInvite, { token: "anonymous-invite-16", client }));
    expect(view.container.textContent).toContain("Sign in to accept this invitation.");
    expect(view.container.textContent).toContain("Go to sign in");
    expect(client.call).not.toHaveBeenCalled();
    view.unmount();
  });

  it("shares one accept request across the real StrictMode effect replay and settles the live subscriber", async () => {
    const wait = deferred<Awaited<ReturnType<ApiClient["call"]>>>();
    const client: ApiClient = { call: vi.fn(() => wait.promise) } as unknown as ApiClient;
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(StrictMode, null, createElement(AcceptInvite, { token: "strict-invite-token-16", client })));
    expect(client.call).toHaveBeenCalledTimes(1);
    await act(async () => { wait.resolve(inviteAcceptResult); await Promise.resolve(); });
    expect(view.container.textContent).toContain("Invitation accepted");
    view.unmount();
  });

  it("rolls back and reports a mismatched settings identity", async () => {
    const client: ApiClient = { call: vi.fn(async (operation: string) => {
      if (operation === "getRegistry") return registryDetail;
      if (operation === "getChain") return mainnetChain;
      if (operation === "listMembers") return memberList;
      if (operation === "updateRegistrySettings") return { ...registryDetail.registry, id: 43, anonymousPull: !registryDetail.registry.anonymousPull };
      throw new Error("unexpected operation");
    }) } as unknown as ApiClient;
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(RegistrySettings, { registryId: 42, client }));
    await act(async () => { await Promise.resolve(); });
    const toggle = query<HTMLInputElement>(view.container, "input[type=checkbox]");
    const previous = toggle.checked;
    await act(async () => { toggle.click(); await Promise.resolve(); });
    expect(toggle.checked).toBe(previous);
    expect(view.container.textContent).toContain("server value was restored");
    view.unmount();
  });

  it("shows copyable settings details, including an unconfigured ENS name", async () => {
    const writeText = vi.fn(async (_value: string) => undefined);
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText } });
    const withoutEns = { ...registryDetail, registry: { ...registryDetail.registry, ensName: null } };
    const client: ApiClient = { call: vi.fn(async (operation: string) => {
      if (operation === "getRegistry") return withoutEns;
      if (operation === "getChain") return mainnetChain;
      if (operation === "listMembers") return memberList;
      throw new Error("unexpected operation");
    }) } as unknown as ApiClient;
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(RegistrySettings, { registryId: 42, client }));
    await act(async () => { await Promise.resolve(); });
    const rows = [...view.container.querySelectorAll("dl")];
    expect(rows.map((row) => [row.querySelector("dt")?.textContent, row.querySelector("dd")?.textContent])).toEqual([
      ["Host", registryDetail.registry.host], ["ENS name", "Not configured"],
      ["Feed owner address", registryDetail.registry.feedOwnerAddress], ["Chain", mainnetChain.chainName],
    ]);
    for (const label of ["Host", "ENS name", "Feed owner address", "Chain"]) {
      await act(async () => { query<HTMLButtonElement>(view.container, `[aria-label="Copy ${label}"]`).click(); await Promise.resolve(); });
    }
    expect(writeText.mock.calls).toEqual([
      [registryDetail.registry.host], ["Not configured"], [registryDetail.registry.feedOwnerAddress], [mainnetChain.chainName],
    ]);
    view.unmount();
  });

  it("keeps settings available when the chain label fails to load", async () => {
    const client: ApiClient = { call: vi.fn(async (operation: string) => {
      if (operation === "getRegistry") return registryDetail;
      if (operation === "listMembers") return memberList;
      if (operation === "getChain") throw new Error("chain unavailable");
      throw new Error("unexpected operation");
    }) } as unknown as ApiClient;
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(RegistrySettings, { registryId: 42, client }));
    await act(async () => { await Promise.resolve(); });
    expect(query(view.container, '[data-testid="registry-settings"]')).toBeTruthy();
    expect(view.container.textContent).toContain("Unavailable");
    expect(query<HTMLInputElement>(view.container, "input[type=checkbox]").disabled).toBe(false);
    view.unmount();
  });

  it("persists the anonymous-pull setting and restores it after a rejected update", async () => {
    let rejectUpdate = false;
    const call = vi.fn(async (operation: string, options?: { body?: { anonymousPull: boolean } }) => {
      if (operation === "getRegistry") return registryDetail;
      if (operation === "getChain") return mainnetChain;
      if (operation === "listMembers") return memberList;
      if (operation === "updateRegistrySettings") {
        if (rejectUpdate) throw new ApiError("csrf_invalid", 403, false);
        return { ...registryDetail.registry, anonymousPull: options!.body!.anonymousPull };
      }
      throw new Error("unexpected operation");
    });
    useSessionStore.setState({ status: "authenticated", user: authenticatedSession.user, csrfToken: authenticatedSession.csrfToken, endReason: null });
    const view = render(createElement(RegistrySettings, { registryId: 42, client: { call } as unknown as ApiClient }));
    await act(async () => { await Promise.resolve(); });
    const toggle = query<HTMLInputElement>(view.container, "input[type=checkbox]");
    await act(async () => { toggle.click(); await Promise.resolve(); });
    expect(toggle.checked).toBe(false);
    expect(call).toHaveBeenCalledWith("updateRegistrySettings", { pathParams: { registryId: 42 }, body: { anonymousPull: false } });
    rejectUpdate = true;
    await act(async () => { toggle.click(); await Promise.resolve(); });
    expect(toggle.checked).toBe(false);
    expect(view.container.querySelector('[role="alert"]')?.textContent).toContain("restored");
    view.unmount();
  });
});
