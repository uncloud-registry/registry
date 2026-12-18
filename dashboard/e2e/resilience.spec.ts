import { expect, test, type Page } from "@playwright/test";
import { body, chain, installAuthenticated, members, navigate, parsed, quote, registries, repositories, session, stamps } from "./support/fixture-mocks";

async function installWallet(page: Page): Promise<void> {
  await page.addInitScript(() => {
    let account = "0x1234567890abcdef1234567890abcdef12345678";
    let nonce = 0;
    const listeners = new Map<string, Set<(...args: unknown[]) => void>>();
    const ethereum = {
      request: async ({ method, params }: { method: string; params?: unknown }) => {
        if (method === "eth_requestAccounts" || method === "eth_accounts") return [account];
        if (method === "eth_chainId") return "0x1";
        if (method === "eth_sendTransaction") {
          (window as unknown as Window & { walletSentFrom?: string[] }).walletSentFrom ??= [];
          (window as unknown as Window & { walletSentFrom: string[] }).walletSentFrom.push((params as Array<{ from?: string }> | undefined)?.[0]?.from ?? "");
          return `0x${(++nonce).toString(16).padStart(64, "0")}`;
        }
        if (method === "eth_getTransactionReceipt") return { status: "0x1", blockNumber: "0x1" };
        throw new Error(`unsupported wallet method: ${method}`);
      },
      on: (event: string, listener: (...args: unknown[]) => void) => { const set = listeners.get(event) ?? new Set(); set.add(listener); listeners.set(event, set); },
      removeListener: (event: string, listener: (...args: unknown[]) => void) => { listeners.get(event)?.delete(listener); },
    };
    Object.defineProperty(window, "ethereum", { configurable: true, value: ethereum });
    (window as unknown as Window & { changeWalletAccount: (value: string) => void }).changeWalletAccount = (value) => {
      account = value;
      for (const listener of listeners.get("accountsChanged") ?? []) listener([account]);
    };
  });
}

test("slow registry requests are cancelled by the application without browser errors", async ({ page }) => {
  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("console", (message) => { if (message.type() === "error") consoleErrors.push(message.text()); });
  await installAuthenticated(page);
  let first = true;
  let releaseFirst!: () => void;
  const firstResponse = new Promise<void>((resolve) => { releaseFirst = resolve; });
  await page.route("**/api/v1/registries", async (route) => {
    if (first) {
      first = false;
      await firstResponse;
    }
    return body(route, 200, parsed("RegistryList", registries.registryList));
  });
  await page.goto("/");
  // Navigate only after the client has bootstrapped and listens for popstate.
  await expect(page.getByTestId("session-user")).toBeVisible();
  await navigate(page, "/registries");
  await expect(page.getByTestId("registries-loading")).toBeVisible();
  await navigate(page, "/");
  await expect(page.getByTestId("session-user")).toBeVisible();
  releaseFirst();
  await expect(page.getByTestId("route-registries")).toHaveCount(0);
  await navigate(page, "/registries");
  await expect(page.getByTestId("registry-list")).toBeVisible();
  expect(consoleErrors).toEqual([]);
  expect(pageErrors).toEqual([]);
});

test("session expiry mid-flow returns to login without exposing response data", async ({ page }) => {
  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  let expectedUnauthorizedDiagnostics = 0;
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("console", (message) => {
    if (message.type() !== "error") return;
    if (message.text() === "Failed to load resource: the server responded with a status of 401 (Unauthorized)") expectedUnauthorizedDiagnostics += 1;
    else consoleErrors.push(message.text());
  });
  let sessionCalls = 0;
  await page.route("**/api/v1/session", (route) => { sessionCalls += 1; return body(route, sessionCalls === 1 ? 200 : 401, sessionCalls === 1 ? parsed("Session", session.authenticatedSession) : { error: { code: "unauthenticated", retryable: false, message: "expired" } }); });
  await page.route("**/api/v1/registries", (route) => body(route, 200, parsed("RegistryList", registries.registryList)));
  await page.route("**/api/v1/registries/*/repos", (route) => body(route, 200, parsed("RepositoryList", repositories.repositoryList)));
  await page.goto("/");
  await navigate(page, "/registries");
  await expect(page.getByTestId("session-user")).toBeVisible();
  await page.reload();
  await expect(page.getByTestId("route-login")).toBeVisible();
  expect(expectedUnauthorizedDiagnostics).toBe(1);
  expect(consoleErrors).toEqual([]);
  expect(pageErrors).toEqual([]);
});

test("same-turn duplicate role mutation produces exactly one request", async ({ page }) => {
  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("console", (message) => { if (message.type() === "error") consoleErrors.push(message.text()); });
  await installAuthenticated(page);
  await page.route("**/api/v1/registries/42", (route) => body(route, 200, parsed("RegistryDetail", registries.registryDetail)));
  await page.route("**/api/v1/chain", (route) => body(route, 200, parsed("Chain", chain.mainnetChain)));
  await page.route("**/api/v1/registries/42/members", (route) => body(route, 200, parsed("MemberList", members.memberList)));
  await page.route("**/api/v1/registries/42/stamps", (route) => body(route, 200, parsed("StampList", stamps.stampList)));
  let mutationCount = 0;
  await page.route("**/api/v1/registries/42/members/8", async (route) => {
    mutationCount += 1;
    return body(route, 200, parsed("Member", { ...(members.writerMember as Record<string, unknown>), role: "reader", policyState: "pending" }));
  });
  await page.goto("/");
  await navigate(page, "/registries/42/members");
  await page.getByRole("button", { name: "Change role" }).click();
  const dialog = page.getByRole("dialog");
  await dialog.locator("select").selectOption("reader");
  const save = dialog.getByRole("button", { name: "Save role" });
  await save.evaluate((element) => { const button = element as HTMLButtonElement; button.click(); button.click(); });
  await expect(dialog).toBeHidden();
  expect(mutationCount).toBe(1);
  expect(pageErrors).toEqual([]);
  expect(consoleErrors).toEqual([]);
});

test("an older same-target poll cannot overwrite a newer same-document mutation", async ({ page }) => {
  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("console", (message) => { if (message.type() === "error") consoleErrors.push(message.text()); });
  await installAuthenticated(page);
  await page.route("**/api/v1/registries/42", (route) => body(route, 200, parsed("RegistryDetail", registries.registryDetail)));
  await page.route("**/api/v1/chain", (route) => body(route, 200, parsed("Chain", chain.mainnetChain)));
  await page.route("**/api/v1/registries/42/stamps", (route) => body(route, 200, parsed("StampList", stamps.stampList)));
  let listCalls = 0;
  let releaseOldPoll!: () => void;
  const oldPollHeld = new Promise<void>((resolve) => { releaseOldPoll = resolve; });
  let patchCalls = 0;
  let oldPollReleased = false;
  await page.route("**/api/v1/registries/42/members", async (route) => {
    listCalls += 1;
    if (listCalls <= 2) return body(route, 200, parsed("MemberList", members.memberList));
    if (listCalls === 3) {
      await oldPollHeld;
      oldPollReleased = true;
      return body(route, 200, parsed("MemberList", { ...(members.memberList as Record<string, unknown>), members: [{ ...(members.writerMember as Record<string, unknown>), role: "reader", policyState: "current" }] }));
    }
    return body(route, 200, parsed("MemberList", { ...(members.memberList as Record<string, unknown>), members: [{ ...(members.writerMember as Record<string, unknown>), role: "maintainer", policyState: "current" }] }));
  });
  await page.route("**/api/v1/registries/42/members/8", async (route) => {
    expect(route.request().method()).toBe("PATCH");
    patchCalls += 1;
    const request = route.request().postDataJSON() as { role: string };
    expect(request.role).toBe(patchCalls === 1 ? "reader" : "maintainer");
    return body(route, 200, parsed("Member", { ...(members.writerMember as Record<string, unknown>), role: request.role, policyState: "pending" }));
  });
  await page.goto("/");
  await navigate(page, "/registries/42/members");
  await page.getByRole("button", { name: "Change role" }).click();
  await page.getByRole("dialog").locator("select").selectOption("reader");
  await page.getByRole("dialog").getByRole("button", { name: "Save role" }).click();
  await expect(page.getByText("Policy update pending")).toBeVisible();
  await expect.poll(() => listCalls).toBeGreaterThanOrEqual(3);
  await page.getByRole("button", { name: "Change role" }).click();
  await page.getByRole("dialog").locator("select").selectOption("maintainer");
  await page.getByRole("dialog").getByRole("button", { name: "Save role" }).click();
  await expect.poll(() => patchCalls).toBe(2);
  await expect.poll(() => listCalls).toBeGreaterThanOrEqual(4);
  await expect(page.getByRole("row", { name: /bob@example.com/ })).toContainText("maintainer");
  releaseOldPoll();
  await expect.poll(() => oldPollReleased).toBe(true);
  const bob = page.getByRole("row", { name: /bob@example.com/ });
  await expect(bob).toContainText("maintainer");
  await expect(bob).toContainText("Current");
  await expect(bob.getByText("reader", { exact: true })).toHaveCount(0);
  expect(listCalls).toBe(4);
  expect(patchCalls).toBe(2);
  expect(pageErrors).toEqual([]);
  expect(consoleErrors).toEqual([]);
});

test("wallet account changes become the active sender during the funding flow", async ({ page }) => {
  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("console", (message) => { if (message.type() === "error") consoleErrors.push(message.text()); });
  await installWallet(page);
  await installAuthenticated(page);
  await page.route("**/api/v1/chain", (route) => body(route, 200, parsed("Chain", chain.mainnetChain)));
  const creationDetail = parsed("RegistryDetail", {
    ...(registries.registryDetail as Record<string, unknown>),
    quote: {
      ...(quote.registryQuote as Record<string, unknown>),
      expiresAt: "2099-01-01T00:00:00Z",
    },
  });
  await page.route("**/api/v1/registries", (route) => route.request().method() === "GET" ? body(route, 200, parsed("RegistryList", { registries: [] })) : body(route, 201, creationDetail));
  await page.route("**/api/v1/registries/42", (route) => body(route, 200, parsed("RegistryDetail", registries.registryDetail)));
  await page.route("**/api/v1/registries/42/quote", (route) => body(route, 200, parsed("RegistryQuote", quote.registryQuote)));
  await page.route("**/api/v1/registries/42/members", (route) => body(route, 200, parsed("MemberList", members.memberList)));
  await page.route("**/api/v1/registries/42/stamps", (route) => body(route, 200, parsed("StampList", { registryId: 42, stamps: [] })));
  await page.route("**/api/v1/registries/42/repos", (route) => body(route, 200, parsed("RepositoryList", { registryId: 42, repositories: [] })));
  await page.route("**/api/v1/registries/42/stamps/*/topup-quote**", (route) => body(route, 200, parsed("TopUpQuote", quote.topUpQuote)));
  await page.route("**/api/v1/registries/42/stamps/*/topup", (route) => body(route, 202, parsed("Operation", stamps.topUpOperation)));
  await page.goto("/");
  await navigate(page, "/registries/new");
  await expect(page.getByTestId("wizard-name-input")).toBeVisible();
  await page.getByTestId("wizard-name-input").fill("example");
  await page.getByTestId("wizard-name-submit").click();
  await page.getByTestId("wizard-storage-continue").click();
  await page.getByTestId("wizard-wallet-connect").click();
  await expect(page.getByTestId("wizard-connected")).toBeVisible();
  await page.evaluate(() => (window as unknown as Window & { changeWalletAccount: (value: string) => void }).changeWalletAccount("0xabcdefabcdefabcdefabcdefabcdefabcdefabcd"));
  await expect(page.getByTestId("wizard-connected")).toBeVisible();
  await page.getByTestId("wizard-fund-send").click();
  await expect(page.getByTestId("repository-table")).toBeVisible();
  const sentFrom = await page.evaluate(() => (window as unknown as Window & { walletSentFrom?: string[] }).walletSentFrom ?? []);
  expect(sentFrom).toContain("0xabcdefabcdefabcdefabcdefabcdefabcdefabcd");
  expect(pageErrors).toEqual([]);
  expect(consoleErrors).toEqual([]);
});
