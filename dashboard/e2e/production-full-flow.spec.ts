import { expect, test, type BrowserContext, type Page } from "@playwright/test";

const owner = "production-owner@example.test";
const invitee = "invitee@example.test";
const password = "correct-horse-battery";

const LOOPBACK_HOSTNAMES = new Set(["127.0.0.1", "localhost", "::1", "[::1]"]);

function isLoopbackURL(rawURL: string): boolean {
  return LOOPBACK_HOSTNAMES.has(new URL(rawURL).hostname);
}

async function installLocalOnlyGuard(context: BrowserContext, diagnostics: {
  readonly consoleErrors: string[];
  readonly expectedTransportDiagnostics: string[];
  readonly pageErrors: string[];
  readonly unexpectedRequests: string[];
  readonly acceptanceTokens: string[];
  readonly onUnauthenticatedSession: () => void;
}): Promise<void> {
  await context.route("**/*", async (route) => {
    if (!isLoopbackURL(route.request().url())) await route.abort("blockedbyclient");
    else await route.continue();
  });
  const attachDiagnostics = (page: Page): void => {
    page.on("console", (message) => {
      if (message.type() !== "error") return;
      if (message.text() === "Failed to load resource: the server responded with a status of 401 (Unauthorized)") diagnostics.expectedTransportDiagnostics.push(message.text());
      else diagnostics.consoleErrors.push(message.text());
    });
    page.on("response", (response) => {
      const url = new URL(response.url());
      if (response.status() === 401 && url.hostname && url.pathname === "/api/v1/session") diagnostics.onUnauthenticatedSession();
    });
    page.on("pageerror", (error) => diagnostics.pageErrors.push(error.message));
    page.on("request", (request) => {
      const url = new URL(request.url());
      if (!LOOPBACK_HOSTNAMES.has(url.hostname)) diagnostics.unexpectedRequests.push(request.url());
      if (url.pathname === "/api/v1/invites/accept" && request.method() === "POST") {
        const body = request.postDataJSON() as { token?: unknown } | null;
        if (typeof body?.token === "string") diagnostics.acceptanceTokens.push(body.token);
      }
    });
  };
  for (const page of context.pages()) attachDiagnostics(page);
  context.on("page", attachDiagnostics);
}

async function installWallet(page: Page): Promise<void> {
  const bridge = process.env.PRODUCTION_TEST_BRIDGE_URL;
  if (!bridge) throw new Error("PRODUCTION_TEST_BRIDGE_URL is required");
  await page.exposeFunction("__productionWalletTransfer", async (tx: { to: string; value: string; data: string | null }) => {
    const response = await fetch(bridge + "/wallet/transaction", {
      method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(tx),
    });
    if (!response.ok) throw new Error(`wallet bridge returned ${response.status}`);
  });
  await page.addInitScript(() => {
    let nonce = 0;
    const transactions = JSON.parse(sessionStorage.getItem("production-wallet-transactions") ?? "[]") as Array<{ to: string; value: string; data?: string }>;
    const listeners = new Map<string, Set<(...args: unknown[]) => void>>();
    const ethereum = {
      request: async ({ method, params }: { method: string; params?: unknown[] }) => {
        if (method === "eth_requestAccounts" || method === "eth_accounts") return ["0x1234567890abcdef1234567890abcdef12345678"];
        if (method === "eth_chainId") return "0x539";
        if (method === "eth_sendTransaction") {
          const tx = (params?.[0] ?? {}) as { to?: string; value?: string; data?: string };
          transactions.push({ to: tx.to ?? "", value: tx.value ?? "0x0", data: tx.data });
          sessionStorage.setItem("production-wallet-transactions", JSON.stringify(transactions));
          await (window as unknown as { __productionWalletTransfer: (tx: { to: string; value: string; data: string | null }) => Promise<void> }).__productionWalletTransfer({
            to: tx.to ?? "", value: tx.value ?? "0x0", data: tx.data ?? null,
          });
          return `0x${(++nonce).toString(16).padStart(64, "0")}`;
        }
        if (method === "eth_getTransactionReceipt") return { status: "0x1", blockNumber: "0x1" };
        throw new Error(`unexpected wallet method: ${method}`);
      },
      on: (event: string, listener: (...args: unknown[]) => void) => { const set = listeners.get(event) ?? new Set(); set.add(listener); listeners.set(event, set); },
      removeListener: (event: string, listener: (...args: unknown[]) => void) => { listeners.get(event)?.delete(listener); },
    };
    Object.defineProperty(window, "ethereum", { configurable: true, value: ethereum });
    Object.defineProperty(window, "__productionWalletTransactions", { configurable: true, get: () => transactions });
  });
}

async function authenticate(page: Page, path: "/register" | "/login", email: string): Promise<void> {
  await page.goto(path);
  await page.getByLabel("Email").fill(email);
  await page.getByLabel("Password").fill(password);
  await page.getByTestId("auth-submit").click();
  await expect(page.getByTestId("session-user")).toHaveText(email);
}

test("production-shaped real-local journey uses the assembled Go control plane", async ({ page }) => {
  test.skip(!process.env.PRODUCTION_TEST_BRIDGE_URL, "run through the Go-owned production harness");
  test.setTimeout(10 * 60_000);
  const consoleErrors: string[] = [];
  const expectedTransportDiagnostics: string[] = [];
  let unauthenticatedSessionResponses = 0;
  const pageErrors: string[] = [];
  const unexpectedRequests: string[] = [];
  const acceptanceTokens: string[] = [];
  await installLocalOnlyGuard(page.context(), {
    consoleErrors,
    expectedTransportDiagnostics,
    pageErrors,
    unexpectedRequests,
    acceptanceTokens,
    onUnauthenticatedSession: () => { unauthenticatedSessionResponses += 1; },
  });
  await installWallet(page);

  await authenticate(page, "/register", owner);
  await page.getByTestId("session-logout").click();
  await expect(page.getByTestId("route-login")).toBeVisible();
  await authenticate(page, "/login", owner);

  await page.goto("/registries/new");
  await expect(page.getByTestId("wizard-name-step")).toBeVisible();
  await page.getByTestId("wizard-name-input").fill("production-journey");
  await page.getByTestId("wizard-name-submit").click();
  await expect(page.getByTestId("wizard-storage-step")).toBeVisible();
  await expect(page.getByTestId("wizard-quote")).toBeVisible();
  await expect(page.getByTestId("wizard-storage-continue")).toBeEnabled();
  // Native funding must equal the server's authoritative quote, not a pinned
  // number: gas budgets and fee-cap rules change the amount.
  const createdResponse = page.waitForResponse((response) => new URL(response.url()).pathname === "/api/v1/registries" && response.request().method() === "POST");
  await page.getByTestId("wizard-storage-continue").click();
  const createdNative = BigInt(((await (await createdResponse).json()) as { quote: { nativeGasCost: string } }).quote.nativeGasCost);
  await expect(page.getByTestId("wizard-fund-step")).toBeVisible();
  await page.getByTestId("wizard-wallet-connect").click();
  await page.getByTestId("wizard-fund-send").click();
  await expect(page.getByTestId("wizard-buy-step")).toBeVisible();
  await expect(page.getByTestId("repository-table")).toBeVisible({ timeout: 5 * 60_000 });

  const registryPath = new URL(page.url()).pathname.match(/^(\/registries\/\d+)/)?.[1] ?? "/registries/1";
  await page.goto("/registries");
  await expect(page.getByTestId("registry-list").getByRole("link", { name: "production-journey", exact: true })).toBeVisible();
  await page.goto(`${registryPath}/storage`);
  const topUpQuoteResponse = page.waitForResponse((response) => /\/stamps\/[0-9a-f]+\/topup-quote/.test(new URL(response.url()).pathname));
  await page.getByTestId("storage-banner-top-up").click();
  const topUpNative = BigInt(((await (await topUpQuoteResponse).json()) as { nativeGasCost: string }).nativeGasCost);
  await page.getByTestId("top-up-wallet-connect").click();
  await page.getByRole("button", { name: "Fund and top up", exact: true }).click();
  await expect(page.getByTestId("top-up-success")).toBeVisible({ timeout: 30_000 });
  await page.goto(`${registryPath}/repositories`);

  await page.getByTestId("repository-create").click();
  await page.getByLabel("Name").fill("app");
  await page.getByRole("button", { name: "Create repository" }).click();
  await expect(page.getByRole("cell", { name: "app" })).toBeVisible();
  await page.goto(`${registryPath}/repositories/app`);
  await expect(page.getByTestId("repository-page")).toBeVisible();
  await expect(page.getByTestId("tags-empty")).toBeVisible();
  await expect(page.getByRole("complementary", { name: "Use this repository" })).toContainText("docker push");
  await page.goto(`${registryPath}/settings`);
  const anonymousPull = page.getByRole("checkbox", { name: "Allow anonymous pulls" });
  await expect(anonymousPull).toBeVisible();
  await anonymousPull.check();
  await expect(anonymousPull).toBeChecked();
  await page.goto(`${registryPath}/members`);
  await page.getByRole("button", { name: "Invite member" }).click();
  await page.getByLabel("Email").fill(invitee);
  await page.getByLabel("Role", { exact: true }).selectOption("writer");
  const inviteResponsePromise = page.waitForResponse((response) => /\/api\/v1\/registries\/\d+\/invites$/.test(new URL(response.url()).pathname) && response.request().method() === "POST");
  await page.getByRole("button", { name: "Send invite" }).click();
  await expect(page.getByRole("region", { name: "Pending invites" }).getByRole("row", { name: /invitee@example.test/ })).toBeVisible();
  await inviteResponsePromise;
  const bridge = process.env.PRODUCTION_TEST_BRIDGE_URL;
  if (!bridge) throw new Error("PRODUCTION_TEST_BRIDGE_URL is required");
  const mail = await page.request.get(`${bridge}/mailer/invite`);
  expect(mail.ok()).toBeTruthy();
  const invite = await mail.json() as { accept_url: string };
  const inviteURL = new URL(invite.accept_url);

  const browser = page.context().browser();
  if (!browser) throw new Error("browser is unavailable");
  const inviteeContext = await browser.newContext({ baseURL: process.env.PRODUCTION_E2E_BASE_URL, ignoreHTTPSErrors: true });
  if (!inviteeContext) throw new Error("could not create invitee browser context");
  await installLocalOnlyGuard(inviteeContext, {
    consoleErrors,
    expectedTransportDiagnostics,
    pageErrors,
    unexpectedRequests,
    acceptanceTokens,
    onUnauthenticatedSession: () => { unauthenticatedSessionResponses += 1; },
  });
  const inviteePage = await inviteeContext.newPage();
  await authenticate(inviteePage, "/register", invitee);
  const inviteToken = inviteURL.searchParams.get("token");
  expect(inviteToken).toBeTruthy();
  await inviteePage.goto(`/accept?token=${encodeURIComponent(inviteToken ?? "")}`, { waitUntil: "commit" });
  await expect.poll(() => new URL(inviteePage.url()).search).toBe("");
  await expect(inviteePage.getByText("Invitation accepted")).toBeVisible();
  expect(acceptanceTokens).toEqual([inviteToken]);
  await inviteeContext.close();

  await page.goto(`${registryPath}/members`);
  // The server refuses role changes while the new member's policy is being
  // published, and this page does not poll; reload until it has settled.
  await expect(async () => {
    await page.reload();
    await expect(page.getByRole("row", { name: /invitee@example.test/ })).toContainText("Current", { timeout: 2_000 });
  }).toPass({ timeout: 30_000 });
  await page.getByRole("row", { name: /invitee@example.test/ }).getByRole("button", { name: "Change role for invitee@example.test", exact: true }).click();
  await page.getByTestId("role-dialog").locator("select").selectOption("reader");
  await page.getByRole("button", { name: "Save role" }).click();
  const inviteeRow = page.getByRole("row", { name: /invitee@example.test/ });
  await expect(inviteeRow).toContainText("reader");
  await expect(inviteeRow).toContainText("Current", { timeout: 30_000 });
  await page.getByTestId("session-logout").click();
  await expect(page.getByTestId("route-login")).toBeVisible();
  await authenticate(page, "/login", owner);
  await page.goto(`${registryPath}/members`);
  await expect(page.getByRole("row", { name: /invitee@example.test/ })).toContainText("reader");
  await expect(page.getByRole("row", { name: /invitee@example.test/ })).toContainText("Current");

  const transactions = await page.evaluate(() => (window as unknown as { __productionWalletTransactions: Array<{ to: string; value: string; data?: string }> }).__productionWalletTransactions);
  expect(transactions).toHaveLength(4);
  expect(transactions[0]?.to.toLowerCase()).toBe("0x00000000000000000000000000000000000000b1");
  expect(transactions[0]?.value).toBe("0x0");
  expect(transactions[0]?.data).toMatch(/^0xa9059cbb[0-9a-f]{128}$/i);
  expect(BigInt(`0x${transactions[0]?.data?.slice(-64)}`)).toBe(5_435_817_984_000n);
  const fundingAddress = `0x${transactions[0]?.data?.slice(34, 74)}`.toLowerCase();
  expect(transactions[1]?.to.toLowerCase()).toBe(fundingAddress);
  expect(BigInt(transactions[1]?.value ?? "0x0")).toBe(createdNative);
  expect(transactions[1]?.data).toBeUndefined();
  expect(transactions[2]?.to.toLowerCase()).toBe("0x00000000000000000000000000000000000000b1");
  expect(transactions[2]?.value).toBe("0x0");
  expect(transactions[2]?.data).toMatch(/^0xa9059cbb[0-9a-f]{128}$/i);
  expect(BigInt(`0x${transactions[2]?.data?.slice(-64)}`)).toBe(2_592_000n);
  expect(transactions[3]?.to.toLowerCase()).toBe(fundingAddress);
  expect(BigInt(transactions[3]?.value ?? "0x0")).toBe(topUpNative);
  expect(transactions[3]?.data).toBeUndefined();
  expect(unauthenticatedSessionResponses).toBe(4);
  expect(expectedTransportDiagnostics).toHaveLength(unauthenticatedSessionResponses);
  expect(consoleErrors).toEqual([]);
  expect(pageErrors).toEqual([]);
  expect(unexpectedRequests).toEqual([]);
});
