import { mkdirSync } from "node:fs";
import { expect, test, type Page } from "@playwright/test";
import { body, chain, errors, installAuthenticated, members, navigate, parsed, quote, registries, stamps } from "./support/fixture-mocks";

const screenshotDir = new URL("../../docs/evidence/screenshots/", import.meta.url);
const screenshotPath = (name: string): string => {
  const path = new URL(name, screenshotDir);
  mkdirSync(new URL(".", screenshotDir), { recursive: true });
  return path.pathname;
};

function observe(page: Page): { pageErrors: string[]; consoleErrors: string[]; externalRequests: string[] } {
  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  const externalRequests: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("console", (message) => { if (message.type() === "error") consoleErrors.push(message.text()); });
  page.on("request", (request) => {
    const url = request.url();
    if (!url.startsWith("data:") && !url.startsWith("blob:") && new URL(url).origin !== "http://127.0.0.1:4318") externalRequests.push(url);
  });
  return { pageErrors, consoleErrors, externalRequests };
}

async function assertScreenshotStateHasNoSecrets(page: Page): Promise<void> {
  const forbidden = [
    "manual_url-placeholder",
    "example-invite-accept-value",
    "csrfToken-placeholder",
    "correct-horse-battery",
    "?token=",
    "&token=",
  ];
  const state = await page.evaluate(() => ({
    body: document.body.innerText,
    html: document.documentElement.innerHTML,
    url: window.location.href,
  }));
  for (const value of forbidden) {
    expect(state.body).not.toContain(value);
    expect(state.html).not.toContain(value);
    expect(state.url).not.toContain(value);
  }
}

async function capture(page: Page, name: string): Promise<void> {
  await assertScreenshotStateHasNoSecrets(page);
  await page.screenshot({ path: screenshotPath(name), fullPage: true });
}

async function assertDocumentFits(page: Page, width: number): Promise<void> {
  await expect(page.locator("html")).toHaveJSProperty("scrollWidth", width);
}

test("captures ready registries, slash repository, and wizard at three widths", async ({ page }) => {
  const diagnostics = observe(page);
  // Fixed clock with a quote expiring ~15 minutes later, so captures show a
  // realistic countdown.
  await page.clock.setFixedTime(new Date("2026-12-17T10:00:00Z"));
  await installAuthenticated(page);
  const storageQuote = Object.fromEntries(Object.entries(quote.registryQuote as Record<string, unknown>).filter(([key]) => key !== "registryId"));
  await page.route("**/api/v1/quote*", (route) => body(route, 200, parsed("StorageQuote", { ...storageQuote, expiresAt: "2026-12-17T10:15:00Z" })));
  await page.route("**/api/v1/registries", (route) => body(route, 200, parsed("RegistryList", registries.registryList)));
  await page.route("**/api/v1/registries/42", (route) => body(route, 200, parsed("RegistryDetail", registries.registryDetail)));
  // RegistryShell loads chain, members and stamps for the storage banner.
  await page.route("**/api/v1/chain", (route) => body(route, 200, parsed("Chain", chain.mainnetChain)));
  await page.route("**/api/v1/registries/42/members", (route) => body(route, 200, parsed("MemberList", members.memberList)));
  await page.route("**/api/v1/registries/42/stamps", (route) => body(route, 200, parsed("StampList", stamps.stampList)));
  await page.goto("/");
  for (const width of [1440, 1024, 768] as const) {
    await page.setViewportSize({ width, height: 900 });
    await navigate(page, "/registries");
    await expect(page.getByTestId("registry-list")).toBeVisible();
    await expect(page.getByTestId("registry-list").getByRole("link", { name: "team-docs", exact: true })).toBeVisible();
    await expect(page.getByTestId("registry-list").getByRole("cell", { name: "3", exact: true })).toBeVisible();
    await expect(page.getByTestId("registries-loading")).toHaveCount(0);
    await assertDocumentFits(page, width);
    await capture(page, `dashboard-registries-${width}.png`);

    await navigate(page, "/registries/42/repositories/org/app");
    await expect(page.getByTestId("repository-page")).toBeVisible();
    await expect(page.getByRole("row", { name: /latest/ })).toBeVisible();
    await expect(page.getByRole("complementary", { name: "Use this repository" })).toContainText("docker pull docs.example.com/org/app:latest");
    await expect(page.getByTestId("repository-page")).toContainText("Last push: 17 Dec 2026, 11:00 UTC");
    await expect(page.getByTestId("tags-loading")).toHaveCount(0);
    await assertDocumentFits(page, width);
    await capture(page, `dashboard-repository-${width}.png`);

    await navigate(page, "/registries/new");
    await expect(page.getByTestId("wizard-name-input")).toBeVisible();
    await page.getByTestId("wizard-name-input").fill("team-docs");
    await page.getByTestId("wizard-name-submit").click();
    await expect(page.getByTestId("wizard-storage-step")).toBeVisible();
    await expect(page.getByTestId("wizard-quote")).toBeVisible();
    await expect(page.getByTestId("wizard-storage-continue")).toBeEnabled();
    await assertDocumentFits(page, width);
    await capture(page, `dashboard-wizard-${width}.png`);
  }
  await page.setViewportSize({ width: 320, height: 720 });
  await assertDocumentFits(page, 320);
  await navigate(page, "/registries/42/repositories/org/app");
  await expect(page.getByRole("row", { name: /latest/ })).toBeVisible();
  await assertDocumentFits(page, 320);
  await navigate(page, "/registries");
  await expect(page.getByTestId("registry-list")).toBeVisible();
  await assertDocumentFits(page, 320);
  expect(diagnostics.pageErrors).toEqual([]);
  expect(diagnostics.consoleErrors).toEqual([]);
  expect(diagnostics.externalRequests).toEqual([]);
});

async function listState(page: Page, value: unknown, status = 200): Promise<void> {
  await installAuthenticated(page);
  await page.route("**/api/v1/registries", (route) => body(route, status, status === 200 ? parsed("RegistryList", value) : parsed("ErrorEnvelope", value)));
  await page.goto("/");
  await navigate(page, "/registries");
}

async function installWallet(page: Page, chainId = "0x1"): Promise<void> {
  await page.addInitScript((selectedChain) => {
    const listeners = new Map<string, Set<(...args: unknown[]) => void>>();
    const ethereum = {
      request: async ({ method }: { method: string }) => {
        if (method === "eth_requestAccounts" || method === "eth_accounts") return ["0x1234567890abcdef1234567890abcdef12345678"];
        if (method === "eth_chainId") return selectedChain;
        if (method === "eth_sendTransaction") return `0x${"1".repeat(64)}`;
        if (method === "eth_getTransactionReceipt") return { status: "0x1", blockNumber: "0x1" };
        throw new Error(`unsupported wallet method: ${method}`);
      },
      on: (event: string, listener: (...args: unknown[]) => void) => { const set = listeners.get(event) ?? new Set(); set.add(listener); listeners.set(event, set); },
      removeListener: (event: string, listener: (...args: unknown[]) => void) => { listeners.get(event)?.delete(listener); },
    };
    Object.defineProperty(window, "ethereum", { configurable: true, value: ethereum });
  }, chainId);
}

async function wizardState(page: Page, detail: Record<string, unknown>, walletChain = "0x1", storageQuoteExpiresAt?: string): Promise<void> {
  await installAuthenticated(page);
  await installWallet(page, walletChain);
  if (storageQuoteExpiresAt) {
    // Overrides the default pre-create quote installed by installAuthenticated.
    const storageQuote = Object.fromEntries(Object.entries(quote.registryQuote as Record<string, unknown>).filter(([key]) => key !== "registryId"));
    await page.route("**/api/v1/quote*", (route) => body(route, 200, parsed("StorageQuote", { ...storageQuote, expiresAt: storageQuoteExpiresAt })));
  }
  await page.route("**/api/v1/chain", (route) => body(route, 200, parsed("Chain", chain.mainnetChain)));
  await page.route("**/api/v1/registries", (route) => route.request().method() === "GET"
    ? body(route, 200, parsed("RegistryList", { registries: [] }))
    : body(route, 201, parsed("RegistryDetail", detail)));
  await page.goto("/");
  await navigate(page, "/registries/new");
  await expect(page.getByTestId("wizard-name-input")).toBeVisible();
  await page.getByTestId("wizard-name-input").fill("example");
  await page.getByTestId("wizard-name-submit").click();
  await expect(page.getByTestId("wizard-storage-step")).toBeVisible();
}

test("captures stable mocked registry states", async ({ page }) => {
  const diagnostics = observe(page);
  let expected503Responses = 0;
  let expected503Diagnostics = 0;
  page.on("response", (response) => {
    if (new URL(response.url()).pathname === "/api/v1/registries" && response.status() === 503) expected503Responses += 1;
  });
  page.on("console", (message) => {
    if (message.type() === "error" && message.text() === "Failed to load resource: the server responded with a status of 503 (Service Unavailable)") expected503Diagnostics += 1;
  });
  await listState(page, registries.registryList);
  await expect(page.getByTestId("registry-list")).toBeVisible();
  await capture(page, "phase5-registries-success.png");

  await listState(page, { registries: [] });
  await expect(page.getByTestId("registries-empty")).toBeVisible();
  await capture(page, "phase5-registries-empty.png");

  let release!: () => void;
  const held = new Promise<void>((resolve) => { release = resolve; });
  await installAuthenticated(page);
  await page.route("**/api/v1/registries", async (route) => { await held; return body(route, 200, parsed("RegistryList", registries.registryList)); });
  await page.goto("/");
  await navigate(page, "/registries");
  await expect(page.getByTestId("registries-loading")).toBeVisible();
  await capture(page, "phase5-registry-loading.png");
  release();

  await listState(page, errors.chainUnavailable, 503);
  await expect(page.getByTestId("registries-error")).toBeVisible();
  await capture(page, "phase5-retry-error.png");
  expect(expected503Responses).toBe(1);
  expect(expected503Diagnostics).toBe(1);
  expect(diagnostics.pageErrors).toEqual([]);
  expect(diagnostics.consoleErrors.filter((message) => message !== "Failed to load resource: the server responded with a status of 503 (Service Unavailable)")).toEqual([]);
  expect(diagnostics.externalRequests).toEqual([]);
});

test("captures validated wrong-network and expired-quote states", async ({ page }) => {
  const diagnostics = observe(page);
  const detail = {
    ...(registries.registryDetail as Record<string, unknown>),
    quote: { ...(quote.registryQuote as Record<string, unknown>), expiresAt: "2099-01-01T00:00:00Z" },
  };
  await wizardState(page, detail, "0x2");
  await page.getByTestId("wizard-storage-continue").click();
  await page.getByTestId("wizard-wallet-connect").click();
  await expect(page.getByTestId("wizard-wrong-network")).toBeVisible();
  await capture(page, "phase5-wrong-network.png");

  await wizardState(page, detail, "0x1", "2000-01-01T00:00:00Z");
  await expect(page.getByTestId("wizard-quote-countdown")).toContainText("Quote expired");
  await expect(page.getByTestId("wizard-storage-continue")).toBeDisabled();
  await capture(page, "phase5-quote-expired.png");
  expect(diagnostics.pageErrors).toEqual([]);
  expect(diagnostics.consoleErrors).toEqual([]);
  expect(diagnostics.externalRequests).toEqual([]);
});

test("captures members dialog and mobile geometry from asserted states", async ({ page }) => {
  const diagnostics = observe(page);
  await installAuthenticated(page);
  await page.route("**/api/v1/registries/42", (route) => body(route, 200, parsed("RegistryDetail", registries.registryDetail)));
  await page.route("**/api/v1/chain", (route) => body(route, 200, parsed("Chain", chain.mainnetChain)));
  await page.route("**/api/v1/registries/42/members", (route) => body(route, 200, parsed("MemberList", members.memberList)));
  await page.route("**/api/v1/registries/42/stamps", (route) => body(route, 200, parsed("StampList", stamps.stampList)));
  await page.route("**/api/v1/registries/42/invites", (route) => body(route, 200, parsed("PendingInviteList", members.pendingInviteList)));
  await page.goto("/");
  await navigate(page, "/registries/42/members");
  await expect(page.getByRole("region", { name: "Pending invites" }).getByRole("row", { name: /carol@example.com/ })).toBeVisible();
  await page.getByRole("button", { name: "Invite member" }).click();
  await expect(page.getByRole("dialog")).toBeVisible();
  await capture(page, "phase5-members-dialog.png");
  await page.keyboard.press("Escape");
  await page.setViewportSize({ width: 320, height: 720 });
  await page.route("**/api/v1/registries", (route) => body(route, 200, parsed("RegistryList", registries.registryList)));
  await navigate(page, "/registries");
  await expect(page.getByTestId("registry-list")).toBeVisible();
  await assertDocumentFits(page, 320);
  await capture(page, "phase5-mobile-320.png");
  expect(diagnostics.pageErrors).toEqual([]);
  expect(diagnostics.consoleErrors).toEqual([]);
  expect(diagnostics.externalRequests).toEqual([]);
});
