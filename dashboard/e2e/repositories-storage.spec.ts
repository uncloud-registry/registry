import { expect, test, type Page, type Route } from "@playwright/test";
import { formatTimestamp } from "../lib/dates";
import { authenticatedSession, errorFixtures, mainnetChain, managementRepository, memberList, registryDetail, repositoryList, retryResult, stampList, tagPage, topUpOperation, topUpQuote } from "../lib/api/fixtures";
import type { StampList, TopUpQuote } from "../lib/api/types";

const registryId = registryDetail.registry.id;
const managementBatchId = stampList.stamps.find((stamp) => stamp.management)?.batchId ?? "";
const dedicatedBatchId = stampList.stamps.find((stamp) => !stamp.management)?.batchId ?? "";
function json(route: Route, status: number, body: unknown): Promise<void> { return route.fulfill({ status, contentType: "application/json", body: JSON.stringify(body) }); }
function futureIso(days: number): string { return new Date(Date.now() + days * 86_400_000).toISOString(); }

async function installWallet(page: Page): Promise<void> {
  await page.addInitScript(() => {
    const listeners = new Map<string, Set<(...args: unknown[]) => void>>(); let hashNumber = 0;
    const wallet = {
      request: async ({ method }: { method: string }) => {
        if (method === "eth_requestAccounts" || method === "eth_accounts") return ["0x1234567890abcdef1234567890abcdef12345678"];
        if (method === "eth_chainId") return "0x1";
        if (method === "eth_sendTransaction") { hashNumber += 1; (window as unknown as { __walletSendCount?: number }).__walletSendCount = ((window as unknown as { __walletSendCount?: number }).__walletSendCount ?? 0) + 1; return `0x${hashNumber.toString(16).padStart(64, "0")}`; }
        if (method === "eth_getTransactionReceipt") return { status: "0x1", blockNumber: "0x1" };
        throw new Error(`unexpected wallet method: ${method}`);
      },
      on: (event: string, listener: (...args: unknown[]) => void) => { const set = listeners.get(event) ?? new Set(); set.add(listener); listeners.set(event, set); },
      removeListener: (event: string, listener: (...args: unknown[]) => void) => { listeners.get(event)?.delete(listener); },
    };
    Object.defineProperty(window, "ethereum", { configurable: true, value: wallet });
  });
}

async function installCommon(page: Page, reader = false): Promise<void> {
  await page.route("**/api/v1/session", (route) => json(route, 200, authenticatedSession));
  await page.route(/\/api\/v1\/registries\/42\/repos\/.+\/tags(?:\?.*)?$/, (route) => json(route, 200, { ...tagPage, repository: "org/app", nextCursor: null }));
  await page.route("**/api/v1/chain", (route) => json(route, 200, mainnetChain));
  await page.route(/\/api\/v1\/registries\/42(?:\?.*)?$/, (route) => json(route, 200, registryDetail));
  await page.route("**/api/v1/registries/42/members", (route) => json(route, 200, reader ? { ...memberList, members: [memberList.members[1]] } : memberList));
}

test("repository rows filter and navigate slash-containing names", async ({ page }) => {
  await installCommon(page);
  await page.route("**/api/v1/registries/42/stamps", (route) => json(route, 200, stampList));
  await page.route("**/api/v1/registries/42/repos", (route) => json(route, 200, { ...repositoryList, repositories: [{ ...repositoryList.repositories[0], name: "org/app" }, repositoryList.repositories[1]] }));
  await page.goto(`/registries/${registryId}/repositories`);
  await expect(page.getByRole("row", { name: /org\/app/ })).toContainText(formatTimestamp(repositoryList.repositories[0].lastPushAt!));
  await expect(page.getByRole("row", { name: /media/ })).toContainText("Unknown");
  await page.getByLabel("Filter repositories").fill(" ORG ");
  await expect(page.locator("tbody tr")).toHaveCount(1);
  await page.getByRole("link", { name: "org/app" }).click();
  await expect(page).toHaveURL(/\/registries\/42\/repositories\/org\/app$/);
  await expect(page.getByTestId("route-registry-repository")).toBeVisible();
  await expect(page.getByRole("complementary", { name: "Use this repository" })).toContainText("docker pull docs.example.com/org/app:latest");
  await expect(page.getByRole("row", { name: /multi/ })).toBeVisible();
});

test("management repository request uses the generated body and renders success", async ({ page }) => {
  await installCommon(page);
  await page.route("**/api/v1/registries/42/stamps", (route) => json(route, 200, stampList));
  let created: typeof managementRepository | null = null;
  await page.route("**/api/v1/registries/42/repos", async (route) => {
    if (route.request().method() === "GET") return json(route, 200, { ...repositoryList, repositories: created ? [created] : [] });
    expect(route.request().postDataJSON()).toEqual({ name: "site", mode: "management" }); created = { ...managementRepository, batchId: managementBatchId }; return json(route, 201, created);
  });
  await page.goto(`/registries/${registryId}/repositories/`); await expect(page.getByTestId("repositories-empty")).toBeVisible();
  await page.getByTestId("repository-create").click(); await page.getByLabel("Name").fill("site"); await page.getByRole("button", { name: "Create repository" }).click();
  await expect(page.getByRole("cell", { name: "site" })).toBeVisible();
  await expect(page.getByText(/management, about .* days left \(active\)/)).toBeVisible();
});

test("dedicated selection is visible but frozen by the contract without requests", async ({ page }) => {
  await installCommon(page); let createRequests = 0;
  await page.route("**/api/v1/registries/42/stamps", (route) => json(route, 200, stampList));
  await page.route("**/api/v1/registries/42/repos", (route) => { createRequests += route.request().method() === "POST" ? 1 : 0; return json(route, 200, { ...repositoryList, repositories: [] }); });
  await page.goto(`/registries/${registryId}/repositories`); await page.getByTestId("repository-create").click(); await page.getByLabel("Buy a dedicated batch").check();
  await expect(page.getByText("Dedicated funding unavailable in this contract.")).toBeVisible(); await expect(page.getByRole("button", { name: "Create repository" })).toBeDisabled(); expect(createRequests).toBe(0);
});

test("storage stamps render active, expiring, and expired status with the worst banner", async ({ page }) => {
  await installCommon(page);
  const stamps: StampList = { ...stampList, stamps: stampList.stamps.map((stamp, index) => ({ ...stamp, status: index === 0 ? "active" : "expiring", utilizationBps: index === 0 ? 0 : 10000, expiresInSeconds: index === 0 ? 30 * 86400 : 3 * 86400, estimatedExpiryAt: futureIso(index === 0 ? 30 : 3) })) };
  stamps.stamps.push({ ...stamps.stamps[1], batchId: `${dedicatedBatchId.slice(0, 63)}e`, status: "expired", expiresInSeconds: 0, estimatedExpiryAt: new Date().toISOString() });
  await page.route("**/api/v1/registries/42/stamps", (route) => json(route, 200, stamps)); await page.route("**/api/v1/registries/42/repos", (route) => json(route, 200, repositoryList));
  await page.goto(`/registries/${registryId}/storage/`); await expect(page.locator('[data-stamp-status="active"]')).toBeVisible(); await expect(page.locator('[data-stamp-status="expiring"]')).toBeVisible(); await expect(page.locator('[data-stamp-status="expired"]')).toBeVisible(); await expect(page.getByTestId("stamp-table").locator("progress")).toHaveCount(3); await expect(page.locator('[data-stamp-status="active"] progress')).toHaveAttribute("value", "0"); await expect(page.locator('[data-stamp-status="expiring"] progress')).toHaveAttribute("value", "100"); await expect(page.locator('[data-stamp-status="expired"]')).toContainText("expired"); await expect(page.getByTestId("storage-banner")).toContainText("expired");
});

test("successful top-up uses canonical days, wallet sends, and reaches terminal success", async ({ page }) => {
  await installWallet(page); await installCommon(page); const quote: TopUpQuote = { ...topUpQuote, batchId: managementBatchId, expiresAt: futureIso(1) }; let quoteRequests = 0; let startRequests = 0;
  await page.route("**/api/v1/registries/42/stamps", (route) => json(route, 200, { ...stampList, stamps: [stampList.stamps[0]] })); await page.route("**/api/v1/registries/42/repos", (route) => json(route, 200, repositoryList));
  await page.route("**/api/v1/registries/42/stamps/*/topup-quote**", (route) => { quoteRequests += 1; expect(new URL(route.request().url()).searchParams.get("days")).toBe("30"); return json(route, 200, quote); });
  const started = { ...topUpOperation, id: 9003 };
  const succeeded = { ...started, state: "succeeded" as const };
  await page.route("**/api/v1/registries/42/stamps/*/topup", async (route) => { startRequests += 1; expect(route.request().postDataJSON()).toEqual({ days: 30 }); return json(route, 202, started); }); await page.route(/\/api\/v1\/registries\/42(?:\?.*)?$/, (route) => json(route, 200, { ...registryDetail, operation: succeeded }));
  await page.goto(`/registries/${registryId}/storage`); await page.getByRole("button", { name: "Top up" }).first().click(); await expect(page.getByText(quote.topUpAmount)).toBeVisible(); await page.getByTestId("top-up-wallet-connect").click(); await expect(page.getByRole("button", { name: "Fund and top up" })).toBeEnabled(); await page.getByRole("button", { name: "Fund and top up" }).click(); await expect(page.getByTestId("top-up-success")).toBeVisible(); expect(quoteRequests).toBe(1); expect(startRequests).toBe(1); expect(await page.evaluate(() => (window as unknown as { __walletSendCount?: number }).__walletSendCount)).toBe(2);
});

test("retryable start failure retries submission without wallet resend", async ({ page }) => {
  await installWallet(page); await installCommon(page); const quote: TopUpQuote = { ...topUpQuote, batchId: managementBatchId, expiresAt: futureIso(1) }; let starts = 0;
  await page.route("**/api/v1/registries/42/stamps", (route) => json(route, 200, { ...stampList, stamps: [stampList.stamps[0]] })); await page.route("**/api/v1/registries/42/repos", (route) => json(route, 200, repositoryList)); await page.route("**/api/v1/registries/42/stamps/*/topup-quote**", (route) => json(route, 200, quote));
  const started = { ...topUpOperation, id: 9004 };
  await page.route("**/api/v1/registries/42/stamps/*/topup", (route) => { starts += 1; return starts === 1 ? json(route, 503, errorFixtures.chainUnavailable) : json(route, 202, started); }); await page.route(/\/api\/v1\/registries\/42(?:\?.*)?$/, (route) => json(route, 200, { ...registryDetail, operation: { ...started, state: "succeeded" } }));
  await page.goto(`/registries/${registryId}/storage`); await page.getByRole("button", { name: "Top up" }).first().click(); await page.getByTestId("top-up-wallet-connect").click(); await page.getByRole("button", { name: "Fund and top up" }).click(); await expect(page.getByTestId("top-up-error")).toContainText("submission failed"); await expect(page.getByRole("button", { name: "Retry submission" })).toBeEnabled(); await expect(page.getByRole("button", { name: "Refresh quote" })).toHaveCount(0); await expect(page.locator("#top-up-days")).toBeDisabled(); await page.getByRole("button", { name: "Retry submission" }).click(); await expect(page.getByTestId("top-up-success")).toBeVisible(); expect(starts).toBe(2); expect(await page.evaluate(() => (window as unknown as { __walletSendCount?: number }).__walletSendCount)).toBe(2);
});

test("stale quote refreshes without sending wallet transactions", async ({ page }) => {
  await installWallet(page); await installCommon(page); const stale: TopUpQuote = { ...topUpQuote, batchId: managementBatchId, expiresAt: new Date(Date.now() - 1000).toISOString() }; const fresh: TopUpQuote = { ...stale, expiresAt: futureIso(1) }; let quoteCount = 0;
  await page.route("**/api/v1/registries/42/stamps", (route) => json(route, 200, { ...stampList, stamps: [stampList.stamps[0]] })); await page.route("**/api/v1/registries/42/repos", (route) => json(route, 200, repositoryList)); await page.route("**/api/v1/registries/42/stamps/*/topup-quote**", (route) => json(route, 200, quoteCount++ === 0 ? stale : fresh));
  await page.goto(`/registries/${registryId}/storage`); await page.getByRole("button", { name: "Top up" }).first().click(); await expect(page.getByTestId("top-up-expired")).toBeVisible(); await page.getByRole("button", { name: "Refresh quote" }).click(); await expect(page.getByTestId("top-up-expired")).toBeHidden(); await page.getByTestId("top-up-wallet-connect").click(); expect(quoteCount).toBe(2); await expect(page.getByRole("button", { name: "Fund and top up" })).toBeEnabled();
});

test("retryable chain failure refreshes the quote without weakening the error surface", async ({ page }) => {
  await installCommon(page);
  const quote = { ...topUpQuote, batchId: managementBatchId, expiresAt: futureIso(1) };
  let quoteCount = 0;
  await page.route("**/api/v1/registries/42/stamps", (route) => json(route, 200, { ...stampList, stamps: [stampList.stamps[0]] }));
  await page.route("**/api/v1/registries/42/repos", (route) => json(route, 200, repositoryList));
  await page.route("**/api/v1/registries/42/stamps/*/topup-quote**", (route) => { quoteCount += 1; return quoteCount === 1 ? json(route, 503, errorFixtures.chainUnavailable) : json(route, 200, quote); });
  await page.goto(`/registries/${registryId}/storage`); await page.getByRole("button", { name: "Top up" }).first().click(); await expect(page.getByTestId("top-up-error")).toBeVisible(); await page.getByRole("button", { name: "Refresh quote" }).click(); await expect(page.getByText(quote.topUpAmount)).toBeVisible(); expect(quoteCount).toBe(2);
});

test("retryable operation-poll failure can recover to terminal success", async ({ page }) => {
  await installWallet(page); await installCommon(page); const quote = { ...topUpQuote, batchId: managementBatchId, expiresAt: futureIso(1) }; let polls = 0; let started = false;
  await page.route("**/api/v1/registries/42/stamps", (route) => json(route, 200, { ...stampList, stamps: [stampList.stamps[0]] })); await page.route("**/api/v1/registries/42/repos", (route) => json(route, 200, repositoryList)); await page.route("**/api/v1/registries/42/stamps/*/topup-quote**", (route) => json(route, 200, quote));
  await page.route("**/api/v1/registries/42/stamps/*/topup", (route) => { started = true; return json(route, 202, { ...topUpOperation, id: 9010 }); });
  await page.route(/\/api\/v1\/registries\/42(?:\?.*)?$/, (route) => { if (!started) return json(route, 200, registryDetail); polls += 1; return polls === 1 ? json(route, 503, errorFixtures.chainUnavailable) : json(route, 200, { ...registryDetail, operation: { ...topUpOperation, id: 9010, state: "succeeded" } }); });
  await page.goto(`/registries/${registryId}/storage`); await page.getByRole("button", { name: "Top up" }).first().click(); await page.getByTestId("top-up-wallet-connect").click(); await page.getByRole("button", { name: "Fund and top up" }).click(); await expect(page.getByText(/couldn't check top-up progress/)).toBeVisible(); await page.getByRole("button", { name: "Retry status check" }).click(); await expect(page.getByTestId("top-up-success")).toBeVisible();
});

test("reader controls stay hidden while protected mutations independently return generated 403s", async ({ page }) => {
  await installCommon(page, true); let createRequests = 0; let topUpRequests = 0;
  await page.route("**/api/v1/registries/42/stamps", (route) => json(route, 200, stampList)); await page.route("**/api/v1/registries/42/repos", (route) => route.request().method() === "POST" ? (createRequests += 1, json(route, 403, errorFixtures.csrfInvalid)) : json(route, 200, repositoryList)); await page.route("**/api/v1/registries/42/stamps/*/topup", (route) => { topUpRequests += 1; return json(route, 403, errorFixtures.csrfInvalid); });
  await page.goto(`/registries/${registryId}/repositories`); await expect(page.getByTestId("repository-create")).toHaveCount(0); await expect(page.getByTestId("storage-banner-top-up")).toHaveCount(0);
  const errors = await page.evaluate(async (id) => { const session = await fetch("/api/v1/session").then((response) => response.json()) as { csrfToken: string }; const headers = { "content-type": "application/json", "x-csrf-token": session.csrfToken }; const requests = await Promise.all([fetch(`/api/v1/registries/${id}/repos`, { method: "POST", credentials: "same-origin", headers, body: JSON.stringify({ name: "forbidden", mode: "management" }) }), fetch(`/api/v1/registries/${id}/stamps/${"a1b2c3d4a1b2c3d4a1b2c3d4a1b2c3d4a1b2c3d4a1b2c3d4a1b2c3d4a1b2c3d4"}/topup`, { method: "POST", credentials: "same-origin", headers, body: JSON.stringify({ days: 30 }) })]); return Promise.all(requests.map(async (response) => { const body = await response.json() as { error?: { code?: string } }; return { status: response.status, code: body.error?.code }; })); }, registryId);
  expect(errors).toEqual([{ status: 403, code: "csrf_invalid" }, { status: 403, code: "csrf_invalid" }]); expect(createRequests).toBe(1); expect(topUpRequests).toBe(1); await expect(page.getByTestId("repository-create")).toHaveCount(0); await expect(page.getByRole("button", { name: "Top up" })).toHaveCount(0);
});

test("direct trailing slash is accepted and a double slash is not found", async ({ page }) => {
  await installCommon(page); await page.route("**/api/v1/registries/42/stamps", (route) => json(route, 200, stampList)); await page.route("**/api/v1/registries/42/repos", (route) => json(route, 200, repositoryList)); await page.goto(`/registries/${registryId}/repositories/`); await expect(page.getByTestId("registry-shell")).toBeVisible(); const malformed = await page.goto(`/registries/${registryId}/repositories//`); expect(malformed?.status()).toBe(404);
});
