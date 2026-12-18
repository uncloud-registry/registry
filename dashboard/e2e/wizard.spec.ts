import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { expect, test } from "@playwright/test";
import type { ConsoleMessage, Page, Route } from "@playwright/test";

const origin = "http://127.0.0.1:4318";

const sessionFixture = JSON.parse(
  readFileSync(
    fileURLToPath(new URL("../../api/fixtures/session-authenticated.json", import.meta.url)),
    "utf8",
  ),
) as { authenticatedSession: unknown };

const registriesFixture = JSON.parse(
  readFileSync(fileURLToPath(new URL("../../api/fixtures/registries.json", import.meta.url)),
    "utf8",
  ),
) as { registryDetail: { registry: Record<string, unknown>; lifecycle: Record<string, unknown> }; registryList: unknown };

const quoteFixture = JSON.parse(
  readFileSync(fileURLToPath(new URL("../../api/fixtures/quote.json", import.meta.url)), "utf8"),
) as { registryQuote: Record<string, unknown> };

const lifecycleFixture = JSON.parse(
  readFileSync(
    fileURLToPath(new URL("../../api/fixtures/registry-lifecycle.json", import.meta.url)),
    "utf8",
  ),
) as { retryResult: unknown };

const chainFixture = JSON.parse(
  readFileSync(fileURLToPath(new URL("../../api/fixtures/chain.json", import.meta.url)), "utf8"),
) as { mainnetChain: Record<string, unknown>; sepoliaChain: Record<string, unknown> };

const repositoriesFixture = JSON.parse(
  readFileSync(fileURLToPath(new URL("../../api/fixtures/repositories.json", import.meta.url)), "utf8"),
) as { repositoryList: unknown };

const membersFixture = JSON.parse(
  readFileSync(fileURLToPath(new URL("../../api/fixtures/members-invites.json", import.meta.url)), "utf8"),
) as { memberList: unknown };

const stampsFixture = JSON.parse(
  readFileSync(fileURLToPath(new URL("../../api/fixtures/stamps.json", import.meta.url)), "utf8"),
) as { stampList: unknown };

const CHAIN = chainFixture.mainnetChain;
const FUNDING_ADDRESS = "0xabcdefabcdefabcdefabcdefabcdefabcdefabcd";
const WALLET_ADDRESS = "0x1111111111111111111111111111111111111111";
const NATIVE_VALUE_HEX = `0x${BigInt(quoteFixture.registryQuote.nativeGasCost as string).toString(16)}`;

function freshQuote(expiresInMs = 300_000): Record<string, unknown> {
  return {
    ...quoteFixture.registryQuote,
    validForSeconds: Math.max(1, Math.round(expiresInMs / 1000)),
    expiresAt: new Date(Date.now() + expiresInMs).toISOString(),
  };
}

function detail(
  state: string,
  quote: Record<string, unknown>,
  retryable = false,
): Record<string, unknown> {
  return {
    registry: { ...registriesFixture.registryDetail.registry, id: 42, lifecycleState: state },
    quote,
    lifecycle: {
      registryId: 42,
      state,
      operationState:
        state === "ready" ? "succeeded" : state === "failed" ? "failed" : "running",
      retryable,
      updatedAt: new Date().toISOString(),
    },
    operation: null,
  };
}

interface FakeEthereumConfig {
  readonly address: string;
  readonly chainId: number;
  readonly rejectSends?: number;
  readonly rejectNthSend?: number;
  readonly receiptDelayPolls?: number;
}

function installFakeEthereum(page: Page, config: FakeEthereumConfig): Promise<unknown> {
  return page.addInitScript((cfg: FakeEthereumConfig) => {
    const state = {
      address: cfg.address,
      chainId: cfg.chainId,
      sent: [] as Array<{ params: Record<string, unknown> }>,
      rejects: cfg.rejectSends ?? 0,
      rejectNth: cfg.rejectNthSend ?? 0,
      receiptDelay: cfg.receiptDelayPolls ?? 0,
    };
    const listeners: Record<string, Array<(...args: unknown[]) => void>> = {};
    const emit = (event: string, ...args: unknown[]): void => {
      for (const listener of listeners[event] ?? []) listener(...args);
    };
    const chainHex = (id: number): string => `0x${id.toString(16)}`;
    const w = globalThis as unknown as {
      ethereum?: unknown;
      __ethFake?: unknown;
    };
    w.__ethFake = state;
    w.ethereum = {
      async request(request: { method: string; params?: unknown }): Promise<unknown> {
        const method = request.method;
        const params = (request.params ?? []) as unknown[];
        if (method === "eth_requestAccounts" || method === "eth_accounts") {
          return [state.address];
        }
        if (method === "eth_chainId") return chainHex(state.chainId);
        if (method === "wallet_switchEthereumChain") {
          const next = parseInt((params[0] as { chainId: string }).chainId, 16);
          state.chainId = next;
          emit("chainChanged", chainHex(next));
          return null;
        }
        if (method === "eth_sendTransaction") {
          const sendIndex = state.sent.length + 1;
          if (state.rejects > 0) {
            state.rejects -= 1;
            throw { code: 4001, message: "rejected" };
          }
          if (state.rejectNth > 0 && sendIndex === state.rejectNth) {
            state.rejectNth = 0;
            throw { code: 4001, message: "rejected" };
          }
          const record = params[0] as Record<string, unknown>;
          const hash = `0x${sendIndex.toString(16).padStart(64, "0")}`;
          state.sent.push({ params: record });
          return hash;
        }
        if (method === "eth_getTransactionReceipt") {
          if (state.receiptDelay > 0) {
            state.receiptDelay -= 1;
            return null;
          }
          return { status: "0x1", blockNumber: 1 };
        }
        return null;
      },
      on(event: string, listener: (...args: unknown[]) => void): void {
        (listeners[event] ??= []).push(listener);
      },
      removeListener(event: string, listener: (...args: unknown[]) => void): void {
        listeners[event] = (listeners[event] ?? []).filter((entry) => entry !== listener);
      },
    };
  }, config);
}

async function sent(page: Page): Promise<Array<{ params: Record<string, unknown> }>> {
  return page.evaluate(() => {
    const w = window as unknown as { __ethFake?: { sent: Array<{ params: Record<string, unknown> }> } };
    return w.__ethFake?.sent ?? [];
  });
}

function json(route: Route, status: number, body: unknown): Promise<void> {
  return route.fulfill({ status, contentType: "application/json", body: JSON.stringify(body) });
}

async function navigate(page: Page, path: string): Promise<void> {
  await page.evaluate((next) => {
    window.history.pushState({}, "", next);
    window.dispatchEvent(new PopStateEvent("popstate"));
  }, path);
}

interface WizardRoutes {
  readonly createQuote: () => Record<string, unknown>;
  readonly getRegistry: () => Record<string, unknown>;
  readonly quote?: () => Record<string, unknown>;
  readonly storageQuote?: () => Record<string, unknown>;
  readonly onRetry?: () => void;
  readonly list?: () => Record<string, unknown>;
}

async function setupRoutes(page: Page, options: WizardRoutes): Promise<void> {
  await page.route("**/api/v1/registry-naming", (route) => json(route, 200, { registryDomain: "uncloud-registry.com", ensSuffix: "eth" }));
  await page.route("**/api/v1/quote*", (route) => { const { registryId: _registryId, ...storageQuote } = (options.storageQuote ?? options.createQuote)(); return json(route, 200, storageQuote); });
  await page.route("**/api/v1/session", (route) =>
    json(route, 200, sessionFixture.authenticatedSession),
  );
  await page.route("**/api/v1/chain", (route) => json(route, 200, CHAIN));
  await page.route("**/api/v1/registries", (route) => {
    if (route.request().method() === "POST") {
      return json(route, 201, detail("created", options.createQuote()));
    }
    return json(route, 200, options.list?.() ?? registriesFixture.registryList);
  });
  await page.route("**/api/v1/registries/42/quote", (route) =>
    json(route, 200, options.quote?.() ?? options.createQuote()),
  );
  await page.route("**/api/v1/registries/42/retry", (route) => {
    options.onRetry?.();
    return json(route, 202, lifecycleFixture.retryResult);
  });
  await page.route("**/api/v1/registries/42", (route) => json(route, 200, options.getRegistry()));
  await page.route("**/api/v1/registries/42/repos", (route) =>
    json(route, 200, repositoriesFixture.repositoryList),
  );
  await page.route("**/api/v1/registries/42/members", (route) =>
    json(route, 200, membersFixture.memberList),
  );
  await page.route("**/api/v1/registries/42/stamps", (route) =>
    json(route, 200, stampsFixture.stampList),
  );
}

function observe(page: Page): { consoleErrors: string[]; requests: string[] } {
  const consoleErrors: string[] = [];
  const requests: string[] = [];
  page.on("console", (message: ConsoleMessage) => {
    if (message.type() === "error") consoleErrors.push(message.text());
  });
  page.on("request", (request) => requests.push(request.url()));
  return { consoleErrors, requests };
}

function externalRequests(requests: string[]): string[] {
  return requests.filter((url) => {
    if (url.startsWith("data:") || url.startsWith("blob:")) return false;
    return new URL(url).origin !== origin;
  });
}

async function fillName(page: Page): Promise<void> {
  await page.getByTestId("wizard-name-input").fill("team-docs");
}

async function reachFundStep(page: Page): Promise<void> {
  await fillName(page);
  await page.getByTestId("wizard-name-submit").click();
  await expect(page.getByTestId("wizard-storage-step")).toBeVisible();
  await page.getByTestId("wizard-storage-continue").click();
  await expect(page.getByTestId("wizard-fund-step")).toBeVisible();
}

test("creates, quotes, funds, and buys a registry to readiness", async ({ page }) => {
  const observed = observe(page);
  const quote = freshQuote();
  let registryPolls = 0;
  await installFakeEthereum(page, { address: WALLET_ADDRESS, chainId: 1 });
  await setupRoutes(page, {
    createQuote: () => quote,
    getRegistry: () => {
      registryPolls += 1;
      return registryPolls <= 1 ? detail("buying", quote) : detail("ready", quote);
    },
  });

  await page.goto("/");
  await expect(page.getByTestId("session-user")).toBeVisible();
  await navigate(page, "/registries/new");
  await expect(page.getByTestId("wizard-name-step")).toBeVisible();

  await reachFundStep(page);
  await expect(page.getByTestId("wizard-custody")).toContainText("held by the control plane");

  await page.getByTestId("wizard-wallet-connect").click();
  await expect(page.getByTestId("wizard-fund-send")).toBeVisible();
  await page.getByTestId("wizard-fund-send").click();

  await expect(page.getByTestId("wizard-buy-step")).toBeVisible();
  await expect(page.locator('[data-testid="registry-shell"] h1')).toHaveText("Registry 42", {
    timeout: 15_000,
  });
  await expect(page.getByTestId("repository-table")).toBeVisible();

  const sends = await sent(page);
  expect(sends).toHaveLength(2);
  expect(sends[0]?.params.to?.toString().toLowerCase()).toBe(
    String(CHAIN.bzzContractAddress).toLowerCase(),
  );
  expect(sends[0]?.params.value).toBe("0x0");
  expect(sends[1]?.params.to?.toString().toLowerCase()).toBe(FUNDING_ADDRESS.toLowerCase());
  expect(sends[1]?.params.value).toBe(NATIVE_VALUE_HEX);

  expect(observed.consoleErrors).toEqual([]);
  expect(externalRequests(observed.requests)).toEqual([]);
});

test("blocks funding on the wrong network and switches explicitly", async ({ page }) => {
  const observed = observe(page);
  const quote = freshQuote();
  await installFakeEthereum(page, { address: WALLET_ADDRESS, chainId: 11155111 });
  await setupRoutes(page, {
    createQuote: () => quote,
    getRegistry: () => detail("buying", quote),
  });

  await page.goto("/");
  await navigate(page, "/registries/new");
  await reachFundStep(page);

  await page.getByTestId("wizard-wallet-connect").click();
  await expect(page.getByTestId("wizard-wrong-network")).toContainText("Switch to mainnet");
  await expect(page.getByTestId("wizard-fund-send")).toHaveCount(0);

  await page.getByTestId("wizard-switch-chain").click();
  await expect(page.getByTestId("wizard-fund-send")).toBeVisible();
  expect(await sent(page)).toHaveLength(0);
  expect(observed.consoleErrors).toEqual([]);
});

test("surfaces a wallet rejection as a bounded, recoverable error", async ({ page }) => {
  const observed = observe(page);
  const quote = freshQuote();
  await installFakeEthereum(page, { address: WALLET_ADDRESS, chainId: 1, rejectSends: 1 });
  await setupRoutes(page, {
    createQuote: () => quote,
    getRegistry: () => detail("buying", quote),
  });

  await page.goto("/");
  await navigate(page, "/registries/new");
  await reachFundStep(page);
  await page.getByTestId("wizard-wallet-connect").click();
  await page.getByTestId("wizard-fund-send").click();

  await expect(page.getByTestId("wizard-fund-error")).toContainText("rejected");
  await expect(page.getByTestId("wizard-buy-step")).toHaveCount(0);
  expect(await sent(page)).toHaveLength(0);

  await page.getByTestId("wizard-fund-send").click();
  await expect(page.getByTestId("wizard-buy-step")).toBeVisible({ timeout: 15_000 });
  expect((await sent(page)).length).toBeGreaterThanOrEqual(2);
  expect(observed.consoleErrors).toEqual([]);
});

test("treats an expired quote as recoverable and cannot fund it", async ({ page }) => {
  const observed = observe(page);
  const expired = freshQuote(-1000);
  let storageRequests = 0;
  await installFakeEthereum(page, { address: WALLET_ADDRESS, chainId: 1 });
  await setupRoutes(page, {
    createQuote: () => freshQuote(),
    storageQuote: () => ++storageRequests === 1 ? expired : freshQuote(),
    quote: () => freshQuote(),
    getRegistry: () => detail("buying", expired),
  });

  await page.goto("/");
  await navigate(page, "/registries/new");
  await fillName(page);
  await page.getByTestId("wizard-name-submit").click();

  await expect(page.getByTestId("wizard-quote-countdown")).toContainText("expired");
  await expect(page.getByTestId("wizard-storage-continue")).toBeDisabled();

  await page.getByTestId("wizard-quote-refresh").click();
  await expect(page.getByTestId("wizard-quote-countdown")).toContainText("Valid for");
  await expect(page.getByTestId("wizard-storage-continue")).toBeEnabled();
  expect(observed.consoleErrors).toEqual([]);
});

test("recovers from partial funding where only the native send fails", async ({ page }) => {
  const observed = observe(page);
  const quote = freshQuote();
  await installFakeEthereum(page, { address: WALLET_ADDRESS, chainId: 1, rejectNthSend: 2 });
  await setupRoutes(page, {
    createQuote: () => quote,
    getRegistry: () => detail("buying", quote),
  });

  await page.goto("/");
  await navigate(page, "/registries/new");
  await reachFundStep(page);
  await page.getByTestId("wizard-wallet-connect").click();
  await page.getByTestId("wizard-fund-send").click();

  await expect(page.getByTestId("wizard-fund-error")).toContainText("rejected");
  // Only BZZ went out before the native rejection.
  expect(await sent(page)).toHaveLength(1);

  await page.getByTestId("wizard-fund-send").click();
  await expect(page.getByTestId("wizard-buy-step")).toBeVisible({ timeout: 15_000 });
  expect(observed.consoleErrors).toEqual([]);
});

test("waits out a delayed wallet receipt without inferring funding from it", async ({ page }) => {
  const observed = observe(page);
  const quote = freshQuote();
  await installFakeEthereum(page, { address: WALLET_ADDRESS, chainId: 1, receiptDelayPolls: 3 });
  await setupRoutes(page, {
    createQuote: () => quote,
    getRegistry: () => detail("buying", quote),
  });

  await page.goto("/");
  await navigate(page, "/registries/new");
  await reachFundStep(page);
  await page.getByTestId("wizard-wallet-connect").click();
  await page.getByTestId("wizard-fund-send").click();

  await expect(page.getByTestId("wizard-fund-send")).toHaveText("Sending funds…");
  await expect(page.getByTestId("wizard-buy-step")).toBeVisible({ timeout: 20_000 });
  expect(observed.consoleErrors).toEqual([]);
});

test("maps a server failure to a retry action that resumes the lifecycle", async ({ page }) => {
  const observed = observe(page);
  const quote = freshQuote();
  let retried = 0;
  let polls = 0;
  await installFakeEthereum(page, { address: WALLET_ADDRESS, chainId: 1 });
  await setupRoutes(page, {
    createQuote: () => quote,
    onRetry: () => {
      retried += 1;
    },
    getRegistry: () => {
      polls += 1;
      return retried === 0 ? detail("failed", quote, true) : detail("ready", quote);
    },
  });

  await page.goto("/");
  await navigate(page, "/registries/new");
  await reachFundStep(page);
  await page.getByTestId("wizard-wallet-connect").click();
  await page.getByTestId("wizard-fund-send").click();

  await expect(page.getByTestId("wizard-buy-failed")).toBeVisible({ timeout: 15_000 });
  await page.getByTestId("wizard-buy-retry").click();
  await expect(page.locator('[data-testid="registry-shell"] h1')).toHaveText("Registry 42", {
    timeout: 15_000,
  });
  await expect(page.getByTestId("repository-table")).toBeVisible();
  expect(retried).toBe(1);
  expect(observed.consoleErrors).toEqual([]);
});

test("resumes an in-flight registry from server state without replaying wallet sends", async ({ page }) => {
  const observed = observe(page);
  const quote = freshQuote();
  await installFakeEthereum(page, { address: WALLET_ADDRESS, chainId: 1 });
  const inFlightList = {
    registries: [
      { ...(registriesFixture.registryDetail.registry as Record<string, unknown>), id: 42, lifecycleState: "buying" },
    ],
  };
  await setupRoutes(page, {
    createQuote: () => quote,
    list: () => inFlightList,
    getRegistry: () => detail("buying", quote),
  });

  await page.goto("/");
  await expect(page.getByTestId("session-user")).toBeVisible();
  await navigate(page, "/registries/new");

  // Resumes into the buy-progress step from server truth, not the Name step.
  await expect(page.getByTestId("wizard-buy-step")).toBeVisible({ timeout: 15_000 });
  await expect(page.getByTestId("wizard-name-step")).toHaveCount(0);

  // No wallet send is replayed automatically on resume.
  expect(await sent(page)).toHaveLength(0);

  expect(observed.consoleErrors).toEqual([]);
  expect(externalRequests(observed.requests)).toEqual([]);
});
