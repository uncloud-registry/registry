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
) as { authenticatedSession: unknown; sessionUser: unknown };

const registriesFixture = JSON.parse(
  readFileSync(fileURLToPath(new URL("../../api/fixtures/registries.json", import.meta.url)), "utf8"),
) as { registryList: unknown };

const repositoriesFixture = JSON.parse(
  readFileSync(fileURLToPath(new URL("../../api/fixtures/repositories.json", import.meta.url)), "utf8"),
) as { repositoryList: { repositories: unknown[] } };

test.beforeEach(async ({ page }) => {
  await page.route("**/api/v1/registries/*/repos", (route) => json(route, 200, repositoriesFixture.repositoryList));
});

const GENERIC_CREDENTIAL_ERROR = "Email or password is incorrect.";

interface Observed {
  readonly requests: string[];
  readonly consoleMessages: string[];
  readonly consoleErrors: string[];
  readonly pageErrors: string[];
}

const EXPECTED_MOCK_FAILURE_PATHS = new Set([
  "/api/v1/session",
  "/api/v1/registries",
  "/api/auth/login",
  "/api/users/register",
  "/api/auth/logout",
]);

function isExpectedMockFailure(message: ConsoleMessage): boolean {
  if (!message.text().includes("Failed to load resource")) return false;
  const location = message.location().url;
  if (location.length === 0) return false;
  try {
    const url = new URL(location, origin);
    return url.origin === origin && EXPECTED_MOCK_FAILURE_PATHS.has(url.pathname);
  } catch {
    return false;
  }
}

function observe(page: Page): Observed {
  const requests: string[] = [];
  const consoleMessages: string[] = [];
  const consoleErrors: string[] = [];
  const pageErrors: string[] = [];
  page.on("request", (request) => requests.push(request.url()));
  page.on("console", (message) => {
    consoleMessages.push(message.text());
    // Ignore only non-2xx responses from the exact mocked API endpoints. Asset
    // failures and every other console error remain test failures.
    if (message.type() === "error" && !isExpectedMockFailure(message)) {
      consoleErrors.push(message.text());
    }
  });
  page.on("pageerror", (error) => pageErrors.push(error.message));
  return { requests, consoleMessages, consoleErrors, pageErrors };
}

function externalRequests(requests: string[]): string[] {
  return requests.filter((url) => {
    if (url.startsWith("data:") || url.startsWith("blob:")) return false;
    return new URL(url).origin !== origin;
  });
}

function json(route: Route, status: number, body: unknown): Promise<void> {
  return route.fulfill({ status, contentType: "application/json", body: JSON.stringify(body) });
}

const unauthorized = { error: { code: "unauthenticated", message: "no session", retryable: false } };

async function navigate(page: Page, path: string): Promise<void> {
  await page.evaluate((next) => {
    window.history.pushState({}, "", next);
    window.dispatchEvent(new PopStateEvent("popstate"));
  }, path);
}

test.beforeEach(async ({ page }) => {
  await page.route("**/api/v1/registry-naming", (route) => json(route, 200, { registryDomain: "uncloud-registry.com", ensSuffix: "eth" }));
});

test("signs in with a safe return target, lists registries, and logs out", async ({ page }) => {
  const observed = observe(page);
  let authenticated = false;

  await page.route("**/api/v1/session", (route) =>
    authenticated ? json(route, 200, sessionFixture.authenticatedSession) : json(route, 401, unauthorized),
  );
  await page.route("**/api/auth/login", (route) => {
    authenticated = true;
    return json(route, 200, { user: sessionFixture.sessionUser, token: "session-token" });
  });
  await page.route("**/api/auth/logout", (route) => {
    authenticated = false;
    return route.fulfill({ status: 204, body: "" });
  });
  await page.route("**/api/v1/registries", (route) => json(route, 200, registriesFixture.registryList));

  await page.goto("/");
  await expect(page.getByTestId("session-anonymous")).toBeVisible();

  await navigate(page, "/login?returnTo=%2Fregistries");
  await expect(page.getByTestId("auth-form")).toBeVisible();
  await page.getByLabel("Email", { exact: true }).fill("alice@example.com");
  await page.getByLabel("Password", { exact: true }).fill("correct-horse-battery");
  await page.getByTestId("auth-submit").click();

  await expect(page.getByTestId("registry-list")).toBeVisible();
  expect(new URL(page.url()).pathname).toBe("/registries");
  await expect(page.getByTestId("session-user")).toHaveText("alice@example.com");
  const row = page.getByTestId("registry-list").locator("tbody tr");
  await expect(row.locator("td")).toHaveText([
    "team-docs",
    "docs.example.com",
    "Ready",
    String(repositoriesFixture.repositoryList.repositories.length),
  ]);

  await page.getByTestId("session-logout").click();
  await expect(page.getByTestId("session-anonymous")).toBeVisible();
  expect(new URL(page.url()).pathname).toBe("/login");

  expect(observed.consoleErrors).toEqual([]);
  expect(observed.pageErrors).toEqual([]);
  expect(externalRequests(observed.requests)).toEqual([]);
});

test("registers, establishes the mocked session, and lists registries", async ({ page }) => {
  const observed = observe(page);
  let authenticated = false;

  await page.route("**/api/v1/session", (route) =>
    authenticated ? json(route, 200, sessionFixture.authenticatedSession) : json(route, 401, unauthorized),
  );
  await page.route("**/api/users/register", (route) => {
    authenticated = true;
    return json(route, 201, { user: sessionFixture.sessionUser, token: "session-token" });
  });
  await page.route("**/api/v1/registries", (route) => json(route, 200, registriesFixture.registryList));

  await page.goto("/");
  await navigate(page, "/register");
  await page.getByLabel("Email", { exact: true }).fill("new@example.com");
  await page.getByLabel("Password", { exact: true }).fill("correct-horse-battery");
  await page.getByTestId("auth-submit").click();

  await expect(page.getByTestId("session-user")).toBeVisible();
  await expect(page.getByTestId("registry-list")).toBeVisible();
  expect(new URL(page.url()).pathname).toBe("/registries");
  expect(observed.consoleErrors).toEqual([]);
  expect(observed.pageErrors).toEqual([]);
  expect(externalRequests(observed.requests)).toEqual([]);
});

test("shows one generic credential failure, focuses the summary, blocks duplicate submits, and leaks no secrets", async ({
  page,
}) => {
  const observed = observe(page);
  const secret = "correct-horse-SECRET-42";
  let loginCalls = 0;

  await page.route("**/api/v1/session", (route) => json(route, 401, unauthorized));
  await page.route("**/api/auth/login", async (route) => {
    loginCalls += 1;
    await new Promise((resolve) => setTimeout(resolve, 400));
    return json(route, 401, { error: "invalid credentials" });
  });

  await page.goto("/");
  await navigate(page, "/login");
  await page.getByLabel("Email", { exact: true }).fill("nobody@example.com");
  await page.getByLabel("Password", { exact: true }).fill(secret);

  const submit = page.getByTestId("auth-submit");
  await submit.click();
  await expect(submit).toBeDisabled();

  const summary = page.getByTestId("auth-error-summary");
  await expect(summary).toBeVisible();
  await expect(summary).toContainText(GENERIC_CREDENTIAL_ERROR);
  await expect(summary).toBeFocused();
  expect(loginCalls).toBe(1);

  expect(await page.content()).not.toContain(secret);
  const consoleText = observed.consoleMessages.join("\n");
  expect(consoleText).not.toContain(secret);
  expect(consoleText).not.toContain("nobody@example.com");
  expect(observed.consoleErrors).toEqual([]);
  expect(externalRequests(observed.requests)).toEqual([]);
});

test("redirects an expired session to login and returns to the requested route", async ({ page }) => {
  const observed = observe(page);
  let authenticated = true;
  let registriesStatus = 401;

  await page.route("**/api/v1/session", (route) =>
    authenticated ? json(route, 200, sessionFixture.authenticatedSession) : json(route, 401, unauthorized),
  );
  await page.route("**/api/v1/registries", (route) =>
    registriesStatus === 200
      ? json(route, 200, registriesFixture.registryList)
      : json(route, 401, unauthorized),
  );
  await page.route("**/api/auth/login", (route) => {
    authenticated = true;
    registriesStatus = 200;
    return json(route, 200, { user: sessionFixture.sessionUser, token: "session-token" });
  });

  await page.goto("/");
  await expect(page.getByTestId("session-user")).toBeVisible();

  await navigate(page, "/registries");
  await expect(page.getByTestId("auth-notice")).toContainText("session expired");
  expect(new URL(page.url()).pathname).toBe("/login");
  expect(new URL(page.url()).searchParams.get("returnTo")).toBe("/registries");

  await page.getByLabel("Email", { exact: true }).fill("alice@example.com");
  await page.getByLabel("Password", { exact: true }).fill("correct-horse-battery");
  await page.getByTestId("auth-submit").click();
  await expect(page.getByTestId("registry-list")).toBeVisible();
  expect(new URL(page.url()).pathname).toBe("/registries");
  expect(observed.consoleErrors).toEqual([]);
  expect(observed.pageErrors).toEqual([]);
  expect(externalRequests(observed.requests)).toEqual([]);
});

test("renders loading, empty, error, and list registry states", async ({ page }) => {
  let mode: "hang" | "empty" | "error" | "list" = "hang";

  await page.route("**/api/v1/session", (route) => json(route, 200, sessionFixture.authenticatedSession));
  await page.route("**/api/v1/registries", async (route) => {
    if (mode === "hang") {
      await new Promise((resolve) => setTimeout(resolve, 600));
      return json(route, 200, registriesFixture.registryList);
    }
    if (mode === "empty") return json(route, 200, { registries: [] });
    if (mode === "error") {
      return json(route, 503, {
        error: { code: "chain_unavailable", message: "down", retryable: true },
      });
    }
    return json(route, 200, registriesFixture.registryList);
  });

  await page.goto("/");
  await expect(page.getByTestId("session-user")).toBeVisible();

  mode = "hang";
  await navigate(page, "/registries");
  await expect(page.getByTestId("registries-loading")).toBeVisible();
  await expect(page.getByTestId("registry-list")).toBeVisible();

  mode = "empty";
  await navigate(page, "/registries/new");
  await navigate(page, "/registries");
  await expect(page.getByTestId("registries-empty")).toBeVisible();

  mode = "error";
  await navigate(page, "/registries/new");
  await navigate(page, "/registries");
  await expect(page.getByTestId("registries-error")).toBeVisible();

  mode = "list";
  await page.getByTestId("registries-retry").click();
  await expect(page.getByTestId("registry-list")).toBeVisible();
});

test("registry rows reflow without horizontal overflow at 320 CSS pixels", async ({ page }) => {
  const list = structuredClone(registriesFixture.registryList) as {
    registries: Array<{ slug: string; host: string; ensName: string | null }>;
  };
  list.registries[0].slug = "r".repeat(63);
  list.registries[0].host = "h".repeat(253);
  list.registries[0].ensName = "e".repeat(253);
  await page.setViewportSize({ width: 320, height: 800 });
  await page.route("**/api/v1/session", (route) => json(route, 200, sessionFixture.authenticatedSession));
  await page.route("**/api/v1/registries", (route) => json(route, 200, list));

  await page.goto("/");
  await navigate(page, "/registries");
  await expect(page.getByTestId("registry-list")).toBeVisible();

  const dimensions = await page.evaluate(() => ({
    viewport: window.innerWidth,
    document: document.documentElement.scrollWidth,
    list: document.querySelector<HTMLElement>('[data-testid="registry-list"]')?.getBoundingClientRect().width ?? 0,
    row: document.querySelector<HTMLElement>('[data-testid="registry-list"] tbody tr')?.getBoundingClientRect().width ?? 0,
    nameClient: document.querySelector<HTMLElement>('[data-testid="registry-row-link"]')?.clientWidth ?? 0,
    nameScroll: document.querySelector<HTMLElement>('[data-testid="registry-row-link"]')?.scrollWidth ?? 0,
  }));
  expect(dimensions.document).toBeLessThanOrEqual(dimensions.viewport);
  expect(dimensions.row).toBeLessThanOrEqual(dimensions.list);
  expect(dimensions.nameScroll).toBeLessThanOrEqual(dimensions.nameClient);
});

test("refuses an unsafe return target and falls back to /registries", async ({ page }) => {
  const observed = observe(page);
  let authenticated = false;

  await page.route("**/api/v1/session", (route) =>
    authenticated ? json(route, 200, sessionFixture.authenticatedSession) : json(route, 401, unauthorized),
  );
  await page.route("**/api/auth/login", (route) => {
    authenticated = true;
    return json(route, 200, { user: sessionFixture.sessionUser, token: "session-token" });
  });
  await page.route("**/api/v1/registries", (route) => json(route, 200, registriesFixture.registryList));

  await page.goto("/");
  await navigate(page, "/login?returnTo=https%3A%2F%2Fevil.example.com%2Fsteal");
  await page.getByLabel("Email", { exact: true }).fill("alice@example.com");
  await page.getByLabel("Password", { exact: true }).fill("correct-horse-battery");
  await page.getByTestId("auth-submit").click();

  await expect(page.getByTestId("registry-list")).toBeVisible();
  const url = new URL(page.url());
  expect(url.pathname).toBe("/registries");
  expect(url.origin).toBe(origin);
  expect(page.url()).not.toContain("evil.example.com");
  expect(externalRequests(observed.requests)).toEqual([]);
  expect(observed.consoleErrors).toEqual([]);
  expect(observed.pageErrors).toEqual([]);
});

test("retains the session and shows an accessible failure when logout is rejected", async ({ page }) => {
  const observed = observe(page);

  await page.route("**/api/v1/session", (route) => json(route, 200, sessionFixture.authenticatedSession));
  await page.route("**/api/v1/registries", (route) => json(route, 200, registriesFixture.registryList));
  await page.route("**/api/auth/logout", (route) =>
    json(route, 500, { error: { code: "internal", message: "down", retryable: true } }),
  );

  await page.goto("/");
  await navigate(page, "/registries");
  await expect(page.getByTestId("session-user")).toHaveText("alice@example.com");
  await expect(page.getByTestId("registry-list")).toBeVisible();

  await page.getByTestId("session-logout").click();

  const failure = page.getByTestId("logout-error");
  await expect(failure).toBeVisible();
  await expect(failure).toHaveAttribute("role", "alert");
  await expect(failure).toContainText("still signed in");
  await expect(page.getByTestId("session-user")).toBeVisible();
  expect(new URL(page.url()).pathname).toBe("/registries");
  expect(observed.consoleErrors).toEqual([]);
  expect(observed.pageErrors).toEqual([]);
  expect(externalRequests(observed.requests)).toEqual([]);
});

test("supports keyboard-only login, reduced motion, 200% zoom, and leaks no secrets", async ({ page }) => {
  const observed = observe(page);
  let authenticated = false;
  const secret = "correct-horse-SECRET-zoom";

  await page.route("**/api/v1/session", (route) =>
    authenticated ? json(route, 200, sessionFixture.authenticatedSession) : json(route, 401, unauthorized),
  );
  await page.route("**/api/auth/login", (route) => {
    authenticated = true;
    return json(route, 200, { user: sessionFixture.sessionUser, token: "session-token" });
  });
  await page.route("**/api/v1/registries", (route) => json(route, 200, registriesFixture.registryList));

  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.goto("/");
  await navigate(page, "/login");

  const transitionSeconds = await page
    .getByTestId("auth-submit")
    .evaluate((element) => Number.parseFloat(getComputedStyle(element).transitionDuration));
  expect(transitionSeconds).toBeLessThan(0.05);

  await page.setViewportSize({ width: 320, height: 720 });
  await page.evaluate(() => {
    document.documentElement.style.fontSize = "200%";
  });
  await expect(page.getByLabel("Email", { exact: true })).toBeVisible();
  await expect(page.getByTestId("auth-submit")).toBeVisible();
  const zoomLayout = await page.getByTestId("auth-form").evaluate((form) => {
    const bounds = form.getBoundingClientRect();
    return {
      left: bounds.left,
      right: bounds.right,
      viewportWidth: window.innerWidth,
      documentWidth: document.documentElement.scrollWidth,
    };
  });
  expect(zoomLayout.left).toBeGreaterThanOrEqual(0);
  expect(zoomLayout.right).toBeLessThanOrEqual(zoomLayout.viewportWidth);
  expect(zoomLayout.documentWidth).toBeLessThanOrEqual(zoomLayout.viewportWidth);

  await page.evaluate(() => {
    document.documentElement.style.fontSize = "";
  });
  await page.setViewportSize({ width: 640, height: 720 });
  const browserZoom = await page.context().newCDPSession(page);
  await browserZoom.send("Emulation.setPageScaleFactor", { pageScaleFactor: 2 });
  await expect
    .poll(() => page.evaluate(() => window.visualViewport?.scale ?? 1))
    .toBeGreaterThanOrEqual(2);
  expect(await page.evaluate(() => window.visualViewport?.width ?? window.innerWidth)).toBeLessThanOrEqual(
    320,
  );
  const browserZoomLayout = await page.getByTestId("auth-form").evaluate((form) => {
    const bounds = form.getBoundingClientRect();
    const controls = [...form.querySelectorAll("input, button")].map((element) => {
      const control = element.getBoundingClientRect();
      return { width: control.width, height: control.height };
    });
    return {
      left: bounds.left,
      right: bounds.right,
      viewportWidth: window.innerWidth,
      documentWidth: document.documentElement.scrollWidth,
      controls,
    };
  });
  expect(browserZoomLayout.left).toBeGreaterThanOrEqual(0);
  expect(browserZoomLayout.right).toBeLessThanOrEqual(browserZoomLayout.viewportWidth);
  expect(browserZoomLayout.documentWidth).toBeLessThanOrEqual(browserZoomLayout.viewportWidth);
  expect(browserZoomLayout.controls.every((control) => control.width > 0 && control.height > 0)).toBe(
    true,
  );
  await page.getByLabel("Email", { exact: true }).focus();
  await expect(page.getByLabel("Email", { exact: true })).toBeFocused();
  await browserZoom.send("Emulation.setPageScaleFactor", { pageScaleFactor: 1 });
  await browserZoom.detach();

  await page.getByLabel("Email", { exact: true }).focus();
  await page.keyboard.type("alice@example.com");
  await page.keyboard.press("Tab");
  await page.keyboard.type(secret);
  await page.keyboard.press("Enter");

  await expect(page.getByTestId("registry-list")).toBeVisible();
  expect(await page.content()).not.toContain(secret);
  expect(observed.consoleMessages.join("\n")).not.toContain(secret);
  expect(observed.consoleErrors).toEqual([]);
  expect(observed.pageErrors).toEqual([]);
  expect(externalRequests(observed.requests)).toEqual([]);
});
