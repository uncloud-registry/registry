import { existsSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { expect, test } from "@playwright/test";
import { inviteAcceptResult, mainnetChain, memberList, registryList, repositoryList, stampList, tagPage } from "../lib/api/fixtures";

const origin = "http://127.0.0.1:4318";
const sessionFixture = JSON.parse(
  readFileSync(
    fileURLToPath(new URL("../../api/fixtures/session-authenticated.json", import.meta.url)),
    "utf8",
  ),
) as { authenticatedSession: unknown };

const registriesFixture = JSON.parse(
  readFileSync(
    fileURLToPath(new URL("../../api/fixtures/registries.json", import.meta.url)),
    "utf8",
  ),
) as { registryDetail: Record<string, unknown> };

function registryDetailFor(registryId: number): Record<string, unknown> {
  return {
    ...registriesFixture.registryDetail,
    registry: { ...(registriesFixture.registryDetail.registry as object), id: registryId },
    lifecycle: {
      ...(registriesFixture.registryDetail.lifecycle as object),
      registryId,
      state: "ready",
      operationState: "succeeded",
    },
    operation: null,
  };
}

function sameOriginOnly(requests: string[]): string[] {
  return requests.filter((url) => {
    if (url.startsWith("data:") || url.startsWith("blob:")) return false;
    return new URL(url).origin !== origin;
  });
}

test("bootstraps a mocked session and classifies only approved routes", async ({
  page,
}, testInfo) => {
  const requests: string[] = [];
  const consoleErrors: string[] = [];
  const pageErrors: string[] = [];

  page.on("request", (request) => requests.push(request.url()));
  page.on("console", (message) => {
    if (message.type() === "error") consoleErrors.push(message.text());
  });
  page.on("pageerror", (error) => pageErrors.push(error.message));

  await page.route("**/api/v1/session", (route) =>
    route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify(sessionFixture.authenticatedSession),
    }),
  );

  let registryFetches = 0;
  await page.route("**/api/v1/registries/7", (route) => {
    registryFetches += 1;
    return route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify(registryDetailFor(7)),
    });
  });
  await page.route("**/api/v1/chain", (route) =>
    route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(mainnetChain) }),
  );
  await page.route("**/api/v1/registries/7/members", (route) =>
    route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ ...memberList, registryId: 7 }) }),
  );
  await page.route("**/api/v1/registries/7/invites", (route) =>
    route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ registryId: 7, invites: [] }) }),
  );
  await page.route("**/api/v1/registries/7/stamps", (route) =>
    route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ ...stampList, registryId: 7 }) }),
  );
  await page.route("**/api/v1/registries", (route) =>
    route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(registryList) }),
  );
  // The home table fetches per-registry repository counts.
  await page.route("**/api/v1/registries/*/repos", (route) =>
    route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(repositoryList) }),
  );
  // The repository page lists tags.
  await page.route(/\/api\/v1\/registries\/\d+\/repos\/.+\/tags(?:\?.*)?$/, (route) =>
    route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ ...tagPage, registryId: 7, repository: "org/app" }) }),
  );
  await page.route("**/api/v1/invites/accept", (route) =>
    route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(inviteAcceptResult) }),
  );

  await page.goto("/");
  await expect(page.getByTestId("session-user")).toHaveText("alice@example.com");
  await expect(page.getByTestId("route-not-found")).toBeVisible();

  const navigate = async (path: string) => {
    await page.evaluate((next) => {
      window.history.pushState({}, "", next);
      window.dispatchEvent(new PopStateEvent("popstate"));
    }, path);
  };

  await navigate("/login");
  await expect(page.getByTestId("route-login")).toBeVisible();

  await navigate("/registries/7/members");
  await expect(page.locator('[data-testid="registry-shell"] h1')).toHaveText("Registry 7");
  await expect(page.getByTestId("member-table")).toBeVisible();
  await expect.poll(() => registryFetches).toBe(2);

  await page.goto("/registries/7/members/");
  await expect(page.locator('[data-testid="registry-shell"] h1')).toHaveText("Registry 7");
  await expect(page.getByTestId("member-table")).toBeVisible();
  await expect(page.locator('[data-testid="registry-shell"] h1')).toBeFocused();
  await page.goto("/registries/7/repositories/org/app");
  await expect(page.getByTestId("route-registry-repository")).toBeVisible();
  await expect(page.locator('[data-testid="registry-shell"] h1')).toHaveText("org/app");
  await expect(page.locator('[data-testid="registry-shell"] header').getByRole("link", { name: "Repositories" })).toHaveAttribute("href", "/registries/7/repositories");
  const trailingSlashRoutes = ["/login/", "/register/", "/registries/", "/accept/"];
  for (const path of trailingSlashRoutes) {
    await page.goto(path);
    await expect(page.getByTestId(path === "/login/" ? "route-login" : path === "/register/" ? "route-register" : path === "/registries/" ? "route-registries" : "route-accept")).toBeVisible();
  }

  await navigate("/accept?token=top-secret-invite");
  await expect(page.getByTestId("route-accept")).toBeVisible();
  await expect(page.getByRole("heading", { name: "Invitation accepted", exact: true })).toBeVisible();
  expect(page.url()).not.toContain("top-secret-invite");
  const redactedDocument = await page.evaluate(() => ({
    html: document.documentElement.outerHTML,
    text: document.body.innerText,
  }));
  expect(redactedDocument.html).not.toContain("top-secret-invite");
  expect(redactedDocument.text).not.toContain("top-secret-invite");
  const screenshotPath = testInfo.outputPath("accept-redacted.png");
  await page.screenshot({ path: screenshotPath });
  expect(existsSync(screenshotPath)).toBe(true);
  await expect(page.locator("body")).not.toContainText("top-secret-invite");
  expect(await page.content()).not.toContain("top-secret-invite");
  expect(requests.join("\n")).not.toContain("top-secret-invite");
  expect(consoleErrors.join("\n")).not.toContain("top-secret-invite");

  await navigate("/api/v1/session");
  await expect(page.getByTestId("route-not-found")).toBeVisible();

  await navigate("/registries/0/settings");
  await expect(page.getByTestId("route-not-found")).toBeVisible();

  expect(sameOriginOnly(requests)).toEqual([]);
  expect(consoleErrors).toEqual([]);
  expect(pageErrors).toEqual([]);
});

test("renders anonymous state when the mocked session returns 401", async ({ page }) => {
  const pageErrors: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));

  await page.route("**/api/v1/session", (route) =>
    route.fulfill({
      status: 401,
      contentType: "application/json",
      body: JSON.stringify({
        error: { code: "unauthenticated", message: "no session", retryable: false },
      }),
    }),
  );

  await page.goto("/");
  await expect(page.getByTestId("session-anonymous")).toBeVisible();
  await expect(page.getByTestId("route-not-found")).toBeVisible();
  expect(pageErrors).toEqual([]);
});
