import { expect, test } from "@playwright/test";
import { body, chain, installAuthenticated, members, navigate, parsed, quote, registries, stamps } from "./support/fixture-mocks";
import { registryList } from "../lib/api/fixtures";

async function installRegistry(page: Parameters<typeof installAuthenticated>[0]): Promise<void> {
  await installAuthenticated(page);
  await page.route("**/api/v1/registries/42", (route) => body(route, 200, parsed("RegistryDetail", registries.registryDetail)));
  await page.route("**/api/v1/chain", (route) => body(route, 200, parsed("Chain", chain.mainnetChain)));
  await page.route("**/api/v1/registries/42/members", (route) => body(route, 200, parsed("MemberList", members.memberList)));
  await page.route("**/api/v1/registries/42/stamps", (route) => body(route, 200, parsed("StampList", stamps.stampList)));
  await page.route("**/api/v1/registries", (route) => body(route, 200, { ...registryList, registries: [...registryList.registries, { ...registryList.registries[0], id: 43, slug: "second" }] }));
}

test("keyboard focus, semantic states, and dialog trap are deterministic", async ({ page }) => {
  const errors: string[] = [];
  const consoleErrors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  page.on("console", (message) => { if (message.type() === "error") consoleErrors.push(message.text()); });
  await installRegistry(page);
  await page.goto("/");
  await expect(page.getByTestId("skip-link")).toHaveCount(1);
  await page.locator(".skip-link").focus();
  await expect(page.locator(".skip-link")).toBeFocused();
  await page.locator(".skip-link").press("Enter");
  await expect(page.locator("#main-content")).toBeFocused();
  await navigate(page, "/registries/42/members");
  await expect(page.locator('[data-testid="registry-shell"] h1')).toBeFocused();
  await expect(page.getByRole("region", { name: "Pending invites" })).toBeVisible();
  await expect(page.getByRole("region", { name: "Pending invites" })).toContainText("No pending invites.");
  const changeRole = page.getByRole("button", { name: "Change role" });
  await changeRole.click();
  const dialog = page.getByRole("dialog");
  await expect(dialog).toBeVisible();
  await expect(dialog.locator("select")).toBeFocused();
  await page.keyboard.press("Shift+Tab");
  await expect(dialog.getByRole("button", { name: "Cancel" })).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(dialog.locator("select")).toBeFocused();
  await page.keyboard.press("Shift+Tab");
  await expect(dialog.getByRole("button", { name: "Cancel" })).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(dialog).toBeHidden();
  await expect(changeRole).toBeFocused();
  expect(errors).toEqual([]);
  expect(consoleErrors).toEqual([]);
});

test("registry switcher follows menu keyboard navigation", async ({ page }) => {
  await installRegistry(page);
  await page.goto("/registries/42/members");
  const trigger = page.getByRole("button", { name: "team-docs" });
  await trigger.click();
  const menu = page.getByRole("menu");
  await expect(menu).toBeVisible();
  await expect(menu.getByRole("menuitem").first()).toBeFocused();
  await menu.press("End");
  await expect(menu.getByRole("menuitem").last()).toBeFocused();
  await menu.press("Escape");
  await expect(trigger).toBeFocused();
  await expect(menu).toBeHidden();
});

test("dialog wraps in both directions and suppresses Escape while pending", async ({ page }) => {
  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("console", (message) => { if (message.type() === "error") consoleErrors.push(message.text()); });
  await installRegistry(page);
  let release!: () => void;
  const held = new Promise<void>((resolve) => { release = resolve; });
  await page.route("**/api/v1/registries/42/members/8", async (route) => {
    expect(route.request().method()).toBe("PATCH");
    await held;
    return body(route, 200, parsed("Member", members.writerMember));
  });
  await page.goto("/");
  await navigate(page, "/registries/42/members");
  const opener = page.getByRole("button", { name: "Change role" });
  await opener.click();
  const dialog = page.getByRole("dialog");
  const cancel = dialog.getByRole("button", { name: "Cancel" });
  const save = dialog.getByRole("button", { name: "Save role" });
  await expect(dialog.locator("select")).toBeFocused();
  await page.keyboard.press("Shift+Tab");
  await expect(cancel).toBeFocused();
  await page.keyboard.press("Shift+Tab");
  await expect(save).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(cancel).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(dialog.locator("select")).toBeFocused();
  await dialog.locator("select").selectOption("reader");
  await save.click();
  await expect(dialog).toBeVisible();
  await expect(dialog.locator('button[type="submit"]')).toHaveText("Saving…");
  await expect(dialog.locator('button[type="submit"]')).toBeDisabled();
  await page.keyboard.press("Escape");
  await expect(dialog).toBeVisible();
  release();
  await expect(dialog).toBeHidden();
  await expect(opener).toBeFocused();
  await expect(page.getByText("Policy update pending")).toBeVisible();
  expect(pageErrors).toEqual([]);
  expect(consoleErrors).toEqual([]);
});

test("route and error focus, visible focus, semantic status, and reduced motion are observable", async ({ page }) => {
  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("console", (message) => { if (message.type() === "error") consoleErrors.push(message.text()); });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await installRegistry(page);
  await page.goto("/");
  await navigate(page, "/registries/42/members");
  await expect(page.locator('[data-testid="registry-shell"] h1')).toBeFocused();
  const focus = await page.locator('[data-testid="registry-shell"] h1').evaluate((node) => {
    const style = getComputedStyle(node);
    return { outlineStyle: style.outlineStyle, outlineWidth: style.outlineWidth };
  });
  expect(focus.outlineStyle).not.toBe("none");
  expect(Number.parseFloat(focus.outlineWidth)).toBeGreaterThan(0);
  const status = page.getByTestId("storage-banner");
  await expect(status).toHaveRole("status");
  await expect(status).toContainText(/Storage is healthy|Storage needs attention/);
  await navigate(page, "/login");
  await page.getByTestId("auth-submit").click();
  await expect(page.getByTestId("auth-error-summary")).toBeFocused();
  const motion = await page.getByTestId("auth-submit").evaluate((node) => {
    const style = getComputedStyle(node);
    return { animation: style.animationDuration, transition: style.transitionDuration };
  });
  expect(Number.parseFloat(motion.animation)).toBeLessThanOrEqual(0.01);
  expect(motion.transition.split(",").every((duration) => Number.parseFloat(duration) <= 0.01)).toBe(true);
  expect(pageErrors).toEqual([]);
  expect(consoleErrors).toEqual([]);
});

test("populated tables, quote, dialogs, and 320 CSS-pixel reflow stay bounded", async ({ page }) => {
  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("console", (message) => { if (message.type() === "error") consoleErrors.push(message.text()); });
  const expectBounded = async () => {
    const metrics = await page.evaluate(() => {
      const documentWidth = document.documentElement.clientWidth;
      const fixed = [...document.querySelectorAll<HTMLElement>("main, .registry-toolbar, .registry-card, .state-panel, [data-testid=auth-form], [data-testid=accept-invite], .dialog, .wizard-quote-panel")]
        .filter((node) => node.getBoundingClientRect().height > 0)
        .map((node) => ({ right: node.getBoundingClientRect().right, left: node.getBoundingClientRect().left }));
      const tables = [...document.querySelectorAll<HTMLElement>("[data-testid=member-table] table")].map((node) => ({
        left: node.parentElement!.getBoundingClientRect().left,
        right: node.parentElement!.getBoundingClientRect().right,
        scrollWidth: node.parentElement!.scrollWidth,
        clientWidth: node.parentElement!.clientWidth,
      }));
      return { documentWidth, documentScrollWidth: document.documentElement.scrollWidth, fixed, tables };
    });
    expect(metrics.documentScrollWidth).toBeLessThanOrEqual(metrics.documentWidth + 1);
    expect(metrics.fixed.every(({ left, right }) => left >= -1 && right <= metrics.documentWidth + 1)).toBe(true);
    expect(metrics.tables.every(({ left, right, scrollWidth, clientWidth }) => left >= -1 && right <= metrics.documentWidth + 1 && scrollWidth >= clientWidth)).toBe(true);
  };
  await installRegistry(page);
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.route("**/api/v1/registries/42/repos", (route) => body(route, 200, parsed("RepositoryList", { registryId: 42, repositories: [] })));
  await page.route("**/api/v1/registries", (route) => route.request().method() === "GET"
    ? body(route, 200, parsed("RegistryList", registries.registryList))
    : body(route, 201, parsed("RegistryDetail", registries.registryDetail)));
  await page.route("**/api/v1/registries/42/quote", (route) => body(route, 200, parsed("RegistryQuote", { ...(quote.registryQuote as Record<string, unknown>) })));
  await page.goto("/");
  await page.setViewportSize({ width: 640, height: 720 });
  await navigate(page, "/registries/42/members");
  await expect(page.getByTestId("member-table")).toBeVisible();
  await navigate(page, "/registries/42/repositories");
  await expect(page.getByTestId("repository-table")).toBeVisible();
  await navigate(page, "/registries/42/storage");
  await expect(page.getByTestId("stamp-table")).toBeVisible();
  await navigate(page, "/registries/new");
  await page.getByTestId("wizard-name-input").fill("team-docs");
  await page.getByTestId("wizard-name-submit").click();
  await expect(page.getByTestId("wizard-quote")).toBeVisible();
  await page.setViewportSize({ width: 320, height: 720 });
  await expectBounded();
  await navigate(page, "/registries/42/members");
  await expect(page.getByTestId("member-table")).toBeVisible();
  await expectBounded();
  await page.getByRole("button", { name: "Invite member" }).click();
  await expect(page.getByRole("dialog")).toBeVisible();
  await expectBounded();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).toBeHidden();
  await navigate(page, "/registries/42/repositories");
  await expect(page.getByTestId("repository-table")).toBeVisible();
  await expectBounded();
  await navigate(page, "/registries/42/storage");
  await expect(page.getByTestId("stamp-table")).toBeVisible();
  await expectBounded();
  expect(pageErrors).toEqual([]);
  expect(consoleErrors).toEqual([]);
});

test("200% reflow is represented by a 640-to-320 CSS-pixel viewport change", async ({ page }) => {
  await installAuthenticated(page);
  await page.route("**/api/v1/registries", (route) => body(route, 200, parsed("RegistryList", registries.registryList)));
  await page.goto("/");
  await page.setViewportSize({ width: 640, height: 720 });
  await navigate(page, "/registries");
  await expect(page.getByTestId("registry-list")).toBeVisible();
  const baseline = await page.evaluate(() => ({ width: document.documentElement.clientWidth, scrollWidth: document.documentElement.scrollWidth }));
  await page.setViewportSize({ width: 320, height: 720 });
  const reflow = await page.evaluate(() => ({ width: document.documentElement.clientWidth, scrollWidth: document.documentElement.scrollWidth }));
  expect(baseline.width).toBe(640);
  expect(reflow.width).toBe(320);
  expect(reflow.scrollWidth).toBeLessThanOrEqual(321);
});

test("repository commands support keyboard copy and 320px reflow", async ({ page, context }) => {
  const consoleErrors: string[] = [];
  page.on("console", (message) => { if (message.type() === "error") consoleErrors.push(message.text()); });
  await context.grantPermissions(["clipboard-read", "clipboard-write"]);
  await installRegistry(page);
  await page.goto("/registries/42/repositories/org/app");
  const copy = page.getByRole("button", { name: "Copy Pull", exact: true });
  await expect(copy).toBeVisible();
  await copy.focus();
  await expect(copy).toBeFocused();
  const focus = await copy.evaluate((node) => getComputedStyle(node).outlineStyle);
  expect(focus).not.toBe("none");
  await copy.press("Enter");
  await expect(page.locator('[aria-live="polite"]', { hasText: "Copied" })).toBeVisible();
  expect(await page.evaluate(() => navigator.clipboard.readText())).toBe("docker pull docs.example.com/org/app:latest");
  await page.setViewportSize({ width: 320, height: 720 });
  await expect(page.getByTestId("repository-page")).toBeVisible();
  const width = await page.evaluate(() => ({ viewport: document.documentElement.clientWidth, content: document.documentElement.scrollWidth }));
  expect(width.content).toBeLessThanOrEqual(width.viewport + 1);
  expect(consoleErrors).toEqual([]);
});
