import { expect, test } from "@playwright/test";

const origin = "http://127.0.0.1:4318";

test("static export boots with no console errors and no live network requests", async ({
  page,
}) => {
  const consoleErrors: string[] = [];
  const pageErrors: string[] = [];
  const requests: string[] = [];

  page.on("console", (message) => {
    if (message.type() === "error") consoleErrors.push(message.text());
  });
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("request", (request) => requests.push(request.url()));

  await page.route("**/api/v1/session", (route) =>
    route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify({
        user: { id: 1, email: "smoke@example.com", createdAt: "2026-10-01T00:00:00Z" },
        csrfToken: "smoke-csrf-token",
      }),
    }),
  );

  await page.goto("/");
  await expect(page.getByTestId("smoke-heading")).toBeVisible();
  await expect(page.getByTestId("smoke-status")).toContainText(
    "No live network requests",
  );

  const external = requests.filter((url) => {
    if (url.startsWith("data:") || url.startsWith("blob:")) return false;
    return new URL(url).origin !== origin;
  });

  expect(external).toEqual([]);
  expect(consoleErrors).toEqual([]);
  expect(pageErrors).toEqual([]);
});
