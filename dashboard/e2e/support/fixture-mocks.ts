import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import type { Page, Route } from "@playwright/test";
import { parseSchema } from "../../lib/api/types";

const root = (name: string) => JSON.parse(readFileSync(fileURLToPath(new URL(`../../../api/fixtures/${name}.json`, import.meta.url)), "utf8")) as Record<string, unknown>;
export const session = root("session-authenticated");
export const registries = root("registries");
export const naming = root("registry-naming");
export const chain = root("chain");
export const quote = root("quote");
export const lifecycle = root("registry-lifecycle");
export const members = root("members-invites");
export const repositories = root("repositories");
export const stamps = root("stamps");
export const errors = root("errors");

export function body(route: Route, status: number, value: unknown): Promise<void> {
  return route.fulfill({ status, contentType: "application/json", body: JSON.stringify(value) });
}

export function parsed<K extends Parameters<typeof parseSchema>[0]>(schema: K, value: unknown): unknown {
  return parseSchema(schema, value);
}

export async function installAuthenticated(page: Page): Promise<void> {
  // Registered first so specs can override repository listings per registry.
  const repositoryList = repositories.repositoryList as { registryId: number; repositories: Array<Record<string, unknown>> };
  const orgApp = { ...repositoryList.repositories[0], name: "org/app", lastPushAt: "2026-12-17T11:00:00Z" };
  await page.route("**/api/v1/registries/*/repos", (route) => body(route, 200, parsed("RepositoryList", { ...repositoryList, repositories: [...repositoryList.repositories, orgApp] })));
  await page.route(/\/api\/v1\/registries\/\d+\/repos\/.+\/tags(?:\?.*)?$/, (route) => body(route, 200, parsed("TagPage", { ...(repositories.tagPage as Record<string, unknown>), repository: decodeURI(new URL(route.request().url()).pathname.split("/repos/")[1].slice(0, -5)) })));
  await page.route(/\/api\/v1\/registries\/\d+\/invites$/, (route) => body(route, 200, parsed("PendingInviteList", { registryId: Number(new URL(route.request().url()).pathname.split("/")[4]), invites: [] })));
  await page.route("**/api/v1/registry-naming", (route) => body(route, 200, parsed("RegistryNaming", naming.withEns)));
  await page.route("**/api/v1/quote*", (route) => body(route, 200, parsed("StorageQuote", { ...Object.fromEntries(Object.entries(quote.registryQuote as Record<string, unknown>).filter(([key]) => key !== "registryId")), expiresAt: "2099-01-01T00:00:00Z" })));
  await page.route("**/api/v1/session", (route) => body(route, 200, parsed("Session", session.authenticatedSession)));
}

export async function navigate(page: Page, path: string): Promise<void> {
  await page.evaluate((next) => { window.history.pushState({}, "", next); window.dispatchEvent(new PopStateEvent("popstate")); }, path);
}
