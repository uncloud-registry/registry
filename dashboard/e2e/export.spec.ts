import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { expect, test } from "@playwright/test";

const indexPath = fileURLToPath(new URL("../out/index.html", import.meta.url));
const html = readFileSync(indexPath, "utf8");

function tags(markup: string, name: string): string[] {
  return [...markup.matchAll(new RegExp(`<${name}\\b[^>]*>`, "gi"))].map(
    (match) => match[0],
  );
}

function attribute(tag: string, name: string): string | null {
  const match = tag.match(new RegExp(`\\b${name}="([^"]*)"`, "i"));
  return match ? (match[1] ?? null) : null;
}

function collectNextAssets(markup: string): string[] {
  const scripts = tags(markup, "script")
    .map((tag) => attribute(tag, "src"))
    .filter((value): value is string => value !== null);
  const stylesheets = tags(markup, "link")
    .filter((tag) => {
      const rel = (attribute(tag, "rel") ?? "").split(/\s+/);
      const href = attribute(tag, "href") ?? "";
      return rel.includes("stylesheet") || href.includes("_next");
    })
    .map((tag) => attribute(tag, "href"))
    .filter((value): value is string => value !== null);
  return [...scripts, ...stylesheets];
}

function assetViolations(markup: string): string[] {
  const assets = collectNextAssets(markup);
  if (assets.length === 0) return ["no Next assets found"];
  const violations: string[] = [];
  for (const url of assets) {
    if (/^[a-z][a-z0-9+.-]*:\/\//i.test(url)) {
      violations.push(`absolute host: ${url}`);
    } else if (url.startsWith("//")) {
      violations.push(`protocol-relative: ${url}`);
    } else if (!url.startsWith("/_next/")) {
      violations.push(`not origin-root /_next/: ${url}`);
    } else if (/^\/[^/]+\/_next\//.test(url)) {
      violations.push(`prefixed base path: ${url}`);
    }
    if (url === "/ui" || url.startsWith("/ui/")) {
      violations.push(`legacy /ui prefix: ${url}`);
    }
  }
  return violations;
}

const relativeMutation = html.replace('src="/_next/', 'src="_next/');
const nonNextRelativeMutation = html.replace(
  /<script src="\/_next\//,
  '<script src="static/chunks/',
);
const absoluteHostMutation = html.replace(
  /="\/_next\//g,
  '="https://cdn.example.com/_next/',
);
const prefixedMutation = html.replace(/="\/_next\//g, '="/dashboard/_next/');

test.describe("static export asset paths", () => {
  test("loads every Next asset from the deployment origin root", () => {
    const assets = collectNextAssets(html);
    expect(assets.length).toBeGreaterThan(0);
    expect(assets.filter((url) => !url.startsWith("/_next/"))).toEqual([]);
    expect(assetViolations(html)).toEqual([]);
  });

  test("flags a relative _next asset", () => {
    expect(assetViolations(relativeMutation)).not.toEqual([]);
  });

  test("flags a non-_next relative asset", () => {
    expect(assetViolations(nonNextRelativeMutation)).not.toEqual([]);
  });

  test("flags an absolute host and a protocol-relative URL", () => {
    expect(assetViolations(absoluteHostMutation)).not.toEqual([]);
    expect(assetViolations(html.replace(/="\/_next\//g, '="//cdn/_next/'))).not.toEqual([]);
  });

  test("flags a prefixed base path and the legacy /ui prefix", () => {
    expect(assetViolations(prefixedMutation)).not.toEqual([]);
    expect(assetViolations(html.replace(/="\/_next\//g, '="/ui/_next/'))).not.toEqual([]);
  });

  test("requires at least one Next asset", () => {
    expect(assetViolations("<html><head></head><body></body></html>")).not.toEqual([]);
  });
});
