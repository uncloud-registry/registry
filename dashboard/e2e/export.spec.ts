import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test } from "@playwright/test";

const outPath = fileURLToPath(new URL("../out/", import.meta.url));

function exportedHTML(root: string): Array<{ path: string; html: string }> {
  return readdirSync(root, { withFileTypes: true }).flatMap((entry) => {
    const path = join(root, entry.name);
    if (entry.isDirectory()) return exportedHTML(path);
    return entry.isFile() && entry.name.endsWith(".html")
      ? [{ path, html: readFileSync(path, "utf8") }]
      : [];
  });
}

const pages = exportedHTML(outPath);
const html = pages.find((page) => page.path === join(outPath, "index.html"))?.html ?? "";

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

function inlineContentViolations(markup: string): string[] {
  const violations: string[] = [];
  for (const script of tags(markup, "script")) {
    if (attribute(script, "src") === null) violations.push(`inline script: ${script}`);
  }
  if (tags(markup, "style").length > 0) violations.push("inline style");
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
  test("loads every Next asset in every exported page from the deployment origin root", () => {
    expect(pages.length).toBeGreaterThan(0);
    for (const page of pages) {
      const assets = collectNextAssets(page.html);
      expect(assets.length, page.path).toBeGreaterThan(0);
      expect(assets.filter((url) => !url.startsWith("/_next/")), page.path).toEqual([]);
      expect(assetViolations(page.html), page.path).toEqual([]);
      expect(inlineContentViolations(page.html), page.path).toEqual([]);
    }
  });

  test("detects a bad asset in a non-index exported page", () => {
    const nonIndex = pages.find((page) => page.path !== join(outPath, "index.html"));
    expect(nonIndex).toBeDefined();
    const mutated = nonIndex?.html.replace('src="/_next/', 'src="_next/') ?? "";
    expect(mutated).not.toBe(nonIndex?.html);
    expect(assetViolations(mutated)).not.toEqual([]);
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

  test("flags inline scripts and styles after export postprocessing", () => {
    expect(inlineContentViolations(`${html}<script>bootstrap()</script>`)).not.toEqual([]);
    expect(inlineContentViolations(`${html}<style>.app { color: red; }</style>`)).not.toEqual([]);
  });
});
