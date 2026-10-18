import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { expect, test } from "@playwright/test";

const indexPath = fileURLToPath(new URL("../out/index.html", import.meta.url));
const html = readFileSync(indexPath, "utf8");
const references = [...html.matchAll(/(?:href|src)="([^"]+)"/g)].map(
  (match) => match[1] ?? "",
);

test.describe("static export asset paths", () => {
  test("loads Next.js assets from the deployment origin root", () => {
    expect(references.length).toBeGreaterThan(0);
    expect(references.some((url) => url.startsWith("/_next/"))).toBe(true);
  });

  test("never hard-codes a deployment host or protocol-relative URL", () => {
    expect(references.filter((url) => /^[a-z][a-z0-9+.-]*:\/\//i.test(url))).toEqual([]);
    expect(references.filter((url) => url.startsWith("//"))).toEqual([]);
  });

  test("never uses the legacy /ui prefix or a non-root base path", () => {
    expect(references.filter((url) => url === "/ui" || url.startsWith("/ui/"))).toEqual(
      [],
    );
    expect(references.filter((url) => /^\/[^/]+\/_next\//.test(url))).toEqual([]);
  });
});
