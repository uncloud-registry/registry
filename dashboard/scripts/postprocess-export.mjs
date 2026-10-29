import { createHash } from "node:crypto";
import { mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import { join, relative } from "node:path";

const root = new URL("../out/", import.meta.url);
const rootPath = root.pathname;
const chunks = join(rootPath, "_next", "static", "chunks");
await mkdir(chunks, { recursive: true });

async function files(dir) {
  const entries = await readdir(dir, { withFileTypes: true });
  const result = [];
  for (const entry of entries) {
    const file = join(dir, entry.name);
    if (entry.isDirectory()) result.push(...await files(file));
    else result.push(file);
  }
  return result;
}

function assetName(content, extension) {
  const digest = createHash("sha256").update(content).digest("hex").slice(0, 16);
  return `inline-${digest}.${extension}`;
}

for (const file of await files(rootPath)) {
  if (!file.endsWith(".html")) continue;
  let html = await readFile(file, "utf8");
  const inlineScripts = [...html.matchAll(/<script([^>]*)>([\s\S]*?)<\/script>/gi)];
  for (const [match, attrs, body] of inlineScripts) {
    if (/\bsrc\s*=/.test(attrs)) continue;
    const content = Buffer.from(body);
    const name = assetName(content, "js");
    await writeFile(join(chunks, name), content);
    html = html.replace(match, `<script${attrs} src="/_next/static/chunks/${name}"></script>`);
  }

  const inlineStyles = [...html.matchAll(/<style([^>]*)>([\s\S]*?)<\/style>/gi)];
  for (const [match, attrs, body] of inlineStyles) {
    if (/\bhref\s*=/.test(attrs)) continue;
    const content = Buffer.from(body);
    const name = assetName(content, "css");
    await writeFile(join(chunks, name), content);
    html = html.replace(match, `<link rel="stylesheet" href="/_next/static/chunks/${name}"${attrs}>`);
  }
  await writeFile(file, html);
}
