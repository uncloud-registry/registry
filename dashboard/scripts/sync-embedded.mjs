import { cp, mkdir, readdir, readFile, rm } from "node:fs/promises";
import { createHash } from "node:crypto";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const dashboard = fileURLToPath(new URL("../", import.meta.url));
const source = join(dashboard, "out");
const target = process.env.EMBED_TARGET ?? join(dashboard, "..", "internal", "controlplane", "dashboard_dist");
const check = process.argv.includes("--check");

async function list(root, prefix = "") {
  const entries = await readdir(root, { withFileTypes: true });
  const result = [];
  for (const entry of entries) {
    const name = join(prefix, entry.name);
    if (entry.isDirectory()) result.push(...await list(join(root, entry.name), name));
    else result.push(name);
  }
  return result.sort();
}

const included = (name) => name === "index.html" || name.startsWith("_next/");
const sourceFiles = (await list(source)).filter(included);
const targetFiles = (await list(target).catch(() => [])).filter(included);
const shell = await readFile(join(source, "index.html"), "utf8");
if (/<script(?![^>]*\bsrc=)[^>]*>|<style(?:\s|>)/i.test(shell)) {
  throw new Error("dashboard shell contains inline script or style content");
}
if (/(?:src|href)=["'](?!\/|#)/i.test(shell)) {
  throw new Error("dashboard shell contains a non-origin-root asset reference");
}
async function digest(root, files) {
  const hash = createHash("sha256");
  for (const file of files) {
    hash.update(file);
    hash.update(await readFile(join(root, file)));
  }
  return hash.digest("hex");
}
if (check) {
  if (JSON.stringify(sourceFiles) !== JSON.stringify(targetFiles) || await digest(source, sourceFiles) !== await digest(target, targetFiles)) {
    throw new Error("embedded dashboard is stale or incomplete; run npm run sync:embedded");
  }
  process.exit(0);
}
await rm(target, { recursive: true, force: true });
await mkdir(target, { recursive: true });
for (const file of sourceFiles) {
  const destination = join(target, file);
  await mkdir(dirname(destination), { recursive: true });
  await cp(join(source, file), destination, { force: true });
}
