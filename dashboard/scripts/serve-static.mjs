import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { extname, join, normalize, sep } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../out/", import.meta.url));
const port = Number(process.env.PORT ?? "4318");
const host = process.env.HOST ?? "127.0.0.1";

const contentTypes = new Map([
  [".html", "text/html; charset=utf-8"],
  [".css", "text/css; charset=utf-8"],
  [".js", "text/javascript; charset=utf-8"],
  [".mjs", "text/javascript; charset=utf-8"],
  [".json", "application/json; charset=utf-8"],
  [".svg", "image/svg+xml"],
  [".ico", "image/x-icon"],
  [".png", "image/png"],
  [".woff2", "font/woff2"],
  [".txt", "text/plain; charset=utf-8"],
]);

function resolveRequestPath(urlPath) {
  const decoded = decodeURIComponent((urlPath ?? "/").split("?")[0] ?? "/");
  const relative = normalize(decoded).replace(/^[/\\]+/, "");
  if (relative === ".." || relative.startsWith(`..${sep}`)) return null;
  const candidate = join(root, relative);
  return candidate.startsWith(root) ? candidate : null;
}

async function readFirst(candidates) {
  for (const candidate of candidates) {
    try {
      return { file: candidate, body: await readFile(candidate) };
    } catch {
      // Fall through to the next candidate.
    }
  }
  return null;
}

function isDashboardShellPath(urlPath) {
  const path = (urlPath ?? "/").split("?")[0];
  // Mirrors internal/controlplane/dashboard.go isDashboardShellPath.
  if (/^\/registries\/[1-9][0-9]*\/repositories\/[a-z0-9][a-z0-9._-]*(\/[a-z0-9][a-z0-9._-]*)*\/?$/.test(path)) {
    return !path.includes("..") && path.split("/repositories/")[1].replace(/\/$/, "").length <= 200;
  }
  return /^\/(login|register|registries(?:\/new|\/[1-9][0-9]*\/(repositories|members|storage|settings))?|accept)\/?$/.test(path);
}

const server = createServer(async (request, response) => {
  const resolved = resolveRequestPath(request.url);
  if (!resolved) {
    response.writeHead(403, { "content-type": "text/plain; charset=utf-8" });
    response.end("forbidden");
    return;
  }
  const candidates = resolved.endsWith(sep)
    ? [join(resolved, "index.html")]
    : [resolved, join(resolved, "index.html")];
  const found = await readFirst(
    isDashboardShellPath(request.url) ? [...candidates, join(root, "index.html")] : candidates,
  );
  if (!found) {
    response.writeHead(404, { "content-type": "text/plain; charset=utf-8" });
    response.end("not found");
    return;
  }
  const type = contentTypes.get(extname(found.file)) ?? "application/octet-stream";
  response.writeHead(200, { "content-type": type });
  response.end(found.body);
});

server.listen(port, host, () => {
  console.log(`serving static export at http://${host}:${port}/`);
});
