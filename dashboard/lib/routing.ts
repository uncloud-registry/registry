export type Route =
  | { readonly kind: "login" }
  | { readonly kind: "register" }
  | { readonly kind: "registries" }
  | { readonly kind: "registries-new" }
  | { readonly kind: "registry-repositories"; readonly registryId: number }
  | { readonly kind: "registry-repository"; readonly registryId: number; readonly repositoryName: string }
  | { readonly kind: "registry-members"; readonly registryId: number }
  | { readonly kind: "registry-storage"; readonly registryId: number }
  | { readonly kind: "registry-settings"; readonly registryId: number }
  | { readonly kind: "accept" }
  | { readonly kind: "not-found" };

export type RouteKind = Route["kind"];

const NOT_FOUND: Route = { kind: "not-found" };

const REGISTRY_SECTION_KINDS: Record<string, RouteKind> = {
  repositories: "registry-repositories",
  members: "registry-members",
  storage: "registry-storage",
  settings: "registry-settings",
};

const REGISTRY_SECTION_PATTERN = /^\/registries\/([^/]*)\/([^/]*)$/;
const REGISTRY_REPOSITORY_PATTERN = /^\/registries\/([^/]*)\/repositories\/(.+)$/;
const REPOSITORY_SEGMENT = /^[a-z0-9][a-z0-9._-]*$/;

/** Parses the optional wizard resume id from a location search string. */
export function parseResumeRegistryId(search: string): number | undefined {
  const raw = new URLSearchParams(search).get("resume");
  if (raw === null || !/^\d+$/.test(raw)) return undefined;
  const id = Number(raw);
  return Number.isSafeInteger(id) && id > 0 ? id : undefined;
}

/**
 * Service surfaces that coexist on the origin but are never dashboard routes.
 * Kept explicit so the exclusion is documented rather than incidental.
 */
export const SERVICE_PREFIXES = [
  "/api",
  "/token",
  "/internal",
  "/livez",
  "/readyz",
  "/metrics",
] as const;

function stripQueryAndFragment(input: string): string {
  const query = input.indexOf("?");
  const hash = input.indexOf("#");
  let end = input.length;
  if (query !== -1) end = Math.min(end, query);
  if (hash !== -1) end = Math.min(end, hash);
  return input.slice(0, end);
}

function canonicalPositiveId(raw: string): number | null {
  if (!/^[1-9][0-9]*$/.test(raw)) return null;
  const value = Number(raw);
  return Number.isSafeInteger(value) ? value : null;
}

function isServicePrefix(path: string): boolean {
  return SERVICE_PREFIXES.some(
    (prefix) => path === prefix || path.startsWith(`${prefix}/`),
  );
}

// Segments such as "api" are valid repository names; service prefixes only
// matter at the start of the path, which parseRoute rejects earlier.
function validRepositoryName(name: string): boolean {
  return name.length <= 200 && name.split("/").every((part) =>
    REPOSITORY_SEGMENT.test(part) && !part.includes(".."));
}

/**
 * Classifies exactly the approved dashboard routes. It never retains route
 * query strings, so the /accept token cannot leak through the returned value.
 */
export function parseRoute(input: string): Route {
  const rawPath = stripQueryAndFragment(input);
  if (rawPath.includes("//")) return NOT_FOUND;
  const path = rawPath.length > 1 && rawPath.endsWith("/") ? rawPath.slice(0, -1) : rawPath;
  if (!path.startsWith("/")) return NOT_FOUND;
  if (isServicePrefix(path)) return NOT_FOUND;

  switch (path) {
    case "/login":
      return { kind: "login" };
    case "/register":
      return { kind: "register" };
    case "/registries":
      return { kind: "registries" };
    case "/registries/new":
      return { kind: "registries-new" };
    case "/accept":
      return { kind: "accept" };
    default:
      break;
  }

  const repository = REGISTRY_REPOSITORY_PATTERN.exec(path);
  if (repository) {
    const registryId = canonicalPositiveId(repository[1]);
    if (registryId === null || !validRepositoryName(repository[2])) return NOT_FOUND;
    return { kind: "registry-repository", registryId, repositoryName: repository[2] };
  }

  const match = REGISTRY_SECTION_PATTERN.exec(path);
  if (!match) return NOT_FOUND;
  const [, rawId, section] = match;
  const kind = REGISTRY_SECTION_KINDS[section];
  if (!kind) return NOT_FOUND;
  const registryId = canonicalPositiveId(rawId);
  if (registryId === null) return NOT_FOUND;
  return { kind, registryId } as Route;
}

/**
 * Returns the registry id for registry detail routes, or null for every other
 * route. Used to decide whether the dashboard shell should run a poller.
 */
export function registryIdForRoute(route: Route): number | null {
  switch (route.kind) {
    case "registry-repositories":
    case "registry-repository":
    case "registry-members":
    case "registry-storage":
    case "registry-settings":
      return route.registryId;
    default:
      return null;
  }
}
