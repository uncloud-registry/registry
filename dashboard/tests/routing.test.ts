import { describe, expect, it } from "vitest";
import { parseResumeRegistryId, parseRoute, registryIdForRoute } from "../lib/routing";

describe("parseResumeRegistryId", () => {
  it("accepts positive safe integer query values", () => {
    expect(parseResumeRegistryId("?resume=42")).toBe(42);
    expect(parseResumeRegistryId("?other=1&resume=9007199254740991")).toBe(Number.MAX_SAFE_INTEGER);
  });

  it.each(["", "?resume=", "?resume=0", "?resume=-1", "?resume=1.5", "?resume=1e2", "?resume=9007199254740992", "?resume=abc"])(
    "rejects invalid resume query %s", (search) => {
      expect(parseResumeRegistryId(search)).toBeUndefined();
    },
  );
});

describe("parseRoute", () => {
  it("parses each approved route exactly", () => {
    expect(parseRoute("/login")).toEqual({ kind: "login" });
    expect(parseRoute("/register")).toEqual({ kind: "register" });
    expect(parseRoute("/registries")).toEqual({ kind: "registries" });
    expect(parseRoute("/registries/new")).toEqual({ kind: "registries-new" });
    expect(parseRoute("/registries/7/repositories")).toEqual({
      kind: "registry-repositories",
      registryId: 7,
    });
    expect(parseRoute("/registries/42/repositories/org/app")).toEqual({ kind: "registry-repository", registryId: 42, repositoryName: "org/app" });
    expect(parseRoute("/registries/7/members")).toEqual({
      kind: "registry-members",
      registryId: 7,
    });
    expect(parseRoute("/registries/7/storage")).toEqual({
      kind: "registry-storage",
      registryId: 7,
    });
    expect(parseRoute("/registries/7/settings")).toEqual({
      kind: "registry-settings",
      registryId: 7,
    });
    expect(parseRoute("/accept")).toEqual({ kind: "accept" });
  });

  it.each([
    ["/login", { kind: "login" }],
    ["/register", { kind: "register" }],
    ["/registries", { kind: "registries" }],
    ["/registries/new", { kind: "registries-new" }],
    ["/registries/7/repositories", { kind: "registry-repositories", registryId: 7 }],
    ["/registries/7/members", { kind: "registry-members", registryId: 7 }],
    ["/registries/7/storage", { kind: "registry-storage", registryId: 7 }],
    ["/registries/7/settings", { kind: "registry-settings", registryId: 7 }],
    ["/accept", { kind: "accept" }],
  ] as const)("accepts exactly one trailing slash for %s", (path, route) => {
    expect(parseRoute(`${path}/`)).toEqual(route);
    expect(parseRoute(`${path}//`)).toEqual({ kind: "not-found" });
  });

  it("treats root and bare registry ids as unknown", () => {
    expect(parseRoute("/")).toEqual({ kind: "not-found" });
    expect(parseRoute("")).toEqual({ kind: "not-found" });
    expect(parseRoute("/registries/7")).toEqual({ kind: "not-found" });
    expect(parseRoute("/registries/7/")).toEqual({ kind: "not-found" });
    expect(parseRoute("/registries//")).toEqual({ kind: "not-found" });
  });

  it("rejects non-canonical positive registry ids", () => {
    for (const id of [
      "0",
      "00",
      "01",
      "007",
      "+1",
      "-1",
      "1.0",
      "1e2",
      "abc",
      "%31",
      "1%2F2",
      " 1",
      "1 ",
    ]) {
      expect(parseRoute(`/registries/${id}/members`)).toEqual({ kind: "not-found" });
    }
    expect(parseRoute("/registries/9007199254740993/members")).toEqual({
      kind: "not-found",
    });
  });

  it("rejects service prefixes and every unknown dashboard route", () => {
    for (const path of [
      "/api",
      "/api/v1/session",
      "/api/v1/registries/1",
      "/token",
      "/internal/health",
      "/livez",
      "/readyz",
      "/metrics",
      "/registries/7/repos",
      "/registries/7/member",
      "/login/extra",
      "/unknown",
      "/registries/new/extra",
    ]) {
      expect(parseRoute(path)).toEqual({ kind: "not-found" });
    }
  });

  it("rejects malformed or unsafe repository names", () => {
    for (const name of ["/app", "org//app", "org//", ".", "..", "org/../app", "org/./app", "org%2Fapp", "org%5Capp", "org\\app"]) {
      expect(parseRoute(`/registries/42/repositories/${name}`)).toEqual({ kind: "not-found" });
    }
  });

  it("maps repository pages to their registry", () => {
    expect(registryIdForRoute(parseRoute("/registries/42/repositories/org/app"))).toBe(42);
  });

  it("accepts repository names containing service-like segments", () => {
    for (const name of ["backend/api", "api/app", "org/metrics"]) {
      const route = parseRoute(`/registries/42/repositories/${name}`);
      expect(route).toMatchObject({ repositoryName: name });
      expect(registryIdForRoute(route)).toBe(42);
    }
  });

  it("classifies /accept without retaining or exposing its query token", () => {
    const route = parseRoute("/accept?token=super-secret-token");
    expect(route).toEqual({ kind: "accept" });
    expect(Object.keys(route)).toEqual(["kind"]);
    expect(JSON.stringify(route)).not.toContain("super-secret-token");
  });

  it("strips query strings and fragments from approved routes", () => {
    expect(parseRoute("/registries/5/settings?tab=storage")).toEqual({
      kind: "registry-settings",
      registryId: 5,
    });
    expect(parseRoute("/login#form")).toEqual({ kind: "login" });
    expect(parseRoute("https://example.com/login")).toEqual({ kind: "not-found" });
  });
});
