import { describe, expect, it } from "vitest";
import { parseRoute } from "../lib/routing";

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
