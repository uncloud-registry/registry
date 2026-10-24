import { describe, expect, it } from "vitest";
import { registryIdentifiers, validateRegistryName } from "../lib/registry";

describe("validateRegistryName", () => {
  it("accepts the contract slug grammar", () => {
    for (const valid of ["a", "a1", "team-docs", "abc-123", "abc--def", "a".repeat(63)]) {
      expect(validateRegistryName(valid), valid).toBeNull();
    }
  });

  it("rejects anything outside the contract grammar", () => {
    for (const invalid of [
      "",
      "ABC",
      "abc_def",
      "a b",
      "-abc",
      "abc-",
      "a".repeat(64),
      "ab?c",
    ]) {
      expect(validateRegistryName(invalid), JSON.stringify(invalid)).not.toBeNull();
    }
  });
});

describe("registryIdentifiers", () => {
  it("derives host and ensName from the slug", () => {
    expect(registryIdentifiers("team-docs")).toEqual({
      slug: "team-docs",
      host: "team-docs.example.com",
      ensName: "team-docs.eth",
    });
  });
});
