import { describe, expect, it } from "vitest";
import {
  validateRegistryEnsName,
  validateRegistryHost,
  validateRegistryName,
} from "../lib/registry";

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

describe("validateRegistryHost", () => {
  it("accepts any non-empty host up to 253 characters", () => {
    for (const valid of ["docs.example.com", "a", "x".repeat(253)]) {
      expect(validateRegistryHost(valid), JSON.stringify(valid)).toBeNull();
    }
  });

  it("rejects an empty or over-long host", () => {
    expect(validateRegistryHost("")).not.toBeNull();
    expect(validateRegistryHost("x".repeat(254))).not.toBeNull();
  });
});

describe("validateRegistryEnsName", () => {
  it("accepts any non-empty ENS name up to 253 characters", () => {
    for (const valid of ["team-docs.eth", "a", "x".repeat(253)]) {
      expect(validateRegistryEnsName(valid), JSON.stringify(valid)).toBeNull();
    }
  });

  it("rejects an empty or over-long ENS name", () => {
    expect(validateRegistryEnsName("")).not.toBeNull();
    expect(validateRegistryEnsName("x".repeat(254))).not.toBeNull();
  });
});
