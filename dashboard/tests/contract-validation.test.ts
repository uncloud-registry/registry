import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  authenticatedSession,
  memberList,
  registryDetail,
  registryQuote,
  registrySummary,
  sentInvite,
  sessionUser,
} from "../lib/api/fixtures";
import {
  ContractValidationError,
  DECIMAL_STRING_PATTERN,
  isDecimalString,
  isRequest,
  isSchema,
  parseDecimalString,
  parseRequest,
  parseSchema,
} from "../lib/api/types";
import type { User } from "../lib/api/types";

const fixturesSource = readFileSync(join(process.cwd(), "lib", "api", "fixtures.ts"), "utf8");
const generatedTypesSource = readFileSync(join(process.cwd(), "lib", "api", "types.ts"), "utf8");

describe("DecimalString", () => {
  it("accepts canonical base-unit decimal strings without numeric conversion", () => {
    expect(DECIMAL_STRING_PATTERN.test("0")).toBe(true);
    for (const value of ["0", "1", "1000000000000000000", "999999999999999999999999"]) {
      const parsed = parseDecimalString(value);
      expect(parsed).toBe(value);
      expect(typeof parsed).toBe("string");
      expect(isDecimalString(parsed)).toBe(true);
    }
  });

  it.each(["-1", "+1", " 1", "1 ", "1.5", "1e3", "01", "007", "0x10", "", "1_000"])(
    "rejects non-canonical input %j",
    (value) => {
      expect(isDecimalString(value)).toBe(false);
      expect(() => parseDecimalString(value)).toThrow(ContractValidationError);
    },
  );

  it("rejects non-string values without converting numbers or bigints", () => {
    expect(isDecimalString(1)).toBe(false);
    expect(() => parseDecimalString(1)).toThrow(ContractValidationError);
    expect(() => parseDecimalString(0n)).toThrow(ContractValidationError);
    expect(() => parseDecimalString(null)).toThrow(ContractValidationError);
    expect(() => parseDecimalString(undefined)).toThrow(ContractValidationError);
  });
});

describe("generated schema validator", () => {
  it("accepts every canonical fixture under its schema", () => {
    expect(isSchema("RegistrySummary", registrySummary)).toBe(true);
    expect(isSchema("RegistryDetail", registryDetail)).toBe(true);
    expect(isSchema("RegistryQuote", registryQuote)).toBe(true);
    expect(isSchema("Session", authenticatedSession)).toBe(true);
    expect(isSchema("MemberList", memberList)).toBe(true);
    expect(isSchema("InviteSent", sentInvite)).toBe(true);
    expect(isSchema("ErrorCode", "validation_failed")).toBe(true);
  });

  it("narrows parsed values to their declared type", () => {
    const parsed = parseSchema("RegistrySummary", registrySummary);
    expect(parsed.slug).toBe(registrySummary.slug);
    expect(parsed.defaultBatchId).toBe(registrySummary.defaultBatchId);
  });

  it("rejects a missing required property", () => {
    const withoutSlug: Record<string, unknown> = { ...registrySummary };
    delete withoutSlug.slug;
    expect(isSchema("RegistrySummary", withoutSlug)).toBe(false);
    expect(() => parseSchema("RegistrySummary", withoutSlug)).toThrow(
      ContractValidationError,
    );
    expect(() => parseSchema("RegistrySummary", withoutSlug)).toThrow(/required/);
  });

  it("rejects an extra property on a closed object", () => {
    expect(() => parseSchema("RegistrySummary", { ...registrySummary, extra: true })).toThrow(
      /additionalProperties/,
    );
  });

  it("rejects an out-of-enum value anywhere in the tree", () => {
    expect(() =>
      parseSchema("RegistrySummary", { ...registrySummary, lifecycleState: "nope" }),
    ).toThrow(/enum/);
    expect(() =>
      parseSchema("MemberList", {
        ...memberList,
        members: [{ ...memberList.members[0], role: "nope" }],
      }),
    ).toThrow(/enum/);
  });

  it("enforces nullable union branches", () => {
    expect(isSchema("RegistryDetail", { ...registryDetail, operation: null })).toBe(true);
    expect(() =>
      parseSchema("RegistryDetail", { ...registryDetail, operation: "not-an-operation" }),
    ).toThrow(ContractValidationError);
  });

  it("rejects a malformed decimal amount nested inside a DTO", () => {
    expect(() =>
      parseSchema("RegistryQuote", { ...registryQuote, totalBzz: "01" }),
    ).toThrow(/pattern/);
    expect(() =>
      parseSchema("RegistryQuote", { ...registryQuote, pricePerChunk: "-5" }),
    ).toThrow(/pattern/);
  });

  it("rejects wrong primitive types and malformed formats", () => {
    expect(() => parseSchema("RegistrySummary", { ...registrySummary, id: "42" })).toThrow(
      /type/,
    );
    expect(() =>
      parseSchema("User", {
        id: 1,
        email: "not-an-email",
        createdAt: "2026-01-01T00:00:00Z",
      }),
    ).toThrow(/format/);
    expect(() =>
      parseSchema("User", {
        id: 1,
        email: "a@b.com",
        createdAt: "not-a-date",
      }),
    ).toThrow(/format/);
  });
});

describe("sessionUser fixture", () => {
  it("is exported only after parsing through the generated User schema", () => {
    expect(fixturesSource).toContain('parseSchema("User", sessionJson.sessionUser)');
    expect(fixturesSource).not.toMatch(
      /export const sessionUser\s*=\s*sessionJson\.sessionUser\s*;/,
    );
  });

  it("exposes a validated User equal to the session's user", () => {
    const user: User = sessionUser;
    expect(isSchema("User", user)).toBe(true);
    expect(user).toEqual(authenticatedSession.user);
  });
});

describe("closed-object own-property semantics", () => {
  it("rejects own constructor and toString extra keys", () => {
    expect(() =>
      parseSchema("RegistrySummary", { ...registrySummary, constructor: "x" }),
    ).toThrow(/additionalProperties/);
    expect(() =>
      parseSchema("RegistrySummary", { ...registrySummary, toString: "x" }),
    ).toThrow(/additionalProperties/);
  });

  it("rejects a safely-created own __proto__ extra key", () => {
    const value: Record<string, unknown> = { ...registrySummary };
    Object.defineProperty(value, "__proto__", {
      value: { polluted: true },
      enumerable: true,
      configurable: true,
      writable: true,
    });
    expect(Object.prototype.hasOwnProperty.call(value, "__proto__")).toBe(true);
    expect(() => parseSchema("RegistrySummary", value)).toThrow(/additionalProperties/);
  });

  it("does not let an inherited property satisfy required", () => {
    const value = Object.assign(Object.create({ slug: "inherited" }), registrySummary) as Record<
      string,
      unknown
    >;
    delete value.slug;
    expect(Object.prototype.hasOwnProperty.call(value, "slug")).toBe(false);
    expect("slug" in value).toBe(true);
    expect(() => parseSchema("RegistrySummary", value)).toThrow(/required/);
  });
});

describe("int64 format", () => {
  it("emits format int64 into the generated schema descriptors", () => {
    expect(generatedTypesSource).toContain('"format":"int64"');
  });

  it("rejects non-safe int64 wire numbers in response DTOs", () => {
    expect(() => parseSchema("User", { ...sessionUser, id: 2 ** 53 })).toThrow(/int64/);
    expect(() => parseSchema("RegistryQuote", { ...registryQuote, sizeBytes: 1e20 })).toThrow(
      /int64/,
    );
    expect(() => parseSchema("RegistryQuote", { ...registryQuote, blocks: -(2 ** 53) })).toThrow(
      ContractValidationError,
    );
  });

  it("accepts safe int64 values and preserves minimum bounds", () => {
    expect(isSchema("User", { ...sessionUser, id: Number.MAX_SAFE_INTEGER })).toBe(true);
    expect(() => parseSchema("User", { ...sessionUser, id: 0 })).toThrow(/minimum/);
  });

  it("rejects non-safe int64 values through request parsers", () => {
    const base = {
      name: "media",
      mode: "dedicated",
      durationDays: 30,
      redundancy: "medium",
    };
    expect(isRequest("createRepository", { ...base, sizeBytes: 2 ** 53 })).toBe(false);
    expect(() => parseRequest("createRepository", { ...base, sizeBytes: 2 ** 53 })).toThrow(/int64/);
    expect(() => parseRequest("createRepository", { ...base, sizeBytes: 1e20 })).toThrow(/int64/);
  });
});

describe("request DTO parsers", () => {
  it("parses a management repository request and rejects dedicated-only fields", () => {
    expect(isRequest("createRepository", { name: "site", mode: "management" })).toBe(true);
    expect(() =>
      parseRequest("createRepository", {
        name: "site",
        mode: "management",
        sizeBytes: 1,
        durationDays: 30,
        redundancy: "medium",
      }),
    ).toThrow(ContractValidationError);
  });

  it("parses a dedicated repository request and requires its fields", () => {
    expect(
      isRequest("createRepository", {
        name: "media",
        mode: "dedicated",
        sizeBytes: 1,
        durationDays: 30,
        redundancy: "medium",
      }),
    ).toBe(true);
    expect(() =>
      parseRequest("createRepository", { name: "media", mode: "dedicated" }),
    ).toThrow(/required/);
  });

  it("applies an exact-object boundary to every request DTO", () => {
    expect(isRequest("createRegistry", { slug: "team", host: "h", ensName: "e" })).toBe(true);
    expect(() =>
      parseRequest("createRegistry", { slug: "team", host: "h", ensName: "e", extra: 1 }),
    ).toThrow(/additionalProperties/);
    expect(isRequest("startTopUp", { days: 30 })).toBe(true);
    expect(() => parseRequest("startTopUp", { days: 30, extra: 1 })).toThrow(
      /additionalProperties/,
    );
    expect(() => parseRequest("startTopUp", { days: 0 })).toThrow(/minimum/);
    expect(() => parseRequest("acceptInvite", { token: "short" })).toThrow(/minLength/);
    expect(() => parseRequest("updateMemberRole", { role: "nope" })).toThrow(/enum/);
  });
});
