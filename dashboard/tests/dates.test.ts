import { describe, expect, it } from "vitest";
import { formatTimestamp } from "../lib/dates";

describe("formatTimestamp", () => {
  it("formats ISO timestamps in UTC", () => {
    expect(formatTimestamp("2026-12-17T11:00:00Z")).toBe("17 Dec 2026, 11:00 UTC");
    expect(formatTimestamp("2026-12-17T23:30:00.000000123Z")).toBe("17 Dec 2026, 23:30 UTC");
  });

  it("returns unparseable input unchanged", () => {
    expect(formatTimestamp("not-a-date")).toBe("not-a-date");
  });
});
