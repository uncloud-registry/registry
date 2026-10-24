import { describe, expect, it } from "vitest";
import {
  BZZ_DECIMALS,
  NATIVE_DECIMALS,
  formatBaseUnits,
  formatBzz,
  formatNative,
} from "../lib/amounts";

describe("amount constants", () => {
  it("pins BZZ and native decimals to the wire contract", () => {
    expect(BZZ_DECIMALS).toBe(16);
    expect(NATIVE_DECIMALS).toBe(18);
  });
});

describe("formatBaseUnits", () => {
  it("formats whole base units without a fractional suffix", () => {
    expect(formatBaseUnits("3400000000000000000000", 16)).toBe("340000");
    expect(formatBaseUnits("0", 18)).toBe("0");
    expect(formatBaseUnits("1", 0)).toBe("1");
  });

  it("formats fractional base units with trimmed trailing zeros", () => {
    expect(formatBaseUnits("1620000000000000", 16)).toBe("0.162");
    expect(formatBaseUnits("4200000000000000", 18)).toBe("0.0042");
    expect(formatBaseUnits("100000000000000000", 18)).toBe("0.1");
  });

  it("preserves every digit above Number.MAX_SAFE_INTEGER", () => {
    // 900719925474099312345678901234567890 is far above 2^53 - 1.
    expect(formatBaseUnits("900719925474099312345678901234567890", 18)).toBe(
      "900719925474099312.34567890123456789",
    );
  });

  it("rejects non-canonical base-unit strings", () => {
    expect(() => formatBaseUnits("", 18)).toThrow();
    expect(() => formatBaseUnits("12.5", 18)).toThrow();
    expect(() => formatBaseUnits("007", 18)).toThrow();
    expect(() => formatBaseUnits("-1", 18)).toThrow();
  });

  it("rejects invalid decimal counts", () => {
    expect(() => formatBaseUnits("1", -1)).toThrow();
    expect(() => formatBaseUnits("1", 1.5)).toThrow();
  });
});

describe("formatBzz / formatNative", () => {
  it("apply the pinned decimals", () => {
    expect(formatBzz("3400000000000000000000")).toBe("340000");
    expect(formatNative("4200000000000000")).toBe("0.0042");
  });
});
