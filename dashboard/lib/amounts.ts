/**
 * Precision-safe formatting of base-unit decimal strings. Amounts arrive from
 * the API as canonical base-unit decimal strings (JSON numbers cannot hold
 * token amounts) and are formatted only at the display edge. Every operation
 * uses `bigint`; nothing ever passes through JavaScript `number`, so values
 * above `Number.MAX_SAFE_INTEGER` keep every digit.
 */

export const BZZ_DECIMALS = 16;
export const NATIVE_DECIMALS = 18;

const BASE_UNITS_PATTERN = /^(0|[1-9][0-9]*)$/;

export function formatBaseUnits(value: string, decimals: number): string {
  if (typeof value !== "string" || !BASE_UNITS_PATTERN.test(value)) {
    throw new Error("invalid base-unit amount");
  }
  if (!Number.isInteger(decimals) || decimals < 0) {
    throw new Error("invalid decimals");
  }

  const base = BigInt(value);
  const unit = 10n ** BigInt(decimals);
  const integer = base / unit;
  const fraction = base % unit;

  if (fraction === 0n) return integer.toString();

  const fractionStr = fraction
    .toString()
    .padStart(decimals, "0")
    .replace(/0+$/, "");
  return `${integer}.${fractionStr}`;
}

export function formatBzz(value: string): string {
  return formatBaseUnits(value, BZZ_DECIMALS);
}

export function formatNative(value: string): string {
  return formatBaseUnits(value, NATIVE_DECIMALS);
}
