import { describe, expect, it } from "vitest";
import {
  WALLET_ERROR_CATEGORIES,
  WalletAbortError,
  WalletError,
  WalletUsageError,
  isWalletAbortError,
  isWalletError,
  isWalletUsageError,
  parseBaseUnits,
  toWalletError,
} from "../lib/wallet/types";

const UINT256_MAX =
  "115792089237316195423570985008687907853269984665640564039457584007913129639935";

describe("parseBaseUnits", () => {
  it("converts canonical non-negative decimal strings without precision loss", () => {
    expect(parseBaseUnits("0")).toBe(0n);
    expect(parseBaseUnits("1")).toBe(1n);
    expect(parseBaseUnits("1000000000000000000")).toBe(1000000000000000000n);
    expect(parseBaseUnits("9007199254740993")).toBe(9007199254740993n);
    expect(parseBaseUnits(UINT256_MAX)).toBe(BigInt(UINT256_MAX));
  });

  it("rejects non-canonical or unsafe decimal strings", () => {
    for (const bad of [
      "",
      "01",
      "+1",
      "-1",
      "1.0",
      "1e3",
      "0x10",
      " 1",
      "1 ",
      "abc",
      "1,000",
      "١",
    ]) {
      expect(() => parseBaseUnits(bad), `expected ${JSON.stringify(bad)} to be rejected`).toThrow(
        WalletUsageError,
      );
    }
  });

  it("rejects non-string input", () => {
    expect(() => parseBaseUnits(1 as unknown as string)).toThrow(WalletUsageError);
    expect(() => parseBaseUnits(null as unknown as string)).toThrow(WalletUsageError);
  });
});

describe("WalletError", () => {
  it("exposes only a bounded category and a fixed message", () => {
    const error = new WalletError("rejected", false);
    expect(isWalletError(error)).toBe(true);
    expect(error.category).toBe("rejected");
    expect(error.retryable).toBe(false);
    expect(error.message).toBe("wallet request failed");
    expect(WALLET_ERROR_CATEGORIES).toContain(error.category);
  });

  it("never carries caller-supplied provider data", () => {
    const error = new WalletError("failed", true);
    const serialized = `${error.message} ${JSON.stringify(error)}`;
    expect(serialized).not.toMatch(/0x[0-9a-fA-F]{40}/);
    expect(serialized).not.toMatch(/secret/i);
  });
});

describe("wallet error helpers", () => {
  it("identifies usage and abort errors distinctly from UI errors", () => {
    expect(isWalletUsageError(new WalletUsageError())).toBe(true);
    expect(isWalletError(new WalletUsageError())).toBe(false);
    expect(isWalletAbortError(new WalletAbortError())).toBe(true);
    expect(isWalletError(new WalletAbortError())).toBe(false);
  });

  it("passes through an existing WalletError unchanged", () => {
    const original = new WalletError("wrong-chain", true);
    expect(toWalletError(original)).toBe(original);
  });

  it("maps EIP-1193 numeric codes to bounded categories", () => {
    expect(toWalletError({ code: 4001, message: "User denied 0xdeadbeef" }).category).toBe(
      "rejected",
    );
    expect(toWalletError({ code: 4902, message: "unknown chain" }).category).toBe("wrong-chain");
    expect(toWalletError({ code: 4900, message: "disconnected" }).category).toBe("unavailable");
    expect(toWalletError({ code: 4100, message: "unauthorized" }).category).toBe("unsupported");
    expect(toWalletError({ code: 4200, message: "unsupported" }).category).toBe("unsupported");
  });

  it("marks user rejection retryable so the send can be resent", () => {
    expect(toWalletError({ code: 4001 }).retryable).toBe(true);
    expect(toWalletError({ code: "ACTION_REJECTED" }).retryable).toBe(true);
    expect(toWalletError({ code: 4001 }).category).toBe("rejected");
  });

  it("maps nested provider codes without retaining the raw message", () => {
    const mapped = toWalletError({
      code: "UNKNOWN_ERROR",
      info: { error: { code: 4001, message: "secret details 0x1234567890abcdef" } },
    });
    expect(mapped.category).toBe("rejected");
    expect(mapped.message).toBe("wallet request failed");
    expect(mapped.message).not.toContain("secret");
  });

  it("maps ethers string codes and defaults unknown shapes to failed", () => {
    expect(toWalletError({ code: "ACTION_REJECTED" }).category).toBe("rejected");
    expect(toWalletError({ code: "INSUFFICIENT_FUNDS" }).category).toBe("insufficient-funds");
    expect(toWalletError({ code: "UNSUPPORTED_OPERATION" }).category).toBe("unsupported");
    expect(toWalletError({ code: "NETWORK_ERROR" }).category).toBe("unavailable");
    expect(toWalletError(new Error("boom")).category).toBe("failed");
    expect(toWalletError(undefined).category).toBe("failed");
  });
});
