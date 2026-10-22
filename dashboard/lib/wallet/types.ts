export const WALLET_ERROR_CATEGORIES = [
  "rejected",
  "insufficient-funds",
  "wrong-chain",
  "unavailable",
  "unsupported",
  "failed",
] as const;

export type WalletErrorCategory = (typeof WALLET_ERROR_CATEGORIES)[number];

export interface WalletState {
  readonly address: string | null;
  readonly chainId: bigint | null;
}

export interface TxReceipt {
  readonly hash: string;
  readonly status: "success" | "reverted";
  readonly blockNumber: number;
}

export interface TxHandle {
  readonly hash: string;
  wait(): Promise<TxReceipt>;
}

export interface WalletSendResult {
  readonly hash: string;
  readonly receipt: TxReceipt;
}

/**
 * The locked provider-neutral wallet boundary. Screens depend on this interface
 * only; ethers is confined to the injected implementation.
 */
export interface WalletProvider {
  readonly id: string;
  readonly name: string;
  connect(): Promise<{ address: string; chainId: bigint }>;
  switchChain(chainId: bigint): Promise<void>;
  sendToken(token: string, to: string, amount: bigint): Promise<TxHandle>;
  sendNative(to: string, amount: bigint): Promise<TxHandle>;
  onChange(cb: (state: WalletState) => void): () => void;
}

/**
 * A UI-safe wallet failure. Only a bounded category and retryability are
 * retained; provider messages, payloads, and addresses are discarded.
 */
export class WalletError extends Error {
  readonly kind = "wallet-error" as const;
  readonly category: WalletErrorCategory;
  readonly retryable: boolean;

  constructor(category: WalletErrorCategory, retryable: boolean) {
    super("wallet request failed");
    this.name = "WalletError";
    this.category = category;
    this.retryable = retryable;
  }
}

/** Caller-supplied wallet input is invalid. Never surfaced as a UI category. */
export class WalletUsageError extends Error {
  readonly kind = "wallet-usage-error" as const;

  constructor() {
    super("invalid wallet request");
    this.name = "WalletUsageError";
  }
}

/** Queued wallet work was cancelled by logout or provider replacement. */
export class WalletAbortError extends Error {
  readonly kind = "wallet-abort-error" as const;

  constructor() {
    super("wallet request cancelled");
    this.name = "WalletAbortError";
  }
}

export function isWalletError(value: unknown): value is WalletError {
  return value instanceof WalletError;
}

export function isWalletUsageError(value: unknown): value is WalletUsageError {
  return value instanceof WalletUsageError;
}

export function isWalletAbortError(value: unknown): value is WalletAbortError {
  return value instanceof WalletAbortError;
}

/**
 * Converts a canonical non-negative base-unit decimal string to a bigint.
 * Never goes through `number`, so values above `Number.MAX_SAFE_INTEGER`
 * keep every digit.
 */
export function parseBaseUnits(value: string): bigint {
  if (typeof value !== "string" || !/^(0|[1-9][0-9]*)$/.test(value)) {
    throw new WalletUsageError();
  }
  return BigInt(value);
}

function codeOf(value: unknown): unknown {
  if (typeof value === "object" && value !== null && "code" in value) {
    return (value as { code?: unknown }).code;
  }
  return undefined;
}

function nestedValues(value: unknown): unknown[] {
  if (typeof value !== "object" || value === null) return [];
  const record = value as {
    info?: { error?: unknown } | null;
    error?: unknown;
    cause?: unknown;
  };
  return [record.info?.error, record.error, record.cause];
}

function numericProviderCode(value: unknown): number | null {
  for (const candidate of [value, ...nestedValues(value)]) {
    const code = codeOf(candidate);
    if (typeof code === "number" && Number.isInteger(code)) return code;
  }
  return null;
}

function stringProviderCode(value: unknown): string | null {
  for (const candidate of [value, ...nestedValues(value)]) {
    const code = codeOf(candidate);
    if (typeof code === "string") return code;
  }
  return null;
}

/** Maps any provider/library failure to a bounded, data-free UI category. */
export function toWalletError(error: unknown): WalletError {
  if (isWalletError(error)) return error;

  const numeric = numericProviderCode(error);
  if (numeric !== null) {
    switch (numeric) {
      case 4001:
        return new WalletError("rejected", false);
      case 4900:
      case 4901:
        return new WalletError("unavailable", true);
      case 4902:
        return new WalletError("wrong-chain", true);
      case 4100:
      case 4200:
        return new WalletError("unsupported", false);
      default:
        break;
    }
  }

  const code = stringProviderCode(error);
  switch (code) {
    case "ACTION_REJECTED":
      return new WalletError("rejected", false);
    case "INSUFFICIENT_FUNDS":
      return new WalletError("insufficient-funds", true);
    case "UNSUPPORTED_OPERATION":
      return new WalletError("unsupported", false);
    case "NETWORK_ERROR":
    case "SERVER_ERROR":
      return new WalletError("unavailable", true);
    default:
      return new WalletError("failed", true);
  }
}
