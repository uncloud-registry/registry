import { ERROR_CODES } from "./types";
import type { ErrorCode } from "./types";

/** Response bodies are bounded to 1 MiB before any JSON parsing. */
export const MAX_RESPONSE_BYTES = 1024 * 1024;

const KNOWN_ERROR_CODES: ReadonlySet<string> = new Set<string>(ERROR_CODES);

export function isKnownErrorCode(value: unknown): value is ErrorCode {
  return typeof value === "string" && KNOWN_ERROR_CODES.has(value);
}

/**
 * A fixed, data-free error mapped from the contract error envelope. It exposes
 * only frozen code/status/retryability; the backend message is deliberately
 * never retained, so response bodies and URLs cannot leak.
 */
export class ApiError extends Error {
  readonly kind = "api-error" as const;
  readonly code: ErrorCode;
  readonly status: number;
  readonly retryable: boolean;

  constructor(code: ErrorCode, status: number, retryable: boolean) {
    super("api request failed");
    this.name = "ApiError";
    this.code = code;
    this.status = status;
    this.retryable = retryable;
  }
}

/** The response could not be understood under the frozen contract. */
export class ApiProtocolError extends Error {
  readonly kind = "protocol-error" as const;
  readonly status: number;

  constructor(status = 0) {
    super("invalid api response");
    this.name = "ApiProtocolError";
    this.status = status;
  }
}

/** The transport failed before a response could be read. */
export class ApiNetworkError extends Error {
  readonly kind = "network-error" as const;

  constructor() {
    super("network request failed");
    this.name = "ApiNetworkError";
  }
}

/** The request was cancelled through its AbortSignal. */
export class ApiAbortError extends Error {
  readonly kind = "abort-error" as const;

  constructor() {
    super("request aborted");
    this.name = "AbortError";
  }
}

/** The request body could not be serialized to JSON. */
export class ApiSerializationError extends Error {
  readonly kind = "serialization-error" as const;

  constructor() {
    super("request body could not be serialized");
    this.name = "ApiSerializationError";
  }
}

/** The caller supplied parameters that cannot form a contract request. */
export class ApiUsageError extends Error {
  readonly kind = "usage-error" as const;

  constructor() {
    super("invalid request parameters");
    this.name = "ApiUsageError";
  }
}

export function isApiError(value: unknown): value is ApiError {
  return value instanceof ApiError;
}

export function isApiAbortError(value: unknown): value is ApiAbortError {
  return value instanceof ApiAbortError;
}

/**
 * True for the intentional client-domain error classes that normalization
 * boundaries must rethrow unchanged: `ApiAbortError`, `ApiProtocolError`, and
 * `ApiError`. Every other exception is caller/library-originated and gets
 * replaced by a fixed, data-free boundary error.
 */
export function isClientDomainError(
  value: unknown,
): value is ApiAbortError | ApiProtocolError | ApiError {
  return (
    value instanceof ApiAbortError ||
    value instanceof ApiProtocolError ||
    value instanceof ApiError
  );
}
