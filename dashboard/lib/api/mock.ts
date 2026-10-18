import {
  adminMember,
  authenticatedSession,
  dedicatedRepository,
  errorFixtures,
  inviteAcceptResult,
  mainnetChain,
  memberList,
  registryDetail,
  registryList,
  registryQuote,
  registrySummary,
  repositoryList,
  retryResult,
  sentInvite,
  stampList,
  topUpOperation,
  topUpQuote,
} from "./fixtures";
import type { ErrorCode, OperationId, OperationResponseMap } from "./types";
import { ERROR_STATUS, operationIds } from "./types";

export interface ErrorBody {
  code: ErrorCode;
  message: string;
  retryable: boolean;
}

const ERROR_BY_CODE = Object.fromEntries(
  Object.values(errorFixtures).map((envelope) => [
    envelope.error.code,
    envelope.error,
  ]),
) as Record<ErrorCode, ErrorBody>;

const SUCCESS: OperationResponseMap = {
  getSession: authenticatedSession,
  getChain: mainnetChain,
  listRegistries: registryList,
  createRegistry: registryDetail,
  getRegistry: registryDetail,
  updateRegistrySettings: registrySummary,
  getRegistryQuote: registryQuote,
  retryRegistry: retryResult,
  listStamps: stampList,
  getTopUpQuote: topUpQuote,
  startTopUp: topUpOperation,
  listRepositories: repositoryList,
  createRepository: dedicatedRepository,
  listMembers: memberList,
  updateMemberRole: adminMember,
  createInvite: sentInvite,
  resendInvite: sentInvite,
  acceptInvite: inviteAcceptResult,
};

export const mockSuccessOperationIds: OperationId[] = operationIds.filter(
  (operationId) => operationId in SUCCESS,
);

export type MockBehavior =
  | { readonly type: "success"; readonly latencyMs?: number }
  | { readonly type: "error"; readonly code: ErrorCode; readonly latencyMs?: number }
  | { readonly type: "hang" };

export interface MockCallOptions {
  readonly signal?: AbortSignal;
  readonly latencyMs?: number;
}

export type SleepFn = (ms: number, signal?: AbortSignal) => Promise<void>;

export interface MockApiClientOptions {
  readonly defaultLatencyMs?: number;
  readonly behaviors?: Partial<Record<OperationId, MockBehavior>>;
  readonly sleep?: SleepFn;
}

export class MockApiError extends Error {
  readonly kind = "mock-api-error" as const;
  readonly code: ErrorCode;
  readonly retryable: boolean;
  readonly status: number;

  constructor(code: ErrorCode, message: string, retryable: boolean, status: number) {
    super(message);
    this.name = "MockApiError";
    this.code = code;
    this.retryable = retryable;
    this.status = status;
  }
}

export class MockAbortError extends Error {
  readonly kind = "mock-abort" as const;

  constructor() {
    super("The operation was aborted");
    this.name = "AbortError";
  }
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw new MockAbortError();
}

function hangUntilAborted(signal?: AbortSignal): Promise<never> {
  return new Promise<never>((_resolve, reject) => {
    if (!signal) return;
    if (signal.aborted) {
      reject(new MockAbortError());
      return;
    }
    signal.addEventListener("abort", () => reject(new MockAbortError()), {
      once: true,
    });
  });
}

const defaultSleep: SleepFn = (ms, signal) =>
  new Promise<void>((resolve, reject) => {
    if (signal?.aborted) {
      reject(new MockAbortError());
      return;
    }
    const timer = setTimeout(() => {
      cleanup();
      resolve();
    }, ms);
    const onAbort = (): void => {
      cleanup();
      reject(new MockAbortError());
    };
    function cleanup(): void {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
    }
    signal?.addEventListener("abort", onAbort, { once: true });
  });

export class MockApiClient {
  private readonly behaviors: Partial<Record<OperationId, MockBehavior>>;
  private readonly defaultLatencyMs: number;
  private readonly sleep: SleepFn;

  constructor(options: MockApiClientOptions = {}) {
    this.behaviors = options.behaviors ?? {};
    this.defaultLatencyMs = options.defaultLatencyMs ?? 0;
    this.sleep = options.sleep ?? defaultSleep;
  }

  behaviorFor(operationId: OperationId): MockBehavior {
    return this.behaviors[operationId] ?? { type: "success" };
  }

  async call<K extends OperationId>(
    operationId: K,
    options: MockCallOptions = {},
  ): Promise<OperationResponseMap[K]> {
    const behavior = this.behaviorFor(operationId);
    throwIfAborted(options.signal);
    if (behavior.type === "hang") {
      return hangUntilAborted(options.signal);
    }
    const latency = options.latencyMs ?? behavior.latencyMs ?? this.defaultLatencyMs;
    if (latency > 0) await this.sleep(latency, options.signal);
    throwIfAborted(options.signal);
    if (behavior.type === "error") throw this.makeError(behavior.code);
    return SUCCESS[operationId];
  }

  private makeError(code: ErrorCode): MockApiError {
    const body = ERROR_BY_CODE[code];
    return new MockApiError(code, body.message, body.retryable, ERROR_STATUS[code]);
  }
}
