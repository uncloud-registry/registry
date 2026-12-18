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
  registryNamingWithEns,
  registryQuote,
  registrySummary,
  repositoryList,
  tagPage,
  retryResult,
  sentInvite,
  stampList,
  topUpOperation,
  topUpQuote,
} from "./fixtures";
import { errorStatusFor, isAllowedOperationError, operationIds } from "./types";
import type {
  Error as ContractError,
  ErrorCode,
  OperationError,
  OperationId,
  OperationResponseMap,
} from "./types";

const ERROR_BY_CODE = new Map<ErrorCode, ContractError>(
  Object.values(errorFixtures).map((envelope) => [
    envelope.error.code,
    envelope.error,
  ]),
);

const SUCCESS: OperationResponseMap = {
  getSession: authenticatedSession,
  getChain: mainnetChain,
  getRegistryNaming: registryNamingWithEns,
  getStorageQuote: {
    sizeBytes: registryQuote.sizeBytes,
    durationDays: registryQuote.durationDays,
    redundancy: registryQuote.redundancy,
    depth: registryQuote.depth,
    bucketDepth: registryQuote.bucketDepth,
    blocks: registryQuote.blocks,
    pricePerChunk: registryQuote.pricePerChunk,
    bzzPerChunk: registryQuote.bzzPerChunk,
    totalBzz: registryQuote.totalBzz,
    nativeGasCost: registryQuote.nativeGasCost,
    validForSeconds: registryQuote.validForSeconds,
    expiresAt: registryQuote.expiresAt,
  },
  listRegistries: registryList,
  createRegistry: registryDetail,
  getRegistry: registryDetail,
  updateRegistrySettings: registrySummary,
  getRegistryQuote: registryQuote,
  retryRegistry: retryResult,
  listStamps: stampList,
  getTopUpQuote: topUpQuote,
  startTopUp: topUpOperation,
  listRepositories: { ...repositoryList, repositories: [...repositoryList.repositories, { ...repositoryList.repositories[0], name: "org/app", tagCount: 3, lastPushAt: null }] },
  listRepositoryTags: tagPage,
  createRepository: dedicatedRepository,
  listMembers: memberList,
  listInvites: { registryId: registrySummary.id, invites: [] },
  updateMemberRole: adminMember,
  createInvite: sentInvite,
  resendInvite: sentInvite,
  acceptInvite: inviteAcceptResult,
};

export const mockSuccessOperationIds: OperationId[] = operationIds.filter(
  (operationId) => operationId in SUCCESS,
);

export type MockBehavior<K extends OperationId> =
  | { readonly type: "success"; readonly latencyMs?: number }
  | {
      readonly type: "error";
      readonly code: OperationError<K>;
      readonly latencyMs?: number;
    }
  | { readonly type: "hang" };

export type MockBehaviorMap = {
  readonly [K in OperationId]?: MockBehavior<K>;
};

export interface MockCallOptions {
  readonly signal?: AbortSignal;
  readonly latencyMs?: number;
  readonly pathParams?: Record<string, unknown>;
  readonly query?: Record<string, unknown>;
}

export type SleepFn = (ms: number, signal?: AbortSignal) => Promise<void>;

export interface MockApiClientOptions {
  readonly defaultLatencyMs?: number;
  readonly behaviors?: MockBehaviorMap;
  readonly sleep?: SleepFn;
}

export class MockUsageError extends Error {
  readonly kind = "mock-usage-error" as const;

  constructor(message: string) {
    super(message);
    this.name = "MockUsageError";
  }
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

function assertKnownOperationId(operationId: string): asserts operationId is OperationId {
  if (!(operationIds as readonly string[]).includes(operationId)) {
    throw new MockUsageError(`unknown operationId: ${operationId}`);
  }
}

function assertAllowedError<K extends OperationId>(
  operationId: K,
  code: string,
): asserts code is OperationError<K> & string {
  if (!isAllowedOperationError(operationId, code)) {
    throw new MockUsageError(
      `operation ${operationId} cannot return error code ${code}`,
    );
  }
}

export class MockApiClient {
  private readonly behaviors: MockBehaviorMap;
  private readonly defaultLatencyMs: number;
  private readonly sleep: SleepFn;

  constructor(options: MockApiClientOptions = {}) {
    this.behaviors = options.behaviors ?? {};
    this.defaultLatencyMs = options.defaultLatencyMs ?? 0;
    this.sleep = options.sleep ?? defaultSleep;
  }

  behaviorFor<K extends OperationId>(operationId: K): MockBehavior<K> {
    return this.behaviors[operationId] ?? { type: "success" };
  }

  async call<K extends OperationId>(
    operationId: K,
    options: MockCallOptions = {},
  ): Promise<OperationResponseMap[K]> {
    assertKnownOperationId(operationId);
    const behavior = this.behaviorFor(operationId);
    throwIfAborted(options.signal);
    if (behavior.type === "hang") {
      return hangUntilAborted(options.signal);
    }
    const latency = options.latencyMs ?? behavior.latencyMs ?? this.defaultLatencyMs;
    if (latency > 0) await this.sleep(latency, options.signal);
    throwIfAborted(options.signal);
    if (behavior.type === "error") {
      const { code } = behavior;
      assertAllowedError(operationId, code);
      throw this.makeError(operationId, code);
    }
    if (operationId === "listRepositoryTags") {
      const repository = typeof options.pathParams?.repoName === "string" ? options.pathParams.repoName : tagPage.repository;
      const page = options.query?.cursor === tagPage.nextCursor
        ? { ...tagPage, repository, tags: [{ ...tagPage.tags[0], tag: "stable" }], nextCursor: null }
        : repository === "empty"
          ? { ...tagPage, repository, tags: [], repoUpdatedAt: null, nextCursor: null }
          : { ...tagPage, repository };
      return page as OperationResponseMap[K];
    }
    return SUCCESS[operationId];
  }

  private makeError<K extends OperationId>(
    operationId: K,
    code: OperationError<K>,
  ): MockApiError {
    const errorCode = code as ErrorCode;
    const body = ERROR_BY_CODE.get(errorCode);
    if (!body) {
      throw new MockUsageError(`no canonical error fixture for ${code}`);
    }
    return new MockApiError(
      errorCode,
      body.message,
      body.retryable,
      errorStatusFor(operationId, errorCode),
    );
  }
}
