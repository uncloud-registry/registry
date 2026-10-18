import {
  ERROR_STATUS,
  OPERATIONS,
  isSchema,
  parseSchema,
} from "./types";
import type {
  BatchId,
  OperationId,
  OperationResponseMap,
  RequestOperationId,
  RequestTypeMap,
} from "./types";
import {
  ApiAbortError,
  ApiError,
  ApiNetworkError,
  ApiProtocolError,
  ApiUsageError,
  MAX_RESPONSE_BYTES,
  isKnownErrorCode,
} from "./errors";

/** Closed map of operations to the named placeholders in their templates. */
export interface PathParamsMap {
  getRegistry: { readonly registryId: number };
  updateRegistrySettings: { readonly registryId: number };
  getRegistryQuote: { readonly registryId: number };
  retryRegistry: { readonly registryId: number };
  listStamps: { readonly registryId: number };
  getTopUpQuote: { readonly registryId: number; readonly batchId: BatchId };
  startTopUp: { readonly registryId: number; readonly batchId: BatchId };
  listRepositories: { readonly registryId: number };
  createRepository: { readonly registryId: number };
  listMembers: { readonly registryId: number };
  updateMemberRole: { readonly registryId: number; readonly memberId: number };
  createInvite: { readonly registryId: number };
  resendInvite: { readonly registryId: number; readonly inviteId: number };
}

export type OperationWithPathParams = keyof PathParamsMap;

type PathParamsOption<K extends OperationId> = K extends OperationWithPathParams
  ? { readonly pathParams: PathParamsMap[K] }
  : { readonly pathParams?: undefined };

type BodyOption<K extends OperationId> = K extends RequestOperationId
  ? { readonly body: RequestTypeMap[K] }
  : { readonly body?: undefined };

export type RequestOptions<K extends OperationId> = PathParamsOption<K> &
  BodyOption<K> & { readonly signal?: AbortSignal };

export interface ApiClient {
  call<K extends OperationId>(
    operationId: K,
    options?: RequestOptions<K>,
  ): Promise<OperationResponseMap[K]>;
}

export interface FetchApiClientOptions {
  readonly fetch?: typeof globalThis.fetch;
  readonly getCsrfToken?: () => string | null | undefined;
  readonly maxResponseBytes?: number;
}

const PLACEHOLDER_PATTERN = /\{([a-zA-Z][a-zA-Z0-9]*)\}/g;

function placeholderNames(template: string): string[] {
  return [...template.matchAll(PLACEHOLDER_PATTERN)].map((match) => match[1]);
}

function canonicalPathParam(name: string, value: unknown): string {
  if (name === "batchId") {
    if (!isSchema("BatchId", value)) throw new ApiUsageError();
    return value as string;
  }
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value <= 0) {
    throw new ApiUsageError();
  }
  return String(value);
}

function buildPath(template: string, params: unknown): string {
  const names = placeholderNames(template);
  if (names.length === 0) {
    if (params !== undefined) throw new ApiUsageError();
    return template;
  }
  if (typeof params !== "object" || params === null || Array.isArray(params)) {
    throw new ApiUsageError();
  }
  const record = params as Record<string, unknown>;
  const keys = Object.keys(record);
  if (keys.length !== names.length) throw new ApiUsageError();
  for (const name of names) {
    if (!Object.prototype.hasOwnProperty.call(record, name)) throw new ApiUsageError();
  }
  for (const key of keys) {
    if (!names.includes(key)) throw new ApiUsageError();
  }
  let path = template;
  for (const name of names) {
    path = path.replace(`{${name}}`, canonicalPathParam(name, record[name]));
  }
  return path;
}

function decodeChunks(chunks: Uint8Array[]): string {
  const total = chunks.reduce((sum, chunk) => sum + chunk.byteLength, 0);
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder().decode(merged);
}

async function readBoundedBody(response: Response, maxBytes: number): Promise<string> {
  const declared = response.headers.get("content-length");
  if (declared !== null) {
    const parsed = Number(declared);
    if (Number.isFinite(parsed) && parsed > maxBytes) {
      throw new ApiProtocolError(response.status);
    }
  }
  const body = response.body;
  if (body === null) return "";
  const reader = body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    if (!value) continue;
    total += value.byteLength;
    if (total > maxBytes) {
      await reader.cancel().catch(() => undefined);
      throw new ApiProtocolError(response.status);
    }
    chunks.push(value);
  }
  return decodeChunks(chunks);
}

function toApiError(json: unknown, status: number): ApiError {
  if (typeof json !== "object" || json === null || Array.isArray(json)) {
    throw new ApiProtocolError(status);
  }
  const envelope = json as Record<string, unknown>;
  const inner = envelope.error;
  if (typeof inner !== "object" || inner === null || Array.isArray(inner)) {
    throw new ApiProtocolError(status);
  }
  const error = inner as Record<string, unknown>;
  if (!isKnownErrorCode(error.code)) throw new ApiProtocolError(status);
  if (typeof error.retryable !== "boolean") throw new ApiProtocolError(status);
  if (typeof error.message !== "string") throw new ApiProtocolError(status);
  if (ERROR_STATUS[error.code] !== status) throw new ApiProtocolError(status);
  return new ApiError(error.code, status, error.retryable);
}

function parseJson(text: string, status: number): unknown {
  try {
    return JSON.parse(text) as unknown;
  } catch {
    throw new ApiProtocolError(status);
  }
}

function isAbortName(error: unknown): boolean {
  return error instanceof Error && error.name === "AbortError";
}

interface ResolvedRequestOptions {
  readonly pathParams?: Record<string, unknown>;
  readonly body?: unknown;
  readonly signal?: AbortSignal;
}

/**
 * Same-origin typed API client built exclusively from the generated OPERATIONS
 * metadata. It never constructs a path from user strings, always sends
 * `credentials: "same-origin"`, and maps failures to fixed, data-free errors.
 */
export class FetchApiClient implements ApiClient {
  private readonly fetchImpl: typeof globalThis.fetch;
  private readonly getCsrfToken: () => string | null | undefined;
  private readonly maxResponseBytes: number;

  constructor(options: FetchApiClientOptions = {}) {
    this.fetchImpl =
      options.fetch ??
      ((...args: Parameters<typeof globalThis.fetch>) => globalThis.fetch(...args));
    this.getCsrfToken = options.getCsrfToken ?? (() => null);
    this.maxResponseBytes = options.maxResponseBytes ?? MAX_RESPONSE_BYTES;
  }

  async call<K extends OperationId>(
    operationId: K,
    options?: RequestOptions<K>,
  ): Promise<OperationResponseMap[K]> {
    const meta = OPERATIONS[operationId];
    const request = (options ?? {}) as ResolvedRequestOptions;
    const signal = request.signal;

    if (signal?.aborted) throw new ApiAbortError();

    const path = buildPath(meta.path, request.pathParams);

    const hasBody = request.body !== undefined;
    if (meta.requestSchema === null && hasBody) throw new ApiUsageError();
    if (meta.requestSchema !== null && !hasBody) throw new ApiUsageError();
    const serializedBody = hasBody ? JSON.stringify(request.body) : undefined;

    const isMutation = meta.method !== "get";
    const headers: Record<string, string> = {};
    if (hasBody) headers["content-type"] = "application/json";
    if (isMutation) {
      const token = this.getCsrfToken();
      if (typeof token === "string" && token.length > 0) {
        headers["x-csrf-token"] = token;
      }
    }

    let response: Response;
    try {
      response = await this.fetchImpl(path, {
        method: meta.method.toUpperCase(),
        headers,
        body: serializedBody,
        credentials: "same-origin",
        signal,
      });
    } catch (error) {
      if (signal?.aborted || isAbortName(error)) throw new ApiAbortError();
      throw new ApiNetworkError();
    }

    const status = response.status;
    if (status >= 200 && status < 300) {
      const text = await readBoundedBody(response, this.maxResponseBytes);
      const json = parseJson(text, status);
      try {
        return parseSchema(meta.successSchema, json) as OperationResponseMap[K];
      } catch {
        throw new ApiProtocolError(status);
      }
    }

    const text = await readBoundedBody(response, this.maxResponseBytes);
    const json = parseJson(text, status);
    throw toApiError(json, status);
  }
}
