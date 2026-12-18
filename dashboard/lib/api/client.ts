import {
  ERROR_STATUS,
  OPERATION_ERRORS,
  OPERATIONS,
  SCHEMAS,
  isSchema,
  parseSchema,
  validateGeneratedSpec,
} from "./types";
import type {
  BatchId,
  ErrorCode,
  OperationId,
  OperationResponseMap,
  RequestOperationId,
  RequestTypeMap,
  QueryParamsMap,
  QueryOperationId,
  SchemaName,
  SchemaSpec,
} from "./types";
import {
  ApiAbortError,
  ApiError,
  ApiNetworkError,
  ApiProtocolError,
  ApiSerializationError,
  ApiUsageError,
  MAX_RESPONSE_BYTES,
  isClientDomainError,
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
  listRepositoryTags: { readonly registryId: number; readonly repoName: string };
  createRepository: { readonly registryId: number };
  listMembers: { readonly registryId: number };
  listInvites: { readonly registryId: number };
  updateMemberRole: { readonly registryId: number; readonly memberId: number };
  createInvite: { readonly registryId: number };
  resendInvite: { readonly registryId: number; readonly inviteId: number };
}

export type OperationWithPathParams = keyof PathParamsMap;

type QueryParamsOption<K extends OperationId> = K extends QueryOperationId
  ? { readonly query: QueryParamsMap[K] }
  : { readonly query?: undefined };

type PathParamsOption<K extends OperationId> = K extends OperationWithPathParams
  ? { readonly pathParams: PathParamsMap[K] }
  : { readonly pathParams?: undefined };

type BodyOption<K extends OperationId> = K extends RequestOperationId
  ? { readonly body: RequestTypeMap[K] }
  : { readonly body?: undefined };

export type RequestOptions<K extends OperationId> = PathParamsOption<K> &
  BodyOption<K> & QueryParamsOption<K> & { readonly signal?: AbortSignal };

export interface ApiClient {
  call<K extends OperationId>(
    operationId: K,
    options?: RequestOptions<K>,
  ): Promise<OperationResponseMap[K]>;
}

export interface FetchApiClientOptions {
  readonly fetch?: typeof globalThis.fetch;
  readonly getCsrfToken?: () => string | null | undefined;
  readonly onUnauthorized?: () => void;
  readonly maxResponseBytes?: number;
}

const PLACEHOLDER_PATTERN = /\{([a-zA-Z][a-zA-Z0-9]*)\}/g;
const UNAUTHENTICATED_STATUS = ERROR_STATUS.unauthenticated;

function buildErrorSchemaByCode(): Partial<Record<ErrorCode, SchemaName>> {
  const map: Partial<Record<ErrorCode, SchemaName>> = {};
  for (const name of Object.keys(SCHEMAS) as SchemaName[]) {
    const spec: SchemaSpec = SCHEMAS[name];
    if (spec.kind !== "object") continue;
    const errorSpec = spec.properties["error"];
    if (!errorSpec || errorSpec.kind !== "object") continue;
    const codeSpec = errorSpec.properties["code"];
    if (codeSpec && codeSpec.kind === "string" && typeof codeSpec.const === "string") {
      map[codeSpec.const as ErrorCode] = name;
    }
  }
  return map;
}

const ERROR_SCHEMA_BY_CODE = buildErrorSchemaByCode();

function placeholderNames(template: string): string[] {
  return [...template.matchAll(PLACEHOLDER_PATTERN)].map((match) => match[1]);
}

function canonicalPathParam(name: string, value: unknown): string {
  if (name === "repoName") {
    if (typeof value !== "string" || value.length > 200 ||
        !/^[a-z0-9._-]+(\/[a-z0-9._-]+)*$/.test(value) ||
        value.split("/").some((segment) => segment === "." || segment === "..")) throw new ApiUsageError();
    return value;
  }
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

function isAbortName(error: unknown): boolean {
  return error instanceof Error && error.name === "AbortError";
}

function normalizeStreamFailure(error: unknown, status: number, signal?: AbortSignal): never {
  if (isClientDomainError(error)) throw error;
  if (signal?.aborted || isAbortName(error)) throw new ApiAbortError();
  throw new ApiProtocolError(status);
}

async function readBoundedBody(
  response: Response,
  maxBytes: number,
  signal?: AbortSignal,
): Promise<string> {
  let declared: string | null;
  try {
    declared = response.headers.get("content-length");
  } catch {
    throw new ApiProtocolError(response.status);
  }
  if (declared !== null) {
    const parsed = Number(declared);
    if (Number.isFinite(parsed) && parsed > maxBytes) {
      throw new ApiProtocolError(response.status);
    }
  }

  let body: ReadableStream<Uint8Array> | null;
  try {
    body = response.body;
  } catch (error) {
    normalizeStreamFailure(error, response.status, signal);
  }
  if (body === null) return "";

  let reader: ReadableStreamDefaultReader<Uint8Array>;
  try {
    reader = body.getReader();
  } catch (error) {
    normalizeStreamFailure(error, response.status, signal);
  }

  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    let result: ReadableStreamReadResult<Uint8Array>;
    try {
      result = await reader.read();
    } catch (error) {
      normalizeStreamFailure(error, response.status, signal);
    }
    if (result.done) break;
    const value = result.value;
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

function parseJson(text: string, status: number): unknown {
  try {
    return JSON.parse(text) as unknown;
  } catch {
    throw new ApiProtocolError(status);
  }
}

function toApiError(json: unknown, status: number, operationId: OperationId): ApiError {
  const expectedCode = (OPERATION_ERRORS[operationId] as Record<string, string | undefined>)[
    String(status)
  ];
  if (expectedCode === undefined) throw new ApiProtocolError(status);
  if (ERROR_STATUS[expectedCode as ErrorCode] !== status) {
    throw new ApiProtocolError(status);
  }
  const schemaName = ERROR_SCHEMA_BY_CODE[expectedCode as ErrorCode];
  if (!schemaName) throw new ApiProtocolError(status);
  let parsed: { error: { code: ErrorCode; retryable: boolean } };
  try {
    parsed = parseSchema(schemaName, json) as { error: { code: ErrorCode; retryable: boolean } };
  } catch {
    throw new ApiProtocolError(status);
  }
  if (parsed.error.code !== expectedCode) throw new ApiProtocolError(status);
  return new ApiError(parsed.error.code, status, parsed.error.retryable);
}

interface ResolvedRequestOptions {
  readonly pathParams?: Record<string, unknown>;
  readonly body?: unknown;
  readonly signal?: AbortSignal;
  readonly query?: Record<string, unknown>;
}

function buildQuery(meta: (typeof OPERATIONS)[OperationId], query: unknown): string {
  const parameters = meta.queryParameters;
  if (parameters.length === 0) {
    if (query !== undefined) throw new ApiUsageError();
    return "";
  }
  if (typeof query !== "object" || query === null || Array.isArray(query)) throw new ApiUsageError();
  const record = query as Record<string, unknown>;
  const names = parameters.map((parameter) => parameter.name);
  if (Object.keys(record).some((key) => !names.includes(key))) throw new ApiUsageError();
  for (const parameter of parameters) {
    if (!Object.prototype.hasOwnProperty.call(record, parameter.name)) {
      if (parameter.required) throw new ApiUsageError();
      continue;
    }
    const value = record[parameter.name];
    if (Array.isArray(value) || value === undefined || value === null) throw new ApiUsageError();
    try { validateGeneratedSpec(parameter.schema, value); } catch { throw new ApiUsageError(); }
  }
  const encoded = new URLSearchParams();
  for (const parameter of parameters) {
    if (Object.prototype.hasOwnProperty.call(record, parameter.name)) {
      encoded.set(parameter.name, String(record[parameter.name]));
    }
  }
  const result = encoded.toString();
  return result.length > 0 ? `?${result}` : "";
}

/**
 * Same-origin typed API client built exclusively from the generated OPERATIONS
 * metadata. It never constructs a path from user strings, always sends
 * `credentials: "same-origin"`, validates success and error responses against
 * the exact generated contract, and maps failures to fixed, data-free errors.
 */
export class FetchApiClient implements ApiClient {
  private readonly fetchImpl: typeof globalThis.fetch;
  private readonly getCsrfToken: () => string | null | undefined;
  private readonly onUnauthorized: (() => void) | undefined;
  private readonly maxResponseBytes: number;

  constructor(options: FetchApiClientOptions = {}) {
    const max = options.maxResponseBytes;
    if (max !== undefined) {
      if (
        typeof max !== "number" ||
        !Number.isInteger(max) ||
        !Number.isFinite(max) ||
        max <= 0 ||
        max > MAX_RESPONSE_BYTES
      ) {
        throw new ApiUsageError();
      }
    }
    this.fetchImpl =
      options.fetch ??
      ((...args: Parameters<typeof globalThis.fetch>) => globalThis.fetch(...args));
    this.getCsrfToken = options.getCsrfToken ?? (() => null);
    this.onUnauthorized = options.onUnauthorized;
    this.maxResponseBytes = max ?? MAX_RESPONSE_BYTES;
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
    const query = buildQuery(meta, request.query);

    const hasBody = request.body !== undefined;
    if (meta.requestSchema === null && hasBody) throw new ApiUsageError();
    if (meta.requestSchema !== null && !hasBody) throw new ApiUsageError();

    let serializedBody: string | undefined;
    if (hasBody) {
      try {
        serializedBody = JSON.stringify(request.body);
      } catch (error) {
        if (isClientDomainError(error)) throw error;
        throw new ApiSerializationError();
      }
    }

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
      response = await this.fetchImpl(`${path}${query}`, {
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

    if (status === meta.successStatus) {
      const text = await readBoundedBody(response, this.maxResponseBytes, signal);
      const json = parseJson(text, status);
      try {
        return parseSchema(meta.successSchema, json) as OperationResponseMap[K];
      } catch {
        throw new ApiProtocolError(status);
      }
    }

    if ((meta.errorStatuses as readonly number[]).includes(status)) {
      const text = await readBoundedBody(response, this.maxResponseBytes, signal);
      const json = parseJson(text, status);
      const error = toApiError(json, status, operationId);
      if (status === UNAUTHENTICATED_STATUS) this.onUnauthorized?.();
      throw error;
    }

    throw new ApiProtocolError(status);
  }
}
