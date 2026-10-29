import { readFileSync } from "node:fs";
import { expect, test } from "vitest";
import { FetchApiClient } from "../lib/api/client";
import { ApiError } from "../lib/api/errors";
import {
  OPERATION_ERRORS,
  OPERATIONS,
  REQUEST_SCHEMAS,
  SCHEMAS,
  type OperationId,
} from "../lib/api/types";

type FrozenOpenAPI = {
  paths: Record<string, Record<string, {
    operationId?: string;
    responses: Record<string, FrozenResponse>;
    requestBody?: { content?: Record<string, { schema?: FrozenSchema }> };
    parameters?: FrozenParameter[];
  }>>;
  components?: {
    schemas?: Record<string, FrozenSchema>;
    responses?: Record<string, FrozenResponse>;
    parameters?: Record<string, FrozenParameter>;
  };
};
type FrozenSchema = {
  $ref?: string; type?: string | string[]; const?: unknown; enum?: unknown[];
  format?: string; pattern?: string; minLength?: number; maxLength?: number;
  minimum?: number; maximum?: number; properties?: Record<string, FrozenSchema>;
  required?: string[]; items?: FrozenSchema; oneOf?: FrozenSchema[];
  anyOf?: FrozenSchema[]; allOf?: FrozenSchema[];
};
type FrozenResponse = { $ref?: string; content?: Record<string, { schema?: FrozenSchema }> };
type FrozenParameter = { $ref?: string; name?: string; in?: string; required?: boolean; schema?: FrozenSchema };

const openapi = JSON.parse(
  readFileSync("../api/openapi-v1.json", "utf8"),
) as FrozenOpenAPI;
const baseURL = process.env.TS_CONFORMANCE_BASE_URL ?? "http://127.0.0.1:0";
const session = process.env.TS_CONFORMANCE_SESSION ?? "";
const csrf = process.env.TS_CONFORMANCE_CSRF ?? "";
const enabled = Boolean(process.env.TS_CONFORMANCE_BASE_URL && session && csrf);

function refName(ref: string): string { return ref.split("/").at(-1) ?? ref; }

function response(operation: { responses: Record<string, FrozenResponse> }, status: string): FrozenResponse {
  const value = operation.responses[status];
  if (!value) throw new Error(`missing response ${status}`);
  return value.$ref ? (openapi.components?.responses?.[refName(value.$ref)] ?? value) : value;
}

function schemaSpec(node: FrozenSchema | undefined): unknown {
  if (!node) return { kind: "any" };
  if (node.$ref) return { kind: "ref", ref: refName(node.$ref) };
  if (Array.isArray(node.allOf)) return { kind: "intersection", members: node.allOf.map(schemaSpec) };
  if (Array.isArray(node.oneOf)) return { kind: "union", members: node.oneOf.map(schemaSpec) };
  if (Array.isArray(node.anyOf)) return { kind: "union", members: node.anyOf.map(schemaSpec) };
  if (Array.isArray(node.type)) return { kind: "union", members: node.type.map((type) => schemaSpec({ ...node, type })) };
  if ("const" in node) {
    const kind = typeof node.const === "string" ? "string" : typeof node.const === "boolean" ? "boolean" : node.const === null ? "null" : "number";
    return { kind, ...(kind === "number" ? { integer: Number.isInteger(node.const) } : {}), const: node.const };
  }
  if (Array.isArray(node.enum) && node.enum.every((value) => typeof value === "string")) return { kind: "string", enum: node.enum };
  const kind = node.type === "integer" || node.type === "number" ? "number" : node.type ?? "any";
  if (kind === "string") return { kind, ...(node.pattern ? { pattern: node.pattern } : {}), ...(node.format ? { format: node.format } : {}), ...(node.minLength !== undefined ? { minLength: node.minLength } : {}), ...(node.maxLength !== undefined ? { maxLength: node.maxLength } : {}) };
  if (kind === "number") return { kind, integer: node.type === "integer", ...(node.format ? { format: node.format } : {}), ...(node.minimum !== undefined ? { minimum: node.minimum } : {}), ...(node.maximum !== undefined ? { maximum: node.maximum } : {}) };
  if (kind === "array") return { kind, items: schemaSpec(node.items) };
  if (kind === "object") return { kind, properties: Object.fromEntries(Object.entries(node.properties ?? {}).map(([key, value]) => [key, schemaSpec(value)])), required: node.required ?? [], additionalProperties: false };
  return { kind };
}

function frozenOperations(): Record<string, { method: string; path: string; statuses: string[]; successSchema: string | null; requestSchema: string | null; queryParameters: unknown[] }> {
  const result: Record<string, { method: string; path: string; statuses: string[]; successSchema: string | null; requestSchema: string | null; queryParameters: unknown[] }> = {};
  for (const [path, methods] of Object.entries(openapi.paths)) {
    for (const [method, operation] of Object.entries(methods)) {
      if (!operation.operationId) throw new Error(`frozen operation at ${method} ${path} has no operationId`);
      const statuses = Object.keys(operation.responses).sort((a, b) => Number(a) - Number(b));
      const successStatus = statuses.find((status) => Number(status) >= 200 && Number(status) < 300);
      const success = successStatus ? response(operation, successStatus).content?.["application/json"]?.schema : undefined;
      const body = operation.requestBody?.content?.["application/json"]?.schema;
      const queryParameters = (operation.parameters ?? []).map((parameter) => parameter.$ref ? (openapi.components?.parameters?.[refName(parameter.$ref)] ?? parameter) : parameter)
        .filter((parameter) => parameter.in === "query" && parameter.name && parameter.schema)
        .map((parameter) => ({ name: parameter.name, required: parameter.required === true, schema: schemaSpec(parameter.schema) }));
      result[operation.operationId] = {
        method,
        path,
        statuses,
        successSchema: success?.$ref ? refName(success.$ref) : null,
        requestSchema: body?.$ref ? refName(body.$ref) : null,
        queryParameters,
      };
    }
  }
  return result;
}

function argsFor(id: OperationId): Record<string, unknown> {
  const pathParams: Record<string, unknown> = {
    registryId: Number(process.env.TS_CONFORMANCE_REGISTRY_ID ?? "999999"),
    memberId: Number(process.env.TS_CONFORMANCE_MEMBER_ID ?? "999999"),
    inviteId: Number(process.env.TS_CONFORMANCE_INVITE_ID ?? "999999"),
    batchId: process.env.TS_CONFORMANCE_BATCH_ID ?? "a".repeat(64),
  };
  const path = OPERATIONS[id].path;
  const params: Record<string, unknown> = {};
  for (const name of path.matchAll(/\{([^}]+)\}/g)) params[name[1]] = pathParams[name[1]];
  const options: Record<string, unknown> = {};
  if (Object.keys(params).length) options.pathParams = params;
  if (OPERATIONS[id].requestSchema === "RegistryCreateRequest") options.body = { slug: "conformance", host: "conformance.test", ensName: "conformance.test" };
  if (OPERATIONS[id].requestSchema === "RegistrySettingsUpdate") options.body = { anonymousPull: false };
  if (OPERATIONS[id].requestSchema === "RepositoryCreateRequest") options.body = { name: "app", mode: "management" };
  if (OPERATIONS[id].requestSchema === "MemberRoleUpdateRequest") options.body = { role: "reader" };
  if (OPERATIONS[id].requestSchema === "InviteCreateRequest") options.body = { email: "guest@example.test", role: "reader" };
  if (OPERATIONS[id].requestSchema === "InviteAcceptRequest") options.body = { token: process.env.TS_CONFORMANCE_INVITE_TOKEN ?? "invalid-invite-token-1234" };
  if (OPERATIONS[id].requestSchema === "TopUpStartRequest") options.body = { days: 30 };
  for (const parameter of OPERATIONS[id].queryParameters) options.query = { [parameter.name]: parameter.name === "days" ? 30 : 1 };
  return options;
}

test.skipIf(!enabled)("generated OPERATIONS is exhaustive against frozen OpenAPI and reaches the real Go handler", async () => {
  const frozen = frozenOperations();
  expect(Object.keys(OPERATIONS).sort()).toEqual(Object.keys(frozen).sort());
  for (const id of Object.keys(OPERATIONS) as OperationId[]) {
    const generated = OPERATIONS[id];
    const contract = frozen[id];
    expect(generated.method).toBe(contract.method);
    expect(generated.path).toBe(contract.path);
    expect([...generated.errorStatuses, generated.successStatus].map(String).sort((a, b) => Number(a) - Number(b))).toEqual(contract.statuses);
    expect(generated.successSchema).toBe(contract.successSchema);
    expect(generated.requestSchema).toBe(contract.requestSchema);
    expect(generated.queryParameters).toEqual(contract.queryParameters);
    if (contract.requestSchema) {
      expect(REQUEST_SCHEMAS[id as keyof typeof REQUEST_SCHEMAS]).toBe(contract.requestSchema);
      expect(SCHEMAS[contract.requestSchema as keyof typeof SCHEMAS]).toEqual(schemaSpec(openapi.components?.schemas?.[contract.requestSchema]));
    }
    if (contract.successSchema) {
      expect(SCHEMAS[contract.successSchema as keyof typeof SCHEMAS]).toEqual(schemaSpec(openapi.components?.schemas?.[contract.successSchema]));
    }
  }

  const seen: Array<{ method: string; path: string; query: string; body: string | undefined }> = [];
  let cookie = `${process.env.TS_CONFORMANCE_COOKIE_NAME ?? "session"}=${session}`;
  const fetchImpl: typeof fetch = async (input, init) => {
    const url = new URL(String(input), baseURL);
    const headers = new Headers(init?.headers);
    headers.set("cookie", cookie);
    const body = typeof init?.body === "string" ? init.body : undefined;
    seen.push({ method: init?.method ?? "GET", path: url.pathname, query: url.search, body });
    const response = await fetch(url, { ...init, headers });
    const setCookie = response.headers.get("set-cookie");
    if (setCookie) cookie = setCookie.split(";", 1)[0];
    return response;
  };
  const client = new FetchApiClient({ fetch: fetchImpl, getCsrfToken: () => csrf });

  for (const id of Object.keys(OPERATIONS) as OperationId[]) {
    try {
      const result = await client.call(id, argsFor(id) as never);
      // At least the session operation is a positive end-to-end assertion:
      // FetchApiClient must receive and validate the Go handler's real schema.
      if (id === "getSession") {
        expect(result).toMatchObject({ user: { email: expect.any(String) }, csrfToken: expect.any(String) });
      }
    } catch (error) {
      // A usage error means this case never crossed the generated-client /
      // handler boundary. It must not be accepted as conformance evidence.
      expect(error).toBeInstanceOf(ApiError);
      expect(OPERATIONS[id].errorStatuses).toContain((error as ApiError).status);
      expect(Object.values(OPERATION_ERRORS[id])).toContain((error as ApiError).code);
    }
  }
  expect(seen).toHaveLength(Object.keys(OPERATIONS).length);
  for (const [index, id] of (Object.keys(OPERATIONS) as OperationId[]).entries()) {
    const request = seen[index];
    const meta = OPERATIONS[id];
    expect(request.method.toLowerCase()).toBe(meta.method);
    expect(request.path).toBe(meta.path.replace("{registryId}", process.env.TS_CONFORMANCE_REGISTRY_ID ?? "999999").replace("{memberId}", process.env.TS_CONFORMANCE_MEMBER_ID ?? "999999").replace("{inviteId}", process.env.TS_CONFORMANCE_INVITE_ID ?? "999999").replace("{batchId}", process.env.TS_CONFORMANCE_BATCH_ID ?? "a".repeat(64)));
    if (meta.requestSchema === null) {
      expect(request.body).toBeUndefined();
    } else {
      const options = argsFor(id) as { body?: unknown };
      expect(request.body).toBe(JSON.stringify(options.body));
    }
    const options = argsFor(id) as { query?: Record<string, unknown> };
    const expectedQuery = options.query
      ? `?${new URLSearchParams(Object.entries(options.query).map(([key, value]) => [key, String(value)])).toString()}`
      : "";
    expect(request.query).toBe(expectedQuery);
  }
});

test.skipIf(!enabled)("the generated client preserves the handler's cookie and CSRF boundary", async () => {
  const noCookieFetch: typeof fetch = async (input, init) => {
    // Vitest's global fetch only accepts absolute URLs in Node. Resolve every
    // generated relative URL against the exact Go-owned origin, while leaving
    // Cookie deliberately absent so the Go handler—not Node—produces 401.
    const url = new URL(String(input), baseURL);
    const headers = new Headers(init?.headers);
    headers.delete("cookie");
    headers.delete("Cookie");
    return fetch(url, { ...init, headers });
  };
  const noCookie = new FetchApiClient({ fetch: noCookieFetch, getCsrfToken: () => csrf });
  await expect(noCookie.call("getSession")).rejects.toMatchObject({ status: 401 });
  const noCSRF = new FetchApiClient({
    fetch: async (input, init) => {
      const url = new URL(String(input), baseURL);
      const headers = new Headers(init?.headers);
      headers.set("cookie", `${process.env.TS_CONFORMANCE_COOKIE_NAME ?? "session"}=${session}`);
      return fetch(url, { ...init, headers });
    },
  });
  await expect(noCSRF.call("updateRegistrySettings", { pathParams: { registryId: 999999 }, body: { anonymousPull: false } })).rejects.toMatchObject({ status: 403 });
});
