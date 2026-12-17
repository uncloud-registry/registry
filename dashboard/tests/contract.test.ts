import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  DECIMAL_STRING_FIELDS,
  DELIVERY_STATES,
  ERROR_CODES,
  ERROR_STATUS,
  LIFECYCLE_STATES,
  OPERATION_ERRORS,
  OPERATION_STATES,
  OPERATIONS,
  POLICY_STATES,
  REDUNDANCIES,
  REPOSITORY_MODES,
  ROLES,
  STAMP_STATUSES,
  operationIds,
} from "../lib/api/types";
import { findRepoRoot, generateApiTypes } from "../scripts/generate-api";

const HTTP_METHODS = ["get", "post", "put", "patch", "delete"] as const;

const repoRoot = findRepoRoot();
const contractPath = join(repoRoot, "api", "openapi-v1.json");
const typesPath = join(repoRoot, "dashboard", "lib", "api", "types.ts");
const fixturesDir = join(repoRoot, "api", "fixtures");

const contract = JSON.parse(readFileSync(contractPath, "utf8")) as Record<
  string,
  unknown
>;

function rec(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null
    ? (value as Record<string, unknown>)
    : {};
}

function str(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function arr(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function schemaRefName(node: Record<string, unknown>): string | null {
  const schema = rec(rec(rec(node.content)["application/json"]).schema);
  const ref = str(schema.$ref);
  return ref ? (ref.split("/").pop() ?? null) : null;
}

function collectOperationIds(doc: Record<string, unknown>): string[] {
  const ids: string[] = [];
  for (const pathItem of Object.values(rec(doc.paths))) {
    for (const [method, opRaw] of Object.entries(rec(pathItem))) {
      if (!HTTP_METHODS.includes(method as (typeof HTTP_METHODS)[number])) {
        continue;
      }
      const id = str(rec(opRaw).operationId);
      if (id) ids.push(id);
    }
  }
  return ids;
}

function enumerateSchemas(doc: Record<string, unknown>): [string, Record<string, unknown>][] {
  return Object.entries(rec(rec(doc.components).schemas)).map(
    ([name, schema]) => [name, rec(schema)],
  );
}

function collectDecimalFields(doc: Record<string, unknown>): string[] {
  const fields: string[] = [];
  for (const [name, schema] of enumerateSchemas(doc)) {
    const properties = rec(schema.properties);
    for (const [prop, propSchema] of Object.entries(properties)) {
      if (str(rec(propSchema).$ref) === "#/components/schemas/DecimalString") {
        fields.push(`${name}.${prop}`);
      }
    }
  }
  return fields.sort();
}

function collectErrorStatus(doc: Record<string, unknown>): Record<string, number> {
  const responses = rec(rec(doc.components).responses);
  const out: Record<string, number> = {};
  for (const pathItem of Object.values(rec(doc.paths))) {
    for (const [method, opRaw] of Object.entries(rec(pathItem))) {
      if (!HTTP_METHODS.includes(method as (typeof HTTP_METHODS)[number])) {
        continue;
      }
      for (const [status, respRaw] of Object.entries(rec(rec(opRaw).responses))) {
        const ref = str(rec(respRaw).$ref);
        if (!ref) continue;
        const responseName = ref.split("/").pop() ?? "";
        const responseObj = rec(responses[responseName]);
        const media = rec(rec(responseObj.content)["application/json"]);
        const rawSchema = rec(media.schema);
        const schemaRef = str(rawSchema.$ref);
        const schema = schemaRef
          ? rec(rec(rec(doc.components).schemas)[schemaRef.split("/").pop() ?? ""])
          : rawSchema;
        const errorProp = rec(rec(schema.properties).error);
        const codeSchema = rec(rec(errorProp.properties).code);
        const code = str(codeSchema.const);
        const numeric = Number(status);
        if (code && numeric >= 400) out[code] = numeric;
      }
    }
  }
  return out;
}

function collectOperationErrors(
  doc: Record<string, unknown>,
): Record<string, Record<string, string>> {
  const responses = rec(rec(doc.components).responses);
  const out: Record<string, Record<string, string>> = {};
  for (const pathItem of Object.values(rec(doc.paths))) {
    for (const [method, opRaw] of Object.entries(rec(pathItem))) {
      if (!HTTP_METHODS.includes(method as (typeof HTTP_METHODS)[number])) {
        continue;
      }
      const op = rec(opRaw);
      const id = str(op.operationId);
      if (!id) continue;
      const table: Record<string, string> = {};
      for (const [status, respRaw] of Object.entries(rec(op.responses))) {
        const numeric = Number(status);
        if (numeric < 400) continue;
        const ref = str(rec(respRaw).$ref);
        if (!ref) continue;
        const responseName = ref.split("/").pop() ?? "";
        const responseObj = rec(responses[responseName]);
        const media = rec(rec(responseObj.content)["application/json"]);
        const rawSchema = rec(media.schema);
        const schemaRef = str(rawSchema.$ref);
        const schema = schemaRef
          ? rec(rec(rec(doc.components).schemas)[schemaRef.split("/").pop() ?? ""])
          : rawSchema;
        const errorProp = rec(rec(schema.properties).error);
        const resolvedCode = str(rec(rec(errorProp.properties).code).const);
        if (resolvedCode) table[String(numeric)] = resolvedCode;
      }
      out[id] = table;
    }
  }
  return out;
}

function querySchemaSpec(schema: Record<string, unknown>): Record<string, unknown> {
  const reference = str(schema.$ref);
  if (reference) return { kind: "ref", ref: reference.split("/").pop() };
  if (schema.type === "integer") {
    return {
      kind: "number",
      integer: true,
      ...(typeof schema.format === "string" ? { format: schema.format } : {}),
      ...(typeof schema.minimum === "number" ? { minimum: schema.minimum } : {}),
      ...(typeof schema.maximum === "number" ? { maximum: schema.maximum } : {}),
    };
  }
  return {
    kind: schema.type,
    ...(typeof schema.pattern === "string" ? { pattern: schema.pattern } : {}),
  };
}

interface DerivedOperation {
  method: string;
  path: string;
  tags: unknown[];
  successStatus: number | null;
  successSchema: string | null;
  requestSchema: string | null;
  errorStatuses: number[];
  queryParameters: { name: string; required: boolean; schema: unknown }[];
}

function deriveOperations(doc: Record<string, unknown>): Record<string, DerivedOperation> {
  const out: Record<string, DerivedOperation> = {};
  for (const [path, pathItemRaw] of Object.entries(rec(doc.paths))) {
    for (const [method, opRaw] of Object.entries(rec(pathItemRaw))) {
      if (!HTTP_METHODS.includes(method as (typeof HTTP_METHODS)[number])) {
        continue;
      }
      const op = rec(opRaw);
      const id = str(op.operationId);
      if (!id) continue;
      let successStatus: number | null = null;
      let successSchema: string | null = null;
      const errorStatuses: number[] = [];
      for (const [status, respRaw] of Object.entries(rec(op.responses))) {
        const numeric = Number(status);
        if (numeric >= 400) {
          errorStatuses.push(numeric);
        } else if (numeric >= 200 && numeric < 300) {
          successStatus = numeric;
          successSchema = schemaRefName(rec(respRaw));
        }
      }
      const requestBody = rec(op.requestBody);
      const requestSchema =
        Object.keys(requestBody).length > 0 ? schemaRefName(requestBody) : null;
      out[id] = {
        method,
        path,
        tags: arr(op.tags),
        successStatus,
        successSchema,
        requestSchema,
        errorStatuses: errorStatuses.sort((a, b) => a - b),
        queryParameters: arr(op.parameters).flatMap((parameterRaw): { name: string; required: boolean; schema: unknown }[] => {
          const rawParameter = rec(parameterRaw);
          const reference = str(rawParameter.$ref);
          const parameter = reference ? rec(rec(rec(doc.components).parameters)[reference.split("/").pop() ?? ""]) : rawParameter;
          if (str(parameter.in) !== "query") return [];
          const schema = rec(parameter.schema);
          return [{ name: str(parameter.name) ?? "", required: parameter.required === true, schema: querySchemaSpec(schema) }];
        }),
      };
    }
  }
  return out;
}

function enumOf(doc: Record<string, unknown>, name: string): unknown[] {
  return arr(rec(rec(rec(doc.components).schemas)[name]).enum);
}

describe("generated contract types", () => {
  it("is byte-for-byte the deterministic generation output (generation-clean)", () => {
    const expected = generateApiTypes();
    const actual = readFileSync(typesPath, "utf8");
    expect(actual).toBe(expected);
  });

  it("pins exactly the OpenAPI operationIds", () => {
    expect([...operationIds]).toEqual(collectOperationIds(contract));
    expect(operationIds).toHaveLength(22);
  });

  it("maps every operationId to its request and success DTO from the contract", () => {
    expect(OPERATIONS).toEqual(deriveOperations(contract));
  });

  it("matches the lifecycle, operation, role, and delivery state enums", () => {
    expect([...LIFECYCLE_STATES]).toEqual(enumOf(contract, "LifecycleState"));
    expect([...OPERATION_STATES]).toEqual(enumOf(contract, "OperationState"));
    expect([...ROLES]).toEqual(enumOf(contract, "Role"));
    expect([...DELIVERY_STATES]).toEqual(enumOf(contract, "DeliveryState"));
    expect([...STAMP_STATUSES]).toEqual(enumOf(contract, "StampStatus"));
    expect([...REDUNDANCIES]).toEqual(enumOf(contract, "Redundancy"));
    expect([...POLICY_STATES]).toEqual(enumOf(contract, "PolicyState"));
    expect([...REPOSITORY_MODES]).toEqual(enumOf(contract, "RepositoryMode"));
  });

  it("matches every decimal-string amount field and error code", () => {
    expect([...DECIMAL_STRING_FIELDS]).toEqual(collectDecimalFields(contract));
    const errorSchema = rec(rec(rec(contract.components).schemas).Error);
    expect([...ERROR_CODES]).toEqual(arr(rec(rec(errorSchema.properties).code).enum));
  });

  it("maps every error code to its status-specific HTTP status", () => {
    expect({ ...ERROR_STATUS }).toEqual(collectErrorStatus(contract));
  });

  it("maps each operation to exactly its contract error responses and statuses", () => {
    const derived = collectOperationErrors(contract);
    expect(OPERATION_ERRORS).toEqual(derived);
    for (const operationId of operationIds) {
      const table = derived[operationId] ?? {};
      expect(Object.keys(OPERATION_ERRORS[operationId]).sort()).toEqual(
        Object.keys(table).sort(),
      );
      expect([...OPERATIONS[operationId].errorStatuses]).toEqual(
        Object.keys(table).map(Number).sort((a, b) => a - b),
      );
    }
  });
});

describe("canonical fixture files", () => {
  it("exist as the ten frozen wire fixtures", async () => {
    const { readdirSync } = await import("node:fs");
    const files = readdirSync(fixturesDir).filter((name) => name.endsWith(".json")).sort();
    expect(files).toEqual([
      "chain.json",
      "errors.json",
      "members-invites.json",
      "quote.json",
      "registries.json",
      "registry-lifecycle.json",
      "registry-naming.json",
      "repositories.json",
      "session-authenticated.json",
      "stamps.json",
    ]);
  });

  it("only uses enum values declared by the contract", () => {
    const roles = new Set(enumOf(contract, "Role") as string[]);
    const deliveries = new Set(enumOf(contract, "DeliveryState") as string[]);
    const lifecycle = new Set(enumOf(contract, "LifecycleState") as string[]);
    const members = JSON.parse(
      readFileSync(join(fixturesDir, "members-invites.json"), "utf8"),
    );
    const registries = JSON.parse(
      readFileSync(join(fixturesDir, "registries.json"), "utf8"),
    );
    const inv = rec(rec(members).sentInvite);
    expect(roles.has(str(inv.role) as string)).toBe(true);
    expect(deliveries.has(str(inv.delivery) as string)).toBe(true);
    expect(lifecycle.has(str(rec(rec(registries).registrySummary).lifecycleState) as string)).toBe(
      true,
    );
  });
});
