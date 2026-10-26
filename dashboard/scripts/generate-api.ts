import { createHash } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const HTTP_METHODS = ["get", "post", "put", "patch", "delete"] as const;
type HttpMethod = (typeof HTTP_METHODS)[number];

function discoveryStart(): string {
  return import.meta.url.startsWith("file:")
    ? dirname(fileURLToPath(import.meta.url))
    : process.cwd();
}

export function findRepoRoot(start: string = discoveryStart()): string {
  let current = resolve(start);
  for (;;) {
    if (existsSync(join(current, "api", "openapi-v1.json"))) return current;
    const parent = dirname(current);
    if (parent === current) {
      throw new Error("could not locate repository root containing api/openapi-v1.json");
    }
    current = parent;
  }
}

const REPO_ROOT = findRepoRoot();
const CONTRACT_PATH = join(REPO_ROOT, "api", "openapi-v1.json");
const OUTPUT_PATH = join(REPO_ROOT, "dashboard", "lib", "api", "types.ts");
const RUNTIME_TEMPLATE_PATH = join(
  REPO_ROOT,
  "dashboard",
  "scripts",
  "runtime-template.txt",
);

interface JsonSchema {
  $ref?: string;
  type?: string | string[];
  const?: unknown;
  enum?: unknown[];
  pattern?: string;
  format?: string;
  minLength?: number;
  maxLength?: number;
  minimum?: number;
  maximum?: number;
  properties?: Record<string, JsonSchema>;
  required?: string[];
  items?: JsonSchema;
  oneOf?: JsonSchema[];
  anyOf?: JsonSchema[];
  allOf?: JsonSchema[];
  description?: string;
}

interface MediaTypeObject {
  schema?: JsonSchema;
}

interface ResponseObject {
  $ref?: string;
  description?: string;
  content?: Record<string, MediaTypeObject>;
}

interface OperationObject {
  operationId?: string;
  tags?: string[];
  responses?: Record<string, ResponseObject>;
  requestBody?: { required?: boolean; content?: Record<string, MediaTypeObject> };
  parameters?: ParameterObject[];
}

interface ParameterObject {
  $ref?: string;
  name?: string;
  in?: string;
  required?: boolean;
  schema?: JsonSchema;
}

interface ComponentsObject {
  schemas?: Record<string, JsonSchema>;
  responses?: Record<string, ResponseObject>;
  parameters?: Record<string, ParameterObject>;
}

interface OpenApiDocument {
  paths?: Record<string, Record<string, unknown>>;
  components?: ComponentsObject;
}

interface EnumDeclaration {
  readonly schema: string;
  readonly constant: string;
}

const ENUM_DECLARATIONS: readonly EnumDeclaration[] = [
  { schema: "LifecycleState", constant: "LIFECYCLE_STATES" },
  { schema: "OperationState", constant: "OPERATION_STATES" },
  { schema: "Role", constant: "ROLES" },
  { schema: "DeliveryState", constant: "DELIVERY_STATES" },
  { schema: "StampStatus", constant: "STAMP_STATUSES" },
  { schema: "Redundancy", constant: "REDUNDANCIES" },
  { schema: "PolicyState", constant: "POLICY_STATES" },
  { schema: "RepositoryMode", constant: "REPOSITORY_MODES" },
];

interface OperationMeta {
  operationId: string;
  method: HttpMethod;
  path: string;
  tags: string[];
  successStatus: number;
  successSchema: string | null;
  requestSchema: string | null;
  errorStatuses: number[];
  queryParameters: { name: string; required: boolean; schema: JsonSchema }[];
}

function refName(ref: string): string {
  const parts = ref.split("/");
  return parts[parts.length - 1] ?? ref;
}

function keywordType(type: string | undefined, schema: JsonSchema, indent: number): string {
  switch (type) {
    case "string":
      return "string";
    case "integer":
    case "number":
      return "number";
    case "boolean":
      return "boolean";
    case "null":
      return "null";
    case "array":
      return `${tsType(schema.items, indent)}[]`;
    case "object":
      return objectLiteral(schema, indent);
    default:
      return "unknown";
  }
}

function tsType(schema: JsonSchema | undefined, indent: number): string {
  if (!schema) return "unknown";
  if (schema.$ref) return refName(schema.$ref);
  if ("const" in schema) return JSON.stringify(schema.const);
  if (Array.isArray(schema.enum)) {
    return schema.enum.map((value) => JSON.stringify(value)).join(" | ");
  }
  if (Array.isArray(schema.oneOf)) {
    return schema.oneOf.map((member) => tsType(member, indent)).join(" | ");
  }
  if (Array.isArray(schema.anyOf)) {
    return schema.anyOf.map((member) => tsType(member, indent)).join(" | ");
  }
  if (Array.isArray(schema.allOf)) {
    return schema.allOf.map((member) => tsType(member, indent)).join(" & ");
  }
  if (Array.isArray(schema.type)) {
    return schema.type
      .map((member) => (member === "null" ? "null" : keywordType(member, schema, indent)))
      .join(" | ");
  }
  return keywordType(schema.type, schema, indent);
}

function objectLiteral(schema: JsonSchema, indent: number): string {
  const properties = schema.properties ?? {};
  const required = new Set(schema.required ?? []);
  const keys = Object.keys(properties);
  if (keys.length === 0) return "Record<string, unknown>";
  const memberPad = "  ".repeat(indent + 1);
  const closePad = "  ".repeat(indent);
  const lines = keys.map((key) => {
    const optional = required.has(key) ? "" : "?";
    return `${memberPad}${key}${optional}: ${tsType(properties[key], indent + 1)};`;
  });
  return `{\n${lines.join("\n")}\n${closePad}}`;
}

function schemaRefName(node: {
  content?: Record<string, MediaTypeObject>;
}): string | null {
  const schema = node.content?.["application/json"]?.schema;
  return schema?.$ref ? refName(schema.$ref) : null;
}

function collectOperations(doc: OpenApiDocument): OperationMeta[] {
  const operations: OperationMeta[] = [];
  for (const [path, pathItem] of Object.entries(doc.paths ?? {})) {
    for (const [method, rawOperation] of Object.entries(pathItem)) {
      if (!HTTP_METHODS.includes(method as HttpMethod)) continue;
      const operation = rawOperation as OperationObject;
      if (!operation.operationId) continue;
      let successStatus = 0;
      let successSchema: string | null = null;
      const errorStatuses: number[] = [];
      for (const [status, response] of Object.entries(operation.responses ?? {})) {
        const numeric = Number(status);
        if (numeric >= 400) {
          errorStatuses.push(numeric);
        } else if (numeric >= 200 && numeric < 300) {
          successStatus = numeric;
          successSchema = schemaRefName(response);
        }
      }
      operations.push({
        operationId: operation.operationId,
        method: method as HttpMethod,
        path,
        tags: operation.tags ?? [],
        successStatus,
        successSchema,
        requestSchema: operation.requestBody ? schemaRefName(operation.requestBody) : null,
        errorStatuses: errorStatuses.sort((a, b) => a - b),
        queryParameters: (operation.parameters ?? [])
          .map((parameter) => parameter.$ref
            ? (doc.components?.parameters?.[refName(parameter.$ref)] ?? parameter)
            : parameter)
          .filter((parameter): parameter is ParameterObject & { name: string; schema: JsonSchema } =>
            parameter.in === "query" && typeof parameter.name === "string" && parameter.schema !== undefined)
          .map((parameter) => ({ name: parameter.name, required: parameter.required === true, schema: parameter.schema })),
      });
    }
  }
  return operations;
}

function resolveErrorRef(
  response: ResponseObject,
  components: ComponentsObject,
): JsonSchema | undefined {
  const target = response.$ref
    ? (components.responses?.[refName(response.$ref)] ?? response)
    : response;
  const schema = target.content?.["application/json"]?.schema;
  return schema?.$ref ? components.schemas?.[refName(schema.$ref)] : schema;
}

function collectErrorStatus(doc: OpenApiDocument): Map<string, number> {
  const components = doc.components ?? {};
  const status = new Map<string, number>();
  for (const pathItem of Object.values(doc.paths ?? {})) {
    for (const [method, rawOperation] of Object.entries(pathItem)) {
      if (!HTTP_METHODS.includes(method as HttpMethod)) continue;
      const operation = rawOperation as OperationObject;
      for (const [responseStatus, response] of Object.entries(operation.responses ?? {})) {
        const numeric = Number(responseStatus);
        if (numeric < 400) continue;
        const code = resolveErrorRef(response, components)?.properties?.error?.properties?.code
          ?.const;
        if (typeof code === "string") status.set(code, numeric);
      }
    }
  }
  return status;
}

function collectOperationErrors(doc: OpenApiDocument): Map<string, [string, string][]> {
  const components = doc.components ?? {};
  const errors = new Map<string, [string, string][]>();
  for (const pathItem of Object.values(doc.paths ?? {})) {
    for (const [method, rawOperation] of Object.entries(pathItem)) {
      if (!HTTP_METHODS.includes(method as HttpMethod)) continue;
      const operation = rawOperation as OperationObject;
      if (!operation.operationId) continue;
      const table: [string, string][] = [];
      for (const [responseStatus, response] of Object.entries(operation.responses ?? {})) {
        const numeric = Number(responseStatus);
        if (numeric < 400) continue;
        const code = resolveErrorRef(response, components)?.properties?.error?.properties?.code
          ?.const;
        if (typeof code === "string") table.push([String(numeric), code]);
      }
      table.sort((left, right) => Number(left[0]) - Number(right[0]));
      errors.set(operation.operationId, table);
    }
  }
  return errors;
}

function collectDecimalFields(schemas: Record<string, JsonSchema>): string[] {
  const fields: string[] = [];
  for (const [name, schema] of Object.entries(schemas)) {
    for (const [property, propertySchema] of Object.entries(schema.properties ?? {})) {
      if (propertySchema.$ref === "#/components/schemas/DecimalString") {
        fields.push(`${name}.${property}`);
      }
    }
  }
  return fields.sort();
}

function stringSpec(node: JsonSchema): Record<string, unknown> {
  const spec: Record<string, unknown> = { kind: "string" };
  if (typeof node.pattern === "string") spec.pattern = node.pattern;
  if (typeof node.format === "string") spec.format = node.format;
  if (typeof node.minLength === "number") spec.minLength = node.minLength;
  if (typeof node.maxLength === "number") spec.maxLength = node.maxLength;
  if (Array.isArray(node.enum)) spec.enum = node.enum;
  return spec;
}

function numberSpec(node: JsonSchema, integer: boolean): Record<string, unknown> {
  const spec: Record<string, unknown> = { kind: "number", integer };
  if (typeof node.format === "string") spec.format = node.format;
  if (typeof node.minimum === "number") spec.minimum = node.minimum;
  if (typeof node.maximum === "number") spec.maximum = node.maximum;
  if (Array.isArray(node.enum)) spec.enum = node.enum;
  return spec;
}

function objectSpec(node: JsonSchema): Record<string, unknown> {
  const properties: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(node.properties ?? {})) {
    properties[key] = schemaSpec(value);
  }
  return {
    kind: "object",
    properties,
    required: node.required ?? [],
    additionalProperties: false,
  };
}

function specForType(type: string | undefined, node: JsonSchema): Record<string, unknown> {
  switch (type) {
    case "string":
      return stringSpec(node);
    case "integer":
      return numberSpec(node, true);
    case "number":
      return numberSpec(node, false);
    case "boolean":
      return { kind: "boolean" };
    case "null":
      return { kind: "null" };
    case "array":
      return { kind: "array", items: schemaSpec(node.items) };
    case "object":
      return objectSpec(node);
    default:
      return { kind: "any" };
  }
}

function schemaSpec(node: JsonSchema | undefined): Record<string, unknown> {
  if (!node) return { kind: "any" };
  if (node.$ref) return { kind: "ref", ref: refName(node.$ref) };
  if (Array.isArray(node.allOf)) {
    return { kind: "intersection", members: node.allOf.map((member) => schemaSpec(member)) };
  }
  if (Array.isArray(node.oneOf)) {
    return { kind: "union", members: node.oneOf.map((member) => schemaSpec(member)) };
  }
  if (Array.isArray(node.anyOf)) {
    return { kind: "union", members: node.anyOf.map((member) => schemaSpec(member)) };
  }
  if (Array.isArray(node.type)) {
    return {
      kind: "union",
      members: node.type.map((member) => specForType(member, node)),
    };
  }
  if ("const" in node) {
    if (typeof node.const === "string") return { kind: "string", const: node.const };
    if (typeof node.const === "boolean") return { kind: "boolean", const: node.const };
    if (typeof node.const === "number") {
      return { kind: "number", integer: Number.isInteger(node.const), const: node.const };
    }
    if (node.const === null) return { kind: "null" };
  }
  if (Array.isArray(node.enum) && node.enum.every((value) => typeof value === "string")) {
    return { kind: "string", enum: node.enum };
  }
  return specForType(node.type, node);
}

function renderEnum(declaration: EnumDeclaration, schemas: Record<string, JsonSchema>): string[] {
  const schema = schemas[declaration.schema];
  const values = (schema?.enum ?? []) as unknown[];
  const rendered = values.map((value) => JSON.stringify(value));
  return [
    `export const ${declaration.constant} = [`,
    ...rendered.map((value) => `  ${value},`),
    `] as const;`,
    `export type ${declaration.schema} = (typeof ${declaration.constant})[number];`,
    "",
  ];
}

function renderErrorCode(errorCodes: string[]): string[] {
  return [
    `export const ERROR_CODES = [`,
    ...errorCodes.map((value) => `  ${JSON.stringify(value)},`),
    `] as const;`,
    `export type ErrorCode = (typeof ERROR_CODES)[number];`,
    "",
  ];
}

function renderSchema(name: string, schema: JsonSchema): string[] {
  const lines: string[] = [];
  if (schema.description) lines.push(`/** ${schema.description} */`);
  if (name === "DecimalString") {
    lines.push(`export type DecimalString = string & { readonly __brand: "DecimalString" };`, "");
    return lines;
  }
  if (name === "BatchId") {
    lines.push(`export type BatchId = string;`, "");
    return lines;
  }
  const isUnion = schema.oneOf ?? schema.anyOf ?? schema.allOf;
  if (isUnion) {
    lines.push(`export type ${name} = ${tsType(schema, 0)};`, "");
    return lines;
  }
  lines.push(`export interface ${name} ${objectLiteral(schema, 0)}`, "");
  return lines;
}

function renderSchemas(
  schemas: Record<string, JsonSchema>,
  errorCodes: string[],
): string[] {
  const lines: string[] = [];
  lines.push("export const SCHEMAS: { readonly [K in SchemaName]: SchemaSpec } = {");
  lines.push(`  ${JSON.stringify("ErrorCode")}: ${JSON.stringify({ kind: "string", enum: errorCodes })},`);
  for (const [name, schema] of Object.entries(schemas)) {
    if (name === "ErrorCode") continue;
    lines.push(`  ${JSON.stringify(name)}: ${JSON.stringify(schemaSpec(schema))},`);
  }
  lines.push("};");
  lines.push("");
  return lines;
}

function renderOperationErrors(
  operations: OperationMeta[],
  errors: Map<string, [string, string][]>,
): string[] {
  const lines: string[] = [];
  lines.push("export const OPERATION_ERRORS = {");
  for (const operation of operations) {
    const table = errors.get(operation.operationId) ?? [];
    const entries = table
      .map(([status, code]) => `${JSON.stringify(status)}: ${JSON.stringify(code)}`)
      .join(", ");
    lines.push(`  ${operation.operationId}: { ${entries} },`);
  }
  lines.push("} as const;");
  lines.push("export type OperationErrors<K extends OperationId> = (typeof OPERATION_ERRORS)[K];");
  lines.push(
    "export type OperationError<K extends OperationId> = OperationErrors<K>[keyof OperationErrors<K>] & string;",
  );
  lines.push("");
  return lines;
}

export function renderTypes(doc: OpenApiDocument, contractHash: string): string {
  const schemas: Record<string, JsonSchema> = { ...(doc.components?.schemas ?? {}) };
  const enumSchemaNames = new Set(ENUM_DECLARATIONS.map((entry) => entry.schema));
  const operations = collectOperations(doc);
  const errorCodes = (schemas.Error?.properties?.code?.enum ?? []) as string[];

  const errorCodeSchema = schemas.Error?.properties?.code;
  if (errorCodeSchema) {
    const error = schemas.Error;
    if (error) {
      schemas.Error = {
        ...error,
        properties: {
          ...(error.properties ?? {}),
          code: { $ref: "#/components/schemas/ErrorCode" },
        },
      };
    }
  }

  const lines: string[] = [];
  lines.push("// AUTO-GENERATED FILE. DO NOT EDIT.");
  lines.push("// Source contract: api/openapi-v1.json");
  lines.push(`// Contract sha256: ${contractHash}`);
  lines.push("// Regenerate with: npm run generate:api");
  lines.push("// Verify with:     npm run check:api");
  lines.push("");

  for (const declaration of ENUM_DECLARATIONS) {
    lines.push(...renderEnum(declaration, schemas));
  }
  lines.push(...renderErrorCode(errorCodes));

  for (const [name, schema] of Object.entries(schemas)) {
    if (name === "ErrorCode") continue;
    if (enumSchemaNames.has(name)) continue;
    lines.push(...renderSchema(name, schema));
  }

  lines.push("export const operationIds = [");
  lines.push(...operations.map((operation) => `  ${JSON.stringify(operation.operationId)},`));
  lines.push("] as const;");
  lines.push("export type OperationId = (typeof operationIds)[number];");
  lines.push("");

  lines.push("export interface SchemaTypes {");
  for (const name of Object.keys(schemas)) {
    lines.push(`  ${name}: ${name};`);
  }
  lines.push("  ErrorCode: ErrorCode;");
  lines.push("}");
  lines.push("export type SchemaName = keyof SchemaTypes;");
  lines.push("");

  const requestOperations = operations.filter((operation) => operation.requestSchema !== null);
  lines.push("export interface RequestTypeMap {");
  for (const operation of requestOperations) {
    lines.push(`  ${operation.operationId}: ${operation.requestSchema};`);
  }
  lines.push("}");
  lines.push("export type RequestOperationId = keyof RequestTypeMap;");
  lines.push("");

  const queryOperations = operations.filter((operation) => operation.queryParameters.length > 0);
  lines.push("export interface QueryParamsMap {");
  for (const operation of queryOperations) {
    const members = operation.queryParameters.map((parameter) =>
      `  ${parameter.name}${parameter.required ? "" : "?"}: ${tsType(parameter.schema, 1)};`,
    );
    lines.push(`  ${operation.operationId}: {\n${members.join("\n")}\n  };`);
  }
  lines.push("}");
  lines.push("export type QueryOperationId = keyof QueryParamsMap;");
  lines.push("");
  lines.push(
    "export const REQUEST_SCHEMAS: { readonly [K in RequestOperationId]: SchemaName } = {",
  );
  for (const operation of requestOperations) {
    lines.push(`  ${operation.operationId}: ${JSON.stringify(operation.requestSchema)},`);
  }
  lines.push("};");
  lines.push("");

  lines.push(...renderOperationErrors(operations, collectOperationErrors(doc)));

  lines.push("export interface OperationMeta {");
  lines.push('  readonly method: "get" | "post" | "put" | "patch" | "delete";');
  lines.push("  readonly path: string;");
  lines.push("  readonly tags: readonly string[];");
  lines.push("  readonly successStatus: number;");
  lines.push("  readonly successSchema: SchemaName;");
  lines.push("  readonly requestSchema: SchemaName | null;");
  lines.push("  readonly errorStatuses: readonly number[];");
  lines.push("  readonly queryParameters: readonly { readonly name: string; readonly required: boolean; readonly schema: SchemaSpec }[];");
  lines.push("}");
  lines.push("export const OPERATIONS: { readonly [K in OperationId]: OperationMeta } = {");
  for (const operation of operations) {
    const tags = operation.tags.map((tag) => JSON.stringify(tag)).join(", ");
    const request = operation.requestSchema
      ? JSON.stringify(operation.requestSchema)
      : "null";
    lines.push(
      `  ${operation.operationId}: { method: ${JSON.stringify(operation.method)}, path: ${JSON.stringify(operation.path)}, tags: [${tags}], successStatus: ${operation.successStatus}, successSchema: ${JSON.stringify(operation.successSchema)}, requestSchema: ${request}, errorStatuses: [${operation.errorStatuses.join(", ")}], queryParameters: ${JSON.stringify(operation.queryParameters.map((parameter) => ({ name: parameter.name, required: parameter.required, schema: schemaSpec(parameter.schema) })))}, },`,
    );
  }
  lines.push("};");
  lines.push("");

  lines.push("export interface OperationResponseMap {");
  for (const operation of operations) {
    lines.push(`  ${operation.operationId}: ${operation.successSchema};`);
  }
  lines.push("}");
  lines.push("");

  const errorStatusMap = collectErrorStatus(doc);
  lines.push("export const ERROR_STATUS: { readonly [K in ErrorCode]: number } = {");
  for (const code of errorCodes) {
    const status = errorStatusMap.get(code);
    if (status === undefined) {
      throw new Error(`no HTTP status mapped for error code ${code}`);
    }
    lines.push(`  ${JSON.stringify(code)}: ${status},`);
  }
  lines.push("};");
  lines.push("");

  const decimalFields = collectDecimalFields(schemas);
  lines.push("export const DECIMAL_STRING_FIELDS = [");
  lines.push(...decimalFields.map((field) => `  ${JSON.stringify(field)},`));
  lines.push("] as const;");
  lines.push("");

  lines.push(...renderSchemas(schemas, errorCodes));

  const runtimeTemplate = readFileSync(RUNTIME_TEMPLATE_PATH, "utf8").replace(/\s*$/, "");
  lines.push(runtimeTemplate);
  lines.push("");

  return `${lines.join("\n")}`;
}

export function generateApiTypes(): string {
  const raw = readFileSync(CONTRACT_PATH, "utf8");
  const contractHash = createHash("sha256").update(raw).digest("hex");
  const doc = JSON.parse(raw) as OpenApiDocument;
  return renderTypes(doc, contractHash);
}

function main(): void {
  const check = process.argv.includes("--check");
  const generated = generateApiTypes();
  if (check) {
    let existing = "";
    try {
      existing = readFileSync(OUTPUT_PATH, "utf8");
    } catch {
      console.error(
        "generation-clean check failed: dashboard/lib/api/types.ts is missing; run npm run generate:api",
      );
      process.exit(1);
    }
    if (existing !== generated) {
      console.error(
        "generation-clean check failed: dashboard/lib/api/types.ts is stale; run npm run generate:api",
      );
      process.exit(1);
    }
    console.log("generation-clean check passed");
    return;
  }
  mkdirSync(dirname(OUTPUT_PATH), { recursive: true });
  writeFileSync(OUTPUT_PATH, generated);
  console.log("generated dashboard/lib/api/types.ts");
}

function isMainModule(): boolean {
  return (
    Boolean(process.argv[1]) &&
    import.meta.url.startsWith("file:") &&
    resolve(process.argv[1] as string) === fileURLToPath(import.meta.url)
  );
}

if (isMainModule()) {
  main();
}
