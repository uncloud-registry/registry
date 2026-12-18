// AUTO-GENERATED FILE. DO NOT EDIT.
// Source contract: api/openapi-v1.json
// Contract sha256: 494d0c36fea843cb517f20b301d7cb30c64d1a00f4bfc329b181b3bc3c570e3c
// Regenerate with: npm run generate:api
// Verify with:     npm run check:api

export const LIFECYCLE_STATES = [
  "created",
  "awaiting_funds",
  "funded",
  "buying",
  "publishing",
  "ready",
  "failed",
] as const;
export type LifecycleState = (typeof LIFECYCLE_STATES)[number];

export const OPERATION_STATES = [
  "pending",
  "running",
  "succeeded",
  "failed",
] as const;
export type OperationState = (typeof OPERATION_STATES)[number];

export const ROLES = [
  "admin",
  "maintainer",
  "writer",
  "reader",
] as const;
export type Role = (typeof ROLES)[number];

export const DELIVERY_STATES = [
  "sent",
  "failed",
  "manual",
] as const;
export type DeliveryState = (typeof DELIVERY_STATES)[number];

export const STAMP_STATUSES = [
  "active",
  "expiring",
  "expired",
] as const;
export type StampStatus = (typeof STAMP_STATUSES)[number];

export const REDUNDANCIES = [
  "none",
  "medium",
] as const;
export type Redundancy = (typeof REDUNDANCIES)[number];

export const POLICY_STATES = [
  "current",
  "pending",
] as const;
export type PolicyState = (typeof POLICY_STATES)[number];

export const REPOSITORY_MODES = [
  "management",
  "dedicated",
] as const;
export type RepositoryMode = (typeof REPOSITORY_MODES)[number];

export const ERROR_CODES = [
  "validation_failed",
  "unauthenticated",
  "csrf_invalid",
  "not_found",
  "conflict",
  "chain_unavailable",
  "quote_expired",
  "operation_in_progress",
  "insufficient_funds",
  "transaction_failed",
] as const;
export type ErrorCode = (typeof ERROR_CODES)[number];

/** Canonical non-negative base-unit decimal string. Token, native, price and balance amounts NEVER use JSON numbers. */
export type DecimalString = string & { readonly __brand: "DecimalString" };

/** 64 lowercase hex characters (32 bytes). */
export type BatchId = string;

/** Public session user. Never carries credentials. */
export interface User {
  id: number;
  email: string;
  createdAt: string;
}

/** Session bootstrap response. */
export interface Session {
  user: User;
  csrfToken: string;
}

/** Deployment chain configuration. */
export interface Chain {
  chainId: number;
  chainName: string;
  rpcUrl: string;
  explorerUrl?: string;
  bzzContractAddress: string;
  postageContractAddress: string;
  blockTimeSeconds: number;
  minValidityBlocks?: number;
}

/** Public host and ENS suffix configuration for registry previews. */
export interface RegistryNaming {
  registryDomain: string;
  ensSuffix: string | null;
}

export interface Capabilities {
  canPull: boolean;
  canPush: boolean;
  canCreateRepo: boolean;
  canManageMembers: boolean;
  canTopUp: boolean;
}

export interface Member {
  id: number;
  userId: number;
  email: string;
  role: Role;
  isOwner: boolean;
  capabilities: Capabilities;
  policyState: PolicyState;
  createdAt: string;
}

export interface MemberList {
  registryId: number;
  members: Member[];
}

export interface MemberRoleUpdateRequest {
  role: Role;
}

export interface PendingInvite {
  id: number;
  email: string;
  role: Role;
  createdAt: string;
  expiresAt: string;
}

export interface PendingInviteList {
  registryId: number;
  invites: PendingInvite[];
}

/** Invite view, discriminated by delivery. The raw invite token is never returned; manual delivery additionally returns the one-time manual_url. */
export type Invite = InviteSent | InviteFailed | InviteManual;

export interface InviteCreateRequest {
  email: string;
  role: Role;
}

export interface InviteAcceptRequest {
  token: string;
}

export interface InviteAcceptResult {
  registryId: number;
  memberId: number;
  role: Role;
  accepted: boolean;
}

export interface RegistrySummary {
  id: number;
  slug: string;
  host: string;
  ensName: string | null;
  feedOwnerAddress: string;
  fundingAddress: string;
  anonymousPull: boolean;
  lifecycleState: LifecycleState;
  defaultBatchId: string | null;
  createdAt: string;
}

/** Itemized registry purchase quote with a fixed validity window. */
export interface RegistryQuote {
  registryId: number;
  sizeBytes: number;
  durationDays: number;
  redundancy: Redundancy;
  depth: number;
  bucketDepth: number;
  blocks: number;
  pricePerChunk: DecimalString;
  bzzPerChunk: DecimalString;
  totalBzz: DecimalString;
  nativeGasCost: DecimalString;
  validForSeconds: number;
  expiresAt: string;
}

/** Itemized registry purchase quote with a fixed validity window. */
export interface StorageQuote {
  sizeBytes: number;
  durationDays: number;
  redundancy: Redundancy;
  depth: number;
  bucketDepth: number;
  blocks: number;
  pricePerChunk: DecimalString;
  bzzPerChunk: DecimalString;
  totalBzz: DecimalString;
  nativeGasCost: DecimalString;
  validForSeconds: number;
  expiresAt: string;
}

export interface RegistryDetail {
  registry: RegistrySummary;
  quote: RegistryQuote;
  lifecycle: RegistryLifecycle;
  operation: Operation | null;
}

export interface RegistryList {
  registries: RegistrySummary[];
}

/** Host and ENS name are derived from slug (contract 1.1.0); host and ensName are rejected. */
export interface RegistryCreateRequest {
  slug: string;
  anonymousPull?: boolean;
  storage?: RegistryStorageRequest;
}

export interface RegistryStorageRequest {
  sizeBytes: number;
  durationDays: number;
  redundancy: Redundancy;
}

export interface RegistrySettingsUpdate {
  anonymousPull: boolean;
}

export interface Operation {
  id: number;
  registryId: number;
  kind: string;
  state: OperationState;
  transactionHash?: string | null;
  createdAt: string;
  updatedAt: string;
}

export interface RegistryLifecycle {
  registryId: number;
  state: LifecycleState;
  operationState: OperationState;
  retryable: boolean;
  failureReason?: string | null;
  transactionHash?: string | null;
  updatedAt: string;
}

export interface RegistryRetryResult {
  registryId: number;
  accepted: boolean;
  state: LifecycleState;
  operation: Operation;
}

export interface Stamp {
  batchId: BatchId;
  label: string;
  management: boolean;
  depth: number;
  bucketDepth: number;
  utilizationBps: number;
  capacityBytes: number;
  remainingBalance: DecimalString;
  lastPrice: DecimalString;
  estimatedExpiryAt: string;
  expiresInSeconds: number;
  status: StampStatus;
}

export interface StampList {
  registryId: number;
  stamps: Stamp[];
}

export interface TopUpQuote {
  batchId: BatchId;
  days: number;
  topUpAmount: DecimalString;
  nativeGasCost: DecimalString;
  lastPrice: DecimalString;
  validForSeconds: number;
  expiresAt: string;
}

export interface TopUpStartRequest {
  days: number;
}

export interface Repository {
  name: string;
  mode: RepositoryMode;
  batchId: string | null;
  tagCount: number;
  lastPushAt: string | null;
  createdAt: string;
}

export interface RepositoryList {
  registryId: number;
  repositories: Repository[];
}

export interface Tag {
  tag: string;
  digest: string;
  mediaType: string;
  sizeBytes: number | null;
  platform: "single" | "multi";
}

export interface TagPage {
  registryId: number;
  repository: string;
  tags: Tag[];
  repoUpdatedAt: string | null;
  nextCursor: string | null;
}

/** Repository create request, discriminated by mode: management vs dedicated. */
export type RepositoryCreateRequest = RepositoryCreateManagement | RepositoryCreateDedicated;

export interface Error {
  code: ErrorCode;
  message: string;
  retryable: boolean;
}

/** Fixed error envelope: {error:{code,message,retryable}}. No dependency detail. */
export interface ErrorEnvelope {
  error: Error;
}

/** Invite view for a successfully delivered invitation. */
export interface InviteSent {
  id: number;
  registryId: number;
  email: string;
  role: Role;
  delivery: "sent";
  invitedBy: string;
  expiresAt: string;
  createdAt: string;
}

/** Invite view for a failed delivery. Carries no manual_url. */
export interface InviteFailed {
  id: number;
  registryId: number;
  email: string;
  role: Role;
  delivery: "failed";
  invitedBy: string;
  expiresAt: string;
  createdAt: string;
  failureReason?: string | null;
}

/** Invite view for manual delivery. manual_url is required and present only here. */
export interface InviteManual {
  id: number;
  registryId: number;
  email: string;
  role: Role;
  delivery: "manual";
  invitedBy: string;
  expiresAt: string;
  createdAt: string;
  manual_url: string;
}

/** Create a management (shared default batch) repository. Sizing fields are forbidden. */
export interface RepositoryCreateManagement {
  name: string;
  mode: "management";
}

/** Create a dedicated (sized) repository. Sizing, duration, and redundancy are required. */
export interface RepositoryCreateDedicated {
  name: string;
  mode: "dedicated";
  sizeBytes: number;
  durationDays: number;
  redundancy: Redundancy;
}

/** Reusable 400 validation_failed error body. Normatively pins code and retryable; status-specific responses must use this schema, not the general ErrorEnvelope. */
export interface BadRequestError {
  error: {
    code: "validation_failed";
    message: string;
    retryable: false;
  };
}

/** Reusable 401 unauthenticated error body. Normatively pins code and retryable; status-specific responses must use this schema, not the general ErrorEnvelope. */
export interface UnauthenticatedError {
  error: {
    code: "unauthenticated";
    message: string;
    retryable: false;
  };
}

/** Reusable 402 insufficient_funds error body. Normatively pins code and retryable; status-specific responses must use this schema, not the general ErrorEnvelope. */
export interface PaymentRequiredError {
  error: {
    code: "insufficient_funds";
    message: string;
    retryable: true;
  };
}

/** Reusable 403 csrf_invalid error body. Normatively pins code and retryable; status-specific responses must use this schema, not the general ErrorEnvelope. */
export interface ForbiddenError {
  error: {
    code: "csrf_invalid";
    message: string;
    retryable: false;
  };
}

/** Reusable 404 not_found error body. Normatively pins code and retryable; status-specific responses must use this schema, not the general ErrorEnvelope. */
export interface NotFoundError {
  error: {
    code: "not_found";
    message: string;
    retryable: false;
  };
}

/** Reusable 409 conflict error body. Normatively pins code and retryable; status-specific responses must use this schema, not the general ErrorEnvelope. */
export interface ConflictError {
  error: {
    code: "conflict";
    message: string;
    retryable: false;
  };
}

/** Reusable 410 quote_expired error body. Normatively pins code and retryable; status-specific responses must use this schema, not the general ErrorEnvelope. */
export interface QuoteExpiredError {
  error: {
    code: "quote_expired";
    message: string;
    retryable: true;
  };
}

/** Reusable 423 operation_in_progress error body. Normatively pins code and retryable; status-specific responses must use this schema, not the general ErrorEnvelope. */
export interface LockedError {
  error: {
    code: "operation_in_progress";
    message: string;
    retryable: true;
  };
}

/** Reusable 502 transaction_failed error body. Normatively pins code and retryable; status-specific responses must use this schema, not the general ErrorEnvelope. */
export interface BadGatewayError {
  error: {
    code: "transaction_failed";
    message: string;
    retryable: true;
  };
}

/** Reusable 503 chain_unavailable error body. Normatively pins code and retryable; status-specific responses must use this schema, not the general ErrorEnvelope. */
export interface ServiceUnavailableError {
  error: {
    code: "chain_unavailable";
    message: string;
    retryable: true;
  };
}

export const operationIds = [
  "getSession",
  "getChain",
  "getRegistryNaming",
  "getStorageQuote",
  "listRegistries",
  "createRegistry",
  "getRegistry",
  "updateRegistrySettings",
  "getRegistryQuote",
  "retryRegistry",
  "listStamps",
  "getTopUpQuote",
  "startTopUp",
  "listRepositories",
  "createRepository",
  "listRepositoryTags",
  "listMembers",
  "updateMemberRole",
  "listInvites",
  "createInvite",
  "resendInvite",
  "acceptInvite",
] as const;
export type OperationId = (typeof operationIds)[number];

export interface SchemaTypes {
  DecimalString: DecimalString;
  BatchId: BatchId;
  LifecycleState: LifecycleState;
  OperationState: OperationState;
  Role: Role;
  DeliveryState: DeliveryState;
  StampStatus: StampStatus;
  Redundancy: Redundancy;
  PolicyState: PolicyState;
  RepositoryMode: RepositoryMode;
  User: User;
  Session: Session;
  Chain: Chain;
  RegistryNaming: RegistryNaming;
  Capabilities: Capabilities;
  Member: Member;
  MemberList: MemberList;
  MemberRoleUpdateRequest: MemberRoleUpdateRequest;
  PendingInvite: PendingInvite;
  PendingInviteList: PendingInviteList;
  Invite: Invite;
  InviteCreateRequest: InviteCreateRequest;
  InviteAcceptRequest: InviteAcceptRequest;
  InviteAcceptResult: InviteAcceptResult;
  RegistrySummary: RegistrySummary;
  RegistryQuote: RegistryQuote;
  StorageQuote: StorageQuote;
  RegistryDetail: RegistryDetail;
  RegistryList: RegistryList;
  RegistryCreateRequest: RegistryCreateRequest;
  RegistryStorageRequest: RegistryStorageRequest;
  RegistrySettingsUpdate: RegistrySettingsUpdate;
  Operation: Operation;
  RegistryLifecycle: RegistryLifecycle;
  RegistryRetryResult: RegistryRetryResult;
  Stamp: Stamp;
  StampList: StampList;
  TopUpQuote: TopUpQuote;
  TopUpStartRequest: TopUpStartRequest;
  Repository: Repository;
  RepositoryList: RepositoryList;
  Tag: Tag;
  TagPage: TagPage;
  RepositoryCreateRequest: RepositoryCreateRequest;
  Error: Error;
  ErrorEnvelope: ErrorEnvelope;
  InviteSent: InviteSent;
  InviteFailed: InviteFailed;
  InviteManual: InviteManual;
  RepositoryCreateManagement: RepositoryCreateManagement;
  RepositoryCreateDedicated: RepositoryCreateDedicated;
  BadRequestError: BadRequestError;
  UnauthenticatedError: UnauthenticatedError;
  PaymentRequiredError: PaymentRequiredError;
  ForbiddenError: ForbiddenError;
  NotFoundError: NotFoundError;
  ConflictError: ConflictError;
  QuoteExpiredError: QuoteExpiredError;
  LockedError: LockedError;
  BadGatewayError: BadGatewayError;
  ServiceUnavailableError: ServiceUnavailableError;
  ErrorCode: ErrorCode;
}
export type SchemaName = keyof SchemaTypes;

export interface RequestTypeMap {
  createRegistry: RegistryCreateRequest;
  updateRegistrySettings: RegistrySettingsUpdate;
  startTopUp: TopUpStartRequest;
  createRepository: RepositoryCreateRequest;
  updateMemberRole: MemberRoleUpdateRequest;
  createInvite: InviteCreateRequest;
  acceptInvite: InviteAcceptRequest;
}
export type RequestOperationId = keyof RequestTypeMap;

export interface QueryParamsMap {
  getStorageQuote: {
  sizeBytes: number;
  durationDays: number;
  redundancy: Redundancy;
  };
  getTopUpQuote: {
  days: number;
  };
  listRepositoryTags: {
  cursor?: string;
  limit?: number;
  };
}
export type QueryOperationId = keyof QueryParamsMap;

export const REQUEST_SCHEMAS: { readonly [K in RequestOperationId]: SchemaName } = {
  createRegistry: "RegistryCreateRequest",
  updateRegistrySettings: "RegistrySettingsUpdate",
  startTopUp: "TopUpStartRequest",
  createRepository: "RepositoryCreateRequest",
  updateMemberRole: "MemberRoleUpdateRequest",
  createInvite: "InviteCreateRequest",
  acceptInvite: "InviteAcceptRequest",
};

export const OPERATION_ERRORS = {
  getSession: { "401": "unauthenticated" },
  getChain: { "401": "unauthenticated", "503": "chain_unavailable" },
  getRegistryNaming: { "401": "unauthenticated", "503": "chain_unavailable" },
  getStorageQuote: { "400": "validation_failed", "401": "unauthenticated", "503": "chain_unavailable" },
  listRegistries: { "401": "unauthenticated" },
  createRegistry: { "400": "validation_failed", "401": "unauthenticated", "403": "csrf_invalid", "409": "conflict", "503": "chain_unavailable" },
  getRegistry: { "401": "unauthenticated", "404": "not_found" },
  updateRegistrySettings: { "400": "validation_failed", "401": "unauthenticated", "403": "csrf_invalid", "404": "not_found" },
  getRegistryQuote: { "401": "unauthenticated", "404": "not_found", "503": "chain_unavailable" },
  retryRegistry: { "400": "validation_failed", "401": "unauthenticated", "403": "csrf_invalid", "404": "not_found", "409": "conflict", "503": "chain_unavailable" },
  listStamps: { "401": "unauthenticated", "404": "not_found" },
  getTopUpQuote: { "400": "validation_failed", "401": "unauthenticated", "404": "not_found", "503": "chain_unavailable" },
  startTopUp: { "400": "validation_failed", "401": "unauthenticated", "402": "insufficient_funds", "403": "csrf_invalid", "404": "not_found", "409": "conflict", "410": "quote_expired", "423": "operation_in_progress", "503": "chain_unavailable" },
  listRepositories: { "401": "unauthenticated", "404": "not_found", "503": "chain_unavailable" },
  createRepository: { "400": "validation_failed", "401": "unauthenticated", "403": "csrf_invalid", "404": "not_found", "409": "conflict", "503": "chain_unavailable" },
  listRepositoryTags: { "400": "validation_failed", "401": "unauthenticated", "404": "not_found", "503": "chain_unavailable" },
  listMembers: { "401": "unauthenticated", "404": "not_found" },
  updateMemberRole: { "400": "validation_failed", "401": "unauthenticated", "403": "csrf_invalid", "404": "not_found", "409": "conflict" },
  listInvites: { "401": "unauthenticated", "404": "not_found", "503": "chain_unavailable" },
  createInvite: { "400": "validation_failed", "401": "unauthenticated", "403": "csrf_invalid", "404": "not_found", "409": "conflict", "502": "transaction_failed" },
  resendInvite: { "400": "validation_failed", "401": "unauthenticated", "403": "csrf_invalid", "404": "not_found", "409": "conflict", "502": "transaction_failed" },
  acceptInvite: { "400": "validation_failed", "401": "unauthenticated", "403": "csrf_invalid", "404": "not_found", "409": "conflict" },
} as const;
export type OperationErrors<K extends OperationId> = (typeof OPERATION_ERRORS)[K];
export type OperationError<K extends OperationId> = OperationErrors<K>[keyof OperationErrors<K>] & string;

export interface OperationMeta {
  readonly method: "get" | "post" | "put" | "patch" | "delete";
  readonly path: string;
  readonly tags: readonly string[];
  readonly successStatus: number;
  readonly successSchema: SchemaName;
  readonly requestSchema: SchemaName | null;
  readonly errorStatuses: readonly number[];
  readonly queryParameters: readonly { readonly name: string; readonly required: boolean; readonly schema: SchemaSpec }[];
}
export const OPERATIONS: { readonly [K in OperationId]: OperationMeta } = {
  getSession: { method: "get", path: "/api/v1/session", tags: ["session"], successStatus: 200, successSchema: "Session", requestSchema: null, errorStatuses: [401], queryParameters: [], },
  getChain: { method: "get", path: "/api/v1/chain", tags: ["chain"], successStatus: 200, successSchema: "Chain", requestSchema: null, errorStatuses: [401, 503], queryParameters: [], },
  getRegistryNaming: { method: "get", path: "/api/v1/registry-naming", tags: ["registries"], successStatus: 200, successSchema: "RegistryNaming", requestSchema: null, errorStatuses: [401, 503], queryParameters: [], },
  getStorageQuote: { method: "get", path: "/api/v1/quote", tags: ["registries"], successStatus: 200, successSchema: "StorageQuote", requestSchema: null, errorStatuses: [400, 401, 503], queryParameters: [{"name":"sizeBytes","required":true,"schema":{"kind":"number","integer":true,"format":"int64","minimum":1}},{"name":"durationDays","required":true,"schema":{"kind":"number","integer":true,"minimum":1}},{"name":"redundancy","required":true,"schema":{"kind":"ref","ref":"Redundancy"}}], },
  listRegistries: { method: "get", path: "/api/v1/registries", tags: ["registries"], successStatus: 200, successSchema: "RegistryList", requestSchema: null, errorStatuses: [401], queryParameters: [], },
  createRegistry: { method: "post", path: "/api/v1/registries", tags: ["registries"], successStatus: 201, successSchema: "RegistryDetail", requestSchema: "RegistryCreateRequest", errorStatuses: [400, 401, 403, 409, 503], queryParameters: [], },
  getRegistry: { method: "get", path: "/api/v1/registries/{registryId}", tags: ["registries"], successStatus: 200, successSchema: "RegistryDetail", requestSchema: null, errorStatuses: [401, 404], queryParameters: [], },
  updateRegistrySettings: { method: "patch", path: "/api/v1/registries/{registryId}", tags: ["registries"], successStatus: 200, successSchema: "RegistrySummary", requestSchema: "RegistrySettingsUpdate", errorStatuses: [400, 401, 403, 404], queryParameters: [], },
  getRegistryQuote: { method: "get", path: "/api/v1/registries/{registryId}/quote", tags: ["registry-lifecycle"], successStatus: 200, successSchema: "RegistryQuote", requestSchema: null, errorStatuses: [401, 404, 503], queryParameters: [], },
  retryRegistry: { method: "post", path: "/api/v1/registries/{registryId}/retry", tags: ["registry-lifecycle"], successStatus: 202, successSchema: "RegistryRetryResult", requestSchema: null, errorStatuses: [400, 401, 403, 404, 409, 503], queryParameters: [], },
  listStamps: { method: "get", path: "/api/v1/registries/{registryId}/stamps", tags: ["storage"], successStatus: 200, successSchema: "StampList", requestSchema: null, errorStatuses: [401, 404], queryParameters: [], },
  getTopUpQuote: { method: "get", path: "/api/v1/registries/{registryId}/stamps/{batchId}/topup-quote", tags: ["storage"], successStatus: 200, successSchema: "TopUpQuote", requestSchema: null, errorStatuses: [400, 401, 404, 503], queryParameters: [{"name":"days","required":true,"schema":{"kind":"number","integer":true,"minimum":1,"maximum":3650}}], },
  startTopUp: { method: "post", path: "/api/v1/registries/{registryId}/stamps/{batchId}/topup", tags: ["storage"], successStatus: 202, successSchema: "Operation", requestSchema: "TopUpStartRequest", errorStatuses: [400, 401, 402, 403, 404, 409, 410, 423, 503], queryParameters: [], },
  listRepositories: { method: "get", path: "/api/v1/registries/{registryId}/repos", tags: ["repositories"], successStatus: 200, successSchema: "RepositoryList", requestSchema: null, errorStatuses: [401, 404, 503], queryParameters: [], },
  createRepository: { method: "post", path: "/api/v1/registries/{registryId}/repos", tags: ["repositories"], successStatus: 201, successSchema: "Repository", requestSchema: "RepositoryCreateRequest", errorStatuses: [400, 401, 403, 404, 409, 503], queryParameters: [], },
  listRepositoryTags: { method: "get", path: "/api/v1/registries/{registryId}/repos/{repoName}/tags", tags: ["repositories"], successStatus: 200, successSchema: "TagPage", requestSchema: null, errorStatuses: [400, 401, 404, 503], queryParameters: [{"name":"cursor","required":false,"schema":{"kind":"string","pattern":"^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$"}},{"name":"limit","required":false,"schema":{"kind":"number","integer":true,"minimum":1,"maximum":100}}], },
  listMembers: { method: "get", path: "/api/v1/registries/{registryId}/members", tags: ["members"], successStatus: 200, successSchema: "MemberList", requestSchema: null, errorStatuses: [401, 404], queryParameters: [], },
  updateMemberRole: { method: "patch", path: "/api/v1/registries/{registryId}/members/{memberId}", tags: ["members"], successStatus: 200, successSchema: "Member", requestSchema: "MemberRoleUpdateRequest", errorStatuses: [400, 401, 403, 404, 409], queryParameters: [], },
  listInvites: { method: "get", path: "/api/v1/registries/{registryId}/invites", tags: ["members"], successStatus: 200, successSchema: "PendingInviteList", requestSchema: null, errorStatuses: [401, 404, 503], queryParameters: [], },
  createInvite: { method: "post", path: "/api/v1/registries/{registryId}/invites", tags: ["members"], successStatus: 201, successSchema: "Invite", requestSchema: "InviteCreateRequest", errorStatuses: [400, 401, 403, 404, 409, 502], queryParameters: [], },
  resendInvite: { method: "post", path: "/api/v1/registries/{registryId}/invites/{inviteId}/resend", tags: ["members"], successStatus: 200, successSchema: "Invite", requestSchema: null, errorStatuses: [400, 401, 403, 404, 409, 502], queryParameters: [], },
  acceptInvite: { method: "post", path: "/api/v1/invites/accept", tags: ["invites"], successStatus: 200, successSchema: "InviteAcceptResult", requestSchema: "InviteAcceptRequest", errorStatuses: [400, 401, 403, 404, 409], queryParameters: [], },
};

export interface OperationResponseMap {
  getSession: Session;
  getChain: Chain;
  getRegistryNaming: RegistryNaming;
  getStorageQuote: StorageQuote;
  listRegistries: RegistryList;
  createRegistry: RegistryDetail;
  getRegistry: RegistryDetail;
  updateRegistrySettings: RegistrySummary;
  getRegistryQuote: RegistryQuote;
  retryRegistry: RegistryRetryResult;
  listStamps: StampList;
  getTopUpQuote: TopUpQuote;
  startTopUp: Operation;
  listRepositories: RepositoryList;
  createRepository: Repository;
  listRepositoryTags: TagPage;
  listMembers: MemberList;
  updateMemberRole: Member;
  listInvites: PendingInviteList;
  createInvite: Invite;
  resendInvite: Invite;
  acceptInvite: InviteAcceptResult;
}

export const ERROR_STATUS: { readonly [K in ErrorCode]: number } = {
  "validation_failed": 400,
  "unauthenticated": 401,
  "csrf_invalid": 403,
  "not_found": 404,
  "conflict": 409,
  "chain_unavailable": 503,
  "quote_expired": 410,
  "operation_in_progress": 423,
  "insufficient_funds": 402,
  "transaction_failed": 502,
};

export const DECIMAL_STRING_FIELDS = [
  "RegistryQuote.bzzPerChunk",
  "RegistryQuote.nativeGasCost",
  "RegistryQuote.pricePerChunk",
  "RegistryQuote.totalBzz",
  "Stamp.lastPrice",
  "Stamp.remainingBalance",
  "StorageQuote.bzzPerChunk",
  "StorageQuote.nativeGasCost",
  "StorageQuote.pricePerChunk",
  "StorageQuote.totalBzz",
  "TopUpQuote.lastPrice",
  "TopUpQuote.nativeGasCost",
  "TopUpQuote.topUpAmount",
] as const;

export const SCHEMAS: { readonly [K in SchemaName]: SchemaSpec } = {
  "ErrorCode": {"kind":"string","enum":["validation_failed","unauthenticated","csrf_invalid","not_found","conflict","chain_unavailable","quote_expired","operation_in_progress","insufficient_funds","transaction_failed"]},
  "DecimalString": {"kind":"string","pattern":"^(0|[1-9][0-9]*)$"},
  "BatchId": {"kind":"string","pattern":"^[0-9a-f]{64}$"},
  "LifecycleState": {"kind":"string","enum":["created","awaiting_funds","funded","buying","publishing","ready","failed"]},
  "OperationState": {"kind":"string","enum":["pending","running","succeeded","failed"]},
  "Role": {"kind":"string","enum":["admin","maintainer","writer","reader"]},
  "DeliveryState": {"kind":"string","enum":["sent","failed","manual"]},
  "StampStatus": {"kind":"string","enum":["active","expiring","expired"]},
  "Redundancy": {"kind":"string","enum":["none","medium"]},
  "PolicyState": {"kind":"string","enum":["current","pending"]},
  "RepositoryMode": {"kind":"string","enum":["management","dedicated"]},
  "User": {"kind":"object","properties":{"id":{"kind":"number","integer":true,"format":"int64","minimum":1},"email":{"kind":"string","format":"email","maxLength":320},"createdAt":{"kind":"string","format":"date-time"}},"required":["id","email","createdAt"],"additionalProperties":false},
  "Session": {"kind":"object","properties":{"user":{"kind":"ref","ref":"User"},"csrfToken":{"kind":"string","minLength":1,"maxLength":512}},"required":["user","csrfToken"],"additionalProperties":false},
  "Chain": {"kind":"object","properties":{"chainId":{"kind":"number","integer":true,"format":"int64","minimum":1},"chainName":{"kind":"string","maxLength":64},"rpcUrl":{"kind":"string","format":"uri"},"explorerUrl":{"kind":"string","format":"uri"},"bzzContractAddress":{"kind":"string","pattern":"^0x[0-9a-fA-F]{40}$"},"postageContractAddress":{"kind":"string","pattern":"^0x[0-9a-fA-F]{40}$"},"blockTimeSeconds":{"kind":"number","integer":true,"minimum":1},"minValidityBlocks":{"kind":"number","integer":true,"minimum":0}},"required":["chainId","chainName","rpcUrl","bzzContractAddress","postageContractAddress","blockTimeSeconds"],"additionalProperties":false},
  "RegistryNaming": {"kind":"object","properties":{"registryDomain":{"kind":"string","minLength":1},"ensSuffix":{"kind":"union","members":[{"kind":"string"},{"kind":"null"}]}},"required":["registryDomain","ensSuffix"],"additionalProperties":false},
  "Capabilities": {"kind":"object","properties":{"canPull":{"kind":"boolean"},"canPush":{"kind":"boolean"},"canCreateRepo":{"kind":"boolean"},"canManageMembers":{"kind":"boolean"},"canTopUp":{"kind":"boolean"}},"required":["canPull","canPush","canCreateRepo","canManageMembers","canTopUp"],"additionalProperties":false},
  "Member": {"kind":"object","properties":{"id":{"kind":"number","integer":true,"format":"int64","minimum":1},"userId":{"kind":"number","integer":true,"format":"int64","minimum":1},"email":{"kind":"string","format":"email","maxLength":320},"role":{"kind":"ref","ref":"Role"},"isOwner":{"kind":"boolean"},"capabilities":{"kind":"ref","ref":"Capabilities"},"policyState":{"kind":"ref","ref":"PolicyState"},"createdAt":{"kind":"string","format":"date-time"}},"required":["id","userId","email","role","isOwner","capabilities","policyState","createdAt"],"additionalProperties":false},
  "MemberList": {"kind":"object","properties":{"registryId":{"kind":"number","integer":true,"format":"int64","minimum":1},"members":{"kind":"array","items":{"kind":"ref","ref":"Member"}}},"required":["registryId","members"],"additionalProperties":false},
  "MemberRoleUpdateRequest": {"kind":"object","properties":{"role":{"kind":"ref","ref":"Role"}},"required":["role"],"additionalProperties":false},
  "PendingInvite": {"kind":"object","properties":{"id":{"kind":"number","integer":true,"format":"int64","minimum":1},"email":{"kind":"string","format":"email"},"role":{"kind":"ref","ref":"Role"},"createdAt":{"kind":"string","format":"date-time"},"expiresAt":{"kind":"string","format":"date-time"}},"required":["id","email","role","createdAt","expiresAt"],"additionalProperties":false},
  "PendingInviteList": {"kind":"object","properties":{"registryId":{"kind":"number","integer":true,"format":"int64","minimum":1},"invites":{"kind":"array","items":{"kind":"ref","ref":"PendingInvite"}}},"required":["registryId","invites"],"additionalProperties":false},
  "Invite": {"kind":"union","members":[{"kind":"ref","ref":"InviteSent"},{"kind":"ref","ref":"InviteFailed"},{"kind":"ref","ref":"InviteManual"}]},
  "InviteCreateRequest": {"kind":"object","properties":{"email":{"kind":"string","format":"email","maxLength":320},"role":{"kind":"ref","ref":"Role"}},"required":["email","role"],"additionalProperties":false},
  "InviteAcceptRequest": {"kind":"object","properties":{"token":{"kind":"string","minLength":16,"maxLength":512}},"required":["token"],"additionalProperties":false},
  "InviteAcceptResult": {"kind":"object","properties":{"registryId":{"kind":"number","integer":true,"format":"int64","minimum":1},"memberId":{"kind":"number","integer":true,"format":"int64","minimum":1},"role":{"kind":"ref","ref":"Role"},"accepted":{"kind":"boolean"}},"required":["registryId","memberId","role","accepted"],"additionalProperties":false},
  "RegistrySummary": {"kind":"object","properties":{"id":{"kind":"number","integer":true,"format":"int64","minimum":1},"slug":{"kind":"string","pattern":"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$","maxLength":63},"host":{"kind":"string","minLength":1,"maxLength":253},"ensName":{"kind":"union","members":[{"kind":"string","minLength":1,"maxLength":253},{"kind":"null"}]},"feedOwnerAddress":{"kind":"string","pattern":"^0x[0-9a-fA-F]{40}$"},"fundingAddress":{"kind":"string","pattern":"^0x[0-9a-fA-F]{40}$"},"anonymousPull":{"kind":"boolean"},"lifecycleState":{"kind":"ref","ref":"LifecycleState"},"defaultBatchId":{"kind":"union","members":[{"kind":"string","pattern":"^[0-9a-f]{64}$"},{"kind":"null"}]},"createdAt":{"kind":"string","format":"date-time"}},"required":["id","slug","host","ensName","feedOwnerAddress","fundingAddress","anonymousPull","lifecycleState","defaultBatchId","createdAt"],"additionalProperties":false},
  "RegistryQuote": {"kind":"object","properties":{"registryId":{"kind":"number","integer":true,"format":"int64","minimum":1},"sizeBytes":{"kind":"number","integer":true,"format":"int64","minimum":1},"durationDays":{"kind":"number","integer":true,"minimum":1},"redundancy":{"kind":"ref","ref":"Redundancy"},"depth":{"kind":"number","integer":true,"minimum":0},"bucketDepth":{"kind":"number","integer":true,"minimum":0},"blocks":{"kind":"number","integer":true,"format":"int64","minimum":0},"pricePerChunk":{"kind":"ref","ref":"DecimalString"},"bzzPerChunk":{"kind":"ref","ref":"DecimalString"},"totalBzz":{"kind":"ref","ref":"DecimalString"},"nativeGasCost":{"kind":"ref","ref":"DecimalString"},"validForSeconds":{"kind":"number","integer":true,"minimum":1},"expiresAt":{"kind":"string","format":"date-time"}},"required":["registryId","sizeBytes","durationDays","redundancy","depth","bucketDepth","blocks","pricePerChunk","bzzPerChunk","totalBzz","nativeGasCost","validForSeconds","expiresAt"],"additionalProperties":false},
  "StorageQuote": {"kind":"object","properties":{"sizeBytes":{"kind":"number","integer":true,"format":"int64","minimum":1},"durationDays":{"kind":"number","integer":true,"minimum":1},"redundancy":{"kind":"ref","ref":"Redundancy"},"depth":{"kind":"number","integer":true,"minimum":0},"bucketDepth":{"kind":"number","integer":true,"minimum":0},"blocks":{"kind":"number","integer":true,"format":"int64","minimum":0},"pricePerChunk":{"kind":"ref","ref":"DecimalString"},"bzzPerChunk":{"kind":"ref","ref":"DecimalString"},"totalBzz":{"kind":"ref","ref":"DecimalString"},"nativeGasCost":{"kind":"ref","ref":"DecimalString"},"validForSeconds":{"kind":"number","integer":true,"minimum":1},"expiresAt":{"kind":"string","format":"date-time"}},"required":["sizeBytes","durationDays","redundancy","depth","bucketDepth","blocks","pricePerChunk","bzzPerChunk","totalBzz","nativeGasCost","validForSeconds","expiresAt"],"additionalProperties":false},
  "RegistryDetail": {"kind":"object","properties":{"registry":{"kind":"ref","ref":"RegistrySummary"},"quote":{"kind":"ref","ref":"RegistryQuote"},"lifecycle":{"kind":"ref","ref":"RegistryLifecycle"},"operation":{"kind":"union","members":[{"kind":"ref","ref":"Operation"},{"kind":"null"}]}},"required":["registry","quote","lifecycle","operation"],"additionalProperties":false},
  "RegistryList": {"kind":"object","properties":{"registries":{"kind":"array","items":{"kind":"ref","ref":"RegistrySummary"}}},"required":["registries"],"additionalProperties":false},
  "RegistryCreateRequest": {"kind":"object","properties":{"slug":{"kind":"string","pattern":"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$","maxLength":63},"anonymousPull":{"kind":"boolean"},"storage":{"kind":"ref","ref":"RegistryStorageRequest"}},"required":["slug"],"additionalProperties":false},
  "RegistryStorageRequest": {"kind":"object","properties":{"sizeBytes":{"kind":"number","integer":true,"format":"int64","minimum":1},"durationDays":{"kind":"number","integer":true,"minimum":1},"redundancy":{"kind":"ref","ref":"Redundancy"}},"required":["sizeBytes","durationDays","redundancy"],"additionalProperties":false},
  "RegistrySettingsUpdate": {"kind":"object","properties":{"anonymousPull":{"kind":"boolean"}},"required":["anonymousPull"],"additionalProperties":false},
  "Operation": {"kind":"object","properties":{"id":{"kind":"number","integer":true,"format":"int64","minimum":1},"registryId":{"kind":"number","integer":true,"format":"int64","minimum":1},"kind":{"kind":"string","minLength":1,"maxLength":64},"state":{"kind":"ref","ref":"OperationState"},"transactionHash":{"kind":"union","members":[{"kind":"string","pattern":"^0x[0-9a-fA-F]{64}$"},{"kind":"null"}]},"createdAt":{"kind":"string","format":"date-time"},"updatedAt":{"kind":"string","format":"date-time"}},"required":["id","registryId","kind","state","createdAt","updatedAt"],"additionalProperties":false},
  "RegistryLifecycle": {"kind":"object","properties":{"registryId":{"kind":"number","integer":true,"format":"int64","minimum":1},"state":{"kind":"ref","ref":"LifecycleState"},"operationState":{"kind":"ref","ref":"OperationState"},"retryable":{"kind":"boolean"},"failureReason":{"kind":"union","members":[{"kind":"string","maxLength":512},{"kind":"null"}]},"transactionHash":{"kind":"union","members":[{"kind":"string","pattern":"^0x[0-9a-fA-F]{64}$"},{"kind":"null"}]},"updatedAt":{"kind":"string","format":"date-time"}},"required":["registryId","state","operationState","retryable","updatedAt"],"additionalProperties":false},
  "RegistryRetryResult": {"kind":"object","properties":{"registryId":{"kind":"number","integer":true,"format":"int64","minimum":1},"accepted":{"kind":"boolean"},"state":{"kind":"ref","ref":"LifecycleState"},"operation":{"kind":"ref","ref":"Operation"}},"required":["registryId","accepted","state","operation"],"additionalProperties":false},
  "Stamp": {"kind":"object","properties":{"batchId":{"kind":"ref","ref":"BatchId"},"label":{"kind":"string","minLength":1,"maxLength":128},"management":{"kind":"boolean"},"depth":{"kind":"number","integer":true,"minimum":0},"bucketDepth":{"kind":"number","integer":true,"minimum":0},"utilizationBps":{"kind":"number","integer":true,"minimum":0,"maximum":10000},"capacityBytes":{"kind":"number","integer":true,"format":"int64","minimum":0},"remainingBalance":{"kind":"ref","ref":"DecimalString"},"lastPrice":{"kind":"ref","ref":"DecimalString"},"estimatedExpiryAt":{"kind":"string","format":"date-time"},"expiresInSeconds":{"kind":"number","integer":true,"format":"int64","minimum":0},"status":{"kind":"ref","ref":"StampStatus"}},"required":["batchId","label","management","depth","bucketDepth","utilizationBps","capacityBytes","remainingBalance","lastPrice","estimatedExpiryAt","expiresInSeconds","status"],"additionalProperties":false},
  "StampList": {"kind":"object","properties":{"registryId":{"kind":"number","integer":true,"format":"int64","minimum":1},"stamps":{"kind":"array","items":{"kind":"ref","ref":"Stamp"}}},"required":["registryId","stamps"],"additionalProperties":false},
  "TopUpQuote": {"kind":"object","properties":{"batchId":{"kind":"ref","ref":"BatchId"},"days":{"kind":"number","integer":true,"minimum":1},"topUpAmount":{"kind":"ref","ref":"DecimalString"},"nativeGasCost":{"kind":"ref","ref":"DecimalString"},"lastPrice":{"kind":"ref","ref":"DecimalString"},"validForSeconds":{"kind":"number","integer":true,"minimum":1},"expiresAt":{"kind":"string","format":"date-time"}},"required":["batchId","days","topUpAmount","nativeGasCost","lastPrice","validForSeconds","expiresAt"],"additionalProperties":false},
  "TopUpStartRequest": {"kind":"object","properties":{"days":{"kind":"number","integer":true,"minimum":1}},"required":["days"],"additionalProperties":false},
  "Repository": {"kind":"object","properties":{"name":{"kind":"string","pattern":"^[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*$","maxLength":200},"mode":{"kind":"ref","ref":"RepositoryMode"},"batchId":{"kind":"union","members":[{"kind":"string","pattern":"^[0-9a-f]{64}$"},{"kind":"null"}]},"tagCount":{"kind":"number","integer":true,"minimum":0},"lastPushAt":{"kind":"union","members":[{"kind":"string","format":"date-time"},{"kind":"null"}]},"createdAt":{"kind":"string","format":"date-time"}},"required":["name","mode","batchId","tagCount","lastPushAt","createdAt"],"additionalProperties":false},
  "RepositoryList": {"kind":"object","properties":{"registryId":{"kind":"number","integer":true,"format":"int64","minimum":1},"repositories":{"kind":"array","items":{"kind":"ref","ref":"Repository"}}},"required":["registryId","repositories"],"additionalProperties":false},
  "Tag": {"kind":"object","properties":{"tag":{"kind":"string","pattern":"^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$"},"digest":{"kind":"string","pattern":"^sha256:[0-9a-f]{64}$"},"mediaType":{"kind":"string"},"sizeBytes":{"kind":"union","members":[{"kind":"number","integer":true,"format":"int64","minimum":0},{"kind":"null"}]},"platform":{"kind":"string","enum":["single","multi"]}},"required":["tag","digest","mediaType","sizeBytes","platform"],"additionalProperties":false},
  "TagPage": {"kind":"object","properties":{"registryId":{"kind":"number","integer":true,"format":"int64","minimum":1},"repository":{"kind":"string","pattern":"^[a-z0-9._-]+(/[a-z0-9._-]+)*$","maxLength":200},"tags":{"kind":"array","items":{"kind":"ref","ref":"Tag"}},"repoUpdatedAt":{"kind":"union","members":[{"kind":"string","format":"date-time"},{"kind":"null"}]},"nextCursor":{"kind":"union","members":[{"kind":"string"},{"kind":"null"}]}},"required":["registryId","repository","tags","repoUpdatedAt","nextCursor"],"additionalProperties":false},
  "RepositoryCreateRequest": {"kind":"union","members":[{"kind":"ref","ref":"RepositoryCreateManagement"},{"kind":"ref","ref":"RepositoryCreateDedicated"}]},
  "Error": {"kind":"object","properties":{"code":{"kind":"ref","ref":"ErrorCode"},"message":{"kind":"string","minLength":1,"maxLength":512},"retryable":{"kind":"boolean"}},"required":["code","message","retryable"],"additionalProperties":false},
  "ErrorEnvelope": {"kind":"object","properties":{"error":{"kind":"ref","ref":"Error"}},"required":["error"],"additionalProperties":false},
  "InviteSent": {"kind":"object","properties":{"id":{"kind":"number","integer":true,"format":"int64","minimum":1},"registryId":{"kind":"number","integer":true,"format":"int64","minimum":1},"email":{"kind":"string","format":"email","maxLength":320},"role":{"kind":"ref","ref":"Role"},"delivery":{"kind":"string","const":"sent"},"invitedBy":{"kind":"string","format":"email","maxLength":320},"expiresAt":{"kind":"string","format":"date-time"},"createdAt":{"kind":"string","format":"date-time"}},"required":["id","registryId","email","role","delivery","invitedBy","expiresAt","createdAt"],"additionalProperties":false},
  "InviteFailed": {"kind":"object","properties":{"id":{"kind":"number","integer":true,"format":"int64","minimum":1},"registryId":{"kind":"number","integer":true,"format":"int64","minimum":1},"email":{"kind":"string","format":"email","maxLength":320},"role":{"kind":"ref","ref":"Role"},"delivery":{"kind":"string","const":"failed"},"invitedBy":{"kind":"string","format":"email","maxLength":320},"expiresAt":{"kind":"string","format":"date-time"},"createdAt":{"kind":"string","format":"date-time"},"failureReason":{"kind":"union","members":[{"kind":"string","maxLength":512},{"kind":"null"}]}},"required":["id","registryId","email","role","delivery","invitedBy","expiresAt","createdAt"],"additionalProperties":false},
  "InviteManual": {"kind":"object","properties":{"id":{"kind":"number","integer":true,"format":"int64","minimum":1},"registryId":{"kind":"number","integer":true,"format":"int64","minimum":1},"email":{"kind":"string","format":"email","maxLength":320},"role":{"kind":"ref","ref":"Role"},"delivery":{"kind":"string","const":"manual"},"invitedBy":{"kind":"string","format":"email","maxLength":320},"expiresAt":{"kind":"string","format":"date-time"},"createdAt":{"kind":"string","format":"date-time"},"manual_url":{"kind":"string","format":"uri","minLength":1}},"required":["id","registryId","email","role","delivery","manual_url","invitedBy","expiresAt","createdAt"],"additionalProperties":false},
  "RepositoryCreateManagement": {"kind":"object","properties":{"name":{"kind":"string","pattern":"^[A-Za-z0-9._-]{1,100}$","maxLength":100},"mode":{"kind":"string","const":"management"}},"required":["name","mode"],"additionalProperties":false},
  "RepositoryCreateDedicated": {"kind":"object","properties":{"name":{"kind":"string","pattern":"^[A-Za-z0-9._-]{1,100}$","maxLength":100},"mode":{"kind":"string","const":"dedicated"},"sizeBytes":{"kind":"number","integer":true,"format":"int64","minimum":1},"durationDays":{"kind":"number","integer":true,"minimum":1},"redundancy":{"kind":"ref","ref":"Redundancy"}},"required":["name","mode","sizeBytes","durationDays","redundancy"],"additionalProperties":false},
  "BadRequestError": {"kind":"object","properties":{"error":{"kind":"object","properties":{"code":{"kind":"string","const":"validation_failed"},"message":{"kind":"string","minLength":1,"maxLength":1024},"retryable":{"kind":"boolean","const":false}},"required":["code","message","retryable"],"additionalProperties":false}},"required":["error"],"additionalProperties":false},
  "UnauthenticatedError": {"kind":"object","properties":{"error":{"kind":"object","properties":{"code":{"kind":"string","const":"unauthenticated"},"message":{"kind":"string","minLength":1,"maxLength":1024},"retryable":{"kind":"boolean","const":false}},"required":["code","message","retryable"],"additionalProperties":false}},"required":["error"],"additionalProperties":false},
  "PaymentRequiredError": {"kind":"object","properties":{"error":{"kind":"object","properties":{"code":{"kind":"string","const":"insufficient_funds"},"message":{"kind":"string","minLength":1,"maxLength":1024},"retryable":{"kind":"boolean","const":true}},"required":["code","message","retryable"],"additionalProperties":false}},"required":["error"],"additionalProperties":false},
  "ForbiddenError": {"kind":"object","properties":{"error":{"kind":"object","properties":{"code":{"kind":"string","const":"csrf_invalid"},"message":{"kind":"string","minLength":1,"maxLength":1024},"retryable":{"kind":"boolean","const":false}},"required":["code","message","retryable"],"additionalProperties":false}},"required":["error"],"additionalProperties":false},
  "NotFoundError": {"kind":"object","properties":{"error":{"kind":"object","properties":{"code":{"kind":"string","const":"not_found"},"message":{"kind":"string","minLength":1,"maxLength":1024},"retryable":{"kind":"boolean","const":false}},"required":["code","message","retryable"],"additionalProperties":false}},"required":["error"],"additionalProperties":false},
  "ConflictError": {"kind":"object","properties":{"error":{"kind":"object","properties":{"code":{"kind":"string","const":"conflict"},"message":{"kind":"string","minLength":1,"maxLength":1024},"retryable":{"kind":"boolean","const":false}},"required":["code","message","retryable"],"additionalProperties":false}},"required":["error"],"additionalProperties":false},
  "QuoteExpiredError": {"kind":"object","properties":{"error":{"kind":"object","properties":{"code":{"kind":"string","const":"quote_expired"},"message":{"kind":"string","minLength":1,"maxLength":1024},"retryable":{"kind":"boolean","const":true}},"required":["code","message","retryable"],"additionalProperties":false}},"required":["error"],"additionalProperties":false},
  "LockedError": {"kind":"object","properties":{"error":{"kind":"object","properties":{"code":{"kind":"string","const":"operation_in_progress"},"message":{"kind":"string","minLength":1,"maxLength":1024},"retryable":{"kind":"boolean","const":true}},"required":["code","message","retryable"],"additionalProperties":false}},"required":["error"],"additionalProperties":false},
  "BadGatewayError": {"kind":"object","properties":{"error":{"kind":"object","properties":{"code":{"kind":"string","const":"transaction_failed"},"message":{"kind":"string","minLength":1,"maxLength":1024},"retryable":{"kind":"boolean","const":true}},"required":["code","message","retryable"],"additionalProperties":false}},"required":["error"],"additionalProperties":false},
  "ServiceUnavailableError": {"kind":"object","properties":{"error":{"kind":"object","properties":{"code":{"kind":"string","const":"chain_unavailable"},"message":{"kind":"string","minLength":1,"maxLength":1024},"retryable":{"kind":"boolean","const":true}},"required":["code","message","retryable"],"additionalProperties":false}},"required":["error"],"additionalProperties":false},
};

// ---------------------------------------------------------------------------
// Runtime contract validator. Static scaffolding emitted verbatim by
// scripts/generate-api.ts; the schema descriptor table (SCHEMAS) above it is
// generated from api/openapi-v1.json. Do not hand-edit the generated file.
// ---------------------------------------------------------------------------

export type SchemaSpec =
  | { readonly kind: "ref"; readonly ref: SchemaName }
  | {
      readonly kind: "string";
      readonly pattern?: string;
      readonly format?: string;
      readonly minLength?: number;
      readonly maxLength?: number;
      readonly enum?: readonly string[];
      readonly const?: string;
    }
  | {
      readonly kind: "number";
      readonly integer: boolean;
      readonly format?: string;
      readonly minimum?: number;
      readonly maximum?: number;
      readonly enum?: readonly number[];
      readonly const?: number;
    }
  | { readonly kind: "boolean"; readonly const?: boolean }
  | { readonly kind: "null" }
  | { readonly kind: "array"; readonly items: SchemaSpec }
  | {
      readonly kind: "object";
      readonly properties: { readonly [key: string]: SchemaSpec };
      readonly required: readonly string[];
      readonly additionalProperties: false;
    }
  | { readonly kind: "union"; readonly members: readonly SchemaSpec[] }
  | { readonly kind: "intersection"; readonly members: readonly SchemaSpec[] }
  | { readonly kind: "any" };

export class ContractValidationError extends Error {
  readonly path: string;
  readonly keyword: string;

  constructor(keyword: string, path: string, detail: string) {
    super(`${keyword} at ${path}: ${detail}`);
    this.name = "ContractValidationError";
    this.keyword = keyword;
    this.path = path;
  }
}

function invalid(keyword: string, path: string, detail: string): never {
  throw new ContractValidationError(keyword, path, detail);
}

function isRecord(value: unknown): value is { [key: string]: unknown } {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function hasOwn(target: object, key: string): boolean {
  return Object.prototype.hasOwnProperty.call(target, key);
}

const DATE_TIME_PATTERN =
  /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/;
const EMAIL_PATTERN = /^[^@\s]+@[^@\s]+\.[^@\s]+$/;

function checkString(
  spec: Extract<SchemaSpec, { kind: "string" }>,
  value: unknown,
  path: string,
): string {
  if (typeof value !== "string") invalid("type", path, "expected string");
  if (spec.const !== undefined && value !== spec.const) {
    invalid("const", path, `expected ${JSON.stringify(spec.const)}`);
  }
  if (spec.enum !== undefined && !spec.enum.includes(value)) {
    invalid("enum", path, `expected one of ${spec.enum.join(", ")}`);
  }
  if (spec.minLength !== undefined && value.length < spec.minLength) {
    invalid("minLength", path, `expected length >= ${spec.minLength}`);
  }
  if (spec.maxLength !== undefined && value.length > spec.maxLength) {
    invalid("maxLength", path, `expected length <= ${spec.maxLength}`);
  }
  if (spec.pattern !== undefined && !new RegExp(spec.pattern).test(value)) {
    invalid("pattern", path, `expected to match ${spec.pattern}`);
  }
  if (
    spec.format === "date-time" &&
    (!DATE_TIME_PATTERN.test(value) || Number.isNaN(Date.parse(value)))
  ) {
    invalid("format", path, "expected date-time");
  }
  if (spec.format === "email" && !EMAIL_PATTERN.test(value)) {
    invalid("format", path, "expected email");
  }
  if (spec.format === "uri") {
    try {
      void new URL(value);
    } catch {
      invalid("format", path, "expected uri");
    }
  }
  return value;
}

function checkNumber(
  spec: Extract<SchemaSpec, { kind: "number" }>,
  value: unknown,
  path: string,
): number {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    invalid("type", path, "expected number");
  }
  if (spec.integer && !Number.isInteger(value)) {
    invalid("format", path, "expected integer");
  }
  if (spec.format === "int64" && !Number.isSafeInteger(value)) {
    invalid("int64", path, "expected a safely representable signed 64-bit integer");
  }
  if (spec.enum !== undefined && !spec.enum.includes(value)) {
    invalid("enum", path, "value not allowed");
  }
  if (spec.const !== undefined && value !== spec.const) {
    invalid("const", path, "unexpected const value");
  }
  if (spec.minimum !== undefined && value < spec.minimum) {
    invalid("minimum", path, `expected >= ${spec.minimum}`);
  }
  if (spec.maximum !== undefined && value > spec.maximum) {
    invalid("maximum", path, `expected <= ${spec.maximum}`);
  }
  return value;
}

function checkBoolean(
  spec: Extract<SchemaSpec, { kind: "boolean" }>,
  value: unknown,
  path: string,
): boolean {
  if (typeof value !== "boolean") invalid("type", path, "expected boolean");
  if (spec.const !== undefined && value !== spec.const) {
    invalid("const", path, "unexpected const value");
  }
  return value;
}

function checkObject(
  spec: Extract<SchemaSpec, { kind: "object" }>,
  value: unknown,
  path: string,
): unknown {
  if (!isRecord(value)) invalid("type", path, "expected object");
  const properties = spec.properties;
  for (const key of spec.required) {
    if (!hasOwn(value, key)) {
      invalid("required", `${path}.${key}`, "missing required property");
    }
  }
  for (const key of Object.keys(value)) {
    if (!hasOwn(properties, key)) {
      invalid("additionalProperties", `${path}.${key}`, "unexpected property");
    }
  }
  for (const [key, propertySchema] of Object.entries(properties)) {
    if (hasOwn(value, key)) validateSpec(propertySchema, value[key], `${path}.${key}`);
  }
  return value;
}

function checkArray(
  spec: Extract<SchemaSpec, { kind: "array" }>,
  value: unknown,
  path: string,
): unknown {
  if (!Array.isArray(value)) invalid("type", path, "expected array");
  for (let index = 0; index < value.length; index += 1) {
    validateSpec(spec.items, value[index], `${path}[${index}]`);
  }
  return value;
}

function checkUnion(
  spec: Extract<SchemaSpec, { kind: "union" }>,
  value: unknown,
  path: string,
): unknown {
  let detail = "no members";
  for (const member of spec.members) {
    try {
      validateSpec(member, value, path);
      return value;
    } catch (error) {
      detail = error instanceof Error ? error.message : String(error);
    }
  }
  return invalid("oneOf", path, `no branch matched (last: ${detail})`);
}

function checkIntersection(
  spec: Extract<SchemaSpec, { kind: "intersection" }>,
  value: unknown,
  path: string,
): unknown {
  for (const member of spec.members) validateSpec(member, value, path);
  return value;
}

function validateSpec(spec: SchemaSpec, value: unknown, path: string): void {
  switch (spec.kind) {
    case "ref":
      validateSpec(SCHEMAS[spec.ref], value, path);
      return;
    case "string":
      checkString(spec, value, path);
      return;
    case "number":
      checkNumber(spec, value, path);
      return;
    case "boolean":
      checkBoolean(spec, value, path);
      return;
    case "null":
      if (value !== null) invalid("type", path, "expected null");
      return;
    case "array":
      checkArray(spec, value, path);
      return;
    case "object":
      checkObject(spec, value, path);
      return;
    case "union":
      checkUnion(spec, value, path);
      return;
    case "intersection":
      checkIntersection(spec, value, path);
      return;
    case "any":
      return;
    default:
      return;
  }
}

export function parseSchema<K extends SchemaName>(
  schemaName: K,
  value: unknown,
): SchemaTypes[K] {
  validateSpec(SCHEMAS[schemaName], value, "$");
  return value as SchemaTypes[K];
}

export function validateGeneratedSpec(spec: SchemaSpec, value: unknown): void {
  validateSpec(spec, value, "$");
}

export function isSchema<K extends SchemaName>(
  schemaName: K,
  value: unknown,
): value is SchemaTypes[K] {
  try {
    validateSpec(SCHEMAS[schemaName], value, "$");
    return true;
  } catch {
    return false;
  }
}

export const DECIMAL_STRING_PATTERN = /^(0|[1-9][0-9]*)$/;

export function isDecimalString(value: unknown): value is DecimalString {
  return typeof value === "string" && DECIMAL_STRING_PATTERN.test(value);
}

export function parseDecimalString(value: unknown): DecimalString {
  if (!isDecimalString(value)) {
    invalid("decimal", "$", "expected canonical base-unit decimal string");
  }
  return value;
}

export function parseRequest<K extends RequestOperationId>(
  operationId: K,
  value: unknown,
): RequestTypeMap[K] {
  return parseSchema(REQUEST_SCHEMAS[operationId], value) as RequestTypeMap[K];
}

export function isRequest<K extends RequestOperationId>(
  operationId: K,
  value: unknown,
): value is RequestTypeMap[K] {
  return isSchema(REQUEST_SCHEMAS[operationId], value);
}

export function isAllowedOperationError<K extends OperationId>(
  operationId: K,
  code: string,
): code is OperationError<K> {
  return (
    Object.values(OPERATION_ERRORS[operationId]) as readonly string[]
  ).includes(code);
}

export function errorStatusFor<K extends OperationId>(
  operationId: K,
  code: string,
): number {
  for (const [status, mapped] of Object.entries(OPERATION_ERRORS[operationId])) {
    if (mapped === code) return Number(status);
  }
  return invalid("errorStatus", operationId, `no status for ${String(code)}`);
}
