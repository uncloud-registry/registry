// AUTO-GENERATED FILE. DO NOT EDIT.
// Source contract: api/openapi-v1.json
// Contract sha256: e6ace8a2301df4e83dadb458ebb60302cb262d17ad0e864216a552e24a001e90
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
export type DecimalString = string;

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
  ensName: string;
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

export interface RegistryDetail {
  registry: RegistrySummary;
  quote: RegistryQuote;
  lifecycle: RegistryLifecycle;
  operation: Operation | null;
}

export interface RegistryList {
  registries: RegistrySummary[];
}

export interface RegistryCreateRequest {
  slug: string;
  host: string;
  ensName: string;
  anonymousPull?: boolean;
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
  "listMembers",
  "updateMemberRole",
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
  Capabilities: Capabilities;
  Member: Member;
  MemberList: MemberList;
  MemberRoleUpdateRequest: MemberRoleUpdateRequest;
  Invite: Invite;
  InviteCreateRequest: InviteCreateRequest;
  InviteAcceptRequest: InviteAcceptRequest;
  InviteAcceptResult: InviteAcceptResult;
  RegistrySummary: RegistrySummary;
  RegistryQuote: RegistryQuote;
  RegistryDetail: RegistryDetail;
  RegistryList: RegistryList;
  RegistryCreateRequest: RegistryCreateRequest;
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
}
export type SchemaName = keyof SchemaTypes;

export interface OperationMeta {
  readonly method: "get" | "post" | "put" | "patch" | "delete";
  readonly path: string;
  readonly tags: readonly string[];
  readonly successStatus: number;
  readonly successSchema: SchemaName;
  readonly requestSchema: SchemaName | null;
  readonly errorStatuses: readonly number[];
}
export const OPERATIONS: { readonly [K in OperationId]: OperationMeta } = {
  getSession: { method: "get", path: "/api/v1/session", tags: ["session"], successStatus: 200, successSchema: "Session", requestSchema: null, errorStatuses: [401] },
  getChain: { method: "get", path: "/api/v1/chain", tags: ["chain"], successStatus: 200, successSchema: "Chain", requestSchema: null, errorStatuses: [401, 503] },
  listRegistries: { method: "get", path: "/api/v1/registries", tags: ["registries"], successStatus: 200, successSchema: "RegistryList", requestSchema: null, errorStatuses: [401] },
  createRegistry: { method: "post", path: "/api/v1/registries", tags: ["registries"], successStatus: 201, successSchema: "RegistryDetail", requestSchema: "RegistryCreateRequest", errorStatuses: [400, 401, 403, 409, 503] },
  getRegistry: { method: "get", path: "/api/v1/registries/{registryId}", tags: ["registries"], successStatus: 200, successSchema: "RegistryDetail", requestSchema: null, errorStatuses: [401, 404] },
  updateRegistrySettings: { method: "patch", path: "/api/v1/registries/{registryId}", tags: ["registries"], successStatus: 200, successSchema: "RegistrySummary", requestSchema: "RegistrySettingsUpdate", errorStatuses: [400, 401, 403, 404] },
  getRegistryQuote: { method: "get", path: "/api/v1/registries/{registryId}/quote", tags: ["registry-lifecycle"], successStatus: 200, successSchema: "RegistryQuote", requestSchema: null, errorStatuses: [401, 404, 503] },
  retryRegistry: { method: "post", path: "/api/v1/registries/{registryId}/retry", tags: ["registry-lifecycle"], successStatus: 202, successSchema: "RegistryRetryResult", requestSchema: null, errorStatuses: [400, 401, 403, 404, 409, 503] },
  listStamps: { method: "get", path: "/api/v1/registries/{registryId}/stamps", tags: ["storage"], successStatus: 200, successSchema: "StampList", requestSchema: null, errorStatuses: [401, 404] },
  getTopUpQuote: { method: "get", path: "/api/v1/registries/{registryId}/stamps/{batchId}/topup-quote", tags: ["storage"], successStatus: 200, successSchema: "TopUpQuote", requestSchema: null, errorStatuses: [400, 401, 404, 503] },
  startTopUp: { method: "post", path: "/api/v1/registries/{registryId}/stamps/{batchId}/topup", tags: ["storage"], successStatus: 202, successSchema: "Operation", requestSchema: "TopUpStartRequest", errorStatuses: [400, 401, 402, 403, 404, 409, 410, 423] },
  listRepositories: { method: "get", path: "/api/v1/registries/{registryId}/repos", tags: ["repositories"], successStatus: 200, successSchema: "RepositoryList", requestSchema: null, errorStatuses: [401, 404] },
  createRepository: { method: "post", path: "/api/v1/registries/{registryId}/repos", tags: ["repositories"], successStatus: 201, successSchema: "Repository", requestSchema: "RepositoryCreateRequest", errorStatuses: [400, 401, 403, 404, 409] },
  listMembers: { method: "get", path: "/api/v1/registries/{registryId}/members", tags: ["members"], successStatus: 200, successSchema: "MemberList", requestSchema: null, errorStatuses: [401, 404] },
  updateMemberRole: { method: "patch", path: "/api/v1/registries/{registryId}/members/{memberId}", tags: ["members"], successStatus: 200, successSchema: "Member", requestSchema: "MemberRoleUpdateRequest", errorStatuses: [400, 401, 403, 404, 409] },
  createInvite: { method: "post", path: "/api/v1/registries/{registryId}/invites", tags: ["members"], successStatus: 201, successSchema: "Invite", requestSchema: "InviteCreateRequest", errorStatuses: [400, 401, 403, 404, 409, 502] },
  resendInvite: { method: "post", path: "/api/v1/registries/{registryId}/invites/{inviteId}/resend", tags: ["members"], successStatus: 200, successSchema: "Invite", requestSchema: null, errorStatuses: [400, 401, 403, 404, 409, 502] },
  acceptInvite: { method: "post", path: "/api/v1/invites/accept", tags: ["invites"], successStatus: 200, successSchema: "InviteAcceptResult", requestSchema: "InviteAcceptRequest", errorStatuses: [400, 401, 403, 404, 409] },
};

export interface OperationResponseMap {
  getSession: Session;
  getChain: Chain;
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
  listMembers: MemberList;
  updateMemberRole: Member;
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
  "TopUpQuote.lastPrice",
  "TopUpQuote.nativeGasCost",
  "TopUpQuote.topUpAmount",
] as const;
