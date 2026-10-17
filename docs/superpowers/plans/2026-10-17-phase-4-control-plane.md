# Phase 4 Control Plane Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add user-funded postage-batch lifecycle, quotes, storage operations, four-role authorization, emailed invites, and a versioned dashboard API without requiring a funded Bee node during implementation.

**Architecture:** The existing encrypted registry feed key is also its wallet and postage-batch owner. A durable state machine and transaction outbox drive funding, approve, create-batch, top-up, and verified policy publication. The public API depends on small chain, mail, and policy interfaces; deterministic JSON-RPC, SMTP, and Bee-compatible HTTP harnesses test those boundaries locally.

**Tech Stack:** Go 1.26, go-ethereum 1.17.3, Bee 2.8.2, SQLite, net/http, net/smtp/TLS, Prometheus, existing chunkstore/docstore/stamper packages.

**Spec:** `docs/superpowers/specs/2026-10-12-controlplane-api-design.md`

## Global Constraints

- Every Bee write uses `Swarm-Deferred-Upload: false`; product code never uses `/bytes` or `/bzz`.
- Phase 4 performs no live Bee/Sepolia access, deployment, chain transaction, or sBZZ/ETH spend. Those remain Phase 6 work requiring explicit approval.
- The local Bee harness proves only the HTTP contract used by this repository. It must not claim postage economics, bucket exhaustion, propagation, routing, or stock-Bee compatibility.
- The existing encrypted feed-owner key is the registry wallet, feed owner, and batch owner. It never leaves the control plane and is never logged or returned.
- Persist each signed raw chain transaction, hash, and nonce before broadcast. A retry rebroadcasts identical bytes and never silently allocates a second nonce.
- One chain operation may be active per registry. Chain amounts are `*big.Int` internally and decimal strings at JSON boundaries.
- Postage batches are immutable, bucket depth is exactly 16, and the batch ID comes only from a verified `BatchCreated` receipt event.
- Roles are `admin`, `maintainer`, `writer`, and `reader`. The owner is an immutable admin. Registry-token and policy actors are `user:<id>`.
- Existing email/password login, `/token`, `/internal/*`, publication fencing, feed read-back verification, and single-process/database ownership remain intact.
- The current `/api` and `/ui` surfaces coexist with `/api/v1` until Phase 5 replaces the Go UI.
- New behavior is TDD: demonstrate RED against old or deliberately mutated code, then GREEN. Run focused race tests, `go build ./...`, `go vet ./...`, and the full `go test ./... -race -count=1 -timeout 60m` gate alone before acceptance.
- One task per branch/worktree under `.worktrees/`; implementation and review agents do not push. Merge locally by fast-forward only after independent review.
- Phase 4.0a freezes `api/openapi-v1.json` and its canonical fixtures. Phase 5 Tasks 5.0–5.7 may run against that contract while Phase 4.1–4.8 are implemented; Phase 5.8 waits for the real API in Phase 4.9.
- Do not overlap OpenCode processes. On a model/provider limit, record `PAUSED_LIMIT` with commit, dirty state and last verified command in the task ledger, preserve the worktree, and resume the same task after reset.

## Locked interfaces

These are the task boundaries. Implementations may add unexported helpers but must not widen these interfaces without a recorded plan ruling.

```go
type FundingReader interface {
    Balances(context.Context, common.Address) (Balances, error)
}

type PostageReader interface {
    Economics(context.Context) (Economics, error)
    Batch(context.Context, [32]byte) (BatchState, error)
}

type PostageTransactions interface {
    Approve(ApproveRequest) (SignedTransaction, error)
    CreateBatch(CreateBatchRequest) (SignedTransaction, error)
    TopUp(TopUpRequest) (SignedTransaction, error)
}

type TransactionNetwork interface {
    Broadcast(context.Context, []byte) error
    Receipt(context.Context, common.Hash) (ReceiptState, error)
}

type InviteMailer interface {
    SendInvite(context.Context, InviteMail) error
}
```

`SignedTransaction` contains canonical raw transaction bytes, hash, nonce, destination, and value; it never contains a private key. `ReceiptState` distinguishes pending, successful, and reverted receipts and carries decoded logs only for successful receipts.

## File structure

- `internal/beeharness/`: reusable local Bee chunk HTTP test server and request/fault controls.
- `internal/controlplane/chain/`: chain configuration types, ABI codec, JSON-RPC reads, transaction construction, receipt/event decoding.
- `internal/controlplane/quote/`: deterministic capacity and funding quote arithmetic.
- `internal/controlplane/chain_operations.go`: durable operation records and single-active-operation rules.
- `internal/controlplane/lifecycle.go`: registry funding/buy/publish state machine.
- `internal/controlplane/roles.go`: role vocabulary and capability matrix.
- `internal/controlplane/mailer.go`: mail boundary and invite-mail model.
- `internal/controlplane/smtp_sender.go`: STARTTLS implementation.
- `internal/controlplane/api_v1.go`: versioned route dispatcher and handlers; existing `http.go` retains legacy routes.

---

### Task 4.0: Bee-compatible chunk HTTP harness

**Files:**
- Create: `internal/beeharness/server.go`
- Create: `internal/beeharness/validation.go`
- Create: `internal/beeharness/server_test.go`
- Modify: `internal/chunkstore/integration_test.go`
- Modify: `internal/chunkstore/gateway_test.go`

**Interfaces:**
- Consumes: the exact request contract in `internal/chunkstore/gateway.go`: `POST /chunks`, `POST /soc/{owner}/{id}?sig=...`, `GET /chunks/{address}`, `Swarm-Postage-Stamp`, `Swarm-Deferred-Upload: false`.
- Produces: `beeharness.New(Options) *Server`, `(*Server).Handler() http.Handler`, `(*Server).URL() string`, `(*Server).Close()`, `(*Server).Requests() []Request`, and deterministic `(*Server).SetFault(Fault)`.

```go
type Options struct {
    BatchID    [32]byte
    BatchOwner common.Address
}

type Request struct {
    Method, Path, RawQuery string
    DeferredUpload         string
    StampHeader            string
    BodyLength, Status     int
}

type Fault struct {
    Method, PathPrefix string
    After              int
    Status             int
    Delay              time.Duration
}
```

`New` starts no goroutine. `Handler` is usable directly; `URL` lazily starts one `httptest.Server` and `Close` joins it. The package is test infrastructure, not a production backend.

- [ ] **Step 1: Write failing CAC round-trip and rejection tests**

Cover valid signed stamp upload→GET, absent GET→404, missing/malformed/wrong-owner/wrong-batch stamp→400 with zero stored chunks, and direct-upload absent/true/repeated→400. Sign stamps with Bee `postage.ToSignDigest` and a deterministic secp256k1 test key.

- [ ] **Step 2: Run RED CAC tests**

Run: `go test ./internal/beeharness -run 'TestCAC|TestDirectUpload|TestStamp' -race -count=1`
Expected: FAIL because the package/constructor does not exist.

- [ ] **Step 3: Implement CAC validation and persistence**

Parse the body with `cac.NewWithDataSpan`, decode exactly one 113-byte stamp header, require the configured batch and recovered batch owner, attach the stamp, persist in a concurrency-safe map by chunk address, and return 201. Reject before mutation.

- [ ] **Step 4: Write and run RED SOC tests**

Cover canonical route parsing, owner/id/signature lengths, wrapped CAC body, `soc.NewSigned(...).Chunk()`, `soc.Valid`, stamp validation against the resulting SOC address, read-back through `/chunks/{socAddress}`, and malformed route/query rejection.

Run: `go test ./internal/beeharness -run TestSOC -race -count=1`
Expected: FAIL before the SOC handler exists.

- [ ] **Step 5: Implement SOC and GET behavior**

GET validates exactly 64 lowercase hex characters and returns stored `ch.Data()` with 200 or 404. SOC storage uses its SOC address, not the wrapped CAC address.

- [ ] **Step 6: Add request recording, forbidden legacy paths, and faults**

Requests are copied under a mutex and returned in arrival order. `/bytes`, `/bzz`, `/feeds`, and `/stamps` return 404 and remain visible in `Requests`. Fault matching happens after safe request parsing but before storage mutation; delay honors request cancellation.

- [ ] **Step 7: Replace duplicated chunkstore integration fixtures**

Use the harness in `integration_test.go` and protocol-level cases in `gateway_test.go`. Do not migrate unrelated `cmd/registry` fixtures in this task; Task 4.10 does that after the complete flow exists.

- [ ] **Step 8: Gate and commit**

Run:
- `gofmt -w internal/beeharness internal/chunkstore/integration_test.go internal/chunkstore/gateway_test.go`
- `go test ./internal/beeharness ./internal/chunkstore -race -count=1`
- `go build ./...`
- `go vet ./...`
- `go test ./... -race -count=1 -timeout 60m`

Commit: `test(phase4): add Bee-compatible chunk harness`

---

### Task 4.0a: Freeze the `/api/v1` contract for parallel dashboard work

**Files:**
- Create: `api/openapi-v1.json`
- Create: `api/fixtures/session-authenticated.json`
- Create: `api/fixtures/chain.json`
- Create: `api/fixtures/registries.json`
- Create: `api/fixtures/registry-lifecycle.json`
- Create: `api/fixtures/quote.json`
- Create: `api/fixtures/stamps.json`
- Create: `api/fixtures/repositories.json`
- Create: `api/fixtures/members-invites.json`
- Create: `api/fixtures/errors.json`
- Create: `internal/controlplane/openapi_contract_test.go`

**Interfaces:** Produces the sole Phase 4/5 wire contract. Phase 4.9 implements it; Phase 5.0
generates TypeScript types from it and runs mocked browser tests against its canonical fixtures.
Later implementation findings may clarify descriptions but may not change a request, response,
state, error code or amount representation without a separately reviewed contract amendment.

- [ ] **Step 1: Write the contract test before the contract**

The test parses OpenAPI JSON with `encoding/json`, requires OpenAPI 3.1, enumerates every route from
Task 4.9, and verifies every operation has a stable `operationId`, explicit success/error responses,
and a CSRF security declaration for cookie-authenticated mutations. It recursively rejects JSON
schema `number`/`integer` for token/native amounts: those fields use decimal strings.

- [ ] **Step 2: Run RED contract test**

Run: `go test ./internal/controlplane -run TestOpenAPIV1Contract -count=1`
Expected: FAIL because `api/openapi-v1.json` and fixtures do not exist.

- [ ] **Step 3: Author the complete OpenAPI document**

Define session bootstrap, chain configuration, registry list/create/detail/retry, quote, lifecycle,
stamp inventory, top-up quote/start, repository create/list, membership role update, invite
create/resend/accept, and the shared error envelope. Pin:

```json
{
  "error": {
    "code": "chain_unavailable",
    "message": "chain service is unavailable",
    "retryable": true
  }
}
```

All identifiers are strings or bounded integers as defined by persistence; all BZZ/native/price/gas
amounts are base-unit decimal strings; lifecycle states are exactly
`created|awaiting_funds|funded|buying|publishing|ready|failed`; roles are exactly
`admin|maintainer|writer|reader`; delivery states are exactly `sent|failed|manual`.

- [ ] **Step 4: Add canonical fixtures and fixture validation**

Each fixture contains complete realistic values with no secrets. The Go test resolves local `$ref`
entries, validates every fixture against its named response schema, and confirms examples contain no
private key, session JWT, invite digest, raw transaction, RPC URL credentials, or internal chunk/feed
reference.

- [ ] **Step 5: Prove backward and forward consumers**

Add a compile-free check that current legacy `/api`, `/ui`, `/token`, and `/internal/*` paths are not
declared as aliases in the new contract. Record in the contract description that they coexist but
are outside `/api/v1`.

- [ ] **Step 6: Gate and commit**

Run:
- `go test ./internal/controlplane -run TestOpenAPIV1Contract -race -count=1`
- `go build ./...`
- `go vet ./...`
- `go test ./... -race -count=1 -timeout 60m`

Commit: `docs(phase4): freeze dashboard API contract`

After this commit, Phase 5.0–5.7 are unblocked and may be interleaved with Phase 4.1–4.8.

---

### Task 4.1: Chain configuration, ABI codec, and read client

**Files:**
- Create: `internal/controlplane/chain/types.go`
- Create: `internal/controlplane/chain/abi.go`
- Create: `internal/controlplane/chain/client.go`
- Create: `internal/controlplane/chain/client_test.go`
- Modify: `internal/config/controlplane.go`
- Modify: `internal/config/controlplane_test.go`
- Modify: `.env.example`

**Interfaces:** Implements `FundingReader` and `PostageReader`. Produces ABI encoders/decoders used by Task 4.4 without importing Bee's node transaction service.

Configuration explicitly includes chain ID/name, RPC URL, BZZ token, postage contract, explorer URL, native symbol, block time seconds, quote TTL, gas-margin basis points, and receipt timeout. Validate addresses canonically and reject non-positive timing or out-of-range margins before any RPC call.

- [ ] Write table-driven RED config tests for missing, malformed, zero, negative, and valid values.
- [ ] Add typed chain configuration and production wiring fields without dialing at parse time.
- [ ] Write a scripted JSON-RPC server covering `eth_chainId`, `eth_getBalance`, ERC20 `balanceOf`, `lastPrice`, `minimumValidityBlocks`, `paused`, `batches(bytes32)`, current block, `eth_estimateGas`, and receipt pending/success/revert.
- [ ] Prove method selectors and ABI argument/output shapes against the pinned `go-storage-incentives-abi` data and Bee v2.8.2 call shapes.
- [ ] Implement bounded HTTP JSON-RPC with response-size limits, request IDs, context cancellation, canonical quantities, fixed data-free public errors, and no URL/body logging.
- [ ] Decode `BatchCreated` only from the configured postage contract and matching event topic; require owner/depth/bucketDepth/immutable fields to match the request.
- [ ] Gate with `go test ./internal/controlplane/chain ./internal/config -race -count=1`, build, vet, full race suite.
- [ ] Commit: `feat(phase4): add postage chain read client`

---

### Task 4.2: Capacity simulation and quote engine

**Files:**
- Create: `internal/controlplane/quote/capacity.go`
- Create: `internal/controlplane/quote/capacity_test.go`
- Create: `internal/controlplane/quote/quote.go`
- Create: `internal/controlplane/quote/quote_test.go`
- Create: `docs/evidence/phase4-capacity-simulation.md`

**Interfaces:** Consumes `chain.Economics` and gas estimates. Produces `quote.Request`, `quote.Quote`, and `quote.Calculate` for lifecycle and API tasks.

```go
type Request struct {
    SizeBytes       uint64
    Duration        time.Duration
    Redundancy      Redundancy
    BlockTime       time.Duration
    GasMarginBPS    uint32
}

type Quote struct {
    Depth                  uint8
    UsableBytes            uint64
    InitialBalancePerChunk *big.Int
    TotalBZZ               *big.Int
    ApproveGas, CreateGas  uint64
    NativeGasCost          *big.Int
    ValidUntil             time.Time
}
```

- [ ] Write a deterministic depth-20 simulator using a fixed seed. Repeatedly generate identity addresses and reserve by Bee bucket/index rules until the first bucket fills; run enough trials for a stable percentile and emit the complete distribution summary.
- [ ] Pin the chosen conservative fraction in `capacity.go` with an evidence link; assert rerunning the fixed-seed simulation reproduces it.
- [ ] Write RED quote tests for NONE/MEDIUM overhead, depth boundaries 17/40, overflow, ceil blocks, strict minimum (`min+1`), gas margin, stale economics, and impossible capacity.
- [ ] Implement pure `Calculate`; clone all `big.Int` inputs/outputs and use checked integer arithmetic.
- [ ] Record command, seed, trials, percentile, chosen fraction, and limitations in the evidence file. This is local simulation, not a Bee-network test.
- [ ] Gate focused race tests, build, vet, full race suite.
- [ ] Commit: `feat(phase4): add storage quote engine`

---

### Task 4.3: Lifecycle, roles, invite delivery, and operation schema

**Files:**
- Modify: `internal/controlplane/migrations.go`
- Create: `internal/controlplane/migration22_test.go`
- Modify: `internal/controlplane/migrations_test.go`
- Modify: `internal/controlplane/store.go`
- Modify: `internal/controlplane/dto.go`
- Create: `internal/controlplane/roles.go`
- Create: `internal/controlplane/roles_test.go`

**Interfaces:** Produces durable records required by Tasks 4.4–4.9. No external calls or worker behavior in this task.

Migration 22 must:
- replace both provisioning-state guard triggers with the approved vocabulary;
- add lifecycle failure/retry, quote-input, and policy-pending fields without storing quote amounts as floating point;
- create `chain_operations` with unique active operation per registry, operation kind/step, nonce, raw transaction, hash, status, attempts, receipt fields, and timestamps;
- add invite `delivery_status`, delivery error class, and last-delivery timestamp;
- backfill memberships deterministically: owner→admin, push→writer, pull-only→reader, existing admin→admin;
- keep legacy `can_pull/can_push` columns synchronized for old UI reads until Phase 5 removes them;
- preserve project-produced schema fingerprint/history compatibility.

- [ ] Write RED migration tests from every supported schema version and reject malformed v21 lookalikes.
- [ ] Add role constants and pure capability mapping; unknown roles fail closed.
- [ ] Implement migration and scans/DTOs, enforcing canonical lifecycle/operation/delivery values with constraints and triggers.
- [ ] Prove rollback leaves v21 unchanged and rerun is idempotent.
- [ ] Gate migration tests five times under race, then build, vet, full race suite.
- [ ] Commit: `feat(phase4): add lifecycle and chain operation schema`

---

### Task 4.4: Persisted signed-transaction executor

**Files:**
- Create: `internal/controlplane/chain_operations.go`
- Create: `internal/controlplane/chain_operations_test.go`
- Create: `internal/controlplane/chain_executor.go`
- Create: `internal/controlplane/chain_executor_test.go`
- Modify: `internal/controlplane/service.go`
- Modify: `cmd/controlplane/main.go`

**Interfaces:** Consumes `PostageTransactions`, `TransactionNetwork`, and `Service.WithDecryptedFeedKey`. Produces durable approve/create/top-up execution for Tasks 4.5 and 4.6.

- [ ] Write RED store tests proving one active operation per registry, legal step transitions, immutable nonce/raw/hash once set, and terminal retry semantics.
- [ ] Write RED crash-window tests at: reserved before signing, signed persisted before broadcast, broadcast before receipt, receipt before completion, and completion replay.
- [ ] Construct and sign inside `WithDecryptedFeedKey`; wipe transient key bytes through the existing service boundary. Persist raw/hash/nonce atomically before the first broadcast.
- [ ] Treat already-known/replacement-underpriced for the identical hash as an idempotent broadcast outcome; all other send failures are retryable without changing bytes.
- [ ] On receipt, require status success and exact contract/event/request agreement. Revert becomes a terminal operation with a bounded data-free public reason; pending remains retryable.
- [ ] Synchronize nonce allocation through the store's single-writer transaction and one-active-operation constraint; test concurrent buy/top-up attempts through the production store.
- [ ] Wire construction only; do not start a worker or expose endpoints yet.
- [ ] Gate focused tests five times under race, build, vet, full race suite.
- [ ] Commit: `feat(phase4): persist chain transactions before broadcast`

---

### Task 4.5: Funding, batch purchase, and delayed bootstrap lifecycle

**Files:**
- Create: `internal/controlplane/lifecycle.go`
- Create: `internal/controlplane/lifecycle_test.go`
- Modify: `internal/controlplane/outbox.go`
- Modify: `internal/controlplane/reconciler.go`
- Modify: `internal/controlplane/service.go`
- Modify: `internal/controlplane/stamper_keys.go`
- Modify: `internal/controlplane/feed_signer.go`
- Modify: `internal/controlplane/stamp_batch_state.go`
- Modify: `cmd/controlplane/main.go`
- Modify: relevant provisioning tests named by `search_files('ProvisioningStateProvisioning')`

**Interfaces:** Consumes quote engine, funding reads, transaction executor, stamper batch insertion, and existing publication outbox. Produces the approved registry state machine.

- [ ] Write RED creation tests: registry/key/owner membership only, state `created`, no batch ID, no publication jobs, and quote inputs persisted.
- [ ] Add lifecycle claim/lease methods modeled on the existing publication outbox; only one claimed registry per identity and stale leases are recoverable.
- [ ] Implement transitions with state preconditions: created→awaiting_funds; sufficient BZZ/native→funded; funded→buying; successful create receipt+verified BatchCreated→publishing; all bootstrap jobs verified→ready.
- [ ] Insert the purchased batch into `stamp_batches` in the same local transaction that assigns the registry default batch and enqueues canonical auth/stamp/repo-index bootstrap jobs.
- [ ] Rebind bootstrap stamping capability and publication claims to `publishing`; preserve failed-registry sibling cancellation and every irreversible-boundary lifecycle revalidation.
- [ ] Add wrong-owner, wrong-state, duplicate receipt, crash/restart, stale lease, underfunded, chain unavailable, revert/retry, and concurrent-worker tests.
- [ ] Update old provisioning fixtures to the new production lifecycle rather than adding bypass flags.
- [ ] Gate all control-plane lifecycle tests, build, vet, full race suite.
- [ ] Commit: `feat(phase4): add user-funded registry lifecycle`

---

### Task 4.6: Stamp inventory, expiry, top-up, and repository creation

**Files:**
- Create: `internal/controlplane/storage.go`
- Create: `internal/controlplane/storage_test.go`
- Modify: `internal/controlplane/service.go`
- Modify: `internal/controlplane/repo_index.go`
- Modify: `internal/controlplane/stamp_batch_state.go`
- Modify: `internal/stamper/utilization.go`

**Interfaces:** Produces service methods consumed by Task 4.9: list stamps, top-up quote/start/status, and explicit repository creation.

- [ ] Write RED remaining-balance tests using `normalisedBalance - (currentBlock-lastUpdatedBlock)*lastPrice`, saturating at zero and rejecting future/corrupt block values.
- [ ] Combine chain balance with `stamper.Service.Usage` and expiry estimate into immutable public storage DTOs.
- [ ] Implement top-up quote and operation creation with admin-only authorization, ownership validation, positive duration, stale-quote recomputation, approve→topUp, and forward-only expiry update after receipt.
- [ ] Add explicit repository creation through `RepoIndexWriter.EnsureRepo`; admin/maintainer may create, writer/reader may not. Management batch is default; optional dedicated batch starts a separate quoted purchase operation.
- [ ] Test duplicate requests, concurrent top-ups, wrong registry/batch, expired batch, chain failure, and exact lower-level write counts.
- [ ] Gate focused race tests, build, vet, full race suite.
- [ ] Commit: `feat(phase4): add storage lifecycle operations`

---

### Task 4.7: Four-role authorization and durable policy publication

**Files:**
- Modify: `internal/controlplane/roles.go`
- Modify: `internal/controlplane/service.go`
- Modify: `internal/controlplane/store.go`
- Modify: `internal/controlplane/publisher.go`
- Modify: `internal/controlplane/outbox.go`
- Modify: `internal/controlplane/dto.go`
- Modify: `internal/policy/authz_test.go`
- Modify: `internal/policy/stamps_test.go`
- Create: `internal/controlplane/role_policy_test.go`

**Interfaces:** Role capabilities are the only service authorization source. Policy documents and registry tokens use identical `user:<id>` actors.

- [ ] Write a complete endpoint-capability matrix test for all four roles plus non-member.
- [ ] Write RED owner tests: owner row is admin but immutable; no API can demote/remove it; another admin may manage non-owner members only.
- [ ] Change `IssueRegistryToken` subject to `user:<id>` and derive pull/push actor lists from membership roles in stable user-ID order.
- [ ] Persist membership/role changes and enqueue one coalesced auth+stamp policy update transactionally; never publish inline from the request.
- [ ] Expose `policyUpdatePending` until both policy jobs are verified. Failed publication leaves the database role changed and retries through the outbox.
- [ ] Prove an old token for a removed/demoted user is denied after the new policy lands, while the previous policy remains authoritative before verification.
- [ ] Preserve anonymous pull as the explicit `anonymous` actor only.
- [ ] Gate policy, token, registry-handler, and control-plane race tests; build, vet, full race suite.
- [ ] Commit: `feat(phase4): derive registry policy from roles`

---

### Task 4.8: SMTP invites, manual fallback, and resend

**Files:**
- Create: `internal/controlplane/mailer.go`
- Create: `internal/controlplane/smtp_sender.go`
- Create: `internal/controlplane/smtp_sender_test.go`
- Modify: `internal/config/controlplane.go`
- Modify: `internal/config/controlplane_test.go`
- Modify: `internal/controlplane/service.go`
- Modify: `internal/controlplane/store.go`
- Modify: `internal/controlplane/dto.go`
- Modify: `.env.example`

**Interfaces:** Implements locked `InviteMailer`. Produces role-based create/resend behavior for Task 4.9.

- [ ] Write RED SMTP protocol tests using a local fake server: EHLO, mandatory STARTTLS, TLS >=1.2, post-TLS EHLO, optional PlainAuth, bounded context cancellation, sanitized errors, and no password/token logging.
- [ ] Validate SMTP config as one complete mode: absent means manual mode; partial/malformed configured mode fails startup; password and password-file are mutually exclusive.
- [ ] Change invite creation input to `{email, role}` and derive legacy permission fields from role.
- [ ] In email mode, create digest first, send the raw token once, then persist `sent` or `failed`; never return token/link. In manual mode, persist `manual` and return the one-time link explicitly.
- [ ] Implement resend as one write transaction that replaces the digest/expiry and invalidates the prior token before delivery. Concurrent resends leave exactly one valid token.
- [ ] Render inviter, registry host, plain-language role, external `/accept?token=...` link, expiry, and recipient-binding warning in text and escaped HTML.
- [ ] Test email mismatch, expiry, delivery transitions, failure/resend, manual fallback, old-token invalidation, and non-admin non-enumerating denial.
- [ ] Gate invite/SMTP race tests, build, vet, full race suite.
- [ ] Commit: `feat(phase4): deliver registry invites by email`

---

### Task 4.9: Versioned `/api/v1` and CSRF bootstrap

**Files:**
- Create: `internal/controlplane/api_v1.go`
- Create: `internal/controlplane/api_v1_test.go`
- Modify: `internal/controlplane/http.go`
- Modify: `internal/controlplane/security.go`
- Modify: `internal/controlplane/dto.go`
- Modify: `internal/controlplane/response_security_test.go`
- Modify: `cmd/controlplane/main.go`

**Interfaces:** Exposes only service methods built in Tasks 4.5–4.8. Does not call chain, mail, publisher, or store implementations directly.

Required routes:
- `GET /api/v1/session`, `GET /api/v1/chain`
- `GET|POST /api/v1/registries`, `GET /api/v1/registries/{id}`
- `GET /api/v1/registries/{id}/quote`, `POST /api/v1/registries/{id}/retry`
- `GET /api/v1/registries/{id}/stamps`
- `GET .../stamps/{batch}/topup-quote`, `POST .../stamps/{batch}/topup`
- `POST /api/v1/registries/{id}/repos`
- `GET /api/v1/registries/{id}/members`, `PATCH .../members/{member}`
- `POST /api/v1/registries/{id}/invites`, `POST .../invites/{invite}/resend`, `POST /api/v1/invites/accept`

- [ ] Write route-table RED tests for exact methods, namespace rejection, malformed/repeated identifiers, body limits, unknown fields, content type, and stable error envelopes.
- [ ] Add `GET /session` returning public user plus the current session-bound CSRF claim. Never expose the session JWT, registry key, invite digest, raw chain transaction, RPC error, or internal reference.
- [ ] Require the existing `X-CSRF-Token` mechanism for every state-changing cookie-authenticated route; bearer/internal routes retain their existing behavior.
- [ ] Add server-side role matrix tests for every route and role, including owner protection and cross-registry identifiers.
- [ ] Map chain unavailability to a fixed `chain_unavailable`; conflict/stale quote to 409; validation to 400; non-enumerating authorization to 404 where appropriate.
- [ ] Preserve legacy `/api`, `/ui`, `/token`, health/metrics, and internal-listener behavior unchanged.
- [ ] Gate API/security/token/handler race tests, build, vet, full race suite.
- [ ] Commit: `feat(phase4): expose versioned control plane API`

---

### Task 4.10: Full local round trip through the Bee harness

**Files:**
- Create: `internal/controlplane/phase4_integration_test.go`
- Modify: `cmd/registry/chunk_backend_test.go`
- Modify: `cmd/registry/chunk_write_test.go`
- Modify: `cmd/registry/chunk_handler_wiring_test.go`
- Modify: `cmd/registry/task18_cleanup_wiring_test.go`
- Modify: `docs/compatibility.md`
- Modify: `docs/release-checklist.md`

**Interfaces:** Uses production constructors and dependency types for control plane, registry handler, chain scripted server, transaction executor, stamper, docstore, and Bee harness. Test-only seams are limited to chain network/mailer/wall clock.

- [ ] Build one production-shaped fixture: create/login, quote, fund balances in scripted chain, approve/create receipt with BatchCreated, lifecycle to ready, create repository, push multi-chunk manifest/blob through registry HTTP, pull by digest, invite/accept, role update, top-up, and pull again.
- [ ] Assert every chunk write has `Swarm-Deferred-Upload: false`; assert zero `/bytes`, `/bzz`, `/feeds`, `/stamps`, or unexpected routes.
- [ ] Add deterministic failures at chunk object PUT, feed SOC PUT, receipt pending/revert, SMTP failure, and policy republish; restart the worker between durable stages and prove convergence without duplicate batch/top-up transactions.
- [ ] Replace duplicated registry gateway fixtures where the harness is behaviorally equivalent. Retain narrow fixtures only when they model a transport behavior outside the harness contract.
- [ ] Mark compatibility docs precisely: local Phase 4 flow verified; real Bee/Sepolia, funded purchase, propagation, Docker/Podman release round trips, and gas adequacy remain unverified Phase 6 gates.
- [ ] Run targeted integration test five times under race, then formatting, `git diff --check`, `go mod verify`, build, vet, and the full race suite alone.
- [ ] Obtain broad final review against this plan and the approved spec.
- [ ] Commit: `test(phase4): verify local funded registry flow`

## Phase exit criteria

- All eleven tasks (including the 4.0a contract gate) are locally fast-forward merged and independently reviewed.
- A clean full race gate passes with the current expected package set and zero failures.
- The versioned API supports Phase 5 without direct store or chain coupling.
- The full local flow uses the real chunk HTTP adapter and no legacy Bee endpoints.
- No live network, deployment, push, or spend occurred.
- Phase 6 retains explicit gates for publicnode Sepolia RPC compatibility, funded approve/create/top-up, stock Bee pre-signed stamp acceptance, propagation/absence behavior, Docker and Podman push/pull, invite delivery through production SMTP, and lockstep release tags.
