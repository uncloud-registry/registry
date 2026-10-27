# Phase 5 Dashboard Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the Go-template control-plane UI with a high-contrast, accessible Next.js dashboard for login, registry funding, storage, repositories, roles, and invites.

**Architecture:** A statically exported Next.js shell consumes the frozen `/api/v1` OpenAPI contract and canonical fixtures. Screens depend on a typed API client and a provider-neutral wallet interface; Phase 5.0–5.7 run against deterministic mocks while Phase 4 is implemented. After Phase 4.9, the exported files are embedded into the Go control-plane binary and the same contract/e2e suite runs against the real API.

**Tech Stack:** Next.js 16.2, React 19, TypeScript 5, Tailwind CSS 4, zustand 5, ethers 6, OpenAPI-generated TypeScript types, Node test runner through `tsx`, Playwright.

**Spec:** `docs/superpowers/specs/2026-10-12-dashboard-design.md`

## Global constraints

- Tasks 5.0–5.7 require the reviewed Phase 4.0a artifact `api/openapi-v1.json` and its canonical fixtures, not the Phase 4 server implementation.
- Task 5.8 requires Phase 4.9 and is the only task that embeds the dashboard, removes the Go UI, or asserts real API integration.
- No frontend task accesses Bee, Sepolia, SMTP, or a real wallet. Real MetaMask/Rabby and funded-network tests remain Phase 6 and require explicit approval.
- Email/password authentication stays. No wallet login, Swarm ID login, social login, WalletConnect, client-generated custody key, withdrawal flow, or browser storage logic.
- The browser never receives a registry private key, invite digest, raw chain transaction, RPC credential, internal feed/chunk reference, or SMTP secret.
- Token/native amounts are base-unit decimal strings over the wire and `bigint` in application logic. Never parse them through JavaScript `number`.
- Screens import neither ethers nor generated OpenAPI internals directly. They depend on `WalletProvider`, `ApiClient`, and store actions.
- Cookie-authenticated mutations send the current session-bound `X-CSRF-Token`. The token is kept in memory, not localStorage/sessionStorage.
- The invite accept page consumes the query token once and immediately replaces the URL before rendering any result.
- Static dynamic routes use one exported shell. The Go server serves it only for known dashboard routes; API, token, health, metrics, and internal paths never fall back to HTML.
- High-contrast dark is the default visual language. Status is always communicated by text/icon as well as color. Keyboard, focus, reduced-motion, and screen-reader behavior are acceptance criteria.
- One task per branch/worktree and one SDD ledger per phase. Do not overlap OpenCode processes. On model/provider limits, append `PAUSED_LIMIT` with commit, dirty state and last verified command; preserve the worktree and resume the same task after reset.
- New behavior is TDD. Each task runs focused unit/component tests, lint/typecheck, production export, and its Playwright slice before independent review. No push.

## Locked frontend boundaries

The OpenAPI document is the sole DTO source. `dashboard/lib/api/types.ts` is generated and never hand-edited.

```ts
export interface ApiClient {
  session(signal?: AbortSignal): Promise<SessionResponse>;
  chain(signal?: AbortSignal): Promise<ChainConfig>;
  request<T>(operation: Operation, input: unknown, signal?: AbortSignal): Promise<T>;
}

export interface ApiFailure {
  code: string;
  message: string;
  retryable: boolean;
  status: number;
}

export interface WalletProvider {
  readonly id: string;
  readonly name: string;
  connect(): Promise<{ address: string; chainId: bigint }>;
  switchChain(chainId: bigint): Promise<void>;
  sendToken(token: string, to: string, amount: bigint): Promise<TxHandle>;
  sendNative(to: string, amount: bigint): Promise<TxHandle>;
  onChange(cb: (state: WalletState) => void): () => void;
}
```

Wallet transactions are serialized by one `TransactionExecutor`; screen components receive store actions only.

## Dependency schedule

```text
Phase 4.0 -> Phase 4.0a contract
                    |-> Phase 4.1–4.8
                    |-> Phase 5.0 -> 5.1
                                  |-> 5.2
                                  |-> 5.3 -> 5.4 -> 5.5 -> 5.6 -> 5.7
Phase 4.9 + Phase 5.7 -> Phase 5.8
Phase 4.10 and Phase 5.8 -> Phase 6 real-network/release gates
```

The tracks are dependency-parallel but OpenCode runs are serialized to avoid its shared session-database lock. Alternate tasks between tracks at review boundaries; either worktree can pause without blocking the other unless the dependency graph says otherwise.

---

### Task 5.0: Dashboard scaffold and contract-driven mock harness

**Files:**
- Create: `dashboard/package.json`, `dashboard/package-lock.json`, `dashboard/tsconfig.json`
- Create: `dashboard/next.config.ts`, `dashboard/postcss.config.mjs`, `dashboard/eslint.config.mjs`
- Create: `dashboard/app/layout.tsx`, `dashboard/app/page.tsx`, `dashboard/app/globals.css`
- Create: `dashboard/lib/api/types.ts` generation script and generated output
- Create: `dashboard/lib/api/fixtures.ts`, `dashboard/lib/api/mock.ts`
- Create: `dashboard/tests/contract.test.ts`, `dashboard/playwright.config.ts`, `dashboard/e2e/smoke.spec.ts`
- Modify: `.gitignore`

**Consumes:** `api/openapi-v1.json`, `api/fixtures/*.json` from Phase 4.0a.
**Produces:** reproducible Node build, generated DTOs, fixture-backed `ApiClient`, and Playwright web server for Tasks 5.1–5.7.

- [ ] Write a failing contract-generation test that compares generated operation IDs, lifecycle states, roles, delivery states, and decimal-string amount fields with the OpenAPI document.
- [ ] Create the pinned package manifest and lockfile. Scripts must include `generate:api`, `test`, `lint`, `typecheck`, `build`, and `test:e2e`; CI never installs without `npm ci`.
- [ ] Configure `output: "export"`, no image optimizer/runtime server features, strict TypeScript, and a base-independent asset layout suitable for Go embedding.
- [ ] Generate types deterministically from the checked-in contract and fail `test` when regeneration changes tracked output.
- [ ] Build a fixture-backed `MockApiClient` keyed by OpenAPI `operationId`; it supports deterministic success, latency, cancellation, retryable errors, and terminal errors without duplicating DTO definitions.
- [ ] Add a minimal shell smoke page and Playwright test proving static export boots with no console errors and no live network request.
- [ ] Gate: `npm ci`, generation-clean check, unit tests, lint, typecheck, production build, Playwright smoke.
- [ ] Commit: `feat(dashboard): scaffold contract-driven app`

---

### Task 5.1: API client, session bootstrap, routing, and stores

**Files:**
- Create: `dashboard/lib/api/client.ts`, `dashboard/lib/api/errors.ts`
- Create: `dashboard/lib/routing.ts`
- Create: `dashboard/lib/stores/session.ts`, `dashboard/lib/stores/registry.ts`
- Create: corresponding `*.test.ts`
- Modify: `dashboard/app/page.tsx`

**Produces:** real same-origin `ApiClient`, memory-only session/CSRF state, route parser, and cancellable/polling registry store.

- [ ] Write RED request tests for JSON content type, bounded body handling, cookie credentials, CSRF header on mutations only, AbortSignal propagation, fixed error-envelope mapping, 401 session reset, and no body/URL secret in thrown messages.
- [ ] Implement `FetchApiClient` from operation metadata generated in Task 5.0. It may not construct arbitrary paths from user strings.
- [ ] Bootstrap `GET /api/v1/session`; hold user and CSRF token in zustand memory only. Prove storage APIs are never called.
- [ ] Parse only the approved routes and canonical positive registry IDs. Unknown paths render Not Found; `/api`, `/token`, `/internal`, `/livez`, `/readyz`, and `/metrics` are never dashboard routes.
- [ ] Implement registry polling at a deterministic configurable 3–5 second interval only while lifecycle/top-up is nonterminal. Visibility loss, unmount, logout, and route change cancel timers and requests.
- [ ] Test StrictMode double-mount, stale response suppression, cancellation, and one active poller.
- [ ] Gate unit tests, lint, typecheck, build, mocked Playwright session/routing slice.
- [ ] Commit: `feat(dashboard): add typed API and session stores`

---

### Task 5.2: Injected wallet and serialized funding transactions

**Files:**
- Create: `dashboard/lib/wallet/types.ts`, `dashboard/lib/wallet/injected.ts`
- Create: `dashboard/lib/wallet/transactionExecutor.ts`, `dashboard/lib/wallet/fake.ts`
- Create: `dashboard/lib/stores/wallet.ts`
- Create: corresponding `*.test.ts`

**Produces:** locked `WalletProvider`, EIP-6963 discovery, EIP-1193 fallback, fake provider, and serialized wallet store.

- [ ] Write RED tests for EIP-6963 discovery/deduplication, fallback provider, account/chain changes, listener cleanup, disconnect, rejected request, wrong-chain switch, decimal-string→bigint conversion, and exactly one transaction in flight.
- [ ] Wrap injected EIP-1193 providers with ethers `BrowserProvider` only inside `injected.ts`; no screen imports ethers.
- [ ] Implement ERC-20 transfer and native transfer with explicit recipient, base-unit amount, chain check, transaction hash, and receipt wait. Never request/sign arbitrary calldata supplied by the API.
- [ ] Implement a FIFO `SerializedTransactionExecutor` that continues after a rejected/failed transaction and rejects queued work on logout/provider replacement.
- [ ] Build `FakeWalletProvider` with deterministic confirmations, rejection, failure, account change, and chain change for unit/e2e tests.
- [ ] Prove sensitive provider errors are mapped to bounded UI categories and are not persisted.
- [ ] Gate unit tests under repeated runs, lint, typecheck, build.
- [ ] Commit: `feat(dashboard): add injected wallet layer`

---

### Task 5.3: Authentication and registry list

**Files:**
- Create: `dashboard/components/auth/AuthForm.tsx`
- Create: `dashboard/components/registries/RegistryList.tsx`, `RegistryCard.tsx`
- Create: `dashboard/components/ui/*` minimal shared primitives used by this task
- Create: component tests and `dashboard/e2e/auth-registries.spec.ts`
- Modify: `dashboard/app/page.tsx`, `dashboard/app/globals.css`

- [ ] Write RED component/e2e tests for login, registration, generic credential failure, session expiry, logout, registry loading/empty/error/list, and safe return navigation.
- [ ] Implement accessible labeled forms with password-manager-compatible fields, disabled duplicate submit, focus to error summary, and no account-enumeration copy.
- [ ] Render lifecycle state as text plus icon; never infer funding/storage state client-side.
- [ ] Add high-contrast dark tokens for surfaces, borders, text, focus, success, warning, and danger. Components use tokens rather than raw ad-hoc colors.
- [ ] Verify keyboard-only operation, reduced motion, 200% zoom, and no secrets in DOM snapshots or console.
- [ ] Gate unit/component tests, lint, typecheck, build, Playwright slice.
- [ ] Commit: `feat(dashboard): add authentication and registry list`

---

### Task 5.4: Registry creation and funding wizard

**Files:**
- Create: `dashboard/components/wizard/RegistryWizard.tsx`
- Create: `NameStep.tsx`, `StorageStep.tsx`, `FundStep.tsx`, `BuyProgress.tsx`
- Create: `dashboard/lib/lifecycle.ts`, `dashboard/lib/amounts.ts`
- Create: tests and `dashboard/e2e/wizard.spec.ts`

- [ ] Write RED pure tests for decimal-string formatting without precision loss, quote countdown/expiry, lifecycle→progress mapping, and custody-copy selection.
- [ ] Name validates only contract-defined fields. Storage selects approved size/duration presets and NONE/MEDIUM redundancy, requests a quote, and displays every itemized base-unit/formatted value plus validity countdown.
- [ ] Fund requires connected expected chain, sends BZZ and native amounts to the registry funding address in serialized order, and treats browser balances/receipts as advisory. The server lifecycle remains authoritative.
- [ ] Show the approved custody statement before the first send. Wrong network provides an explicit switch action; no wallet/no funds/rejection/failure/expired quote are recoverable states.
- [ ] Buy progress polls the registry and maps every approved state, retry action, and terminal failure. Reloading or leaving/re-entering resumes from server state without replaying wallet sends automatically.
- [ ] Mocked Playwright covers success, wrong network, rejection, quote expiry, partial funding, receipt delay, server retry, and page reload.
- [ ] Gate all frontend checks.
- [ ] Commit: `feat(dashboard): add registry funding wizard`

---

### Task 5.5: Registry shell, repositories, and storage

**Files:**
- Create: `dashboard/components/registry/RegistryShell.tsx`, `StorageBanner.tsx`
- Create: `dashboard/components/repositories/RepositoryTable.tsx`, `CreateRepositoryDialog.tsx`
- Create: `dashboard/components/storage/StampTable.tsx`, `TopUpDialog.tsx`
- Create: tests and `dashboard/e2e/repositories-storage.spec.ts`

- [x] Write RED tests for route/tab state, worst-stamp banner selection using server statuses, empty repositories, stamp utilization labels, expiry, and top-up state transitions.
- [x] Implement shell navigation for repositories/members/storage/settings with stable direct URLs and focus-preserving client navigation.
- [ ] Repository creation supports management stamp or dedicated-batch funding flow. Capability from the API controls action visibility; hidden controls never replace server authorization tests.
- [x] Storage renders conservative fullest-bucket utilization and “about” expiry language with server-provided active/expiring/expired status.
- [x] Top-up reuses quote/fund/progress primitives without duplicating wallet or amount logic. Concurrent dialogs cannot start two transaction sequences.
- [ ] DESIGN GATE (unchecked): the frozen API has no dedicated-repository quote, funding, or progress operation. Obtain contract/design authority before implementing dedicated funding; until then the UI must block submission with “dedicated funding unavailable in this contract” and must not invent amounts or silently create an unfunded dedicated repository.
- [x] Mocked Playwright covers management/dedicated repo, active/expiring/expired stamps, successful top-up, stale quote, retryable chain failure, and reader denial.
- [x] Gate all frontend checks.
- [x] Commit: `feat(dashboard): add repositories and storage views`

---

### Task 5.6: Members, roles, invites, acceptance, and settings

**Files:**
- Create: `dashboard/components/members/MemberTable.tsx`, `InviteDialog.tsx`, `RoleDialog.tsx`
- Create: `dashboard/components/invites/AcceptInvite.tsx`
- Create: `dashboard/components/settings/RegistrySettings.tsx`
- Create: tests and `dashboard/e2e/members-settings.spec.ts`

- [x] Write RED role-helper tests for admin/maintainer/writer/reader capabilities and immutable owner behavior; helpers drive presentation only and mirror generated contract enums.
- [x] Render active and invited rows with role, expiry, sent/failed/manual delivery, policy-update-pending, and bounded resend state.
- [x] Invite submits `{email, role}`. Email mode never expects a token; manual mode shows the one-time link once with explicit copy acknowledgement and never logs/persists it.
- [x] Role changes are optimistic only until the API answers; then show policy pending until polling reports verified. Failure restores server truth.
- [x] Accept reads `token` once, calls `history.replaceState` before API submission/render, and presents one generic invalid/expired/wrong-recipient failure.
- [x] Settings handles anonymous pull, immutable redundancy display, custody statement, and capability-gated actions. No withdraw/delete behavior is invented.
- [ ] **Design gate (frozen contract):** authoritative invited rows after reload are blocked. The frozen API has no invite-list operation and `MemberList` has no invite inventory; render only secret-free invite projections created/resend during the current mount. Do not invent list routes, fields, or persistence semantics. This gate requires contract authority before it can be checked off.
- [x] Mocked Playwright covers invite sent/manual/failed/resend, old token invalidation fixture, accept success/failure, role pending/success/failure, owner protection, and reader view.
- [x] Gate all frontend checks.
- [x] Commit: `feat(dashboard): add members invites and settings`

---

### Task 5.7: Visual, accessibility, resilience, and mocked full-flow gate

**Files:**
- Modify: dashboard components/styles from Tasks 5.3–5.6
- Create: `dashboard/components/ui/LoadingState.tsx`, `EmptyState.tsx`, `ErrorState.tsx`
- Create: `dashboard/e2e/full-flow.spec.ts`, `accessibility.spec.ts`, `resilience.spec.ts`
- Create: `docs/evidence/phase5-mocked-dashboard.md`

- [x] Inventory every screen state: loading, empty, success, retryable error, terminal error, unauthorized/session-expired, wrong network, quote expired, no wallet, and narrow/mobile layout. Add an explicit fixture and assertion for each.
- [x] Apply one coherent high-contrast dark hierarchy, spacing scale, typography scale, data-table behavior, dialogs, focus rings, and responsive breakpoints. Do not redesign business flows.
- [x] Add automated keyboard/focus tests: dialog trap/return, skip link, route heading focus, error-summary focus, visible focus, Escape behavior, and no inaccessible color-only state.
- [x] Test reduced motion, 200% reflow, 320 CSS-pixel width, slow API, aborted API, duplicate clicks, stale poll response, wallet account change, and session expiry mid-flow.
- [x] Run the complete mocked flow: register/login→create→quote→fund→ready→create repo→storage/top-up→invite→accept→role change→logout/login.
- [x] Record exact commands, browser version, fixture contract hash, screenshots for key states, and limitations. State clearly that no real API/wallet/network was tested.
- [x] Gate all frontend checks with zero console errors/unhandled rejections.
- [x] Commit: `test(dashboard): verify mocked user journeys`

---

### Task 5.8: Real API contract integration, embedding, and Go UI removal

**Depends on:** Phase 4.9 complete and reviewed; Task 5.7 complete.

**Files:**
- Create: `internal/controlplane/dashboard.go`, `internal/controlplane/dashboard_test.go`
- Create: `internal/controlplane/dashboard_dist/*` via controlled build/copy step or `go:generate` input
- Modify: `cmd/controlplane/main.go`
- Modify: control-plane Dockerfile(s) with pinned Node build stage
- Modify: `compose.yaml`, `compose.testnet.yaml` only for the embedded build/runtime contract
- Remove: `internal/controlplane/ui.go` and superseded UI-only tests after API parity is proven
- Modify: `dashboard/lib/api/client.ts`, Playwright configuration
- Create: `dashboard/e2e/real-api.spec.ts`
- Modify: `docs/compatibility.md`, `docs/release-checklist.md`

- [ ] Add a build reproducibility check: `npm ci && npm run build` produces exactly the embedded tree; stale/missing assets fail the Go build or generation check rather than silently serving an old UI.
- [ ] Serve immutable hashed assets with long caching, HTML with no-cache, CSP/no inline scripts, nosniff, frame/referrer policy, and one shell fallback only for approved dashboard route prefixes.
- [ ] Write Go route tests proving API/token/internal/health/metrics/unknown paths never receive dashboard HTML and direct dashboard routes do.
- [ ] Run generated client contract tests against the real Phase 4.9 handler, comparing status, error envelope, CSRF, and response shapes for every operation.
- [ ] Run Playwright against a local production control-plane/registry stack with scripted chain, fake mailer, fake wallet, and Bee harness. Exercise the full Task 5.7 flow without live services.
- [ ] Only after parity passes, remove Go template routes/code/tests and update links to SPA routes. Preserve login, registry, settings, invite, and accept behavior at the API level.
- [ ] Build all Docker targets, run Go formatting/build/vet, frontend gates, focused Go race tests, `go mod verify`, `git diff --check`, and the full Go race suite alone.
- [ ] Obtain a broad cross-Phase 4/5 review against both approved specs and the frozen OpenAPI contract.
- [ ] Commit: `feat(dashboard): embed control plane application`

## Phase exit criteria

- Dashboard production export is deterministic and embedded in the control-plane artifact.
- Generated TypeScript types, canonical fixtures, Go handlers, and browser calls agree with the frozen OpenAPI contract.
- Mocked and real-local flows pass with no live network, real wallet, deployment, or spend.
- Old Go UI code is removed only after API and browser parity.
- Every screen has verified loading, empty, retryable, terminal, accessibility, responsive, and session-expiry behavior.
- Phase 6 retains real MetaMask/Rabby, publicnode Sepolia, funded postage purchase/top-up, stock Bee, production SMTP, Docker/Podman, deployment, and lockstep release gates.
