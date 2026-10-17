# Node-free Storage Rewrite: Master Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to
> implement each phase plan task by task. This document sequences the work; each phase gets its own
> detailed task plan (`docs/superpowers/plans/2026-10-12-phase-N-*.md`) written when the phase
> starts, after the previous phase's results are known.

**Goal:** Users buy and own the postage batches; the operator holds no storage funds and runs no
funded Bee node. All metadata and image data are stamped by the user's registry key and moved with
chunk PUT and GET only.

**Architecture:** A `ChunkStore` over configurable gateways; a stamper and issuer in the control
plane (single writer per batch, SQLite working record, address-list snapshots on a feed); metadata
as inline or by-reference feed documents; a control plane lifecycle that waits for user funding,
buys batches with the registry key, and a Next.js dashboard with an injected-wallet funding flow.

**Tech Stack:** Go (module `github.com/ethersphere/bee/v2` for splitter, joiner, feeds, redundancy,
`postage` types), go-ethereum (already v1.17.0), SQLite, Next.js 16 / React 19 / Tailwind 4 /
zustand / ethers 6.

**Specs:** `docs/superpowers/specs/2026-10-12-{chunkstore,stamper-issuer,metadata-layer,controlplane-api,dashboard}-design.md`

## Global Constraints

- Every Bee write uses direct upload (`Swarm-Deferred-Upload: false`).
- Data written as chunks is read with chunk GET; `/bzz` is not used by our code.
- Stamper: one writer per batch; reservation committed before a stamp is returned; slots burned,
  never returned; batches are bought immutable.
- Spending sBZZ or ETH needs explicit user approval each time. Wallet balance at last check was
  about 0.016 sBZZ.
- The registry key never leaves the control plane. No secret is logged or returned by any API.
- Small comments, minimal scope, existing conventions. Stale branches are rebased, not merged.
- Specs say "not verified" in places; those items are tasks below, except gateway acceptance of
  pre-signed stamps, which the user has told us to assume.

## Known prerequisite: Go version

`~/dev/bee/go.mod` declares `go 1.26`. This repo declares `go 1.25.13`. Importing Bee's packages
raises this module to 1.26. The local toolchain is 1.27.1, so building here works; the Docker build
images and CI must move to a Go 1.26 image. This is Task 1.1.

## Phase 0: Gateway acceptance (assumed, no longer a gate)

Decision (user): assume a gateway accepts a pre-signed stamp for a batch it did not buy. If a
target gateway does not, the capability gets enabled on it; the registry code does not change.

- The design no longer branches on a spike. The "own funds-free Bee node" fallback is removed from
  the risks.
- The check survives as the build-tagged integration test in 1.6, run against whatever gateway is
  configured. It needs a funded batch, so it runs only with explicit user approval to spend.
- Verbatim status codes from the first real run get recorded in the Phase 6 release notes, not in
  a gate document.

## Phase 1: Foundations (ChunkStore)

Spec: chunkstore. Deliverable: `internal/chunkstore` with the in-memory store, the HTTP adapter,
gateway list with health and failover, the stamping decorator, the redundancy-aware read path.

- 1.1 Go 1.26 bump: `go.mod`, Dockerfiles, compose build args, CI, with the full test suite green.
- 1.2 `Store` interface, in-memory implementation, nil-stamp rejection.
- 1.3 HTTP adapter (`POST /chunks`, `/soc`, `GET /chunks/{addr}`), error classes, content address
  verification on read.
- 1.4 Gateway list: ordering, health, cooldown, concurrency cap, bounded retries.
- 1.5 Read path wiring with Bee's joiner and redundancy getter (`ErrNotFound` contract, no-op
  putter).
- 1.6 Integration test against pop-os Bee (build-tagged, off by default).

## Phase 2: Stamper and issuer

Spec: stamper-issuer. Detailed plan: `2026-10-13-phase-2-stamper.md` (renumbered, nine tasks).
Depends on Phase 1 for the `Stamper` seam only. Deliverable: the control plane stamper service,
its internal API, the registry client, a windowed stamping putter, snapshots and restore.

- 2.1 schema, migration 18, spec edits. 2.2 reservation core. 2.3 signing and oracle tests.
- 2.4 `POST /internal/v1/stamps`. 2.5 registry client. 2.6 windowed stamping putter.
- 2.7 snapshot writer. 2.8 restore with margin. 2.9 utilization and expiry reads. 2.10 timestamp high-water mark.
- Open: no batch owned by the registry key exists yet; a minimal `cmd/buybatch` may be pulled
  forward from Phase 4.4 (needs approval, spends sBZZ).

## Phase 3: Metadata layer

Spec: metadata-layer. Depends on Phases 1 and 2.1 to 2.5.

- 3.1 Feed updater and finder on Bee's `feeds/sequence` over the stamping putter; EIP-191 signing
  now from Bee's signer; keep the existing regression test (`soc_signature_test.go`) passing.
- 3.2 Document write: inline and by-reference forms, size choice, length padding guard with
  boundary tests at 4096, 4097 and the 48 and 80 byte sizes.
- 3.3 Document read with size bounds; new implementations of `resolve.Reader`,
  `resolve.FeedResolver`, `publish.FeedUpdater`, `publish.ObjectUploader`.
- 3.4 Repo index document (`v1:repos`) and its writer behind the single-writer lock.
- 3.5 Catalog: `_catalog` and `tags/list` in the registry handler with pagination and policy
  filtering; update `docs/compatibility.md` and the README lines that say these are unsupported.
- 3.6 Blob and manifest data path: split, stamp and PUT layers through the stamping putter, read
  back through the joiner. Replaces `/bytes` use in the staging and publish paths.
- 3.7 Remove `internal/swarm` once nothing imports it. Existing tests that hit its mock Bee
  servers move to the in-memory ChunkStore.

## Phase 4: Control plane API

Spec: controlplane-api. Depends on Phases 2 and 3.

Detailed plan: `2026-10-17-phase-4-control-plane.md`.

- 4.0 Reusable Bee-compatible chunk HTTP harness for deterministic local integration tests.
- 4.0a Freeze the versioned OpenAPI contract and canonical JSON fixtures. This is the gate that
  allows Phase 5 implementation to proceed against mocks while the remaining Phase 4 code is built.
- 4.1 Chain configuration, pinned ABI codec and read client, with scripted-response tests.
- 4.2 Local capacity simulation and quote engine (depth, balance, gas, redundancy overhead).
- 4.3 Lifecycle, role, invite-delivery and chain-operation schema migration.
- 4.4 Persisted signed-transaction executor: raw transaction, hash and nonce stored before broadcast.
- 4.5 Funding, batch purchase and delayed bootstrap-publication lifecycle.
- 4.6 Stamp inventory, expiry, top-up and explicit repository creation.
- 4.7 Four-role matrix, user-subject policy derivation and durable republish-on-change.
- 4.8 SMTP invite delivery, manual fallback and token-rotating resend.
- 4.9 Versioned `/api/v1` endpoints, existing session-bound CSRF and server-side authorization.
- 4.10 Full local control-plane/registry round trip through the chunk harness.

The earlier live-Sepolia probe is moved to Phase 6. Phase 4 performs no deployment, funded-node
access, chain transaction or spending.

## Phase 5: Dashboard

Spec: dashboard. UI work starts after Phase 4.0a freezes the OpenAPI contract and canonical
fixtures; it does not wait for the Phase 4.9 server implementation.

Detailed plan: `2026-10-17-phase-5-dashboard.md`. Phase 5 Tasks 5.0 through 5.7 may proceed after
Phase 4.0a; they do not wait for the API implementation. Task 5.8 waits for Phase 4.9 and consumes
the real server through the same contract tests.

- 5.0 App scaffold, generated contract types, canonical mock API and Playwright harness.
- 5.1 API client, session bootstrap, routing and stores.
- 5.2 Wallet layer and fake provider; injected provider via EIP-6963.
- 5.3 Auth screens and registry list.
- 5.4 Wizard (name, storage quote, fund, buy progress).
- 5.5 Registry shell, banner, repositories, storage and top-up.
- 5.6 Members, roles, invite dialog, accept page and settings.
- 5.7 Visual/accessibility/resilience pass and complete mocked flow.
- 5.8 Integrate the real API contract, embed the static shell with a pinned Docker Node build stage,
  serve known dashboard routes from the control plane, and remove the old Go UI after parity.

## Phase 6: Release

- 6.1 End-to-end on Sepolia with the real wallet: create, fund, buy, push, pull, invite, top up.
- 6.2 Compose files for testnet and mainnet updated: no Bee wallet or RPC on the operator side
  unless the spike chose an own-node gateway; SMTP and chain config documented in `.env.example`.
- 6.3 Docs, release checklist, lockstep tags for every service per release.

## Parallelism for sub-agents

- After 1.2: Phase 1 (1.3 to 1.6) and Phase 2 (2.1 to 2.5) can run in parallel; they share only the
  `Stamper` interface.
- After 4.1 to 4.3: roles and invites (4.7, 4.8) are independent of the buy flow (4.4, 4.5).
- Phase 5 starts after 4.0a with the mocked contract; wallet Task 5.2 is independent of auth/list
  Task 5.3 after the shared Task 5.1 boundaries exist.
- The concrete gate is Phase 4.0a (`api/openapi-v1.json` plus canonical fixtures). After that gate,
  alternate independently reviewable Phase 4 and Phase 5 tasks. Do not overlap OpenCode processes:
  its shared session database can lock. "Parallel" means independent dependency tracks and
  resumable worktrees, not unsafe simultaneous writers.
- Each track owns a worktree, branch and SDD ledger. If a model/provider limit is hit, record the
  exact task, commit, dirty state and last verified command in that track's ledger, leave the
  worktree intact, and resume the same task after reset. Never restart a completed task or weaken a
  gate to work around a limit.
- Each task gets a fresh implementer plus a fresh reviewer; tasks that touch the registry handler
  or token flow (3.5, 3.6, 4.8) also get the existing suite as a regression gate.

## Risks to watch

- The gateway-accepts-pre-signed-stamps assumption is unverified. If the first integration run
  (1.6) is rejected, the gateway operator enables it; escalate to the user only if that is refused.
- A depth-20 batch has 16 slots per bucket; redundancy, feed history and snapshots all consume
  them. Phase 4.3's capacity measurement may show the management stamp needs a larger default depth.
- Restore margin is probabilistic. A restore after data loss is a rare path; it needs the replay
  test in 2.7 before anything relies on it.
- Policy republish lag after a role change (spec 4) leaves a window where a revoked user keeps access.
- The Docker v2 handler and the token flow are the proven, tested parts. Changes there are limited
  to 3.5 and the stamper client wiring; resist other edits.

## Per-phase plan documents

Written when each phase starts, using the writing-plans format (exact files, failing test first,
code in each step, commit per task). Phase 1 is written first.
