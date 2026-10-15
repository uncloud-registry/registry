# Phase 3: Metadata layer and data path (feeds, documents, catalog, wiring)

> Master plan: `2026-10-12-node-free-storage-master-plan.md`. Spec: `specs/2026-10-12-metadata-layer-design.md`.
> Depends on Phase 1 (ChunkStore, Split/Join, WindowedPutter) and Phase 2 (stamper, client, snapshots,
> all merged). The Phase 2 wiring preconditions (end of `2026-10-13-phase-2-stamper.md`) are Task 3.9.

**Goal:** The registry and control plane read and write everything (documents, feeds, blobs,
manifests) as chunks through `chunkstore.Gateways`, stamped by the Phase 2 stamper. No Bee node API
(`/bytes`, `/bzz`, `/feeds`, `/soc`, `/stamps`) is called. `_catalog` and `tags/list` work.

## Decisions that change the spec (please confirm or overrule)

1. **By-reference documents only in Phase 3. The inline form is deferred.** The spec writes small
   documents inline (the feed SOC wraps the JSON, one stamped chunk). Every existing seam passes a
   64-hex reference: `ObjectUploader.Put -> ref`, `FeedUpdater.UpdateFeed(feed, ref)`,
   `FeedResolver.ResolveFeed -> ref`, `Reader.Read(ref)`, plus the reconciler and feed signer
   comparing the feed's ref with the uploaded ref. An inline document has no standalone chunk, so
   `ResolveFeed` would return a ref that `Read` cannot fetch. By-reference keeps every seam and test
   as is. Cost: a small document is 2 stamped chunks (document root + SOC), the same as today. The
   one-chunk inline form becomes Task 3.12 (needs a combined `PublishDocument` seam). This also
   removes the 48/80-byte padding guard from this phase, since a by-reference reader never
   interprets document bytes as a reference.
2. **Dual backend until Task 3.11.** The new path is selected by gateway configuration. The legacy
   Bee-node path stays until the last task deletes `internal/swarm`, so the existing suite (many
   mock-Bee httptest tests) stays green while the new path lands. Cost: some duplicate wiring.
3. **New registries only.** Feeds written by the old updater (32-byte payload, no timestamp) are not
   read by the new reader. Existing testnet registries are recreated; their batch is owned by the
   Bee node key anyway, so the stamper cannot sign for it.
4. **Control-plane writes stamp in process.** The control plane already owns `stamper.Service`; its
   documents and feed updates use an in-process `BatchStamper` adapter, not the HTTP client. Only
   the data plane (registry) uses the HTTP stamp client, for blob chunks.
5. **Index cache is a measured follow-up, not a precondition.** The sequence finder probes indexes
   in order. Use Bee's async finder first; Task 3.0 measures absent-chunk latency on real Bee and
   decides whether the control plane needs a latest-index cache (Task 3.13).

## Conventions (unchanged from Phases 1 and 2)

One worktree and branch per task under `.worktrees/`; DeepSeek v4.1 flash implements, gpt-5.6-sol
reviews, I check each finding and gate (gofmt, vet, `-race`, full suite alone, one job at a time).
New tests are shown red on old code. Small, reviewer-specified fixes I may apply directly with a
red-then-green test. Max 3 review rounds per task. No push. No sBZZ spend without your approval.

## Package layout

New package `internal/docstore` (name reflects: documents, feeds, files over a `chunkstore.Store`):

| file | content |
|---|---|
| `payload.go` | feed payload codec: legacy `timestamp(8) \| ref(32)`, parse and build |
| `feedread.go` | `FeedReader`: latest update via Bee's async finder; ref, index, timestamp |
| `feedwrite.go` | `FeedWriter`: sign and put the next update; create-only; read-back verify |
| `files.go` | `Files`: Put/PutStream (Split), Read/ReadBounded/OpenObject (Join) with bounds |
| `catalog.go` | repo index document and its writer (Task 3.7) |

Existing sentinels move here or to `resolve` (`ErrFeedAlreadyExists`, `ErrFeedNotFound`,
`ErrDocumentNotFound`) with aliases left in `internal/swarm` until it is deleted.

## Tasks

### 3.0 Measure on real Bee (read-only; needs your go-ahead, no sBZZ)

On the pop-os Bee node and the configured public gateway: latency and status of `GET /chunks/<absent>`
(a Bee node tries network retrieval before it 404s; every feed lookup ends with one absent probe),
of a present chunk, and of a feed lookup at depth 1, 10, 100 using the Phase 1 integration helper.
Output: numbers in this plan, and the decision on the lookup timeout and the Task 3.13 cache.
Does not block 3.1 to 3.8 (the lookup timeout is a parameter).

### 3.1 Feed payload codec and reader

`FeedReader.Latest(ctx, owner, topic) (Update, error)` where `Update{Ref swarm.Address, Index uint64,
Timestamp int64}`. Uses `feeds/sequence.NewAsyncFinder` over a `chunkstore.Store`, `feeds.FromChunk`
and a strict payload parse (exactly 8 span + 8 timestamp + 32 ref bytes; anything else is
`ErrMalformedFeed`). Absent feed is `resolve.ErrFeedNotFound` (index 0 absent). Implements
`resolve.FeedResolver` (`feed://owner/topic` to lowercase 64-hex ref). Tests: Bee's own
`feeds.Putter` writes into `chunkstore.Memory` as the oracle (N = 0, 1, 2, 9, 100 updates, latest
wins); malformed payload lengths; a SOC whose signature or owner does not match the requested feed
is rejected (Gateways verifies chunk addresses, the reader must verify the SOC owner); lookup honours
context cancellation and a per-lookup timeout option.

### 3.2 Feed writer

`FeedWriter.Update(ctx, FeedUpdate{Feed, Ref, CreateOnly})` using `feeds.NewPutter` with a
`crypto.Signer` built from the registry key (EIP-191, Bee's own code; the old regression test
`soc_signature_test.go` must keep passing against it) over a stamping putter. Next index from
`FeedReader` (single writer per registry, as today's locks). Create-only: index 0 must be absent
before the write and the read-back must show index 0 with this ref, else `ErrFeedAlreadyExists`
(same algorithm as `verifyCreateOnlyFeed`, which ends in the same two outcomes). Validates feed,
owner and ref before any put. Tests: sequential updates, create-only win and loss (two writers),
ambiguous put (error then read-back shows our update), wrong owner refused, no put on validation
failure, put error leaves the feed unchanged. In-memory only.

### 3.3 Files (documents, blobs, manifests)

`Files{Store, Putter-factory}`: `Put(ctx, data, batch)` and `PutStream(ctx, r, size, batch)` through
`chunkstore.Split` and a stamping putter for the batch; `Read`, `ReadBounded(maxBytes)`,
`OpenObject(maxBytes)` through `chunkstore.Join`, bound enforced before allocation and during
streaming, never a truncated result. Satisfies `registry.ObjectUploader`, `registry.ObjectStore`,
`registry.BoundedBytesReader`, `registry.BoundedObjectStreamer`, `resolve.Reader`,
`swarm.BoundedBytesReader` (compile-time assertions). `ErrUploaderPreSideEffect` wrapped only for
failures before the first chunk is put. Size exactly checked on `PutStream`. Absent chunk is
`resolve.ErrDocumentNotFound`. Tests over `chunkstore.Memory`: sizes 0, 1, 4095, 4096, 4097, 1 MiB,
multi-level; bound at and above; short and long streams; cancel mid-stream; round trip against Bee's
`joiner` directly.

### 3.4 Data plane read path

`cmd/registry` builds a `chunkstore.Gateways` from config (list, per-gateway timeouts, health) and
wires `docstore` for `ResolveFeed`, `Read`, `ReadBounded`, `OpenObject`; readiness probe becomes the
gateway health check. Selected when `GATEWAYS` is set; legacy `BEE_API_URL` path untouched. Existing
registry tests untouched; add a wiring test that pulls a manifest and blob from an in-memory store
through the real handler. Check `cmd/registry/*_test.go` for tests pinned to `swarm.*` types.

### 3.5 Control plane write path (split: 3.5a updater + stamper adapter, 3.5b wiring)

**3.5b MUST (3.5a review, blocker 3):** the reconciler bootstraps every new registry with
`UpdateRegistryFeed(..., createOnly=false)` (reconciler.go stage 2) and `ChunkRegistryFeedUpdater`
refuses a non-create update with no `done` feed_created record, so wired as is, new registries stay in
provisioning forever. Initial bootstrap writes must be create-only (and the reconciler must treat
`swarm.ErrFeedAlreadyExists` with a matching head as success). Also: the reconciler retries any updater
failure without reading the feed; the updater now reconciles itself (3.5a), but 3.5b must keep the
reconciler's stage-3 read-back through `FeedReader`.

**Re-split of 3.5b:** **3.5b1** = adapters in `internal/controlplane` (chunk `ObjectStore`, bootstrap updater
adapter), no wiring; **3.5b2** = config (`CHUNKSTORE_GATEWAYS` mutually exclusive with
`CONTROLPLANE_BEE_API_URL`, internal listener pair required for either) and `cmd/controlplane` wiring.

**3.5b1 review carry-overs (for 3.5b2 and later):**
- Reconciler and publisher MUST upload through `ChunkObjectStore.PutForRegistry(reg.ID, ...)`, never plain
  `Put`: plain Put stamps with the owner of whatever batch id it is given, and `defaultStampBatchID` is
  not validated against the registry that sets it (service.go settings/create). Validate ownership there too.
- Nothing in production writes `stamp_batches` rows (tests seed them). 3.5b2 cannot run for a real
  deployment until a batch registration/import path exists (Phase 4 funding flow); say so in 3.5b2.
- Known, not fixed: a stale retry of an OLD ref after the feed advanced re-appends it (reverts the feed).
  Legacy Bee had the same last-call-wins property; the outbox cannot reach it (one job per
  registry+kind), concurrent settings calls can (settings commit to the DB before publishing, unordered).
- Known: a PENDING create wedges later different-ref publications to that feed until the first ref is
  retried; only direct Publisher use can reach it.

**3.5a** (`internal/controlplane`, `internal/stamper` adapter): in-process `chunkstore.BatchStamper`
over `stamper.Service.StampMany`; `ChunkRegistryFeedUpdater` implementing `RegistryFeedUpdater` over
`docstore.FeedWriter` with a durable "feed created" record (migration 21, two-phase: pending row before
the put, done after). **3.5b**: `Publisher.Documents` = `docstore.Files`, `FeedsReader`/`ResolveFeeds`
= `docstore.FeedReader`, `FeedSigner` wiring and `cmd/controlplane` selection by gateway config; the
stamps route stops requiring a Bee URL.

In-process `BatchStamper` adapter over `stamper.Service` (key via the existing `KeySource`); a
`Publisher` and `FeedSigner` variant built on `docstore.Files` and `docstore.FeedWriter`;
`BeeRegistryFeedUpdater` keeps its `UpdateRegistryFeed` contract and gets a sibling using the writer;
the key still only through `WithDecryptedFeedKey`, never logged. Reconciler read-back through
`FeedReader`. Selected by gateway config in `cmd/controlplane`; the stamps route no longer needs a
Bee URL (Phase 2 limit). Tests: provisioning round trip against in-memory chunk store and a fake
`KeySource`; the generation, create-only and idempotency tests that exist for the legacy updater
re-run against the new one where they are parameterised over the updater.

**Caller guarantees required by the 3.1 and 3.2 reviews (Task 3.5 must implement both).**
The network gives no compare-and-swap. Bee replaces a same-address single-owner chunk when a later
stamp has a newer timestamp (even in an immutable batch), gateways can hide a head, and the reader
authenticates values but not freshness or absence. So `FeedWriter` is correct only if the control plane:
1. keeps a durable record that a registry's feed was created (create eligibility comes from this
   record, never from `ErrFeedNotFound`), and
2. serialises all writers of a feed (one writer per feed across processes; the single-writer lock
   in `publish/locks.go` plus one control-plane process per database), and
3. on `ErrOutcomeUnknown` reads the feed and reconciles before any retry (a blind retry of a regular
   update appends the same ref again).
Tests for 3.5 must cover each: create refused by the record when the gateway hides the head, a
second writer blocked by the lock, and retry after an ambiguous failure.

### 3.6 Blob and manifest data path

Registry finalization `PutStream` and artifact reads through `Files` with the HTTP stamp client
(`internal/stamper/client`) behind `WindowedPutter` (window 512, always a deadline, Phase 2
precondition 10). Staged-blob lookup and pull streaming use `OpenObject`. `Unpinner` becomes a no-op
implementation (there is no pin on the chunk network; data lives until the batch expires), with the
cleanup unit tests adjusted. Tests: push then pull of a multi-layer image through the handler over
`Memory`, interrupted push leaves nothing referenced, stamp failure (402 and 5xx) classified as
permanent or retryable per Phase 1 rules.

### 3.7 Repo index (`v1:repos`)

`RepoIndexDocument{version, registry, repos: {name: {stateFeed, createdAt, stamp}}}`, writer behind
the single-writer lock (`publish/locks.go`), size cap on write (repos per registry limit in config),
create-on-first-push before the state feed is written, idempotent. It supersedes
`RootRegistryDocument.Repos`; the other root document fields stay. Tests: concurrent first pushes
to different repos, retry after a crash between index write and state write, cap rejection (never
truncation on read).

**3.7 split (decided while reading the seams).** The repo-state commit lives inside `FeedSigner`
(claims, leases, operation ids; 2.1k lines), so 3.7 is two tasks:
- **3.7a**: `spec.RepoIndexDocument` (strict decode, canonical encode, validation) and a
  `RepoIndexWriter` in `internal/controlplane` (new files only): `EnsureRepo` under a per-registry lock,
  read-modify-write of the `v1:repos` feed through the merged adapters (bootstrap wrapper for the
  feed, `PutForRegistry` for the document), idempotent, capped by a configured maximum.
- **3.7b**: call `EnsureRepo` from the signer's create path (generation 0) before the state feed is
  written, so a crash between the two is retried idempotently; wire it in `cmd/controlplane`.

### 3.8 Catalog and tag listing

`GET /v2/_catalog` and `GET /v2/<name>/tags/list` with `n` and `last` per the distribution spec,
sorted, `Link` header, filtered to repos the caller can pull (existing policy evaluation).
Update `docs/compatibility.md` (the 405 `UNSUPPORTED` row and the tag-listing sentence) and the
README lines that say these are unsupported. Tests: pagination edges (n=0, n larger than the set,
`last` past the end), ordering, unauthorised repos omitted, anonymous pull token sees only
anonymous-pull repos.

**3.8 split (decided after tracing the authentication and resolver seams).** Catalog identity and
repository scope are deliberately separate: a valid login or repository token establishes the
caller, but the catalog still evaluates the current pull policy for every indexed repository; the
token does not grant pulls outside its own scope. Malformed tokens fail rather than becoming an
empty catalog. Anonymous requests use the anonymous principal and are filtered by the same policy.
- **3.8a**: add strict identity-only validation for registry bearer tokens (all token structure and
  claims still validated, but no one repository/action selected), a bounded repo-index read on
  `RegistryResolver`, and shared lexical `n`/`last` pagination with correct next-link construction.
- **3.8b**: implement and wire the catalog and tag-list HTTP routes, policy filtering, error
  classification, conformance tests, and compatibility/README updates.

### 3.9 Phase 2 wiring preconditions

Do all twelve items listed under "Wiring preconditions" in the Phase 2 plan. In particular:
`Prewarm` before listeners accept traffic; `Snapshotter` (adopts its sink) or `Options.Heads`;
`MaxTail` on, restore margin `MarginForTail(MaxTail)`; snapshot immediately after any restore and
refuse the batch until it succeeds; `OnError` surfaced; one `Service` per database. Tests: start-up
order test (no traffic before `Prewarm` returns), restore then forced snapshot, refusal while a batch
is restoring.

**3.9 split (decided after auditing the production seams).** There is no production
`stamper.SegmentSink` yet, so lifecycle wiring cannot be reviewed honestly in one change:
- **3.9a**: implement the chunk-backed snapshot sink. Snapshot segments use the owning batch and its
  registry key; the deterministic `registry::{batch}::snapshot` feed is owned by the same registry.
  Reuse the durable bootstrap feed updater so first publication and hidden-head retries have the
  same single-writer/create guarantees as every other control-plane feed. Add bounded segment reads,
  batch-to-registry lookup, deterministic topic tests, and full `SegmentSink` conformance tests.
- **3.9b**: production lifecycle. Use `MaxTail = 2048` (the maximum stamp request, giving restore
  margin `MarginForTail(2048) = 5`), build exactly one sink and `Snapshotter` beside the one
  `Service`, recover empty batches from an existing head, force `SnapshotBatch` after every restore,
  prewarm after recovery and before either listener, and run/join one snapshot loop. Startup fails
  closed on an unresolvable or inconsistent head. Surface loop errors through structured logging and
  a bounded metric. Enable SQLite WAL so long usage reads do not block stamp commits. Tests pin
  ordering, no listener before readiness, restore-then-snapshot, failure refusal, one-writer reuse,
  cancellation, and error telemetry.
- **3.9c**: close/document the non-code preconditions. Re-verify the registry putter deadline and
  data-free key/signer errors, migration 19/20 deployment, and the older-backup rule. An arbitrary
  live SQLite backup is not a supported stamper restore source: recovery starts from an empty local
  reservation log and the authenticated snapshot feed. Refuse detectable local/remote head drift;
  never overwrite it. The operator must restore with wall clock at or beyond the last issuer time;
  startup raises the durable timestamp floor to current time before serving. Rerun the 2.6a pop-os
  measurement before the first real push; that read-only remote step remains approval-gated and does
  not block merging the local wiring.

### 3.10 Integration test (opt-in, needs your approval and sBZZ)

Build-tagged test: push an image through a real gateway with a batch owned by the registry key, pull
it back, read the feed with a stock Bee node's `/feeds` for compatibility (spec open item 1). Needs
a funded immutable batch; blocked on `cmd/buybatch` or a manual purchase (not started).

### 3.11 Remove `internal/swarm`

When nothing imports it: move `CanonicalObjectRef`, health probe and sentinels to their final homes,
delete the package and the legacy wiring and env vars, move the mock-Bee httptest tests to
`chunkstore.Memory`. `go.mod` unchanged. Docs: README and operations notes.

### 3.12 (optional) One-chunk inline documents

Combined `PublishDocument(feed, data)` seam: small JSON as the SOC payload, one stamped chunk;
reader accepts both forms; padding guard at the 48 and 80 byte boundaries with tests at 4096, 4097.
Only if capacity measurements (3.0, Phase 4.3) say two chunks per update hurts.

### 3.13 (conditional) Latest-index cache

If 3.0 shows feed lookup cost matters: cache the latest index per feed in the control plane (writer
side) and a short TTL cache on the reader.

## Order and parallelism

3.1, 3.2 and 3.3 are independent packages and ship first, one after another (one implementer at a
time; two opencode runs lock each other). 3.4 and 3.5 follow, then 3.6. 3.7 and 3.8 can start after
3.5. 3.9 is last before the integration test. 3.11 closes the phase.

## Phase 3 exit criteria

- `go test ./... -race -count=1` passes, including the untouched legacy suites.
- With gateways configured, a full push and pull of an image works over `chunkstore.Memory` through
  the real handler and control plane, with no call to a Bee node API.
- `_catalog` and `tags/list` pass the distribution conformance cases the repo already runs.
- Every Phase 2 wiring precondition has a test.
- No real-network step without your approval (3.0 read-only and 3.10 are separate approvals).

## Risks

- **Feed lookups end in an absent-chunk probe.** On a real node an absent chunk may take seconds to
  404. 3.0 measures it; until then the lookup timeout is a parameter and reads are cached nowhere.
- **`feed_signer.go` is 2,113 lines of tested behaviour.** 3.5 adds a sibling, it does not rewrite it.
  Resist cleanup there.
- **Dual backends double test surface until 3.11.** Keep the new path behind one switch.
- **Gateway behaviour.** The assumption that gateways accept pre-signed stamps (told to assume) is
  still unverified until 3.10.

## Task 3.9b implementation log

### Fix round 1 (2026-10-15)

Reviewed implementation commit: `b6eefe36caab8df47e36d816c23dcb46c955144d`
(`feat(controlplane): production stamper lifecycle wiring`). Each reviewer finding was reproduced
against source before changing code; all six are fixed on `p3/t3.9b-lifecycle`.

**Findings 1 + 2 — remote-head reconciliation (design ruling).** The class is fixed in
`stamper.Snapshotter`, not in runtime fakes. `SnapshotBatch` now calls `reconcileHead` before any
heal or publish: it reads the authenticated head and accepts (a) no head (bootstrap/heal), (b) the
local `snapshot_ref`, (c) a head whose last reserved sequence is at or behind the local cursor (a
stale restore/compaction head; healing forward can never hide a newer head), or (d) exactly one
deterministic publish-before-CAS child whose `Previous`/root, `FirstSeq`, batch parameters and entry
sequence match the local pending reservation log. Case (d) CAS-advances the database cursor to the
already-published remote ref/seq **without republishing** and continues any remaining tail. Anything
else (unrelated, malformed, multi-step-newer, content-mismatched) returns the fixed sentinel
`stamper.ErrSnapshotHeadConflict` before any `PutSegment`/`PublishHead`, so old local state can never
overwrite a newer unrecognized head. Child verification uses `ReadSegment` + `DecodeSegment` and the
local rows only; no network write derives a ref. The runtime no longer pre-rejects the valid
unborn-cursor crash; it delegates to the snapshotter and maps the sentinel data-free in
`runtimeDataFree`. `TestRuntimeUnbornCursorWithHeadFailsClosed` (fakes codifying the outage) is
replaced by `TestRuntimeDelegatesHeadReconciliationToSnapshotter`; `TestSnapshotterCrashThenMoreReservations`
now asserts the adopted-child continuation.

Production-seam tests (real `Snapshotter` + SQLite + fake `SegmentSink`), new
`internal/stamper/snapshotter_head_reconcile_test.go`:
- `TestReconcileFirstSegmentPublishBeforeCAS` — cursor still 0, head published; recovery CAS-advances
  with zero new puts/publishes.
- `TestReconcileLaterSegmentPublishBeforeCAS` — existing cursor + one child; recovery advances and
  writes the remaining tail; chain complete.
- `TestReconcileUnrelatedNewerHeadZeroPending` — refuses (`ErrSnapshotHeadConflict`), no write, head
  untouched.
- `TestReconcileUnrelatedHeadWithPending` — refuses with a pending tail, no write.
- `TestReconcileMalformedHeadFailsClosed` — undecodable head refuses, no write.

**Finding 3 — shutdown cancellation telemetry.** `Snapshotter.reportError` now takes the loop
context and suppresses a `context.Canceled`/`DeadlineExceeded` error only while `ctx.Err() != nil`
(the loop context ended); an independent cancellation-like dependency error while the loop context
is live is still reported. Tests in `snapshot_loop_test.go`:
`TestSnapshotRunSuppressesLoopContextCancellation` (lister cancellation, in-flight snapshot
cancellation, independent dependency error reported).

**Finding 4 — encoded DSN pragmas.** `withForeignKeys` now recognizes `_pragma` options with net/url
semantics (`pragmaNameFromParam` decodes key and value, then matches the pragma name at `(`/`=`/
whitespace), matching how modernc parses the DSN. Encoded busy_timeout is preserved verbatim;
encoded conflicting `foreign_keys`/`journal_mode` are normalized away; unrelated params keep their
spelling and order. Tests: `TestWithForeignKeysRecognizesEncodedPragmas` (encoded parens/equals),
`TestFileBackedDBEncodedBusyTimeout` (modernc reports busy_timeout 7000, WAL and FK still enforced).

**Finding 5 — clock-floor range (fail closed before ready).** `RaiseClockFloor` rejects `now < 1`,
`now == math.MaxInt64`, and an already-stored/in-memory mark at `math.MaxInt64`, returning
`errTimestampRange` before any write. Test `TestRaiseClockFloorRejectsUnstampableClock` (epoch,
negative, maxint clock; stored maxint mark; asserts no write).

**Finding 6 — typed-nil-safe construction.** `NewStamperRuntime` now returns `(*StamperRuntime,
error)` and rejects a nil concrete `*stamper.Service` directly (before `NewSnapshotter` dereferences
it) and nil/typed-nil sink or state reader via the shared `isNilDependency` helper, with the fixed
data-free `errStamperRuntimeNotConfigured`. `configured()` uses the same typed-nil-safe checks.
Callers updated (`cmd/controlplane/main.go`). Tests:
`TestNewStamperRuntimeRejectsNilDependencies`, `TestRuntimeTypedNilDependencyFailsClosed`.

Commands run (affected packages only; no full `./...` race gate, no push/network/deploy):

```text
go build ./...                                                  # ok
go vet ./internal/stamper ./internal/controlplane ./cmd/controlplane   # clean
go test -race -count=1 ./internal/stamper                        # ok (~173s)
go test -race -count=1 ./internal/controlplane ./cmd/controlplane # ok (~251s + 3.5s)
gofmt -l <changed dirs>                                          # clean
git diff --check                                                 # clean
```
