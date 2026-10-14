# Phase 2: Stamper and Issuer Service — Implementation Plan

> **For agentic workers:** implement one task at a time, test first, commit per task. Steps use
> checkbox (`- [ ]`) syntax. Code blocks are design sketches that were NOT compiled; where they
> disagree with Bee or the existing code, the source wins and you report the difference.

**Goal:** the control plane issues valid postage stamps for batches owned by the registry key, with
one writer per batch and no index ever handed out twice. State is durable in SQLite and
recoverable from a Swarm feed.

**Spec:** `docs/superpowers/specs/2026-10-12-stamper-issuer-design.md`. Master plan:
`2026-10-12-node-free-storage-master-plan.md` (Phase 2 there is renumbered by this plan, see the end).

**Architecture:** new package `internal/stamper` holds all logic (reservation, signing, snapshot
codec, restore) and depends only on `database/sql`, Bee's `postage`, `crypto`, `swarm`. The control
plane adds one migration (v18) and an HTTP route; the registry side adds a client that implements
`chunkstore.Stamper`. Bee's `postage.NewStamper` is NOT used: it keeps counters in a msgpack blob
and a `storage.Store`, which we replace. We port its logic and use Bee's `postage` package as the
test oracle.

**Tech stack:** Go 1.26, `modernc.org/sqlite` (already in go.mod), Bee v2.8.2
(`pkg/postage`, `pkg/crypto`, `pkg/storage`, `pkg/swarm`).

---

## Facts verified in Bee v2.8.2 source (do not re-derive; re-check only if a test disagrees)

- Stamp wire form is 113 bytes: batch ID 32, index 8, timestamp 8, signature 65
  (`postage.Stamp.MarshalBinary`).
- Index is 8 bytes: `bucket` as uint32 big-endian, then the within-bucket counter as uint32
  big-endian (`indexToBytes`, `stampissuer.go`).
- `toBucket(bucketDepth, addr) = BigEndian.Uint32(addr[:4]) >> (32 - bucketDepth)`.
- `BucketUpperBound = 1 << (batchDepth - bucketDepth)`. The index handed out is the bucket's count
  BEFORE increment. Immutable batch at the bound returns `ErrBucketFull`; a mutable one wraps to 0
  (we never create mutable batches, and the stamper refuses a batch row with `immutable=0`).
- Stamp item key is `(batchID, idAddr)`. On a hit Bee reuses the index with a NEW timestamp. On a
  miss it calls `increment(addr)`, so the BUCKET comes from `addr` and the KEY from `idAddr`.
- Digest: `postage.ToSignDigest(addr, batchID, index, timestamp)`; signed with
  `crypto.Signer.Sign` (EIP-191 prefix), recovered by `postage.RecoverBatchOwner`. Timestamp is
  `unixTime()` in `stampissuer.go`: `uint64(time.Now().UnixNano())`, 8 bytes big-endian
  (nanoseconds). A reused item must get a strictly later value.
- The existing feed key is secp256k1 and decrypts with `FeedKeyCipher.Decrypt(registryID, owner,
  EncryptedFeedKey)` (`internal/controlplane/keycrypto.go:250`).

## Spec deltas (this plan changes the spec; Task 2.1 edits the spec first)

1. **Request items carry `addr` and an optional `id`.** Spec said `addresses: [hex...]`. The
   Phase 1 `Stamper` takes `(addr, idAddr)` and SOC revisions need distinct slots. `id` omitted
   means `id == addr` (a CAC).
2. **Reservation key is `(batch_id, id_addr)`**, not chunk address. The bucket is derived from
   `addr`. The table stores both.
3. **Snapshot entries are `addr` only** (32 bytes), as in the spec. On replay the dedupe key is
   synthesized: the FIRST row replayed for an `addr` gets `id_addr = addr`, and every LATER row for
   the same `addr` gets a deterministic surrogate
   `id_addr = SHA-256("uss-restore-v1" || batch_id || be64(seq))` (32 bytes). Two revisions of one
   SOC share an `addr` but have distinct `id_addr`, so setting both to `addr` would violate
   `UNIQUE(batch_id, id_addr)`; the surrogate is a function of the batch and the restored row's
   `seq`, so a second restore reproduces it exactly. Consequence, accepted: after a restore, a
   re-stamp of a SOC revision takes a FRESH slot (wasted, never unsafe) because its real identity
   address is not recorded. Only the first-seen revision of an address, and every CAC (`id == addr`),
   still hit.
4. **Paging:** at most 2048 items per request, all-or-nothing per request. The client pages. A
   later page failing leaves earlier pages' slots burned, which the burn rule already accepts.
5. **New component:** a windowed stamping putter (Task 2.6). Bee's splitter calls `Put` once per
   chunk, so a per-chunk stamp round trip would cost seconds per megabyte. The putter buffers a
   window of chunks, stamps them in one call, uploads them concurrently, and never holds a whole
   file in memory.
6. **No separate bootstrap for the management batch's own snapshots.** Its segments are reserved
   from itself like any other write. A snapshot of 8192 entries costs about 65 slots, so the
   trigger converges (65 is far below N).

## Global constraints (every task)

- Every stamp is signed AFTER the reservation transaction commits. Never return a stamp whose
  reservation is not durable.
- Never reuse or return a slot (burn rule). No `DELETE` on `stamp_items` anywhere in production
  code.
- In-memory state is changed ONLY after the transaction commits (overlay pattern, Task 2.2).
- Errors on the wire carry codes only: no keys, no key material, no SQL text, no full batch
  contents.
- Tests must be able to fail. Show each new test failing against the missing/broken behaviour
  before the implementation (the red check). Use Bee's `postage` as the oracle for signatures and
  index encoding, never our own encoder to check itself.
- `go build ./... && go vet ./... && go test ./... -race -count=1` before each commit that touches
  existing packages. gofmt only touched files. No push.
- Existing control-plane tests are the regression gate for 2.1 and 2.4. Do not edit any existing
  migration; add v18 only.

## File structure

- `internal/stamper/schema.go`: `SchemaSQL`, `Batch` and `Item` types.
- `internal/stamper/issuer.go`: per-batch in-memory index, reservation (`Reserve`).
- `internal/stamper/sign.go`: `Signer`, digest, stamp assembly.
- `internal/stamper/service.go`: `Service` (`StampMany`), batch registry, `KeySource`.
- `internal/stamper/snapshot.go`: segment codec, `Snapshotter`, trigger logic.
- `internal/stamper/restore.go`: replay, restore markers, margin.
- `internal/stamper/utilization.go`: `Utilization`, `BatchInfoProvider`.
- `internal/controlplane/stamper_http.go` plus a migration entry in `migrations.go`.
- `internal/stamper/client` (package `stampclient`): registry-side client.
- `internal/chunkstore/window.go`: windowed stamping putter.

---

### Task 2.1: Schema, migration v18, spec edits

**Files:** Create `internal/stamper/schema.go`, `schema_test.go`; modify
`internal/controlplane/migrations.go` (append version 18), the stamper spec.

**Interfaces — produces:**

```go
type Batch struct {
	ID          [32]byte
	RegistryID  int64
	Depth       uint8 // batch depth
	BucketDepth uint8 // 16 for Bee
	Immutable   bool  // must be true
	ExpiresAt   *time.Time
}
```

Tables (SQLite STRICT where the existing schema uses it; follow `migrations.go` style):

```sql
CREATE TABLE stamp_batches (
  batch_id     BLOB PRIMARY KEY CHECK (length(batch_id) = 32),
  registry_id  INTEGER NOT NULL REFERENCES registries(id),
  depth        INTEGER NOT NULL CHECK (depth BETWEEN 17 AND 40),
  bucket_depth INTEGER NOT NULL CHECK (bucket_depth = 16),
  immutable    INTEGER NOT NULL CHECK (immutable = 1),
  expires_at   TEXT,
  snapshot_seq INTEGER NOT NULL DEFAULT 0,
  snapshot_ref BLOB,
  created_at   TEXT NOT NULL
);
CREATE TABLE stamp_items (
  batch_id BLOB NOT NULL REFERENCES stamp_batches(batch_id),
  seq      INTEGER NOT NULL,          -- reservation order, 1-based, dense per batch
  id_addr  BLOB NOT NULL CHECK (length(id_addr) = 32),
  addr     BLOB NOT NULL CHECK (length(addr) = 32),
  bucket   INTEGER NOT NULL,
  idx      INTEGER NOT NULL,
  PRIMARY KEY (batch_id, seq),
  UNIQUE (batch_id, id_addr),
  UNIQUE (batch_id, bucket, idx)      -- the index-never-twice invariant, enforced by the DB
);
```

Triggers: forbid `UPDATE` and `DELETE` on `stamp_items` (`RAISE(ABORT, ...)`), so the burn rule is a
schema invariant, not a convention.

- [ ] **Step 1:** Edit the stamper spec: apply deltas 1 to 6 above (request shape, key, snapshot
  entry note, paging, windowed putter, management batch note). Commit separately:
  `docs(stamper): items carry addr and id; paging; windowed putter`.
- [ ] **Step 2: Failing tests** in `schema_test.go` using the existing migration test helper
  (see `migrations_test.go`): fresh DB reaches v18 with both tables; a DB at v17 upgrades to v18
  with existing data intact; inserting two rows with the same `(batch, bucket, idx)` fails;
  `UPDATE` and `DELETE` on `stamp_items` fail; `bucket_depth <> 16` and `immutable = 0` are
  rejected; `foreign_key_check` is clean.
- [ ] **Step 3:** Implement `schema.go` (`SchemaSQL` as a constant) and migration 18
  (`Apply` runs `SchemaSQL`; follow how versions 6 and 9 do it).
- [ ] **Step 4:** Run the whole `internal/controlplane` suite (regression gate for the
  migration chain). Commit `feat(stamper): schema and migration 18`.

---

### Task 2.2: Reservation core (in-memory index, overlay, transaction)

The delicate task. **Files:** `internal/stamper/issuer.go`, `issuer_test.go`.

**Interfaces:**

```go
type Reservation struct {
	Addr, ID  [32]byte
	Bucket    uint32
	Index     uint32 // within-bucket counter, as handed out
	Reused    bool   // an existing reservation for ID
}

var (
	ErrBucketFull   = errors.New("stamper: bucket full")
	ErrBatchUnknown = errors.New("stamper: batch unknown")
	ErrBatchExpired = errors.New("stamper: batch expired")
)

type Item struct{ Addr, ID [32]byte }

// Reserve commits reservations for items, in order, in ONE transaction.
func (s *Service) Reserve(ctx context.Context, batchID [32]byte, items []Item) ([]Reservation, error)
```

Per-batch state loaded lazily from `stamp_items`: `counts []uint32` (length `1<<bucketDepth`) as
`max(idx)+1` per bucket, and `byID map[[32]byte]struct{bucket, idx uint32}`. A per-batch mutex
serialises `Reserve`. Idle batches are evicted after `IdleEvict` (default 10 min) and reloaded.

**Overlay pattern (the correctness core):**

```go
func (b *batchState) reserve(tx *sql.Tx, batch Batch, items []Item) ([]Reservation, commit func(), err error) {
	pendingCount := map[uint32]uint32{}          // bucket -> delta over b.counts
	pendingID := map[[32]byte]slot{}             // ids reserved earlier in THIS call
	nextSeq := b.lastSeq
	for _, it := range items {
		if sl, ok := b.byID[it.ID]; ok { out = append(out, reused(sl)); continue }
		if sl, ok := pendingID[it.ID]; ok { out = append(out, reused(sl)); continue } // duplicate in one call
		bk := toBucket(batch.BucketDepth, it.Addr)
		cnt := b.counts[bk] + pendingCount[bk]
		if cnt >= 1<<(batch.Depth-batch.BucketDepth) { return nil, nil, ErrBucketFull } // tx rolls back
		INSERT stamp_items (batch, nextSeq+1, id, addr, bk, cnt) // err => return
		pendingCount[bk]++; nextSeq++; pendingID[it.ID] = slot{bk, cnt}
		out = append(out, Reservation{..., Index: cnt})
	}
	commit = func() { /* fold pendingCount, pendingID, nextSeq into b ONLY after tx.Commit succeeds */ }
	return out, commit, nil
}
```

The caller runs `tx.Commit()` and calls `commit()` only on success. A failed commit leaves memory
untouched, so memory never gets ahead of the database. On any SQL error the batch state is dropped
and reloaded on the next call (the safe default).

- [ ] **Step 1: Failing tests** (all `-race`):
  1. sequential reservations in one bucket get indexes 0,1,2,... with no gap;
  2. 64 goroutines × 100 distinct addresses against one batch: the multiset of
     `(bucket, idx)` has no duplicate and equals what the DB holds;
  3. a repeated `ID` returns the SAME `(bucket, idx)` with `Reused=true`, no new row (also within a
     single call, and for a SOC where `ID != Addr`: two revisions with the same `Addr` and
     different `ID` get different indexes in the same bucket);
  4. fill one bucket to its bound with a small-depth batch (depth 17, so 2 slots): the third
     address that hashes there returns `ErrBucketFull`, and a call that mixes valid items with
     one full-bucket item reserves NOTHING (row count unchanged, memory unchanged);
  5. failure injection: wrap the DB so `Commit` errors once; afterwards a retry yields the same
     indexes as if the first call never happened (no skipped slots from memory running ahead);
  6. crash simulation: reserve, drop the `Service` and its in-memory state, build a new `Service`
     on the same DB, reserve the same addresses: identical `(bucket, idx)`, and new addresses
     continue after the highest index, never reusing one;
  7. lazy load: a batch with 5000 pre-inserted rows loads counts and the ID map correctly, and an
     evicted batch reloads equal;
  8. an unknown batch returns `ErrBatchUnknown`; a batch with `ExpiresAt` in the past returns
     `ErrBatchExpired`; a batch with a different `registry_id` is covered in 2.4, not here.
- [ ] **Step 2:** Implement. Use the control plane's existing transaction idiom (look at how
  `Store` runs write transactions and handles BUSY; the stamper takes a `*sql.DB`, so do not
  import `controlplane`). Per-batch mutex is held across the transaction.
- [ ] **Step 3:** `go test ./internal/stamper -race -count=3`. Commit
  `feat(stamper): reservation core with overlay and DB-enforced uniqueness`.

---

### Task 2.3: Signing and the oracle test

**Files:** `internal/stamper/sign.go`, `sign_test.go`, `service.go` (start).

```go
type KeySource interface {
	// SignerFor returns a signer for the registry's feed key. The caller must not retain it.
	SignerFor(ctx context.Context, registryID int64) (crypto.Signer, error)
}

func (s *Service) StampMany(ctx context.Context, registryID int64, batchID [32]byte, items []Item) ([][]byte, error)
```

`StampMany` = ownership check (batch's `registry_id == registryID`, else `ErrForbidden`) →
`SignerFor` → `reserveStamped` (Reserve plus timestamps allocated under the batch mutex) → for each reservation, `ts := now`, `postage.ToSignDigest(addr, batchID, indexBytes,
ts)`, `signer.Sign`, assemble with `postage.NewStamp(...).MarshalBinary()`. A reused reservation
gets a fresh timestamp. Signing failure after commit returns an error and leaves the slots burned
(the client retries and gets the same indexes). The ordering is ownership, signer, `Reserve`, sign:
`SignerFor` runs before `Reserve` so a key-source failure burns no slot, at the cost that an expired
or bucket-full request still fetches a signer. The timestamps are allocated under the per-batch
mutex right after the commit, so a later reuse on the same batch is never older.

- [ ] **Step 1: Failing tests.**
  1. **Oracle:** for 200 random addresses (CAC and SOC cases), every stamp unmarshals with
     `postage.Stamp.UnmarshalBinary`, `postage.RecoverBatchOwner(addr, stamp)` equals the
     registry key's Ethereum address, and `stamp.Valid(addr, owner, depth, bucketDepth, true)`
     is nil.
  2. Index encoding: `postage.BucketIndexFromBytes(stamp.Index())` equals `(bucket, idx)` from the
     reservation, and the bucket equals Bee's own bucket for that address (compute it with
     `postage.NewStampIssuer(...)` on a scratch issuer and `Stamper.Stamp`: the same address set
     must land in the same buckets with the same within-bucket order as ours when fed in the same
     order. This is the strongest cross-check of the port).
  3. A reused item keeps the index and gets a strictly later timestamp.
  4. Wrong registry: `ErrForbidden`, nothing reserved.
  5. Signature failure injected after commit: the next call returns the same index.
  6. 113 bytes exactly.
- [ ] **Step 2:** Implement. `KeySource` fake in tests uses `crypto.GenerateSecp256k1Key`.
- [ ] **Step 3:** Commit `feat(stamper): signing with Bee digest; oracle tests`.

---

### Task 2.4: Internal HTTP endpoint

**Files:** `internal/controlplane/stamper_http.go`, `stamper_http_test.go`; modify
`internal_http.go` (route), `cmd/controlplane` wiring; `publish` package constant for the path.

`POST /internal/v1/stamps`, JSON:

```json
{"registry_id": 7, "batch_id": "<64 hex>", "items": [{"addr": "<64 hex>", "id": "<64 hex, optional>"}]}
```
Response `200`: `{"stamps": ["<base64 113 bytes>", ...]}` in order. Errors, always
`{"error": "<code>"}` with these statuses: `bad_request` 400, unauthorized 401 (generic),
`forbidden` 403 (batch belongs to another registry), `batch_unknown` 404, `batch_expired` 410,
`too_many_items` 413 (more than 2048 items), `bucket_full` 409, `unavailable` 503.

Reuse `InternalFeedServer.checkCredential`, the strict bounded JSON decoder, and its logging
conventions. Body limit 512 KiB (2048 items with explicit ids × about 148 bytes of JSON is about 296 KiB; the first draft said 256 KiB and was wrong). Reject
unknown fields, non-hex, wrong lengths, duplicate JSON keys if the existing decoder does.

**Honest limit, to put in the code comment and the report:** the internal credential is one
shared secret for the whole data plane, so `registry_id` in the body is a claim, not an identity.
The ownership check prevents bugs and cross-registry mistakes; it does not stop a compromised
registry process, which already holds the secret. Per-registry credentials are out of scope.

- [ ] **Step 1: Failing tests** (httptest with a real `Service` over a temp SQLite): happy path;
  every error status above; wrong credential and missing credential give the SAME generic 401;
  `id` omitted means `id == addr`; 2048 items OK, 2049 gives 413; oversized body gives 413 without
  decoding; a SOC pair gets distinct indexes; a partial `bucket_full` reserves nothing (query
  `stamp_items` count); the existing routes still behave (feed-updates, operation-bindings,
  resolve) by running the existing internal HTTP test file unchanged.
- [ ] **Step 2:** Implement and wire `KeySource` from the existing store plus `FeedKeyCipher`
  (`Store.FindRegistryByID`, `store.go:527`, then `FeedKeyCipher.Decrypt`; decrypt per request, no
  caching of keys).
- [ ] **Step 3:** Full `internal/controlplane` suite. Commit
  `feat(controlplane): POST /internal/v1/stamps`.

---

### Task 2.5: Registry-side client (`stampclient`)

**Files:** `internal/stamper/client/client.go`, `client_test.go`.

```go
type Client struct{ /* base URL, secret, registryID, batchID, http.Client, page size 2048 */ }

// StampMany pages into requests of at most 2048 items, in order, sequentially.
func (c *Client) StampMany(ctx context.Context, items []Item) ([]swarm.Stamp, error)

// Stamp satisfies chunkstore.Stamper for one chunk (feed updates, small documents).
func (c *Client) Stamp(ctx context.Context, addr, idAddr swarm.Address) (swarm.Stamp, error)
```

Errors map to `ErrBucketFull` (permanent, wraps `chunkstore.ErrPermanent`), `ErrBatchExpired`,
`ErrBatchUnknown`, `ErrForbidden`, and an unavailable class for 5xx and network errors (retryable
with the same bounded backoff idea as the gateway: 3 attempts, only for unavailable). A retry of
the same items is safe because reserved items are reused. No redirects. Never log the secret or the
response stamps.

- [ ] **Step 1: Failing tests** against an `httptest` server wrapping the real handler from 2.4:
  500 items in one call; 5000 items pages into 3 requests (assert 3 requests) and returns stamps in
  order; a 409 on page 2 returns the error and exposes how many items were stamped before it;
  retry after a dropped response reuses indexes; context cancel; secret absent from error strings
  and logs; response with the wrong stamp count or wrong length is rejected; a stamp whose batch ID
  differs from the configured batch is rejected.
- [ ] **Step 2:** Implement. Commit `feat(stamper): registry-side client`.

---

### Task 2.6: Windowed stamping putter

**MEASURED in Task 2.6a** (see the stamper spec, "Measured limits"): cold load is the only multi-second
case; pre-warm at start (Task 2.9), window 512, no gate or admission change. The requirements
below are satisfied by that measurement and decision.

**HARD REQUIREMENTS carried from the 2.2 to 2.4 reviews (kept for the record):**
- Before any registry push path calls the stamper, MEASURE on a depth-20 batch: cold load of a
  well-used batch, a full 2048-item `StampMany`, and a feed-update commit waiting behind it. The
  shared `WriteGate` is not context-aware and is held through the cold scan, up to 2048 inserts and
  2048 timestamp allocations; the internal server's `ReadTimeout`/`WriteTimeout` are 15 s. Decide
  between a context-aware gate and admission limits (smaller pages, one in-flight stamp request per
  batch) from the numbers, and record them in the spec.
- Exactly one `stamper.Service` per database (separate mutexes and clocks break timestamp order).
- Request deadlines are soft; a started reservation body is not cancellable.

**Files:** `internal/chunkstore/window.go`, `window_test.go`.

```go
type BatchStamper interface {
	StampMany(ctx context.Context, items []Item) ([]swarm.Stamp, error)
}

// NewWindowedPutter buffers up to window chunks (default 512), stamps them with one StampMany
// call and uploads them to next with at most concurrency workers (default 8).
func NewWindowedPutter(next storage.Putter, s BatchStamper, window, concurrency int) *WindowedPutter
func (w *WindowedPutter) Put(ctx context.Context, ch swarm.Chunk) error // flushes when the window fills
func (w *WindowedPutter) Flush(ctx context.Context) error             // MUST be called after Split
```

Rules: `Put` copies the chunk (same aliasing rule as `NewStampingPutter`); a flush failure is
returned from the `Put` that triggered it and from every later call (sticky error); uploads that
fail still keep their slot burned; duplicates inside a window are stamped once; `Flush` with
nothing buffered is a no-op; after an error the putter refuses new chunks. Memory is bounded by
`window × 4 KiB`. `chunkstore.Item` is added here with the same shape as `stamper.Item`, so
`chunkstore` does not import `stamper` (adapter lives in `stampclient`).

- [ ] **Step 1: Failing tests:** 10,000-chunk `Split` through the putter into `Memory` yields
  byte-exact `Join`; stamp calls equal `ceil(n/512)`, never one per chunk; peak buffered chunks is
  at most the window (instrument the fake); one failing upload makes `Put`/`Flush` return an error
  naming the chunk address and no later chunk is uploaded after the error is observed; a stamp
  count mismatch is an error, not a panic; `-race` with `concurrency = 8`; cancel during a flush
  returns promptly; forgetting `Flush` is detectable (document and test that the last partial
  window is NOT stored until `Flush`).
- [ ] **Step 2:** Implement; commit `feat(chunkstore): windowed stamping putter`.

---

### Task 2.7: Snapshot writer

**Files:** `internal/stamper/snapshot.go`, `snapshot_test.go`.

Segment binary layout (all integers big-endian; a segment is stored as a file via the same
`Split`, so it may span many chunks):

| offset | size | field |
|---|---|---|
| 0 | 4 | magic `"USS1"` |
| 4 | 1 | version `1` |
| 5 | 1 | flags: bit0 root (carries batch params), bit1 restore marker |
| 6 | 2 | reserved, zero |
| 8 | 32 | previous segment reference (zero for the first or a compacted one) |
| 40 | 8 | first `seq` in this segment |
| 48 | 4 | entry count |
| 52 | 2 | `advance` (restore marker only, else 0) |
| 54 | 32 | batch ID |
| 86 | 1 | depth, 1 bucket depth, 1 immutable (only when root flag set; else absent) |
| then | 32×count | entries: `addr` in reservation order |

A decoder rejects: wrong magic or version, nonzero reserved, count that does not match the length,
an `advance` without the restore flag, a root header whose batch ID differs from the one asked for.

```go
type SegmentSink interface { // Phase 3 implements this over Split + the feed updater
	PutSegment(ctx context.Context, batchID [32]byte, data []byte) (swarm.Address, error)
	PublishHead(ctx context.Context, batchID [32]byte, ref swarm.Address) error
	ReadHead(ctx context.Context, batchID [32]byte) (swarm.Address, bool, error)
	ReadSegment(ctx context.Context, ref swarm.Address) ([]byte, error)
}
```

Phase 2 ships `MemorySink` for tests. The snapshotter runs in the background: when
`SNAPSHOT_EVERY_N` (default 8192) reservations or `SNAPSHOT_INTERVAL` (default 10 min) have passed
since `snapshot_seq`, it reads `stamp_items` with `seq > snapshot_seq`, writes one segment, then
publishes the head, then advances `snapshot_seq` and `snapshot_ref` in a transaction. It never
holds the batch lock while writing to the sink. Compaction: after `SNAPSHOT_COMPACT_AFTER` (default
32) segments, write one full segment with no predecessor.

- [ ] **Step 1: Failing tests:** codec round trip and every rejection above (hand-built bad
  inputs); a segment of 8192 entries encodes to 8192×32+86 bytes; the snapshotter writes after N
  reservations and not before; the sink failing leaves `snapshot_seq` unchanged and the next run
  re-reads the same entries (no loss, no duplicates); chain of segments ends at the first with a
  zero previous reference; compaction produces a single segment equal to the concatenated
  entries of the chain; the snapshotter never blocks `Reserve` (reserve while a slow sink is
  mid-write, assert reserve latency is unaffected).
- [ ] **Step 2:** Implement; commit `feat(stamper): snapshot segments and writer`.

---

### Task 2.7 split (decided while briefing 2.7c)

2.7a (codec, walker, sink) and 2.7b (append-only snapshotter) are merged. The rest of 2.7 is:

- **2.7c1: compaction.** `PlanCompaction` (pure) merges runs of adjacent entry segments up to a
  larger cap and KEEPS every restore marker at its position; a compacted chain must replay to the
  identical rows AND counters (a naive "one full segment" would drop the markers' advances and
  hand out used slots after the next restore). `Snapshotter.CompactBatch` writes the new chain,
  publishes its head, then CAS-updates `snapshot_ref` only (`snapshot_seq` unchanged). Either chain
  replays identically, so a crash between publish and update is harmless.
- **2.7c2: the loop and the tail bound.** `Snapshotter.Run`, count-based trigger, and a HARD tail
  bound (`Options.MaxTail`): Reserve refuses with `ErrSnapshotBehind` when the unsnapshotted tail
  already exceeds it, so the restore margin's guarantee holds. Committed tail <= MaxTail (the check is on the resulting tail; a request over the remaining allowance is refused whole); it replaces "worst case MaxTail + the
  largest single Reserve call. `MarginForTail(n)` computes the margin from the balls-in-bins table.

### Task 2.8a: Persistent bucket floors (added after reading 2.8 against the schema)

The restore margin ("advance every bucket by RESTORE_MARGIN") cannot be stored as rows: every
`stamp_items` row needs a real `addr`, the addr decides the bucket, and a synthetic row would be
replayed into the wrong bucket by the next snapshot. So the margin is stored separately and
`deriveState` honours it, otherwise a restart after a restore would forget it and re-issue a
slot inside the margin.

- Migration 19 (new; 18 stays as is): `stamp_floors(batch_id BLOB REFERENCES stamp_batches,
  epoch INTEGER, floors BLOB, PRIMARY KEY(batch_id, epoch))`. `floors` is `1<<bucket_depth`
  little-endian uint32 values (256 KiB at depth 16). Append-only (BEFORE UPDATE/DELETE/REPLACE
  triggers, like `stamp_items`); `epoch` strictly increasing per batch; blob length checked.
- `deriveState`: `counts[b] = max(max(idx)+1 over rows, max over epochs of floors[b])`. A floor
  never lowers a counter. A floor value above the bucket's `1<<(depth-bucket_depth)` capacity is
  accepted (the bucket is simply full, `ErrBucketFull`); it is never an error.
- The `ensureLoaded` stale probe also compares the max floor epoch, so a floor written behind the
  service's back is noticed.

### Task 2.8b: Restore with margin

**Correction (measured, replaces the "0 violations at N=8192, margin 3" claim below).** Lost-tail
chunks land in 65536 buckets like balls in bins. A restore is unsafe if any bucket received MORE
than `margin` lost-tail chunks (its counter then sits below an index already issued, so the slot
is handed out again). P(at least one such bucket), Poisson model, from a direct calculation:

| tail N | margin 2 | margin 3 | margin 4 | margin 5 |
|---|---|---|---|---|
| 256 | 6.5e-4 | 6.3e-7 | 4.9e-10 | ~0 |
| 512 | 5.2e-3 | 1.0e-5 | 1.6e-8 | 2e-11 |
| 2048 | 0.28 | 2.5e-3 | 1.6e-5 | 8e-8 |
| 8192 | 1.0 | **0.45** | 1.5e-2 | 3.1e-4 |

So margin 3 is safe ONLY if the unsnapshotted tail is bounded at about 512 reservations (task 2.7c
must trigger a snapshot by reservation count, not only by time, with a hard bound). A larger tail
needs a larger margin (N=2048 needs 5 for ~1e-7). The margin is a parameter, the tail bound is a
requirement on 2.7c, and the restore must log the margin used. The simulation in 2.8b1 pins this.

**Split.** 2.8b1 = pure replay (`ReplayChain`), no database, no sink. 2.8b2 = `RestoreBatch`
(validation, sink, one transaction: rows + floor epoch + snapshot_seq/ref, publish the marker
BEFORE the transaction commits so a crash leaves an empty batch that restores again with more
margin, never a stamping batch without a marker).



**Files:** `internal/stamper/restore.go`, `restore_test.go`.

Replay rule (from the spec): read the head, follow `previous` back to the start, then replay
OLDEST FIRST. For each entry: bucket = `toBucket(bucketDepth, addr)`, index = current count of
that bucket, count++. A segment with the restore flag applies `count += advance` to EVERY bucket
BEFORE its entries. After the chain is replayed, write a new restore-marker segment with
`advance = RESTORE_MARGIN` (default 3), publish it, and only then accept stampings (so a second
restore replays identically). Refuse to continue when the root header's depth, bucket depth or
immutable flag disagrees with `stamp_batches`. If the bound is exceeded by the margin the bucket is
simply full (`ErrBucketFull`), never overwritten.

Rebuilt rows are inserted into `stamp_items` with synthetic `seq` and a synthesized `id_addr`
(Delta 3): the first restored row for a given `addr` gets `id_addr = addr`; each later row for the
same `addr` gets the deterministic surrogate
`SHA-256("uss-restore-v1" || batch_id || be64(seq))` (32 bytes), so two revisions of one SOC restore
without colliding on `UNIQUE(batch_id, id_addr)`. The restore path is a separate entry point,
`RestoreBatch`, only callable on an empty `stamp_items` set for that batch.

- [ ] **Step 1: Failing tests:**
  1. **Randomized replay oracle:** generate a random sequence of reservations with a model that
     counts per bucket; snapshot at random points; wipe the DB; restore; for 200 random runs every
     bucket counter after restore is `>= ` its pre-wipe value (never lower) and equals
     `pre-wipe + 0` for entries covered by snapshots when `advance = 0`;
  2. unsnapshotted tail: with 3 margin and a tail of at most N reservations drawn like a hash
     spread, no restored counter is lower than the lost one (run 1,000 trials; report the observed
     violation rate honestly, which must be 0 for N=8192, margin=3, and print the rate for margin
     = 1 and 2 to show why 3);
  3. a second restore from the chain that includes the marker reproduces the first restore's
     indexes exactly;
  4. mismatch of depth/bucket depth/immutable refuses;
  5. restoring onto a non-empty batch refuses; a missing segment in the chain fails closed with the
     missing reference in the error and no partial rows left;
  6. after restore a CAC re-stamp hits and a SOC re-stamp takes a fresh slot (documents Delta 3);
  7. **two revisions of one SOC address** (same `addr`, distinct real `id_addr`) in the snapshot
     replay without error and both slots exist afterwards: the first replayed row for that `addr`
     carries `id_addr = addr`, the later one carries the SHA-256 surrogate, and a second restore
     reproduces both `id_addr` values exactly (documents Delta 3).
- [ ] **Step 2:** Implement; commit `feat(stamper): restore from snapshot chain with margin`.

---

### Task 2.9: Utilization and expiry reads

**Files:** `internal/stamper/utilization.go`, `utilization_test.go`.

**Also in this task (from the 2.6a measurements):** pre-warm the issuer state for every batch
that is not expired, at control-plane start, before the listeners accept traffic (a new
`Service.Prewarm(ctx)`; the cold load costs about 5 ms per 1000 rows and holds the shared write
gate, so it must never happen inside a request). Idle eviction must not drop a batch that stamped
within the last 24 hours (raise `IdleEvict` for batches, or exempt recently used ones), otherwise
the stall returns after a quiet period. Test: after `Prewarm`, the first `Reserve` on a large
batch runs without a state load (assert via the loaded flag or a load counter) and a gated write
issued during it is not stalled by a load.

```go
type BatchInfo struct{ RemainingBalance, PricePerBlock *big.Int; BlockTime time.Duration }
type BatchInfoProvider interface { Info(ctx context.Context, batchID [32]byte) (BatchInfo, error) }

type Usage struct {
	Reserved          int    // rows in stamp_items
	MaxBucketCount    uint32
	BucketUpperBound  uint32
	Utilization       float64 // MaxBucketCount / BucketUpperBound, Bee's conservative measure
}
func (s *Service) Usage(ctx context.Context, batchID [32]byte) (Usage, error)
func (s *Service) TimeToExpiry(ctx context.Context, batchID [32]byte, p BatchInfoProvider) (time.Duration, error)
```

The chain-reading provider belongs to Phase 4; here only the interface, a fake, and the arithmetic
(`remaining / price * blockTime`, with explicit zero-price and overflow guards). Writing
`expires_at` back from the provider is a Phase 4 concern; stamping already honours the column.

- [ ] **Step 1: Failing tests:** usage matches Bee's `StampIssuer.Utilization` for the same
  reservation sequence (oracle); zero reservations give 0; a full bucket gives 1.0; expiry math with
  table-driven values including zero price (returns an error, not a panic) and huge balances.
- [ ] **Step 2:** Implement; commit `feat(stamper): utilization and expiry reads`.

---

## Phase 2 exit criteria

- `go test ./... -race -count=1` passes, including the untouched control-plane suite.
- The oracle tests (2.3, 2.9) pass against Bee's own `postage` package.
- The crash test (2.2 #6) and the randomized restore test (2.8) pass.
- Nothing outside `internal/stamper`, `internal/chunkstore/window.go`, the control plane route,
  and the migration changed. The registry binary does not yet call the client (wiring is
  Phase 3).
- No real-network step in this phase. The first one needs a batch owned by the registry key.

## Risks and open points

- **No batch exists that this stamper can sign for.** The testnet batch `5eaab8ef…` was bought
  from the Bee node's wallet, so its owner is the node's key, not the registry feed key. Bee's
  `POST /stamps` has no owner parameter. The first real batch therefore needs a `createBatch`
  call from the registry key's own transaction (Phase 4.4). Proposal for the user: pull a minimal
  buy command forward as `cmd/buybatch` (reads the key file, calls the contract with owner = the
  registry key, depth and amount as flags, immutable) so the Task 1.6 integration run can happen
  before Phase 4. Spends sBZZ, so it needs explicit approval and a top-up.
- The shared internal credential makes `registry_id` a claim (see 2.4). Documented, not fixed.
- Restore is probabilistic by design (spec open point 1). 2.8 measures it instead of asserting it.
- Per-batch memory: up to 2^20 entries at depth 20 (about 32 MB of addresses plus the map).
  Bigger batches need a different structure. The lazy load and eviction in 2.2 bound the total.
- `modernc.org/sqlite` write lock contention with the rest of the control plane: 2.2 test 2 runs
  alongside unrelated writes in the same DB to catch starvation, not only correctness.
- The stamp timestamp is nanoseconds (verified in source). 2.3's oracle checks it end to end.

## Renumbering against the master plan

| master plan | this plan |
|---|---|
| 2.1 schema | 2.1 |
| 2.2 reservation | 2.2 |
| 2.3 signing | 2.3 |
| 2.4 endpoint | 2.4 |
| 2.5 registry client | 2.5 client and 2.6 windowed putter |
| 2.6 snapshot writer | 2.7 |
| 2.7 restore | 2.8 |
| 2.8 utilization | 2.9 |


---

### Task 2.10: Timestamp high-water mark (added after the 2.3 review)

Bee keeps the stamp with the higher timestamp per slot and rejects a replacement whose timestamp is
not later. The issuer's `lastTS` is in memory, so a clock that steps backwards across a restart can
yield stamps older than ones already issued for the same slot. Reservation rows do not store
timestamps. Fix: persist a per-batch high-water mark (schema migration, updated in the same
transaction as the allocation, or seeded from a stored column), and start `lastTS` from it. Own
task, own review; needs a migration and the same trigger discipline as Task 2.1.


---

## Phase 2 status: complete

All tasks are merged to `main` (2.1 through 2.10, with 2.6, 2.7, 2.8 and 2.9 split as described
above). The gates for the last merge: `go test ./internal/stamper -race -count=3` (about 550 s) and
`go test ./... -race -count=1` (18 packages ok). Nothing here has touched a real network. The
registry binary does not call the stamper; wiring is Phase 3.

### What changed against this plan while it ran

- **Margin policy.** A restore margin is safe when no bucket lost more than `margin` chunks since the
  last snapshot. `MarginForRisk(tail, risk)` computes the smallest margin whose failure probability
  is below `risk`; `MarginForTail(tail)` uses `DefaultMarginRisk = 1e-7`. Table at that policy:
  256 -> 4, 512 -> 4, 2048 -> 5, 8192 -> 7. The old "3 is safe at 512" held only at 1e-5.
  `DefaultRestoreMargin` is still 3, so wiring must pass `MarginForTail(MaxTail)`.
- **Tail bound.** `Options.MaxTail` (off by default) refuses new rows with `ErrSnapshotBehind` once
  the unsnapshotted tail reaches it; pure reuse is never refused. The committed tail never exceeds
  `MaxTail`, so `MaxTail` must be at least `MaxItemsPerRequest`. `NewSnapshotter` clamps the count
  trigger to half of `MaxTail`.
- **Restore order.** marker `Put`, one transaction (rows, floor epoch of `Counts + margin`, cursor),
  then `PublishHead`. A failed restore leaves no trace. A publish failure after the commit returns
  `ErrRestoreHeadStale`, and the next snapshot heals the head even with nothing pending.
- **Reserve guard.** `Reserve` refuses an empty batch (no rows, no floors) whose sink has a head with
  `ErrRestoreRequired`.
- **Compaction.** Restore markers are kept at their positions; old and new chains must replay
  identically before anything is written; commit `snapshot_ref` by compare-and-swap, then publish.
- **Usage.** One read transaction; ratio clamped to 1 (a floor can exceed capacity, Bee's issuer
  cannot); expiry multiplies before dividing, in nanoseconds; an expired batch is 0, not an error.
- **Clock.** `stamp_clock` (migration 20) holds a strictly increasing high-water mark, raised before
  any stamp is returned.
- **byID measurement (2.9).** A 64-bit-keyed map with a 64-bit address tag uses about 45 to 56 bytes
  per row against about 134 to 168 for the exact map (336 MB against 112 MB at 2.5M rows), with no
  slower lookups and no collisions in 2.5M random IDs. Not adopted: the keys are content hashes, so a
  64-bit key can be collided on purpose (about 2^32 hashes), and an exact answer would need a
  database check on every hit. Revisit only if resident memory becomes a constraint.

### Wiring preconditions (Phase 3 must do these; nothing in-package enforces them)

1. Call `Prewarm` before the listeners accept traffic. Nothing in production calls it yet.
2. Build a `Snapshotter` (it adopts its sink as the head reader) or set `Options.Heads`. A `Service`
   built without either has an unguarded `Reserve`, and `cmd/controlplane` builds it without
   `Heads` today.
3. Enable `MaxTail`, size the restore margin with `MarginForTail(MaxTail)`, and pass that margin to
   `RestoreBatch` (its default of 3 fits only a tail of about 256 or fewer at the 1e-7 policy).
4. After `RestoreBatch` returns, with or without `ErrRestoreHeadStale`, run `SnapshotBatch` right
   away and refuse traffic for that batch until it succeeds.
5. Supply `Snapshotter.Run`'s `OnError` callback and surface it (log and a metric). Without it the
   loop fails silently.
6. `Run` reads the sink head once per idle batch until it has verified the head matches; a batch
   known to be in sync costs nothing after that.
7. Run exactly one `stamper.Service` per database and one snapshot writer per batch. The heal path,
   `repairHead` and the timestamp mark are single-writer by design.
8. A database restored from an older backup is covered only for `snapshot_seq` 0 and empty
   batches. A restored older timestamp mark can issue a stamp older than one Bee already holds
   until the clock passes the newest timestamp ever issued.
9. `Usage` runs one read transaction. In SQLite's default rollback-journal mode a long read can
   delay a writer's commit; production does not enable WAL today. Decide whether to enable it.
10. The registry-side putter must always pass a deadline (worst case about 90 s per page with none).
    Map `KeySource` and signer errors to status codes without forwarding their text.
11. Deploy migrations 19 and 20 with the new build. About 13 direct ungated writers rely on
    SQLite's `busy_timeout`, and four hold deferred write transactions.
12. Rerun the 2.6a measurement on pop-os before the first real push path ships.

### Known limits accepted

- No two-`Service` restore race test; `snapshot_ref` null-iff-seq-0 is application-enforced only.
- Every restore adds a 256 KiB floor epoch that cold reloads read.
- The crash tests model a known pre-commit rollback, not an ambiguous commit (except restore's).
- `TestHeadReaderAdoptionIsRaceFree` and `TestUsageSnapshotIsCoherentUnderWrites` are regression
  guards, not shown red (timing-dependent races).
- `Usage` walks every index entry of the batch (hundreds of milliseconds to seconds at 2.5M rows);
  cached counters would fix it. Unmeasured.
- Each stamped request now costs a second write transaction for the clock mark. A durable lease
  (persist a ceiling about 1 s ahead, write only when crossing it) would remove most of that; not
  built.
- Several timing-sensitive tests in `chunkstore` and `stamper/client` fail on a heavily loaded
  machine (load average above 40) and pass when run alone.
- `writeGateTestOverride` is a package global compiled into production, and the stamps route exists
  only when a Bee URL is configured.
