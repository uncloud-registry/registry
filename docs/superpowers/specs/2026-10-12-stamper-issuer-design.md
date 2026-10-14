# Subsystem 2: Stamper and issuer service

Status: draft for review. Depends on subsystem 1 (`Stamper` seam in the stamping putter).

## Goal

Issue valid postage stamps for batches bought by users and owned by the registry key, from the
control plane, with one writer per batch and no index ever handed out twice. Issuer state is
durable locally and recoverable from Swarm.

## Non-goals

- Buying or topping up batches, funding detection, chain config (subsystem 4).
- Splitting, manifests, feeds (subsystem 3). This subsystem only stamps addresses it is given.

## What Bee does today (`~/dev/bee/pkg/postage`, v2.8.3-rc1)

- `StampIssuer` holds `Buckets []uint32` with `1<<BucketDepth` entries (BucketDepth is 16, so
  65,536 counters, 256 KB), plus batch ID, depth, amount, block number, `ImmutableFlag`,
  `MaxBucketCount`. `increment(addr)` picks `toBucket(addr)`, hands out the current count as the
  index and bumps it. Slots per bucket are `2^(depth-16)` (a depth 20 batch has 16).
- When a bucket is full: immutable batches return `ErrBucketFull`; mutable batches wrap to 0 and
  overwrite older chunks.
- `Stamper.Stamp(addr, idAddr)` looks up a `StampItem` keyed by `(batchID, idAddr)`; the signature and bucket come from `addr`.
  For a SOC, `idAddr = storage.IdentityAddress(ch)` differs per revision, so each revision gets its own slot.
  The HTTP-facing `Stamper` in `internal/chunkstore` has the signature `Stamp(ctx, addr, idAddr)`. A hit
  reuses the stored index with a fresh timestamp; a miss calls `increment` and stores the item.
  It then signs `ToSignDigest(addr, batchID, index, timestamp)` with the owner key.
- The item store is Bee's local `storage.Store`. We replace it, and keep the logic.

## Decisions (agreed)

1. The stamper runs in the control plane. The registry key never leaves it.
2. Working record: a local SQLite transaction. Reservation is committed before a stamp is
   returned.
3. Snapshots are published to a Swarm feed in the background; restore advances counters by a
   safety margin.
4. Batches are bought **immutable** (subsystem 4 sets the flag). A full bucket then fails loudly
   with `ErrBucketFull` instead of silently overwriting older chunks. This is a new constraint
   on batch purchase, not a Bee default for our case.

## Data model (SQLite, control plane)

- `stamp_batches(batch_id BLOB PK CHECK(length=32), registry_id INTEGER NOT NULL REFERENCES
  registries(id), depth INTEGER CHECK(17..40), bucket_depth INTEGER CHECK(=16), immutable INTEGER
  CHECK(=1), expires_at TEXT, snapshot_seq INTEGER NOT NULL DEFAULT 0, snapshot_ref BLOB,
  created_at TEXT NOT NULL)`: batch parameters, not counters. `snapshot_seq`/`snapshot_ref` are the
  only updatable columns.
- `stamp_items(batch_id BLOB REFERENCES stamp_batches(batch_id), seq INTEGER NOT NULL, id_addr BLOB
  CHECK(length=32), addr BLOB CHECK(length=32), bucket INTEGER NOT NULL, idx INTEGER NOT NULL,
  PK(batch_id, seq), UNIQUE(batch_id, id_addr), UNIQUE(batch_id, bucket, idx))`: the reservation
  log. The reservation key is `(batch_id, id_addr)`; `addr` is stored only to derive the bucket.
  `UNIQUE(batch_id, bucket, idx)` is the index-never-twice invariant, enforced by the DB. Triggers
  abort every `UPDATE` and `DELETE` on this table, so the burn rule is a schema invariant.
- No counters table. Bucket counters are `max(idx)+1` per bucket, built in memory when a batch is
  first used (lazy load, evict after idle). The `id_addr -> (bucket, idx)` map is built the same way.

## Internal API (control plane, registry-authenticated)

`POST /internal/v1/stamps` with `{registry_id, batch_id, items: [{addr: hex, id: hex?}]}` returns
`{stamps: [base64 113-byte stamp...]}` in the same order.

- Each request item carries `addr` and an optional `id`; `id` omitted means `id == addr` (a CAC).
  A SOC revision has `id != addr`, so each revision reserves its own slot. The reservation key is
  `(batch_id, id)`; the bucket is derived from `addr`.
- One SQL transaction per call: for each item, return the stored item if its `(batch_id, id)`
  exists (new timestamp, same index), else take the next slot in the bucket derived from `addr`,
  insert the item and bump the counter. Commit, then sign, then respond. Signing needs no state, so
  it happens after commit.
- At most 2048 items per request, all-or-nothing per request; the client pages. A later page
  failing leaves earlier pages' slots burned, which the burn rule already accepts.
- Per-batch lock so only one transaction mutates a batch at a time. This is the single-writer
  rule; the control plane runs as a single instance per database.
- Errors: `bucket_full` (batch has no free slot in that bucket), `batch_expired`,
  `batch_unknown`, `too_many_items`. A `bucket_full` on any item fails the whole call and rolls
  back, so a partial reservation is never left behind.
- Authentication reuses the registry-to-controlplane credential used for feed signing today.
  The registry may only ask for batches owned by its own registry ID.
- A windowed stamping putter sits in front of this API (`internal/chunkstore`): Bee's splitter
  calls `Put` once per chunk, so a per-chunk stamp round trip would cost seconds per megabyte.
  The putter buffers a window of chunks, stamps them in one call, uploads them concurrently, and
  never holds a whole file in memory.

## Burn on failure

If the gateway rejects a chunk after a stamp was issued, the slot stays used. Slots are never
returned to the pool: returning one could pair the same index with a different chunk address, and
the network would then keep one of the two. The cost is a wasted slot, which the Storage tab
reflects as higher utilization.

## Snapshots and recovery

A snapshot is only the ordered list of `addr` values the issuer has reserved, 32 bytes each, in
reservation order. No counters, no manifest, and no `id` values. Both counters and indexes are
derived from it.

- **Entries are `addr` only.** The `(batch_id, id_addr)` dedupe key is not in the snapshot, so
  replay must synthesize it without ever recording a SOC's real identity address. Two revisions of
  one SOC share an `addr` but have distinct `id_addr`; setting the key to `addr` for both would
  violate `UNIQUE(batch_id, id_addr)`. Decision: on restore, the FIRST row replayed for a given
  `addr` gets `id_addr = addr` (so CAC re-stamps still hit); every LATER row for the same `addr`
  gets a deterministic surrogate `id_addr = SHA-256("uss-restore-v1" || batch_id || be64(seq))`
  (32 bytes). The surrogate depends only on the batch and the restored row's `seq`, so a second
  restore reproduces it exactly. Accepted consequence, stated plainly: after a restore, a re-stamp
  of a SOC revision takes a FRESH slot (wasted, never unsafe), because its real identity address is
  not recorded; only the first-seen revision of an address, and every CAC (where `id == addr`),
  still hits.

- **Why the list is enough.** A chunk's bucket is a function of its address (`toBucket`), and
  slots in a bucket are handed out in order. So replaying the list in order, the counter of a
  bucket is the number of addresses seen for it, and an address's index is the number of earlier
  addresses in the same bucket. Burned slots stay in the list, because a reservation is recorded
  before the upload, so replay matches what was issued.
- **Restore markers.** The rule above breaks after a restore, because the margin skips slots that
  no address occupies. So a segment header may carry `advance: M`, written as the first thing
  after a restore. Replay applies "add M to every bucket counter" at that point, then continues.
  Replay stays deterministic, and a second restore reproduces the first one's indexes.
- **Root segment header.** The first segment carries the batch parameters (`depth`,
  `bucket_depth`, `immutable`, batch ID). They cannot be derived from the list. Restore checks them
  against the chain's batch record and refuses to continue on a mismatch.
- **In memory.** On load, build `map[id_addr] -> index` and the bucket counters from the list.
  Lookups for re-stamping a known chunk hit the map. A depth-20 batch holds at most 2^20 chunks, so
  at most about 32 MB of addresses and a map in the same order of size per batch.
- **Feed and segments.** A feed update payload is one chunk (at most 4096 bytes), so the feed
  cannot hold the list itself. Topic `registry::{batch}::snapshot` (hashed to the 32-byte feed
  topic) carries a reference. Each update points to a segment: the addresses reserved since the
  previous snapshot, plus the previous segment's reference. Writes are append-only and small, and
  only a new segment is stamped each time.
- **Restore.** Read the latest feed update, follow the segment chain back to the start, replay in
  order, then advance every bucket counter by `RESTORE_MARGIN` to cover reservations made after the
  last snapshot. The chain is read newest to oldest and replayed oldest to newest.
  The margin is persisted as an append-only per-batch floor (`stamp_floors`, one epoch per restore:
  the replayed counters plus the margin, saturating). A floor only ever raises a counter, and the
  derived counter is the elementwise maximum of the row counts and every floor epoch, so a margin
  survives a restart. Order: put the marker segment, then one transaction (rows in 500-row
  statements, the floor epoch, the snapshot cursor), then publish the head. A failed restore leaves
  no trace. A publish failure after the commit returns `ErrRestoreHeadStale`; the next snapshot
  heals the head even with nothing pending. A batch with no rows and no floors whose sink has a head
  is refused for reservation (`ErrRestoreRequired`) until it is restored. An empty chain is refused.
- **Compaction.** When the chain gets long, merge runs of adjacent entry segments into larger ones.
  Restore markers are never merged away: a marker shifts every bucket counter, so replaying merged
  entries without it would give counters lower than the live ones. Markers stay at their position
  with their `advance` unchanged. Before anything is written, the old and the new chain are replayed
  and must give identical rows, counters and last sequence. Order: put the new segments, commit the
  new `snapshot_ref` by compare-and-swap, then publish the head. A lost swap publishes nothing; a
  crash after the commit leaves the head on the old (still valid) chain and the next snapshot heals
  it. Trigger by segment count; an over-long chain (more than 2^23 entries) is refused untouched.
- **Triggers.** Every `SNAPSHOT_EVERY_N` reservations or every `SNAPSHOT_INTERVAL`, whichever
  comes first. Asynchronous, never blocks stamping. Segments are stamped from the management stamp.
  The management batch's own snapshots need no separate bootstrap: their segments are reserved from
  the management batch itself like any other write. A snapshot of 8192 entries costs about 65
  slots, so the trigger converges (65 is far below N).
- **Margin.** Chunk addresses are hashes, so unsnapshotted reservations spread evenly across
  65,536 buckets. A restore is unsafe when some bucket lost more than `margin` chunks since the last
  snapshot. This is probabilistic, and the original "margin 3 covers N = 8,192" was wrong: at a tail
  of 8,192 a margin of 3 fails in about 45% of restores. The safe margin depends on the tail bound:
  at a failure probability of 1e-7 (`DefaultMarginRisk`), a tail of 256 or 512 needs 4, 2048 needs
  5 and 8192 needs 7 (`MarginForTail`). So the tail is bounded: `Options.MaxTail` refuses new
  reservations (`ErrSnapshotBehind`) once the unsnapshotted tail reaches it, and the snapshot
  trigger fires at half of it. Pure reuse is never refused. The margin costs capacity (a depth-20
  bucket has 16 slots). Open point 1.
- **Pruning.** Dropping entries from the list changes later indexes in that bucket, so the list
  cannot be pruned in place. It can only be rewritten at compaction for a retired batch.

## Redundancy levels

Checked in `~/dev/bee/pkg/file/redundancy` and `pkg/replicas`. The stamper itself needs no change,
because it stamps whatever address it is given, but redundancy changes how many chunks need stamps
and what the capacity figures mean.

- **Erasure-coded parity chunks.** At level MEDIUM, STRONG, INSANE or PARANOID the splitter emits
  parity chunks next to the data chunks, through the same `storage.Putter`. Every parity chunk is a
  real chunk and takes a slot. Parity per full intermediate chunk (from the level tables):
  MEDIUM 9 per 95 data (about 9%), STRONG 21 per 105 (20%), INSANE 31 per 93 (33%), PARANOID 89 per
  37 (about 240%). Real overhead is a little lower for small files, since the tables give fewer
  parities for fewer shards.
- **Dispersed replicas.** `replicas.NewPutter` writes 2, 4, 8 or 16 extra copies (levels 1 to 4) of
  a chunk as single-owner chunks with an ID derived from the chunk address. Each replica is a
  separate chunk with its own address, so each takes its own slot and hashes to a different bucket.
  Bee uses this for root chunks of a file, not for every chunk.
- **Decision for the plan:** redundancy is a per-registry setting, fixed at creation, and the
  funding quote includes it. The quote's "usable storage" is data size divided by
  (1 + overhead), so a user who picks STRONG sees about 17% less usable storage than at level NONE
  for the same batch.
- **Stamp requests grow.** A 100 MB image is about 25,600 data chunks; at MEDIUM that adds about
  2,400 parity chunks. The internal API accepts at most 2048 items per request, all-or-nothing per
  request; the client pages, so a push does not turn into thousands of round trips.
- **Reads.** The joiner can rebuild missing data from parity when a gateway fails to return a chunk.
  That is a read-side benefit and needs no stamper change, but it does need the subsystem 1 `Get`
  path to pass through Bee's redundancy getter (`file/redundancy/getter`).
- **Replica signer.** Replicas are signed with Bee's well-known replicas owner key, which is public
  by design. They are still stamped by the registry key like any other chunk. Signing them is
  local to the putter and needs nothing from the control plane.
- **Burn rule still holds.** A parity or replica chunk that fails to upload keeps its slot used.

Open point 3: which levels the product exposes. I suggest NONE and MEDIUM only for v1, with STRONG
and above left out because the slot cost is high next to a 16-slot bucket.

## Utilization and expiry (read side, for the dashboard)

- `Usage(batch)`: `max_bucket_count / 2^(depth - 16)`, the same measure Bee exposes, read in one
  transaction and clamped to 1 (a restore floor can exceed a bucket's capacity; Bee's issuer cannot
  reach that). This is the conservative figure shown in the UI, since a single full bucket blocks
  any chunk that hashes to it. It reads without taking the per-batch mutex or the write gate.
- Time to expiry needs the batch's remaining balance and the chain's current price. A
  `BatchInfoProvider` interface returns `{remaining_balance, price_per_block, block_time}`; the
  chain reader behind it belongs to subsystem 4. This subsystem only consumes it.

## Testing

- Unit: sequential and concurrent reservations never repeat an index per (batch, bucket); a
  repeated `id_addr` returns its original index; a full bucket returns `bucket_full` and rolls back.
  After a restore the rule holds for every `id_addr` that was restored, except a SOC revision whose
  `addr` was already recorded by an earlier restored row: that revision's real `id_addr` is not in
  the snapshot, so it takes a fresh slot (see the restore exception above); this is tested
  separately.
- Signature: generated stamps pass Bee's `RecoverBatchOwner` against the registry address
  (use Bee's own `postage` package as the oracle in tests).
- Crash: kill the process between commit and response, restart, confirm no reuse.
- Snapshot round trip: write, wipe the database, restore, check every counter is at least its
  pre-wipe value.
- Integration: stamp chunks and POST them through the subsystem 1 adapter to a real Bee.

## Open points

1. Choose `MaxTail` and therefore the margin (see Margin above). The trade-off: a smaller tail means
   more snapshot writes (each costs stamp slots on the management batch) and a smaller margin; a
   larger tail needs a larger margin and costs more capacity.
2. Single-instance control plane is assumed. High availability would need a different locking
   story and is out of scope here.

## Measured limits (Task 2.6a)

Measured with `UNCLOUD_MEASURE=1 go test ./internal/controlplane -run TestMeasureStamper -v` on an
Apple M1 Pro (8 cores), race detector off, real SQLite file, depth-20 batch (about 1M slots; the
2.5M-row case used depth 22). Run-to-run variation is 10 to 30 percent. "Gate stall" is how long an
ordinary gated write (`withWriteTx`) waits when issued behind a `StampMany`.

| Rows in batch | Cold load | Heap | Warm 2048 `StampMany` | Warm 512 | Gate stall: cold 2048 | warm 2048 | warm 512 |
|---|---|---|---|---|---|---|---|
| 0 | 1 ms | 0.2 MB | 250 ms | n/m | 106 ms | 88 ms | n/m |
| 100k | 190 ms | 10 MB | 350 ms | 96 ms | 462 ms | 170 ms | 57 ms |
| 500k | 1.25 s | 80 MB | 472 ms | 123 ms | 1.7 s | 355 ms | 83 ms |
| 900k | 2.7 s | 103 MB | 661 ms | 139 ms | 5.9 s | 593 ms | 130 ms |
| 2.5M (depth 22) | 12.6 s | 320 MB | 1.07 s | 213 ms | n/m (see below) | 981 ms | 136 ms |

n/m = not measured. The 2.5M cold stall probe did not contend and is discarded; the cold 2048
call took 15.1 s end to end, which is the gate hold time. Client-side `RecoverBatchOwner` for one
2048-item page costs about 400 ms and does not grow with batch size.

Conclusions (these are decisions, not suggestions):

1. The cold state load is the only multi-second case. It costs about 5 ms per 1000 rows and
   holds the shared write gate while it runs. A depth-22 batch near 60 percent full (2.5M rows)
   holds the gate for about 15 s, which is the internal server's read and write timeout.
2. Pre-warm every active batch at control-plane start, outside any request and before the
   listeners accept traffic, so no request ever pays the load. Resident cost is about 130 bytes
   per row (320 MB at 2.5M). Idle eviction must not evict a batch that has stamped in the last
   day, or the stall returns after a quiet period. (Implemented in Task 2.9.)
3. Cap pages at 2048 on the wire (unchanged) and the putter's window at 512 (Task 2.6). A warm
   512 window holds the gate for 100 to 215 ms, so a feed commit waits at most that long. A
   context-aware gate is not needed at these numbers and is not built.
4. No separate admission limit is built. The per-batch mutex already admits one reservation per
   batch at a time.
5. The registry must verify returned stamps while uploading the previous window, not in series
   with it: verification of a full page costs about 400 ms.

Not measured: a loaded production host; a real feed commit (the probe is a trivial write); the
race detector's cost; any batch beyond depth 22. Rerun the test on pop-os before the first real
push path ships.

## Timestamp high-water mark (Task 2.10)

Bee keeps the stamp with the higher timestamp per slot and rejects an equal or lower replacement. A
clock that steps backwards across a restart would therefore yield stamps Bee refuses to replace. The
highest timestamp ever issued is persisted in `stamp_clock` (a single row, strictly increasing,
never deleted), raised in one write per request before any stamp is returned, and loaded once at
start to seed the in-memory counter. Limits: one `Service` per database, and a database restored
from an older backup carries an older mark.
