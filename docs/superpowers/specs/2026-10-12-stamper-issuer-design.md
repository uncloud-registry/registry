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

- `stamp_batches(batch_id PK, registry_id, depth, bucket_depth, immutable, snapshot_seq,
  snapshot_ref, updated_at)`: batch parameters, not counters.
- `stamp_items(batch_id, seq, chunk_addr, bucket, idx, PK(batch_id, seq), UNIQUE(batch_id,
  chunk_addr))`: the reservation log. This is the only mutable state.
- No counters table. Bucket counters are `max(idx)+1` per bucket, built in memory when a batch is
  first used (lazy load, evict after idle). The `chunk_addr -> idx` map is built the same way.

## Internal API (control plane, registry-authenticated)

`POST /internal/v1/stamps` with `{batch_id, addresses: [hex...]}` returns
`{stamps: [base64 113-byte stamp...]}` in the same order.

- One SQL transaction per call: for each address, return the stored item if it exists (new
  timestamp, same index), else take the next slot in its bucket, insert the item and bump the
  counter. Commit, then sign, then respond. Signing needs no state, so it happens after commit.
- Per-batch lock so only one transaction mutates a batch at a time. This is the single-writer
  rule; the control plane runs as a single instance per database.
- Errors: `bucket_full` (batch has no free slot in that bucket), `batch_expired`,
  `batch_unknown`. A `bucket_full` on any address fails the whole call and rolls back, so a
  partial reservation is never left behind.
- Authentication reuses the registry-to-controlplane credential used for feed signing today.
  The registry may only ask for batches owned by its own registry ID.

## Burn on failure

If the gateway rejects a chunk after a stamp was issued, the slot stays used. Slots are never
returned to the pool: returning one could pair the same index with a different chunk address, and
the network would then keep one of the two. The cost is a wasted slot, which the Storage tab
reflects as higher utilization.

## Snapshots and recovery

A snapshot is only the ordered list of chunk addresses the issuer has reserved, 32 bytes each, in
reservation order. No counters, no manifest. Both counters and indexes are derived from it.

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
- **In memory.** On load, build `map[address] -> index` and the bucket counters from the list.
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
- **Compaction.** When the chain gets long, write one full snapshot segment with no predecessor
  and point the feed at it. Trigger by segment count (`SNAPSHOT_COMPACT_AFTER`).
- **Triggers.** Every `SNAPSHOT_EVERY_N` reservations or every `SNAPSHOT_INTERVAL`, whichever
  comes first. Asynchronous, never blocks stamping. Segments are stamped from the management stamp.
- **Margin.** Chunk addresses are hashes, so unsnapshotted reservations spread evenly across
  65,536 buckets. With N = 8,192, the mean is 0.125 per bucket, and a margin of 3 covers the tail
  with very high probability. This is probabilistic, not a hard bound, and it costs capacity (a
  depth-20 bucket has 16 slots). Open point 1.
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
  2,400 parity chunks. The internal API must accept large address lists in one call, so a push
  does not turn into thousands of round trips. Cap and paging rules belong in the plan.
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

- `Utilization(batch)`: `max_bucket_count / 2^(depth - 16)`, the same measure Bee exposes. This
  is the conservative figure shown in the UI, since a single full bucket blocks any chunk that
  hashes to it.
- Time to expiry needs the batch's remaining balance and the chain's current price. A
  `BatchInfoProvider` interface returns `{remaining_balance, price_per_block, block_time}`; the
  chain reader behind it belongs to subsystem 4. This subsystem only consumes it.

## Testing

- Unit: sequential and concurrent reservations never repeat an index per (batch, bucket); a
  repeated address returns its original index; a full bucket returns `bucket_full` and rolls back.
- Signature: generated stamps pass Bee's `RecoverBatchOwner` against the registry address
  (use Bee's own `postage` package as the oracle in tests).
- Crash: kill the process between commit and response, restart, confirm no reuse.
- Snapshot round trip: write, wipe the database, restore, check every counter is at least its
  pre-wipe value.
- Integration: stamp chunks and POST them through the subsystem 1 adapter to a real Bee.

## Open points

1. Confirm snapshot trigger and margin defaults (N = 8,192, margin = 3), or choose different
   numbers. The trade-off: a smaller N means more snapshot writes (each costs stamp slots on the
   management batch); a larger N needs a larger margin.
2. Single-instance control plane is assumed. High availability would need a different locking
   story and is out of scope here.
