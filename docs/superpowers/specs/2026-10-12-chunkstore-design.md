# Subsystem 1: ChunkStore and gateway adapter

Status: draft for review. Part of the node-free storage rewrite (subsystems 1 to 5).

## Goal

Replace the registry's use of a full Bee node (`/bytes`, `/bzz`, `/feeds`, batch ID uploads) with a
chunk-level store. The registry and control plane split, join, build manifests and look up feeds
in-process using Bee's libraries. The only network operations are chunk PUT and chunk GET.

## Non-goals

- Stamp issuing (subsystem 2). This subsystem takes a stamp as an input.
- Mantaray, feeds and the catalog (subsystem 3).
- Websocket transport. The interface must allow it later; it is not built now.

## Interface

The store is Bee's own pair of interfaces. The stamp travels on the chunk
(`swarm.Chunk.WithStamp` / `Stamp()`, `pkg/swarm/swarm.go`), so no separate stamp argument exists.

```go
// package chunkstore
type Store interface {
    storage.Putter // Put(ctx, ch): ch.Stamp() must be set
    storage.Getter // Get(ctx, addr)
}
```

- The HTTP adapter marshals `ch.Stamp()` into the `swarm-postage-stamp` header. A chunk with a nil
  stamp is rejected before any request is made.
- Stamping is a decorator: `NewStampingPutter(next storage.Putter, s Stamper) storage.Putter`.
  `Put` asks `s.Stamp(ctx, ch.Address())`, calls `ch.WithStamp(stamp)`, then `next.Put`.
  `Stamper` is the seam to subsystem 2 (in the registry it calls the control plane).
- Stamps are `swarm.Stamp`, built with `postage.NewStamp(batchID, index, timestamp, sig)`.

The splitter, joiner, Mantaray `LoadSaver` and `feeds.NewGetter/NewPutter` take these `storage`
interfaces (checked in `~/dev/bee/pkg`, v2.8.3-rc1), so they run unchanged on top.

## HTTP adapter

Checked against Bee `pkg/api/chunk.go` and `soc.go` (v2.8.3-rc1):

- Every write is `POST /chunks` with the raw chunk bytes and the `Swarm-Postage-Stamp` header
  (hex of `Stamp.MarshalBinary`, 113 bytes). Response 201.
- A feed update (single-owner chunk) goes through the same `POST /chunks`: Bee tries
  `cac.NewWithDataSpan`, and on failure parses the body as a full SOC (`id | sig | span | payload`)
  and checks `soc.Valid`. So the adapter needs no `/soc/{owner}/{id}` call; `ch.Data()` of an SOC
  chunk is already the full SOC bytes. The `/soc` endpoint stays as a fallback only if a gateway
  lacks this path.
- All writes send `Swarm-Deferred-Upload: false` (existing project rule: direct upload).
- Read: `GET /chunks/{address}` returns `chunk.Data()` (span + payload for a CAC, full SOC bytes
  for an SOC) with 200. Content type is `binary/octet-stream`.
- Error classes, from Bee's handler: 400 (bad request, or `stamp signature is invalid`) and 402
  (`batch is overissued`, i.e. bucket full) are permanent. 404 on GET is `storage.ErrNotFound`.
  **Caveat:** Bee returns 500 for a malformed chunk body ("create chunk error"), so a 500 is not
  always transient. Retries are bounded (default 3) and a 500 that repeats on every attempt is
  returned as a failure.

## Gateway list

Config: ordered list of base URLs (`CHUNKSTORE_GATEWAYS`, comma separated).

- Writes go to the first healthy gateway. On a retryable error, fall through to the next.
- Reads try gateways in order and return the first 200. A 404 on one gateway tries the rest before
  returning not found.
- Health: a gateway is marked unhealthy after N consecutive failures and probed again after a
  cooldown. Defaults are config values.
- Concurrency cap per gateway (config) and a per-request timeout, so large joins don't flood a
  shared gateway. Bounded retries with backoff.

## Failure semantics

- A rejected write (400/402) returns an error to the caller. The stamp's index is not reused; that
  is subsystem 2's rule (burn on failure).
- Put is idempotent at the chunk level: the same address with a valid stamp is safe to retry.
- Get returns the chunk only if its content address verifies against the address requested
  (Bee's `cac.Valid` or `soc.Valid`). A gateway returning wrong data is treated as a failure and the
  next gateway is tried.

## Redundancy on reads

Stamping and write overhead for redundancy levels are in the stamper spec. For reads, the joiner
takes a `storage.Getter` and, for files written with parity, wraps it in Bee's redundancy getter
(`pkg/file/redundancy/getter`) to rebuild missing data. Requirements:

- `Get` returns `storage.ErrNotFound` for a missing chunk, not a generic error, so the redundancy
  getter can treat it as a missing shard and reconstruct.
- The joiner is constructed with a `Putter` only to cache reconstructed chunks. Pass a no-op putter
  so reconstruction never writes (and never needs a stamp) on the read path.
- Dispersed replicas (`pkg/replicas`) are fetched through the same `Getter`. No adapter change.
- Reads use a bounded concurrency cap (see Gateway list), since reconstruction fetches many shards.

## Websocket path (later)

Bee v2.8.2's OpenAPI lists `/chunks/stream`. The `Store` interface is per chunk, so a streaming
adapter can batch puts behind the same methods. This spec does not use it.

## Open question, gating the plan: spike

Whether a gateway accepts a pre-signed stamp for a batch it did not buy is unverified. The spike:

1. Buy a small batch whose owner is a throwaway key (needs a few sBZZ; requires approval).
2. Sign stamps for a few chunks with that key.
3. `POST /chunks` to (a) the public gateway and (b) the pop-os Bee node. GET them back.

Outcomes: accepted by both (proceed); accepted only by an own node (operator runs a funds-free Bee
as access point, config change only); accepted by neither (stop and revisit the design).

## Testing

- Unit: in-memory `Store`, used by all higher-level tests. Nil-stamp chunk rejected without a request.
- Adapter: `httptest` server covering 201, 400, 402, 404, 5xx, timeouts, wrong-content GET,
  gateway failover and cooldown.
- Integration: real Bee on pop-os with a small batch (build-tagged, off by default).
- Compatibility: round-trip a split file and a feed update through the adapter and read them back
  with Bee's joiner and feed getter.

## Where it plugs into current code

Existing seams in this repo: `publish.ObjectUploader.Put(ctx, data, batchID)`,
`publish.FeedUpdater`, `resolve.Reader`, `resolve.FeedResolver` and `registry.ObjectStore`. New
implementations of these are built on `Store`; `internal/swarm` is removed once nothing uses it.
