# Subsystem 3: Metadata layer (feeds, documents, catalog)

Status: draft for review. Depends on subsystem 1 (ChunkStore) and subsystem 2 (stamping putter).

## Goal

Store all registry metadata as Swarm feeds and content built in-process with Bee's libraries, on top of
chunk PUT and GET only. Keep the existing document formats and the publish and verify logic.
Add a repository index that powers `GET /v2/_catalog` and `tags/list` and the dashboard repo list.

## Non-goals

- Changing the JSON document schemas in `internal/spec/documents.go`.
- Moving tags into a tree structure (agreed: documents stay whole; no Mantaray for metadata).
- Image layer storage. Blobs and OCI manifests are file content, split and joined the same way,
  but their layout is unchanged (existing `BlobDescriptor.SwarmRef`).

## What exists today (this repo)

- Documents in `internal/spec/documents.go`: `RootRegistryDocument` (has `Repos`, a map of repo
  name to `StateFeed`), `AuthPolicyDocument`, `StampPolicyDocument`, `RepoStateDocument`.
- Feeds in `internal/spec/topics.go`: logical topics `v1:policy:auth`, `v1:policy:stamp`,
  `v1:repo:<name>`, hashed with keccak256 into the 32-byte topic, owned by the registry key.
- Writes today: `POST /bytes` for the JSON, then a hand-rolled SOC write for the feed update
  (`internal/swarm/feed.go`, `signSOCIdentifier`). Reads: `GET /feeds` and `GET /bytes`.

## Layout

Four feeds per registry, all owned by the registry key, topics unchanged where they exist. There is
no manifest wrapper: a feed value is the JSON document itself, or a reference to it (see Write path).

| Feed topic | Feed value |
|---|---|
| `v1:policy:auth` | `AuthPolicyDocument` JSON |
| `v1:policy:stamp` | `StampPolicyDocument` JSON |
| `v1:repo:<name>` | `RepoStateDocument` JSON |
| `v1:repos` (new) | `RepoIndexDocument` JSON (the catalog source) |

The stamper snapshot feed (`registry::{batch}::snapshot`, subsystem 2) is separate and is not a
document feed.

`RepoIndexDocument` is `{version, registry, repos: {name: {stateFeed, createdAt, stamp}}}`, where
`stamp` is `management` or a batch ID. It supersedes `RootRegistryDocument.Repos`, which the
registry already treats as the repo list. The remaining `RootRegistryDocument` fields (auth and
stamp feed pointers) stay as they are.

## Write path

1. Marshal the document to canonical JSON (existing code).
2. Choose the feed payload form by size. Bee's feed getter supports both
   (`pkg/feeds/getter.go`: `GetWrappedChunk`, `legacyPayload`):
   - **Inline** (JSON at most 4096 bytes): the document is the payload of a content chunk, and the
     feed update (a single-owner chunk) wraps that chunk. One stamped chunk in total, the SOC.
   - **By reference** (larger): split the JSON with Bee's pipeline
     (`file/pipeline/builder.NewPipelineBuilder`) over the stamping putter, then write the legacy
     payload `timestamp(8) | reference(32)` into the feed update. Content chunks plus the SOC.
3. Update the feed: `feeds/sequence.NewUpdater(putter, signer, topic).Update(ctx, at, payload)`.
   The signer is a `crypto.Signer` over the registry key, so the EIP-191 signing fix (commit
   e942953) becomes Bee's own code.

Every chunk goes through the stamping putter, so each gets a stamp from the control plane. Writes
use direct upload semantics (subsystem 1).

Which form each document takes in practice: the policy documents and the repo index are small for
a small team and inline. `RepoStateDocument` carries tag, manifest and blob descriptors (about 100
to 150 bytes per entry), so it passes 4096 bytes after a few dozen blobs and moves to the
by-reference form. The writer picks by size on each update; a feed can switch form over its life.

## Read path

1. Look up the latest update: `feeds/sequence.NewFinder(getter, feed).At(ctx, now, 0)`.
2. Unwrap the SOC (`feeds.FromChunk`). If the payload length is exactly the legacy size (48 or 80
   bytes including span, `isV1Length`), it is a reference: join the content with Bee's joiner.
   Otherwise the payload is the document.
3. Decode with a size bound (the existing bounded reader rules apply).

Ambiguity guard: a JSON document whose chunk data is exactly 48 or 80 bytes would be read as a
reference. The writer pads such a document with trailing whitespace so it never lands on those
lengths. The padding rule needs a unit test at both boundaries.

`BeeDocumentStore`, `BeeFeedResolver` and `BeeSequenceFeedUpdater` are replaced by one
implementation each of the existing seams: `resolve.Reader`, `resolve.FeedResolver`,
`publish.FeedUpdater` and `publish.ObjectUploader`.

## Catalog

- `GET /v2/_catalog`: read `v1:repos`, filter to repos the caller can pull (existing policy
  evaluation), sort, paginate with `n` and `last` per the distribution spec.
- `GET /v2/<name>/tags/list`: read the repo state feed, return `tags` keys, sorted, paginated.
- The dashboard Repositories tab reads the same index through a control plane endpoint.
- Creating a repository adds an entry to `v1:repos`. A first push to a repo not in the index
  creates the entry before the state feed is written. Two writers on one index feed would race on
  the sequence index, so all index and policy writes go through the control plane's single writer
  per registry (the same rule as the stamper).

## Cost and limits

- Inline update: 1 stamped chunk (the SOC). By-reference update: the content chunks (one per 4096
  bytes of JSON, plus intermediate chunks above that) and the SOC. Today's path is 2 for a small
  document, so the inline form is cheaper than what exists now.
- Feed history is append-only: every update uses a new SOC and a new slot. A busy repo burns one
  feed slot per push. This needs a number in the plan (expected pushes per day against batch
  capacity) and is the main reason repos on the management stamp deserve a warning in the UI.
- The index document grows with the repo count. Limit repos per registry (config), since the
  document must stay readable within the bounded-read cap.

## Open items to verify during the plan, not assumed here

1. **How a stock Bee node serves an inline feed.** The getter code handles both forms, but I have
   not tested what `GET /feeds` and `GET /bzz` return for an inline payload on a running node or
   the public gateway. This matters only for debugging and for third parties reading our feeds;
   our own registry reads through our code. Verify in the integration test.
2. **Feed lookup cost.** The sequence finder probes indexes in order; the async finder does it in
   parallel. A long-lived feed with thousands of updates makes a cold lookup slow. We may need to
   cache the latest index in the control plane. Measure before designing.
3. **Existing feeds.** Registries created before the rewrite have feeds written by the old
   updater. Their payload and index layout must be read by the new finder. A migration is out of
   scope; the plan should state that the rewrite starts from new registries.

## Testing

- Round trip every document kind through an in-memory ChunkStore, in both forms, including documents
  at 4096, 4097 and the two padded lengths.
- Feed lookup after N sequential updates returns the latest; concurrent writers are rejected by
  the single-writer lock.
- Catalog: pagination (`n`, `last`), ordering, and policy filtering against a fixture registry.
- Compatibility: write both forms with this layer, read with a real Bee node's `/feeds`
  (build-tagged integration test).
- Document size cap: oversized index is rejected on write, not truncated on read.
