package controlplane

import (
	"context"
	"encoding/hex"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/stamper"

	"github.com/ethersphere/bee/v2/pkg/crypto"
)

// ---------------------------------------------------------------------------
// Task 3.11 review round 1 (finding 3): the legacy Bee integration tests that
// proved the two-independent-store create-only race and the authoritative
// feed-read-back provisioning were removed with the Bee backend. Port them to
// the chunk backend (chunkstore.Memory), exercising the REAL FeedSigner and
// reconciler boundaries — no Bee node, no network.
// ---------------------------------------------------------------------------

// serializedCreateGate serializes create-only updates ACROSS the two updaters
// so the first-wins outcome is deterministic. The conflict itself is still
// detected by the real chunk feed writer: the serialized second create sees the
// writer's index-0 chunk and returns ErrFeedAlreadyExists (it is not
// manufactured here).
type serializedCreateGate struct{ mu sync.Mutex }

// chunkRaceUpdater is a per-store ChunkRegistryFeedUpdater whose create-only
// updates are serialized through a shared gate, so two independent stores
// sharing one chunk store race deterministically (first create wins).
type chunkRaceUpdater struct {
	inner *ChunkRegistryFeedUpdater
	gate  *serializedCreateGate
}

func (u *chunkRaceUpdater) UpdateRegistryFeed(ctx context.Context, reg Registry, feed, ref, batchID string, createOnly bool) error {
	if createOnly {
		u.gate.mu.Lock()
		defer u.gate.mu.Unlock()
	}
	return u.inner.UpdateRegistryFeed(ctx, reg, feed, ref, batchID, createOnly)
}

// newChunkRaceUpdater builds the real chunk feed updater for one independent
// store over shared memory chunks.
func newChunkRaceUpdater(t *testing.T, store *Store, mem *chunkstore.Memory, reader *docstore.FeedReader, gate *serializedCreateGate) *chunkRaceUpdater {
	t.Helper()
	svc := &Service{Store: store, FeedKeys: newTestFeedKeyCipherForStore(t)}
	writeGate := &sync.Mutex{}
	store.WriteGate = writeGate
	st := stamper.NewService(store.DB, stamper.Options{
		Keys:      &FeedKeySource{Service: svc},
		WriteGate: writeGate,
	})
	return &chunkRaceUpdater{
		gate:  gate,
		inner: &ChunkRegistryFeedUpdater{Keys: svc, Store: store, Chunks: mem, Stamps: st, Reader: reader},
	}
}

// TestFeedSignerTwoIndependentStoresCreateOnlyRaceOneWinner proves the chunk
// create-only contract end to end across TWO INDEPENDENT signer Stores (separate
// on-disk durable databases — process-like) sharing ONE chunk feed store. Both
// signers see the repository feed absent and race a create-only update; exactly
// one wins, the loser is mapped to a generation conflict (never a success and
// never an overwrite), and the final chunk feed carries the winner at sequence
// zero.
func TestFeedSignerTwoIndependentStoresCreateOnlyRaceOneWinner(t *testing.T) {
	ctx := context.Background()
	storeA := mustOpenFileStore(t, filepath.Join(t.TempDir(), "race-a.db"))
	storeB := mustOpenFileStore(t, filepath.Join(t.TempDir(), "race-b.db"))

	// The chunk backend's feed writer authenticates the feed owner against the
	// registry key's derived Ethereum address, so derive both from one key.
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	addr, err := crypto.NewEthereumAddress(key.PublicKey)
	if err != nil {
		t.Fatalf("ethereum address: %v", err)
	}
	ownerHex := hex.EncodeToString(addr)
	keyBytes, err := crypto.EncodeSecp256k1PrivateKey(key)
	if err != nil {
		t.Fatalf("encode key: %v", err)
	}

	batch := refHex('c') // a 64-hex postage batch (the fixture's stamp batch)
	fx := simpleArtifact(t, '1', '2', '3', 100, 100)

	reqA := validCommitReq(1, batch)
	reqA.Owner = "0x" + ownerHex
	reqA.Reference = refHex('a')
	wA := newFeedTestWorldWithKey(t, storeA, ownerHex, keyBytes, reqA, feedDocSet{
		currentRef: refHex('b'), currentGen: 0, targetRef: refHex('a'), targetGen: 1, stampRef: batch,
		targetTags: map[string]string{"latest": "sha256:" + refHex('a')}, artifact: &fx,
	})
	reqA.Topic = wA.repoTopic

	reqB := validCommitReq(1, batch)
	reqB.Owner = "0x" + ownerHex
	reqB.OperationID = "op-2"
	reqB.Reference = refHex('d')
	wB := newFeedTestWorldWithKey(t, storeB, ownerHex, keyBytes, reqB, feedDocSet{
		currentRef: refHex('b'), currentGen: 0, targetRef: refHex('d'), targetGen: 1, stampRef: batch,
		targetTags: map[string]string{"latest": "sha256:" + refHex('d')}, artifact: &fx,
	})
	reqB.Topic = wB.repoTopic

	// Each independent store owns the postage batch its registry stamps with.
	rawBat, err := hex.DecodeString(batch)
	if err != nil {
		t.Fatalf("decode batch: %v", err)
	}
	var batchID [32]byte
	copy(batchID[:], rawBat)
	exp := time.Now().Add(24 * time.Hour)
	insertStampBatch(t, storeA.DB, batchID, wA.registry.ID, 20, &exp)
	insertStampBatch(t, storeB.DB, batchID, wB.registry.ID, 20, &exp)

	// Shared deterministic-first-wins chunk feed backend.
	mem := chunkstore.NewMemory()
	reader := &docstore.FeedReader{Store: mem}
	gate := &serializedCreateGate{}
	updA := newChunkRaceUpdater(t, storeA, mem, reader, gate)
	updB := newChunkRaceUpdater(t, storeB, mem, reader, gate)

	// The repository feed is conclusively absent: generation-zero creation is
	// allowed. Seed only the stamp policy feed (a create), which the signer
	// resolves to validate the request batch.
	if err := updA.UpdateRegistryFeed(ctx, wA.registry, wA.stampFeed, batch, batch, true); err != nil {
		t.Fatalf("seed stamp policy feed: %v", err)
	}

	wA.signer.Feeds = updA
	wA.signer.ResolveFeeds = reader
	wB.signer.Feeds = updB
	wB.signer.ResolveFeeds = reader

	// The repo topic must be absent before the race.
	if _, err := reader.ResolveFeed(ctx, wA.repoTopic); !errors.Is(err, resolve.ErrFeedNotFound) {
		t.Fatalf("repo feed must be absent before the race, got %v", err)
	}

	var start sync.WaitGroup
	start.Add(1)
	var done sync.WaitGroup
	done.Add(2)
	var mu sync.Mutex
	successes := 0
	var firstErr error
	run := func(signer *FeedSigner, req publish.FeedCommitRequest) {
		defer done.Done()
		start.Wait()
		if _, err := signer.Commit(ctx, req); err == nil {
			mu.Lock()
			successes++
			mu.Unlock()
		} else {
			mu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
		}
	}
	go run(wA.signer, reqA)
	go run(wB.signer, reqB)
	start.Done()
	done.Wait()

	if successes != 1 {
		t.Fatalf("exactly one independent-store first push must succeed, got %d (first err %v)", successes, firstErr)
	}
	if firstErr == nil || !errors.Is(firstErr, errFeedSignerGenerationConflict) {
		t.Fatalf("the losing writer must fail with a generation conflict, got %v", firstErr)
	}

	// The final chunk feed carries exactly one winner's reference at sequence
	// zero — never advanced, never overwritten.
	latest, err := reader.LatestHex(ctx, ownerHex, topicHexOf(t, wA.repoTopic))
	if err != nil {
		t.Fatalf("read back repo feed: %v", err)
	}
	if latest.Index != 0 {
		t.Fatalf("created feed must stay at sequence 0 (no advancement), got index %d", latest.Index)
	}
	if got := latest.Ref.String(); got != refHex('a') && got != refHex('d') {
		t.Fatalf("final feed must carry ONE winner's reference, got %q", got)
	}
}

// topicHexOf extracts the 64-hex topic from a canonical feed://owner/topic ref.
func topicHexOf(t *testing.T, feed string) string {
	t.Helper()
	trimmed := strings.TrimPrefix(feed, "feed://")
	parts := strings.SplitN(trimmed, "/", 2)
	if len(parts) != 2 {
		t.Fatalf("not a canonical feed ref: %q", feed)
	}
	return parts[1]
}

// compile-time assertions: the chunk race updater and reader are the production
// interfaces.
var (
	_ RegistryFeedUpdater = (*chunkRaceUpdater)(nil)
	_ FeedResolver        = (*docstore.FeedReader)(nil)
)
