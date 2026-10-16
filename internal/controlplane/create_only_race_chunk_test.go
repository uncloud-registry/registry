package controlplane

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/feeds"
	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// ---------------------------------------------------------------------------
// Task 3.11 review round 1 (finding 3): the legacy Bee integration tests that
// proved the two-independent-store create-only race and the authoritative
// feed-read-back provisioning were removed with the Bee backend. Port them to
// the chunk backend (chunkstore.Memory), exercising the REAL FeedSigner and
// reconciler boundaries — no Bee node, no network.
//
// Task 3.11 review round 2 (finding 3b): the round-1 race test serialized the
// two create-only updates behind one shared mutex, which removed the race it
// claimed to prove. This version adds NO updater lock: both independent updaters
// run concurrently, and a deterministic first-wins chunk fixture plus a barrier
// reproduces the concurrent absent-head read / conflicting index-zero put the
// production writer must classify. It exercises the REAL docstore.FeedWriter's
// lost-slot classification (ErrFeedAlreadyExists) — nothing is manufactured.
// ---------------------------------------------------------------------------

// raceFeedIndex is the 8-byte big-endian sequence index the feed SOC address is
// keyed by. It mirrors docstore's unexported seqIndex (which the test package
// cannot reference) exactly, so the contested address computed here is the very
// address the writer puts index 0 to.
type raceFeedIndex uint64

func (i raceFeedIndex) MarshalBinary() ([]byte, error) {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(i))
	return b, nil
}
func (i raceFeedIndex) Next(_ int64, _ uint64) feeds.Index { return i + 1 }
func (i raceFeedIndex) String() string                     { return strconv.FormatUint(uint64(i), 10) }

var _ feeds.Index = raceFeedIndex(0)

// putBarrier releases every waiter once exactly two have arrived. It models the
// instant at which both independent updaters have finished their absent-head
// reads and are poised to put index 0: neither put resolves until both are in.
type putBarrier struct {
	mu   sync.Mutex
	n    int
	once sync.Once
	gate chan struct{}
}

func newPutBarrier() *putBarrier { return &putBarrier{gate: make(chan struct{})} }

func (b *putBarrier) arrive(ctx context.Context) error {
	b.mu.Lock()
	b.n++
	if b.n >= 2 {
		b.once.Do(func() { close(b.gate) })
	}
	b.mu.Unlock()
	select {
	case <-b.gate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// contestedChunkStore wraps chunkstore.Memory with ONE contested feed address
// (index 0 of the shared repository feed). The first index-zero put to land
// wins and is stored; every later put to that same address is dropped without
// touching the stored head (first-wins). A barrier holds each contested put
// until both writers have arrived, so both independent updaters complete their
// absent-head reads before either index-zero put resolves. The loser's own
// read-back then observes the winner — the real writer's lost-slot path.
//
// This is a fixture contract, not a claim about Bee: the live network gives no
// first-writer-wins slot for a single-owner chunk (a newer stamp replaces a
// same-address SOC). The production system is correct because it serialises
// writers per feed (one control-plane process per database plus the FeedSigner's
// durable claim) — see docstore.FeedWriter's documented preconditions. The
// fixture pins that single-writer assumption so the conflict path is provable.
type contestedChunkStore struct {
	*chunkstore.Memory
	contested string
	barrier   *putBarrier
	mu        sync.Mutex
	accepted  bool
}

var _ chunkstore.Store = (*contestedChunkStore)(nil)

func (s *contestedChunkStore) Put(ctx context.Context, ch swarm.Chunk) error {
	if ch.Address().ByteString() != s.contested {
		return s.Memory.Put(ctx, ch)
	}
	if err := s.barrier.arrive(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.accepted {
		return nil // first-wins: the slot already holds the winner; drop
	}
	s.accepted = true
	return s.Memory.Put(ctx, ch)
}

// repoFeedIndexZeroAddr computes the SOC address of index 0 of the repo feed.
func repoFeedIndexZeroAddr(t *testing.T, ownerHex, topicHex string) string {
	t.Helper()
	topicBytes, err := hex.DecodeString(topicHex)
	if err != nil {
		t.Fatalf("decode topic: %v", err)
	}
	addr, err := feeds.New(topicBytes, common.HexToAddress(ownerHex)).Update(raceFeedIndex(0)).Address()
	if err != nil {
		t.Fatalf("feed index-zero address: %v", err)
	}
	return addr.ByteString()
}

// newChunkRaceUpdater builds the real chunk feed updater for one independent
// store over the shared (contested) chunk store. No cross-updater lock: the two
// updaters share only the chunk store, exactly like two control-plane processes
// against one gateway.
func newChunkRaceUpdater(t *testing.T, store *Store, chunks chunkstore.Store, reader *docstore.FeedReader) *ChunkRegistryFeedUpdater {
	t.Helper()
	svc := &Service{Store: store, FeedKeys: newTestFeedKeyCipherForStore(t)}
	writeGate := &sync.Mutex{}
	store.WriteGate = writeGate
	st := stamper.NewService(store.DB, stamper.Options{
		Keys:      &FeedKeySource{Service: svc},
		WriteGate: writeGate,
	})
	return &ChunkRegistryFeedUpdater{Keys: svc, Store: store, Chunks: chunks, Stamps: st, Reader: reader}
}

// TestFeedSignerTwoIndependentStoresCreateOnlyRaceOneWinner proves the chunk
// create-only contract end to end across TWO INDEPENDENT signer Stores (separate
// on-disk durable databases — process-like) sharing ONE chunk feed store. Both
// signers see the repository feed absent and race a create-only update
// concurrently (no serialization); exactly one wins, the loser is mapped to a
// generation conflict (never a success and never an overwrite), the shared chunk
// feed carries the winner's reference at sequence zero, and the durable
// feed-created records are checked on BOTH databases.
func TestFeedSignerTwoIndependentStoresCreateOnlyRaceOneWinner(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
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

	// Shared chunk feed backend with a deterministic first-wins barrier on the
	// contested index-zero repository-feed address.
	topicHex := topicHexOf(t, wA.repoTopic)
	chunks := &contestedChunkStore{
		Memory:    chunkstore.NewMemory(),
		contested: repoFeedIndexZeroAddr(t, ownerHex, topicHex),
		barrier:   newPutBarrier(),
	}
	reader := &docstore.FeedReader{Store: chunks}
	updA := newChunkRaceUpdater(t, storeA, chunks, reader)
	updB := newChunkRaceUpdater(t, storeB, chunks, reader)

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

	// The shared chunk feed carries exactly one winner's reference at sequence
	// zero — never advanced, never overwritten.
	latest, err := reader.LatestHex(ctx, ownerHex, topicHex)
	if err != nil {
		t.Fatalf("read back repo feed: %v", err)
	}
	if latest.Index != 0 {
		t.Fatalf("created feed must stay at sequence 0 (no advancement), got index %d", latest.Index)
	}
	got := latest.Ref.String()
	if got != refHex('a') && got != refHex('d') {
		t.Fatalf("final feed must carry ONE winner's reference, got %q", got)
	}

	// Both durable databases: whichever store won has a DONE feed-created
	// record carrying its own reference; the loser is left PENDING carrying its
	// own reference and is never falsely marked done at the winning ref.
	stateA, refA, foundA, err := storeA.FeedCreated(ctx, wA.registry.ID, topicHex)
	if err != nil {
		t.Fatalf("read A feed-created: %v", err)
	}
	stateB, refB, foundB, err := storeB.FeedCreated(ctx, wB.registry.ID, topicHex)
	if err != nil {
		t.Fatalf("read B feed-created: %v", err)
	}
	if !foundA || !foundB {
		t.Fatalf("both stores must hold a feed-created record: A found=%v B found=%v", foundA, foundB)
	}
	doneCount := 0
	if stateA == FeedCreateDone {
		doneCount++
		if refA != refHex('a') {
			t.Fatalf("winner A must be done with its own ref, got %q", refA)
		}
	}
	if stateB == FeedCreateDone {
		doneCount++
		if refB != refHex('d') {
			t.Fatalf("winner B must be done with its own ref, got %q", refB)
		}
	}
	if doneCount != 1 {
		t.Fatalf("exactly one store must be done, got %d (A=%q B=%q)", doneCount, stateA, stateB)
	}
	// The loser stays pending with its OWN ref (never done at the winning ref).
	if stateA == FeedCreatePending && refA != refHex('a') {
		t.Fatalf("loser A must stay pending with its own ref, got %q", refA)
	}
	if stateB == FeedCreatePending && refB != refHex('d') {
		t.Fatalf("loser B must stay pending with its own ref, got %q", refB)
	}
	// The winner's done ref is exactly the ref the shared feed carries.
	if stateA == FeedCreateDone && refA != got {
		t.Fatalf("winner ref %q must equal the feed ref %q", refA, got)
	}
	if stateB == FeedCreateDone && refB != got {
		t.Fatalf("winner ref %q must equal the feed ref %q", refB, got)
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

// compile-time assertions: the reader is the production resolver.
var _ FeedResolver = (*docstore.FeedReader)(nil)
