package controlplane

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"path/filepath"
	"strconv"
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
	"github.com/uncloud-registry/registry/internal/spec"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// ---------------------------------------------------------------------------
// Task 3.11 review round 1 (finding 3): the legacy Bee integration tests that
// proved the two-independent-store create-only race and the authoritative
// feed-read-back provisioning were removed with the Bee backend. Port them to
// the chunk backend (chunkstore.Memory), exercising the REAL FeedSigner and
// the production ChunkRegistryFeedUpdater — no Bee node, no network.
//
// Task 3.11 review round 3 (finding 3): round 2 fabricated first-wins gateway
// semantics and raced two databases — neither is a supported production
// configuration. That version used ONE file-backed database but TWO Store
// handles (the second without the production shared WriteGate) and counted
// attempted updater calls rather than actual chunk-store writes.
//
// Task 3.11 review round 4 (finding B): the fixture is now production-shaped:
// ONE shared Store and ONE shared WriteGate for BOTH concurrent commit callers
// (the production assembly is one process/database/gate). The counter is
// installed BELOW ChunkRegistryFeedUpdater — on the chunk store itself — and
// counts the actual repository-feed SOC Put boundary (the stamp-policy setup
// write is excluded by resetting the counter after setup). The loser must be
// one of the two precise supported classes (a claim collision → backend, or a
// genuine generation race → generation conflict); the unrelated permanent
// operation-ID errFeedSignerConflict class is rejected. The low-level lost-slot
// classification (ErrFeedAlreadyExists) remains covered, separately and
// synthetically, by docstore's TestFeedWriterCreateOnlyRace — never claimed
// here as gateway behaviour.
//
// Task 3.11 review round 5 (finding 2): both callers now use the PRODUCTION
// PublicationID-bearing protocol (a non-empty PublicationID and the derived
// attempt/operation ID via publish.ComputeCommitAttemptID), exactly as the
// production internal commit endpoint requires — never the legacy
// PublicationID-empty path the HTTP handler rejects before the signer is ever
// reached. The loser is accepted ONLY when it is the precise claim-collision
// identity (errFeedSignerClaimBusy) or a genuine generation conflict
// (errFeedSignerGenerationConflict); a generic errFeedSignerBackend that is NOT
// the precise claim-busy classification fails the test. Publication-execution
// state is asserted for both callers alongside the signer-operation and
// feed-created state.
// ---------------------------------------------------------------------------

// raceSeqIndex is a local copy of the sequence-feed index (8-byte big-endian
// uint64) so this test can compute the exact SOC address of the repository
// feed's index-0 update without importing docstore's unexported index type.
type raceSeqIndex uint64

func (i raceSeqIndex) MarshalBinary() ([]byte, error) {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(i))
	return b, nil
}

func (i raceSeqIndex) Next(_ int64, _ uint64) feeds.Index { return i + 1 }

func (i raceSeqIndex) String() string { return strconv.FormatUint(uint64(i), 10) }

var _ feeds.Index = raceSeqIndex(0)

// countingChunkStore sits BELOW ChunkRegistryFeedUpdater (it is the
// chunkstore.Store the updater's stamping putter writes through) and records
// every actual chunk Put by address. This counts the true network write
// boundary, not attempted updater invocations.
type countingChunkStore struct {
	inner *chunkstore.Memory
	mu    sync.Mutex
	puts  map[string]int
}

var _ chunkstore.Store = (*countingChunkStore)(nil)

func newCountingChunkStore(inner *chunkstore.Memory) *countingChunkStore {
	return &countingChunkStore{inner: inner, puts: map[string]int{}}
}

func (c *countingChunkStore) Put(ctx context.Context, ch swarm.Chunk) error {
	c.mu.Lock()
	c.puts[ch.Address().String()]++
	c.mu.Unlock()
	return c.inner.Put(ctx, ch)
}

func (c *countingChunkStore) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	return c.inner.Get(ctx, a)
}

// putsAt returns how many Put calls landed at address a.
func (c *countingChunkStore) putsAt(a swarm.Address) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.puts[a.String()]
}

// putsTotal returns the total number of Put calls recorded so far.
func (c *countingChunkStore) putsTotal() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, v := range c.puts {
		n += v
	}
	return n
}

// reset clears the counter so setup writes (e.g. the stamp-policy feed) are
// excluded from the measured boundary.
func (c *countingChunkStore) reset() {
	c.mu.Lock()
	c.puts = map[string]int{}
	c.mu.Unlock()
}

// TestFeedSignerChunkConcurrentFirstPushesOneNetworkWrite proves the SUPPORTED
// chunk concurrency contract end to end over the production-shaped assembly:
// ONE shared Store and ONE shared WriteGate, driven by the ONE production
// ChunkRegistryFeedUpdater. Two independent commit callers (distinct
// operations, same ready registry, absent repository feed, both expecting
// generation zero) race concurrently. The durable per-(registry, topic) claim
// admits exactly one actual network feed write; exactly one create succeeds;
// the other receives one of the two precise supported loser classes; the feed
// stays at sequence zero carrying the winner's reference; and the durable
// feed-created record and signer operations agree with the published winner.
func TestFeedSignerChunkConcurrentFirstPushesOneNetworkWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// ONE production-shaped shared Store and ONE shared WriteGate for both
	// callers (the production assembly is one process/database/gate).
	dbPath := filepath.Join(t.TempDir(), "chunk-race.db")
	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if _, err := store.DB.ExecContext(ctx, `pragma busy_timeout = 10000`); err != nil {
		t.Fatalf("busy_timeout: %v", err)
	}
	writeGate := &sync.Mutex{}
	store.WriteGate = writeGate

	// The chunk feed updater authenticates the feed owner against the registry
	// key's derived Ethereum address, so derive the owner from the key.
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

	batch := refHex('c') // 64-hex postage batch the registry stamps with
	fxA := simpleArtifact(t, '1', '2', '3', 100, 100)
	fxB := simpleArtifact(t, '4', '5', '6', 200, 200)

	// Build the world for operation A over the shared store: ONE ready
	// registry, the current repo doc, op A's target doc/artifact, and the
	// stamp policy doc.
	reqA := validCommitReq(1, batch)
	reqA.Owner = "0x" + ownerHex
	reqA.Reference = refHex('a')
	w := newFeedTestWorldWithKey(t, store, ownerHex, keyBytes, reqA, feedDocSet{
		currentRef: refHex('b'), currentGen: 0, targetRef: refHex('a'), targetGen: 1, stampRef: batch,
		targetTags: map[string]string{"latest": "sha256:" + refHex('a')}, artifact: &fxA,
	})
	reqA.RegistryID = w.registry.ID
	reqA.Topic = w.repoTopic
	// Production protocol: a non-empty PublicationID plus the derived attempt
	// id. The world above seeded the target document's provenance entry and the
	// preflight binding under reqA.OperationID ("op-1"), which is reused here as
	// the stable PublicationID, exactly as the production internal commit
	// endpoint requires.
	reqA.PublicationID = reqA.OperationID
	reqA.OperationID = publish.ComputeCommitAttemptID(reqA.PublicationID, reqA.RegistryID, reqA.Owner, reqA.Topic, reqA.Reference, reqA.ExpectedGeneration)

	// Seed operation B's target on the SAME registry/store: its immutable doc,
	// its artifact body, and its durable publication binding.
	reqB := validCommitReq(w.registry.ID, batch)
	reqB.Owner = "0x" + ownerHex
	reqB.Reference = refHex('d')
	reqB.Topic = w.repoTopic
	reqB.PublicationID = "op-2"
	w.docs.Documents[refHex('d')] = transitionDoc(t, testRepo, 1,
		map[string]string{"latest": fxB.digest},
		map[string]spec.TagPublication{"latest": {OperationID: reqB.PublicationID, Generation: 1, Digest: fxB.digest}},
		map[string]spec.ManifestDescriptor{fxB.digest: fxB.manifest},
		fxB.blobDescs)
	w.bytes.serve(fxB.manifest.SwarmRef, fxB.body)
	if _, err := store.ReservePublicationBinding(ctx, reqB.PublicationID, w.registry.ID,
		NormalizePublicationBindingHash(w.registry.ID, "0x"+ownerHex, testRepo, "latest", fxB.digest)); err != nil {
		t.Fatalf("seed binding op-2: %v", err)
	}
	reqB.OperationID = publish.ComputeCommitAttemptID(reqB.PublicationID, reqB.RegistryID, reqB.Owner, reqB.Topic, reqB.Reference, reqB.ExpectedGeneration)

	// The registry owns the postage batch it stamps with.
	rawBat, err := hex.DecodeString(batch)
	if err != nil {
		t.Fatalf("decode batch: %v", err)
	}
	var batchID [32]byte
	copy(batchID[:], rawBat)
	exp := time.Now().Add(24 * time.Hour)
	insertStampBatch(t, store.DB, batchID, w.registry.ID, 20, &exp)

	// The production feed backend: ONE chunk store (instrumented BELOW the
	// updater), ONE ChunkRegistryFeedUpdater over the shared database, ONE
	// shared WriteGate.
	chunks := chunkstore.NewMemory()
	counting := newCountingChunkStore(chunks)
	reader := &docstore.FeedReader{Store: counting, LookupTimeout: 10 * time.Second}
	svc := &Service{Store: store, FeedKeys: newTestFeedKeyCipherForStore(t)}
	st := stamper.NewService(store.DB, stamper.Options{
		Keys:      &FeedKeySource{Service: svc},
		WriteGate: writeGate,
	})
	upd := &ChunkRegistryFeedUpdater{Keys: svc, Store: store, Chunks: counting, Stamps: st, Reader: reader}

	// Seed the stamp policy feed via the REAL updater (a create) so batch
	// validation resolves. It is a create-only write; the repo feed stays
	// absent.
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.stampFeed, batch, batch, true); err != nil {
		t.Fatalf("seed stamp policy feed: %v", err)
	}
	// Exclude the stamp-policy setup write: from here on, the ONLY chunk Put
	// that may occur is the repository-feed write under test.
	counting.reset()

	// The repository feed must be absent before the race.
	_, topicHex, err := publish.ParseCanonicalFeed(w.repoTopic)
	if err != nil {
		t.Fatalf("parse repo topic: %v", err)
	}
	if _, err := reader.ResolveFeed(ctx, w.repoTopic); !errors.Is(err, resolve.ErrFeedNotFound) {
		t.Fatalf("repo feed must be absent before the race, got %v", err)
	}

	// The exact SOC address of the repository feed's index-0 update: the
	// actual network write boundary this test counts.
	topicBytes, err := hex.DecodeString(topicHex)
	if err != nil {
		t.Fatalf("decode topic: %v", err)
	}
	repoIdx0, err := feeds.New(topicBytes, common.HexToAddress(ownerHex)).Update(raceSeqIndex(0)).Address()
	if err != nil {
		t.Fatalf("repo feed index-0 address: %v", err)
	}

	// Both callers share the ONE production-shaped FeedSigner over the shared
	// store/updater (one service, two concurrent commit callers).
	w.signer.Feeds = upd
	w.signer.ResolveFeeds = reader

	// Synchronise both callers before commit, then let the durable claim decide.
	type outcome struct {
		pubID     string
		attemptID string
		ref       string
		err       error
	}
	results := make([]outcome, 2)
	var start sync.WaitGroup
	start.Add(1)
	var done sync.WaitGroup
	done.Add(2)
	run := func(i int, req publish.FeedCommitRequest) {
		defer done.Done()
		start.Wait()
		_, err := w.signer.Commit(ctx, req)
		results[i] = outcome{
			pubID:     req.PublicationID,
			attemptID: req.OperationID,
			ref:       publish.CanonicalReference(req.Reference),
			err:       err,
		}
	}
	go run(0, reqA)
	go run(1, reqB)
	start.Done()
	done.Wait()

	// Exactly one create succeeds; the other gets EXACTLY one of the two
	// precise supported loser classes (the durable claim collision
	// errFeedSignerClaimBusy, or a genuine generation race
	// errFeedSignerGenerationConflict) — never the unrelated permanent
	// operation-ID errFeedSignerConflict class, never a generic backend error,
	// never a success.
	successes := 0
	var loser *outcome
	for i := range results {
		if results[i].err == nil {
			successes++
		} else {
			loser = &results[i]
		}
	}
	if successes != 1 {
		t.Fatalf("exactly one concurrent first push must succeed, got %d", successes)
	}
	if loser == nil {
		t.Fatal("the other concurrent first push must not also succeed")
	}
	if errors.Is(loser.err, errFeedSignerConflict) {
		t.Fatalf("loser must not be the unrelated operation-ID conflict class, got %v", loser.err)
	}
	// The loser must be EXACTLY one of the two precise supported classes: the
	// durable claim collision (errFeedSignerClaimBusy) or a genuine generation
	// conflict (errFeedSignerGenerationConflict). A generic backend error that
	// is not the precise claim-busy classification must fail.
	if !errors.Is(loser.err, errFeedSignerClaimBusy) && !errors.Is(loser.err, errFeedSignerGenerationConflict) {
		t.Fatalf("loser must be the precise claim collision (errFeedSignerClaimBusy) or a generation race (errFeedSignerGenerationConflict), got %v", loser.err)
	}

	// The durable (registry, topic) claim admitted exactly ONE actual network
	// write, and it landed at the repository feed's index-0 SOC boundary.
	if got := counting.putsTotal(); got != 1 {
		t.Fatalf("exactly one network feed write must occur after setup, got %d", got)
	}
	if got := counting.putsAt(repoIdx0); got != 1 {
		t.Fatalf("exactly one write must land at the repository feed index-0 address, got %d", got)
	}

	// The feed stays at sequence zero carrying the winner's reference.
	latest, err := reader.LatestHex(ctx, ownerHex, topicHex)
	if err != nil {
		t.Fatalf("read back repo feed: %v", err)
	}
	if latest.Index != 0 {
		t.Fatalf("created feed must stay at sequence 0 (no advancement), got index %d", latest.Index)
	}
	winnerRef := latest.Ref.String()
	var winner *outcome
	if results[0].err == nil {
		winner = &results[0]
	} else {
		winner = &results[1]
	}
	if publish.CanonicalReference(winnerRef) != winner.ref {
		t.Fatalf("feed carries %q but the winner published %q", winnerRef, winner.ref)
	}

	// Durable state agrees with the published winner: exactly one signer
	// operation is succeeded (carrying the feed ref); the loser stays pending.
	// Operations are keyed by the DERIVED attempt id (the production wire
	// identity), not the PublicationID.
	states := map[string]FeedSignerOperation{}
	for _, o := range results {
		state, err := store.GetFeedSignerOperation(ctx, o.attemptID)
		if err != nil {
			t.Fatalf("load operation %s: %v", o.attemptID, err)
		}
		states[o.attemptID] = state
	}
	if states[winner.attemptID].State != FeedSignerOpSucceeded {
		t.Fatalf("winner operation %s must be succeeded, got %q", winner.attemptID, states[winner.attemptID].State)
	}
	if states[loser.attemptID].State != FeedSignerOpPending {
		t.Fatalf("losing operation %s must stay pending, got %q", loser.attemptID, states[loser.attemptID].State)
	}

	// Publication-execution state agrees too: the winner's logical publication
	// terminated succeeded under exactly its attempt id; the loser's did NOT.
	execs := map[string]PublicationExecution{}
	for _, o := range results {
		exec, err := store.GetPublicationExecution(ctx, o.pubID)
		if err != nil {
			t.Fatalf("load publication execution %s: %v", o.pubID, err)
		}
		execs[o.pubID] = exec
	}
	winnerExec := execs[winner.pubID]
	if winnerExec.State != PublicationExecutionSucceeded || winnerExec.AttemptID != winner.attemptID {
		t.Fatalf("winner publication execution must be succeeded under attempt %s, got %+v", winner.attemptID, winnerExec)
	}
	if execs[loser.pubID].State == PublicationExecutionSucceeded {
		t.Fatalf("losing publication execution must not be succeeded, got %+v", execs[loser.pubID])
	}

	// The durable create record is DONE at the winner's reference.
	state, ref, found, err := store.FeedCreated(ctx, w.registry.ID, topicHex)
	if err != nil {
		t.Fatalf("read feed-created: %v", err)
	}
	if !found || state != FeedCreateDone {
		t.Fatalf("feed-created record must be done, got found=%v state=%q", found, state)
	}
	if publish.CanonicalReference(ref) != winner.ref {
		t.Fatalf("feed-created ref %q must equal the winner's %q", ref, winner.ref)
	}
}

// compile-time assertion: the reader used by the production updater is the
// production feed resolver.
var _ FeedResolver = (*docstore.FeedReader)(nil)
