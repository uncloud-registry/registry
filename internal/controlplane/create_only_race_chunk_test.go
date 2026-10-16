package controlplane

import (
	"context"
	"encoding/hex"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/crypto"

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
// Task 3.11 review round 3 (finding 3): round 2's test fabricated first-wins
// gateway semantics (a contested store that DROPS the second same-address SOC
// write) and raced TWO independent databases — neither is a supported
// production configuration (live gateways give no first-writer-wins slot for a
// single-owner chunk, and production enforces one process/database). It did not
// prove a real guarantee. This version exercises the SUPPORTED path instead:
// ONE file-backed database with two independent Store handles (process-like),
// driven by the ONE production-shared stamper/updater, with independent commit
// callers synchronised before commit but not serialised by the test. A counting
// wrapper BELOW the production updater proves the durable (registry, topic)
// claim holds exactly one network feed write. The low-level lost-slot
// classification (ErrFeedAlreadyExists) remains covered, separately and
// synthetically, by docstore's TestFeedWriterCreateOnlyRace — never claimed
// here as gateway behaviour.
// ---------------------------------------------------------------------------

// TestFeedSignerChunkConcurrentFirstPushesOneNetworkWrite proves the SUPPORTED
// chunk concurrency contract end to end: two independent commit callers
// (distinct operations, same ready registry, absent repository feed, both
// expecting generation zero) race over ONE file-backed database and the ONE
// production ChunkRegistryFeedUpdater. The durable per-(registry, topic) claim
// admits exactly one network feed write; exactly one create succeeds; the other
// receives the production conflict/backoff result; the feed stays at sequence
// zero carrying the winner's reference; and the durable feed-created record and
// signer operations agree with the published winner.
func TestFeedSignerChunkConcurrentFirstPushesOneNetworkWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// ONE file-backed database, TWO independent Store handles (process-like).
	dbPath := filepath.Join(t.TempDir(), "chunk-race.db")
	storeA, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("open store A: %v", err)
	}
	storeB, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("open store B: %v", err)
	}
	for i, s := range []*Store{storeA, storeB} {
		if _, err := s.DB.ExecContext(ctx, `pragma busy_timeout = 10000`); err != nil {
			t.Fatalf("busy_timeout %d: %v", i, err)
		}
	}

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

	// Build the world for operation A over storeA: ONE ready registry, the
	// current repo doc, op A's target doc/artifact, and the stamp policy doc.
	reqA := validCommitReq(1, batch)
	reqA.Owner = "0x" + ownerHex
	reqA.Reference = refHex('a')
	w := newFeedTestWorldWithKey(t, storeA, ownerHex, keyBytes, reqA, feedDocSet{
		currentRef: refHex('b'), currentGen: 0, targetRef: refHex('a'), targetGen: 1, stampRef: batch,
		targetTags: map[string]string{"latest": "sha256:" + refHex('a')}, artifact: &fxA,
	})
	reqA.RegistryID = w.registry.ID
	reqA.Topic = w.repoTopic

	// Seed operation B's target on the SAME registry/store: its immutable doc,
	// its artifact body, and its durable publication binding.
	reqB := validCommitReq(w.registry.ID, batch)
	reqB.Owner = "0x" + ownerHex
	reqB.OperationID = "op-2"
	reqB.Reference = refHex('d')
	reqB.Topic = w.repoTopic
	w.docs.Documents[refHex('d')] = transitionDoc(t, testRepo, 1,
		map[string]string{"latest": fxB.digest},
		map[string]spec.TagPublication{"latest": {OperationID: "op-2", Generation: 1, Digest: fxB.digest}},
		map[string]spec.ManifestDescriptor{fxB.digest: fxB.manifest},
		fxB.blobDescs)
	w.bytes.serve(fxB.manifest.SwarmRef, fxB.body)
	if _, err := storeA.ReservePublicationBinding(ctx, "op-2", w.registry.ID,
		NormalizePublicationBindingHash(w.registry.ID, "0x"+ownerHex, testRepo, "latest", fxB.digest)); err != nil {
		t.Fatalf("seed binding op-2: %v", err)
	}

	// The registry owns the postage batch it stamps with.
	rawBat, err := hex.DecodeString(batch)
	if err != nil {
		t.Fatalf("decode batch: %v", err)
	}
	var batchID [32]byte
	copy(batchID[:], rawBat)
	exp := time.Now().Add(24 * time.Hour)
	insertStampBatch(t, storeA.DB, batchID, w.registry.ID, 20, &exp)

	// The production shared feed backend: ONE chunk store (no fabrication),
	// ONE ChunkRegistryFeedUpdater over the shared database.
	chunks := chunkstore.NewMemory()
	reader := &docstore.FeedReader{Store: chunks, LookupTimeout: 10 * time.Second}
	writeGate := &sync.Mutex{}
	storeA.WriteGate = writeGate
	svc := &Service{Store: storeA, FeedKeys: newTestFeedKeyCipherForStore(t)}
	st := stamper.NewService(storeA.DB, stamper.Options{
		Keys:      &FeedKeySource{Service: svc},
		WriteGate: writeGate,
	})
	upd := &ChunkRegistryFeedUpdater{Keys: svc, Store: storeA, Chunks: chunks, Stamps: st, Reader: reader}

	// Seed the stamp policy feed via the REAL updater (a create) so batch
	// validation resolves. It is a create-only write; the repo feed stays absent.
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.stampFeed, batch, batch, true); err != nil {
		t.Fatalf("seed stamp policy feed: %v", err)
	}

	// Instrument BELOW the updater: every actual network feed write goes through
	// this counter, shared by both callers.
	counting := &countingFeedUpdater{inner: upd}

	w.signer.Feeds = counting
	w.signer.ResolveFeeds = reader
	signerB := &FeedSigner{Store: storeB, Feeds: counting, ResolveFeeds: reader, Docs: w.docs, Bytes: w.bytes}

	// The repository feed must be absent before the race.
	_, topicHex, err := publish.ParseCanonicalFeed(w.repoTopic)
	if err != nil {
		t.Fatalf("parse repo topic: %v", err)
	}
	if _, err := reader.ResolveFeed(ctx, w.repoTopic); !errors.Is(err, resolve.ErrFeedNotFound) {
		t.Fatalf("repo feed must be absent before the race, got %v", err)
	}

	// Synchronise both callers before commit, then let the durable claim decide.
	type outcome struct {
		opID string
		ref  string
		err  error
	}
	results := make([]outcome, 2)
	var start sync.WaitGroup
	start.Add(1)
	var done sync.WaitGroup
	done.Add(2)
	run := func(i int, s *FeedSigner, req publish.FeedCommitRequest) {
		defer done.Done()
		start.Wait()
		_, err := s.Commit(ctx, req)
		results[i] = outcome{opID: req.OperationID, ref: publish.CanonicalReference(req.Reference), err: err}
	}
	go run(0, w.signer, reqA)
	go run(1, signerB, reqB)
	start.Done()
	done.Wait()

	// Exactly one create succeeds; the other gets a production conflict/backoff
	// class (a distinct-operation claim collision -> backend-retryable, or a lost
	// race observed as a generation conflict) — never a success, never malformed.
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
	if !errors.Is(loser.err, errFeedSignerGenerationConflict) &&
		!errors.Is(loser.err, errFeedSignerBackend) &&
		!errors.Is(loser.err, errFeedSignerConflict) {
		t.Fatalf("the losing push must fail with a production conflict/backoff class, got %v", loser.err)
	}

	// The durable (registry, topic) claim admitted exactly ONE network write.
	if got := counting.count(); got != 1 {
		t.Fatalf("exactly one network feed write must occur, got %d", got)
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
	stateA, err := storeA.GetFeedSignerOperation(ctx, "op-1")
	if err != nil {
		t.Fatalf("load op-1: %v", err)
	}
	stateB, err := storeA.GetFeedSignerOperation(ctx, "op-2")
	if err != nil {
		t.Fatalf("load op-2: %v", err)
	}
	ops := map[string]FeedSignerOperation{"op-1": stateA, "op-2": stateB}
	if ops[winner.opID].State != FeedSignerOpSucceeded {
		t.Fatalf("winner operation %s must be succeeded, got %q", winner.opID, ops[winner.opID].State)
	}
	if ops[loser.opID].State != FeedSignerOpPending {
		t.Fatalf("losing operation %s must stay pending, got %q", loser.opID, ops[loser.opID].State)
	}

	// The durable create record is DONE at the winner's reference.
	state, ref, found, err := storeA.FeedCreated(ctx, w.registry.ID, topicHex)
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
