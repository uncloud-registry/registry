package controlplane

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// randHexN returns n random bytes as lowercase hex.
func randHexN(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return hex.EncodeToString(b)
}

// chunkFeedWorld is a real SQLite + real stamper fixture for the control-plane
// chunk-network feed updater. The feed owner is the registry key's Ethereum
// address, so signed feeds authenticate.
type chunkFeedWorld struct {
	store    *Store
	service  *Service
	stamper  *stamper.Service
	registry Registry
	owner    string // 40 lowercase hex feed owner (no 0x)
	batch    string // 64 hex batch id
	feed     string // canonical feed://<owner>/<topic>
	topic    string // 64 hex topic
}

func newChunkFeedWorld(t *testing.T) *chunkFeedWorld {
	t.Helper()
	w := newStampWorld(t)
	var batchID [32]byte
	if _, err := rand.Read(batchID[:]); err != nil {
		t.Fatalf("rand batch: %v", err)
	}
	exp := time.Now().Add(24 * time.Hour)
	insertStampBatch(t, w.store.DB, batchID, w.registry.ID, 20, &exp)
	owner := hex.EncodeToString(w.owner)
	topic := randHexN(t, 32)
	return &chunkFeedWorld{
		store:    w.store,
		service:  w.service,
		stamper:  w.stamper,
		registry: w.registry,
		owner:    owner,
		batch:    hex.EncodeToString(batchID[:]),
		feed:     "feed://" + owner + "/" + topic,
		topic:    topic,
	}
}

func (w *chunkFeedWorld) updater(chunks chunkstore.Store, reader *docstore.FeedReader) *ChunkRegistryFeedUpdater {
	return &ChunkRegistryFeedUpdater{
		Keys:   w.service,
		Store:  w.store,
		Chunks: chunks,
		Stamps: w.stamper,
		Reader: reader,
	}
}

type blockingPutStore struct {
	inner   *chunkstore.Memory
	mu      sync.Mutex
	armed   bool
	blocked bool
	entered chan struct{}
	release chan struct{}
}

func newBlockingPutStore() *blockingPutStore {
	return &blockingPutStore{
		inner:   chunkstore.NewMemory(),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (s *blockingPutStore) arm() {
	s.mu.Lock()
	s.armed = true
	s.mu.Unlock()
}

func (s *blockingPutStore) Put(ctx context.Context, ch swarm.Chunk) error {
	s.mu.Lock()
	block := s.armed && !s.blocked
	if block {
		s.blocked = true
		close(s.entered)
	}
	s.mu.Unlock()
	if block {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.release:
		}
	}
	return s.inner.Put(ctx, ch)
}

func (s *blockingPutStore) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	return s.inner.Get(ctx, a)
}

// countingStore wraps a Memory and counts Gets and Puts.
type countingStore struct {
	inner *chunkstore.Memory
	mu    sync.Mutex
	gets  int
	puts  int
}

func newCountingStore() *countingStore { return &countingStore{inner: chunkstore.NewMemory()} }

func (c *countingStore) Put(ctx context.Context, ch swarm.Chunk) error {
	c.mu.Lock()
	c.puts++
	c.mu.Unlock()
	return c.inner.Put(ctx, ch)
}

func (c *countingStore) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	c.mu.Lock()
	c.gets++
	c.mu.Unlock()
	return c.inner.Get(ctx, a)
}

func (c *countingStore) counts() (gets, puts int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gets, c.puts
}

// hidingStore wraps a Memory, counting Gets/Puts and optionally hiding every
// Get behind storage.ErrNotFound (a gateway that hides a head).
type hidingStore struct {
	inner *chunkstore.Memory
	mu    sync.Mutex
	hide  bool
	gets  int
	puts  int
}

func newHidingStore(hide bool) *hidingStore {
	return &hidingStore{inner: chunkstore.NewMemory(), hide: hide}
}

func (h *hidingStore) setHide(v bool) {
	h.mu.Lock()
	h.hide = v
	h.mu.Unlock()
}

func (h *hidingStore) Put(ctx context.Context, ch swarm.Chunk) error {
	h.mu.Lock()
	h.puts++
	h.mu.Unlock()
	return h.inner.Put(ctx, ch)
}

func (h *hidingStore) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	h.mu.Lock()
	h.gets++
	hide := h.hide
	h.mu.Unlock()
	if hide {
		return nil, storage.ErrNotFound
	}
	return h.inner.Get(ctx, a)
}

func (h *hidingStore) counts() (gets, puts int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.gets, h.puts
}

// storeThenFail stores every chunk into a Memory and then returns an error,
// modelling a put whose outcome is ambiguous: it may have committed.
type storeThenFail struct {
	inner *chunkstore.Memory
	mu    sync.Mutex
	puts  int
}

func (s *storeThenFail) Put(ctx context.Context, ch swarm.Chunk) error {
	s.mu.Lock()
	s.puts++
	s.mu.Unlock()
	if err := s.inner.Put(ctx, ch); err != nil {
		return err
	}
	return errors.New("ambiguous store failure")
}

func (s *storeThenFail) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	return s.inner.Get(ctx, a)
}

func (s *storeThenFail) putCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.puts
}

// failingKeysCountKeyAccess fails the test if the updater touches the key
// boundary, proving invalid input has zero key access.
type failingKeysCountKeyAccess struct {
	t *testing.T
}

func (f failingKeysCountKeyAccess) WithDecryptedFeedKey(_ context.Context, _ int64, _ func([]byte) error) error {
	f.t.Fatal("WithDecryptedFeedKey must not be called for invalid input")
	return nil
}

func TestChunkFeedUpdaterCreateThenUpdateThenReadBack(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	chunks := chunkstore.NewMemory()
	upd := w.updater(chunks, nil)
	reader := &docstore.FeedReader{Store: chunks}

	ref0 := randHexN(t, 32)
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, true); err != nil {
		t.Fatalf("create: %v", err)
	}
	upd0, err := reader.LatestHex(ctx, w.owner, w.topic)
	if err != nil {
		t.Fatalf("read after create: %v", err)
	}
	if upd0.Index != 0 || upd0.Ref.String() != ref0 {
		t.Fatalf("after create: index=%d ref=%s want 0/%s", upd0.Index, upd0.Ref, ref0)
	}

	ref1 := randHexN(t, 32)
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, ref1, w.batch, false); err != nil {
		t.Fatalf("update: %v", err)
	}
	upd1, err := reader.LatestHex(ctx, w.owner, w.topic)
	if err != nil {
		t.Fatalf("read after update: %v", err)
	}
	if upd1.Index != 1 || upd1.Ref.String() != ref1 {
		t.Fatalf("after update: index=%d ref=%s want 1/%s", upd1.Index, upd1.Ref, ref1)
	}
}

func TestChunkFeedUpdaterLeaseReclaimPreservesPolicyMutationFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	w := newChunkFeedWorld(t)
	if _, err := w.store.CreateMembership(ctx, Membership{
		RegistryID: w.registry.ID,
		UserID:     w.registry.OwnerUserID,
		Role:       RoleAdmin,
	}); err != nil {
		t.Fatalf("create owner membership: %v", err)
	}
	if err := w.store.MarkRegistryReady(ctx, w.registry.ID); err != nil {
		t.Fatalf("mark registry ready: %v", err)
	}
	if err := w.store.EnqueueRegistryPolicyUpdate(ctx, w.registry.ID); err != nil {
		t.Fatalf("enqueue policy update: %v", err)
	}

	chunks := newBlockingPutStore()
	reader := &docstore.FeedReader{Store: chunks}
	upd := w.updater(chunks, reader)
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, randHexN(t, 32), w.batch, true); err != nil {
		t.Fatalf("create feed: %v", err)
	}

	now := time.Now().UTC()
	jobsA, workerA, err := w.store.ClaimStalePublicationJobs(ctx, now, time.Second, 1)
	if err != nil || len(jobsA) != 1 {
		t.Fatalf("claim worker A: jobs=%d err=%v", len(jobsA), err)
	}
	if jobsA[0].Kind != PublicationKindAuth {
		t.Fatalf("worker A claimed %q, want auth", jobsA[0].Kind)
	}

	refA := randHexN(t, 32)
	if err := w.store.SetPublicationObjectRef(ctx, jobsA[0].ID, workerA, refA); err != nil {
		t.Fatalf("worker A object ref: %v", err)
	}
	chunks.arm()
	aFeedDone := make(chan error, 1)
	allowASet := make(chan struct{})
	aSetDone := make(chan error, 1)
	go func() {
		err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, refA, w.batch, false)
		aFeedDone <- err
		<-allowASet
		if err != nil {
			aSetDone <- err
			return
		}
		aSetDone <- w.store.SetPublicationFeedRef(ctx, jobsA[0].ID, workerA, refA)
	}()

	select {
	case <-chunks.entered:
	case <-ctx.Done():
		t.Fatal("worker A did not enter the external feed write")
	}

	jobsB, workerB, err := w.store.ClaimStalePublicationJobs(ctx, now.Add(2*time.Second), time.Second, 1)
	if err != nil || len(jobsB) != 1 || jobsB[0].ID != jobsA[0].ID {
		t.Fatalf("reclaim worker B: jobs=%v err=%v", jobsB, err)
	}

	refB := refA
	bDone := make(chan error, 1)
	go func() {
		if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, refB, w.batch, false); err != nil {
			bDone <- err
			return
		}
		if err := w.store.SetPublicationFeedRef(ctx, jobsB[0].ID, workerB, refB); err != nil {
			bDone <- err
			return
		}
		bDone <- w.store.CompletePublicationJob(ctx, jobsB[0].ID, workerB, now.Add(3*time.Second))
	}()

	select {
	case err := <-bDone:
		t.Fatalf("reclaimed worker passed the in-flight production feed lock: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	if _, err := w.store.UpdateRegistrySettingsAndEnqueuePolicy(ctx, w.registry.ID, true, w.batch); !errors.Is(err, errPolicyPublicationInFlight) {
		t.Fatalf("mutation while reclaimed worker waits = %v, want errPolicyPublicationInFlight", err)
	}

	close(chunks.release)
	if err := <-aFeedDone; err != nil {
		t.Fatalf("worker A feed write: %v", err)
	}
	if err := <-bDone; err != nil {
		t.Fatalf("worker B publish: %v", err)
	}
	close(allowASet)
	if err := <-aSetDone; !errors.Is(err, errLostClaim) {
		t.Fatalf("stale worker A settlement = %v, want errLostClaim", err)
	}

	latest, err := reader.LatestHex(ctx, w.owner, w.topic)
	if err != nil {
		t.Fatalf("read final feed: %v", err)
	}
	if latest.Index != 1 || latest.Ref.String() != refB {
		t.Fatalf("final feed = index %d ref %s, want serialized ref %s at index 1", latest.Index, latest.Ref, refB)
	}
	if _, err := w.store.UpdateRegistrySettingsAndEnqueuePolicy(ctx, w.registry.ID, true, w.batch); err != nil {
		t.Fatalf("mutation after reclaimed publication completes: %v", err)
	}
}

func TestChunkFeedUpdaterCreateTwiceSecondAlreadyExistsZeroPuts(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	chunks := newCountingStore()
	reader := &docstore.FeedReader{Store: chunks}
	upd := w.updater(chunks, reader)

	ref0 := randHexN(t, 32)
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, true); err != nil {
		t.Fatalf("first create: %v", err)
	}
	_, putsAfterFirst := chunks.counts()

	err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, randHexN(t, 32), w.batch, true)
	if !errors.Is(err, docstore.ErrFeedAlreadyExists) {
		t.Fatalf("second create: err = %v, want ErrFeedAlreadyExists", err)
	}
	_, putsAfterSecond := chunks.counts()
	if putsAfterSecond != putsAfterFirst {
		t.Fatalf("second create must do zero puts: before=%d after=%d", putsAfterFirst, putsAfterSecond)
	}
}

func TestChunkFeedUpdaterCreateRefusedByRecordWhenGatewayHidesHead(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	chunks := chunkstore.NewMemory()
	upd := w.updater(chunks, nil)

	ref0 := randHexN(t, 32)
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, true); err != nil {
		t.Fatalf("first create: %v", err)
	}

	// The gateway now hides EVERY head. The refusal must come from the durable
	// record, so the second create must touch neither the reader nor the putter.
	hidden := newHidingStore(true)
	upd2 := w.updater(hidden, &docstore.FeedReader{Store: hidden})
	err := upd2.UpdateRegistryFeed(ctx, w.registry, w.feed, randHexN(t, 32), w.batch, true)
	if !errors.Is(err, docstore.ErrFeedAlreadyExists) {
		t.Fatalf("create with hidden head: err = %v, want ErrFeedAlreadyExists", err)
	}
	gets, puts := hidden.counts()
	if gets != 0 || puts != 0 {
		t.Fatalf("record refusal must do zero chunk access: gets=%d puts=%d", gets, puts)
	}
}

func TestChunkFeedUpdaterUpdateBeforeCreateRefusedZeroPuts(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	chunks := newCountingStore()
	upd := w.updater(chunks, &docstore.FeedReader{Store: chunks})

	err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, randHexN(t, 32), w.batch, false)
	if err == nil {
		t.Fatal("update before create must be refused")
	}
	gets, puts := chunks.counts()
	if puts != 0 || gets != 0 {
		t.Fatalf("refusal must do zero chunk access: gets=%d puts=%d", gets, puts)
	}
}

func TestChunkFeedUpdaterAmbiguousFailureLeavesPendingThenSameRefIdempotent(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	mem := chunkstore.NewMemory()
	putter := &storeThenFail{inner: mem}
	read := &hidingStore{inner: mem, hide: true}
	upd := w.updater(putter, &docstore.FeedReader{Store: read})

	ref0 := randHexN(t, 32)
	err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, true)
	if !errors.Is(err, docstore.ErrOutcomeUnknown) {
		t.Fatalf("ambiguous create: err = %v, want ErrOutcomeUnknown", err)
	}
	if got := putter.putCount(); got != 1 {
		t.Fatalf("ambiguous create puts = %d, want 1", got)
	}
	state, _, found, ferr := w.store.FeedCreated(ctx, w.registry.ID, w.topic)
	if ferr != nil || !found || state != FeedCreatePending {
		t.Fatalf("record after ambiguous create: found=%v state=%q err=%v, want pending", found, state, ferr)
	}

	// The chunk really landed; reveal it and retry with the SAME ref.
	read.setHide(false)
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, true); err != nil {
		t.Fatalf("idempotent retry: %v", err)
	}
	if got := putter.putCount(); got != 1 {
		t.Fatalf("idempotent retry must not put again: puts=%d", got)
	}
	state, _, found, ferr = w.store.FeedCreated(ctx, w.registry.ID, w.topic)
	if ferr != nil || !found || state != FeedCreateDone {
		t.Fatalf("record after retry: found=%v state=%q err=%v, want done", found, state, ferr)
	}
}

func TestChunkFeedUpdaterAmbiguousFailureDifferentRefConflictsNoOverwrite(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	mem := chunkstore.NewMemory()
	putter := &storeThenFail{inner: mem}
	read := &hidingStore{inner: mem, hide: true}
	upd := w.updater(putter, &docstore.FeedReader{Store: read})

	ref0 := randHexN(t, 32)
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, true); !errors.Is(err, docstore.ErrOutcomeUnknown) {
		t.Fatalf("ambiguous create: err = %v, want ErrOutcomeUnknown", err)
	}

	read.setHide(false)
	ref1 := randHexN(t, 32)
	err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, ref1, w.batch, true)
	if !errors.Is(err, docstore.ErrFeedAlreadyExists) {
		t.Fatalf("different-ref retry: err = %v, want ErrFeedAlreadyExists", err)
	}
	if got := putter.putCount(); got != 1 {
		t.Fatalf("different-ref retry must not put: puts=%d", got)
	}
	latest, rerr := (&docstore.FeedReader{Store: putter}).LatestHex(ctx, w.owner, w.topic)
	if rerr != nil {
		t.Fatalf("read feed: %v", rerr)
	}
	if latest.Ref.String() != ref0 {
		t.Fatalf("feed must still hold the first ref: got %s want %s", latest.Ref, ref0)
	}
}

func TestChunkFeedUpdaterConcurrentCreatesExactlyOneWinner(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	chunks := newCountingStore()
	upd := w.updater(chunks, &docstore.FeedReader{Store: chunks})

	refs := []string{randHexN(t, 32), randHexN(t, 32)}
	errs := make([]error, len(refs))
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range refs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			errs[i] = upd.UpdateRegistryFeed(ctx, w.registry, w.feed, refs[i], w.batch, true)
		}(i)
	}
	close(start)
	wg.Wait()

	var wins, already int
	for _, err := range errs {
		switch {
		case err == nil:
			wins++
		case errors.Is(err, docstore.ErrFeedAlreadyExists):
			already++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if wins != 1 || already != 1 {
		t.Fatalf("concurrent creates: wins=%d alreadyExists=%d, want 1/1", wins, already)
	}
	_, puts := chunks.counts()
	if puts != 1 {
		t.Fatalf("exactly one put expected, got %d", puts)
	}
}

func TestChunkFeedUpdaterInvalidInputZeroKeyAccess(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	goodRef := randHexN(t, 32)
	goodFeed := w.feed
	goodBatch := w.batch

	cases := []struct {
		name  string
		feed  string
		ref   string
		batch string
	}{
		{"bad feed", "not-a-feed", goodRef, goodBatch},
		{"bad ref", goodFeed, "xyz", goodBatch},
		{"short ref", goodFeed, goodRef[:62], goodBatch},
		{"bad batch", goodFeed, goodRef, "nothex"},
		{"short batch", goodFeed, goodRef, goodBatch[:62]},
	}
	for _, tc := range cases {
		for _, createOnly := range []bool{true, false} {
			upd := &ChunkRegistryFeedUpdater{
				Keys:   failingKeysCountKeyAccess{t: t},
				Store:  w.store,
				Chunks: chunkstore.NewMemory(),
				Stamps: w.stamper,
			}
			err := upd.UpdateRegistryFeed(ctx, w.registry, tc.feed, tc.ref, tc.batch, createOnly)
			if err == nil {
				t.Fatalf("%s (createOnly=%v): expected an error", tc.name, createOnly)
			}
		}
	}
}

func TestChunkFeedUpdaterPendingRetryDifferentRefRefusedEvenWhenHeadHidden(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	mem := chunkstore.NewMemory()
	putter := &storeThenFail{inner: mem}
	read := &hidingStore{inner: mem, hide: true} // the gateway keeps hiding attempt A
	upd := w.updater(putter, &docstore.FeedReader{Store: read})

	refA := randHexN(t, 32)
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, refA, w.batch, true); !errors.Is(err, docstore.ErrOutcomeUnknown) {
		t.Fatalf("ambiguous create: err = %v, want ErrOutcomeUnknown", err)
	}
	refB := randHexN(t, 32)
	err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, refB, w.batch, true)
	if !errors.Is(err, docstore.ErrFeedAlreadyExists) {
		t.Fatalf("different ref while A is hidden: err = %v, want ErrFeedAlreadyExists", err)
	}
	if got := putter.putCount(); got != 1 {
		t.Fatalf("different-ref retry must not put: puts=%d, want 1", got)
	}
	read.setHide(false)
	latest, rerr := (&docstore.FeedReader{Store: mem}).LatestHex(ctx, w.owner, w.topic)
	if rerr != nil || latest.Ref.String() != refA {
		t.Fatalf("feed must still hold A: %v %v", latest.Ref, rerr)
	}
}

func TestChunkFeedUpdaterForeignHeadNeverMarksDone(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	mem := chunkstore.NewMemory()
	putter := &storeThenFail{inner: mem}
	read := &hidingStore{inner: mem, hide: true}
	upd := w.updater(putter, &docstore.FeedReader{Store: read})

	refA := randHexN(t, 32)
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, refA, w.batch, true); !errors.Is(err, docstore.ErrOutcomeUnknown) {
		t.Fatalf("ambiguous create: err = %v", err)
	}
	// Someone else advanced the feed to index 1 behind our back.
	read.setHide(false)
	other := &ChunkRegistryFeedUpdater{Keys: w.service, Store: w.store, Chunks: mem, Stamps: w.stamper, Reader: &docstore.FeedReader{Store: mem}}
	if err := w.store.CompleteFeedCreate(ctx, w.registry.ID, w.topic); err != nil {
		t.Fatalf("seed done: %v", err)
	}
	if err := other.UpdateRegistryFeed(ctx, w.registry, w.feed, randHexN(t, 32), w.batch, false); err != nil {
		t.Fatalf("advance: %v", err)
	}
	// Reset the record to pending (as if completion had been lost) and retry.
	if _, err := w.store.DB.ExecContext(ctx, `update feed_created set state='pending' where registry_id=? and topic=?`, w.registry.ID, w.topic); err != nil {
		t.Fatalf("reset: %v", err)
	}
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, refA, w.batch, true); !errors.Is(err, docstore.ErrFeedAlreadyExists) {
		t.Fatalf("retry over an advanced feed: err = %v, want ErrFeedAlreadyExists", err)
	}
	state, _, _, _ := w.store.FeedCreated(ctx, w.registry.ID, w.topic)
	if state != FeedCreatePending {
		t.Fatalf("a feed holding another update must not be marked done; state = %q", state)
	}
}

func TestChunkFeedUpdaterRegularRetryAfterAmbiguousDoesNotAppendTwice(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	mem := chunkstore.NewMemory()
	fail := &failAfterNPuts{inner: mem, okPuts: 1, hidden: map[string]bool{}}
	upd := w.updater(fail, &docstore.FeedReader{Store: fail})

	ref0, ref1 := randHexN(t, 32), randHexN(t, 32)
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, true); err != nil {
		t.Fatalf("create: %v", err)
	}
	// The update's put lands but reports failure, and the landed chunk is not
	// visible to the read-back on this attempt.
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, ref1, w.batch, false); !errors.Is(err, docstore.ErrOutcomeUnknown) {
		t.Fatalf("ambiguous update: err = %v, want ErrOutcomeUnknown", err)
	}
	putsAfter := fail.putCount()
	fail.reveal()
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, ref1, w.batch, false); err != nil {
		t.Fatalf("retry of the same update: %v", err)
	}
	if got := fail.putCount(); got != putsAfter {
		t.Fatalf("retry must reconcile, not re-put: puts %d -> %d", putsAfter, got)
	}
	latest, err := (&docstore.FeedReader{Store: mem}).LatestHex(ctx, w.owner, w.topic)
	if err != nil || latest.Index != 1 {
		t.Fatalf("head index = %d (%v), want 1: the update must not be appended twice", latest.Index, err)
	}
}

// failAfterNPuts stores every chunk but reports failure from put number
// okPuts+1 on; chunks from failed puts stay hidden from Get until reveal().
type failAfterNPuts struct {
	inner  *chunkstore.Memory
	mu     sync.Mutex
	puts   int
	okPuts int
	hidden map[string]bool
}

func (f *failAfterNPuts) reveal() {
	f.mu.Lock()
	f.hidden = map[string]bool{}
	f.mu.Unlock()
}

func (f *failAfterNPuts) Put(ctx context.Context, ch swarm.Chunk) error {
	f.mu.Lock()
	f.puts++
	n := f.puts
	f.mu.Unlock()
	if err := f.inner.Put(ctx, ch); err != nil {
		return err
	}
	if n > f.okPuts {
		f.mu.Lock()
		f.hidden[ch.Address().ByteString()] = true
		f.mu.Unlock()
		return errors.New("ambiguous store failure")
	}
	return nil
}
func (f *failAfterNPuts) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	f.mu.Lock()
	h := f.hidden[a.ByteString()]
	f.mu.Unlock()
	if h {
		return nil, storage.ErrNotFound
	}
	return f.inner.Get(ctx, a)
}
func (f *failAfterNPuts) putCount() int { f.mu.Lock(); defer f.mu.Unlock(); return f.puts }

func TestChunkFeedUpdaterErrorsAreDataFree(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	secret := "https://gw.secret.example/chunks/" + strings.Repeat("ab", 32) + " batch " + w.batch
	for _, createOnly := range []bool{true, false} {
		w := newChunkFeedWorld(t)
		mem := chunkstore.NewMemory()
		upd := w.updater(&leakyStore{inner: mem, msg: secret}, &docstore.FeedReader{Store: mem})
		if !createOnly {
			if err := w.updater(mem, &docstore.FeedReader{Store: mem}).UpdateRegistryFeed(ctx, w.registry, w.feed, randHexN(t, 32), w.batch, true); err != nil {
				t.Fatalf("seed create: %v", err)
			}
		}
		err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, randHexN(t, 32), w.batch, createOnly)
		if err == nil {
			t.Fatalf("createOnly=%v: expected an error", createOnly)
		}
		for _, leak := range []string{"gw.secret", "chunks/", w.batch, strings.Repeat("ab", 32)} {
			if strings.Contains(err.Error(), leak) {
				t.Fatalf("createOnly=%v: error leaks %q: %v", createOnly, leak, err)
			}
		}
	}
}

type leakyStore struct {
	inner *chunkstore.Memory
	msg   string
}

func (l *leakyStore) Put(context.Context, swarm.Chunk) error { return errors.New(l.msg) }
func (l *leakyStore) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	return l.inner.Get(ctx, a)
}

func TestChunkFeedUpdaterOwnerMismatchZeroKeyAccess(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	foreign := "feed://" + strings.Repeat("ab", 20) + "/" + w.topic
	for _, createOnly := range []bool{true, false} {
		upd := &ChunkRegistryFeedUpdater{Keys: failingKeysCountKeyAccess{t: t}, Store: w.store, Chunks: chunkstore.NewMemory(), Stamps: w.stamper}
		if err := upd.UpdateRegistryFeed(ctx, w.registry, foreign, randHexN(t, 32), w.batch, createOnly); err == nil {
			t.Fatalf("createOnly=%v: a feed owned by another address must be refused", createOnly)
		}
	}
}

// The signer treats a resolvable feed as existing and may return success
// without calling the updater, leaving the create record pending. The next
// non-create update must reconcile that record, not wedge forever.
func TestChunkFeedUpdaterRegularPromotesPendingWhenHeadIsTheRecordedCreate(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	mem := chunkstore.NewMemory()
	putter := &storeThenFail{inner: mem}
	hide := &hidingStore{inner: mem, hide: true}
	upd := w.updater(putter, &docstore.FeedReader{Store: hide})

	ref0, ref1 := randHexN(t, 32), randHexN(t, 32)
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, true); !errors.Is(err, docstore.ErrOutcomeUnknown) {
		t.Fatalf("ambiguous create: err = %v, want ErrOutcomeUnknown", err)
	}
	// The create landed; the signer sees it and never retries the create.
	hide.setHide(false)
	okPutter := w.updater(mem, &docstore.FeedReader{Store: mem})
	if err := okPutter.UpdateRegistryFeed(ctx, w.registry, w.feed, ref1, w.batch, false); err != nil {
		t.Fatalf("update over a pending record whose create landed: %v", err)
	}
	state, _, found, err := w.store.FeedCreated(ctx, w.registry.ID, w.topic)
	if err != nil || !found || state != FeedCreateDone {
		t.Fatalf("record: found=%v state=%q err=%v, want done", found, state, err)
	}
	latest, err := (&docstore.FeedReader{Store: mem}).LatestHex(ctx, w.owner, w.topic)
	if err != nil || latest.Index != 1 || latest.Ref.String() != ref1 {
		t.Fatalf("head = %+v (%v), want index 1 holding the update", latest, err)
	}
}

func TestChunkFeedUpdaterRegularRefusesPendingWhenHeadIsNotTheRecordedCreate(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	mem := chunkstore.NewMemory()
	upd := w.updater(mem, &docstore.FeedReader{Store: mem})

	recorded := randHexN(t, 32)
	if _, err := w.store.BeginFeedCreate(ctx, w.registry.ID, w.topic, recorded); err != nil {
		t.Fatal(err)
	}
	// Nothing landed: absent head, pending record.
	err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, randHexN(t, 32), w.batch, false)
	if err == nil {
		t.Fatal("update over a pending record with an absent head must be refused")
	}
	state, _, _, _ := w.store.FeedCreated(ctx, w.registry.ID, w.topic)
	if state != FeedCreatePending {
		t.Fatalf("record = %q, want still pending", state)
	}
	if _, perr := (&docstore.FeedReader{Store: mem}).LatestHex(ctx, w.owner, w.topic); !errors.Is(perr, resolve.ErrFeedNotFound) {
		t.Fatalf("refused update must write nothing: lookup err = %v", perr)
	}
}

// A pending record is promoted only by INDEX 0 holding the recorded ref. A head
// at a later index that happens to carry the same ref proves nothing about the
// create, so the update stays refused.
func TestChunkFeedUpdaterRegularRefusesPendingWhenRecordedRefIsOnlyAtALaterIndex(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	mem := chunkstore.NewMemory()
	upd := w.updater(mem, &docstore.FeedReader{Store: mem})

	first, second := randHexN(t, 32), randHexN(t, 32)
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, first, w.batch, true); err != nil {
		t.Fatal(err)
	}
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, second, w.batch, false); err != nil {
		t.Fatal(err)
	}
	// Rewind the record to pending with a reference that is only at index 1.
	if _, err := w.store.DB.ExecContext(ctx, `update feed_created set state = 'pending', reference = ? where registry_id = ? and topic = ?`, second, w.registry.ID, w.topic); err != nil {
		t.Fatal(err)
	}
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, randHexN(t, 32), w.batch, false); err == nil {
		t.Fatal("update over a pending record whose ref is only at index 1 must be refused")
	}
	state, _, _, _ := w.store.FeedCreated(ctx, w.registry.ID, w.topic)
	if state != FeedCreatePending {
		t.Fatalf("record = %q, want still pending", state)
	}
}

// Index 0 holds a DIFFERENT reference than the recorded create (a foreign or
// earlier writer): the pending record must not be promoted and nothing may be
// written over it.
func TestChunkFeedUpdaterRegularRefusesPendingWhenIndexZeroIsForeign(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	mem := chunkstore.NewMemory()
	upd := w.updater(mem, &docstore.FeedReader{Store: mem})

	foreign := randHexN(t, 32)
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, foreign, w.batch, true); err != nil {
		t.Fatal(err)
	}
	// The record claims a different create than what index 0 holds.
	if _, err := w.store.DB.ExecContext(ctx, `update feed_created set state = 'pending', reference = ? where registry_id = ? and topic = ?`, randHexN(t, 32), w.registry.ID, w.topic); err != nil {
		t.Fatal(err)
	}
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, randHexN(t, 32), w.batch, false); err == nil {
		t.Fatal("update over a pending record whose create is not at index 0 must be refused")
	}
	state, _, _, _ := w.store.FeedCreated(ctx, w.registry.ID, w.topic)
	if state != FeedCreatePending {
		t.Fatalf("record = %q, want still pending", state)
	}
	latest, err := (&docstore.FeedReader{Store: mem}).LatestHex(ctx, w.owner, w.topic)
	if err != nil || latest.Index != 0 || latest.Ref.String() != foreign {
		t.Fatalf("head = %+v (%v), want the untouched index 0", latest, err)
	}
}
