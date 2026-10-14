package controlplane

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/stamper"
	registryswarm "github.com/uncloud-registry/registry/internal/swarm"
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
	if !errors.Is(err, registryswarm.ErrFeedAlreadyExists) {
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
	if !errors.Is(err, registryswarm.ErrFeedAlreadyExists) {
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
	if !errors.Is(err, registryswarm.ErrFeedAlreadyExists) {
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
		case errors.Is(err, registryswarm.ErrFeedAlreadyExists):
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
