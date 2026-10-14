package docstore

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	beecrypto "github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/feeds"
	"github.com/ethersphere/bee/v2/pkg/feeds/sequence"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// feedUpdateAddr is the address Bee's own feeds.New derives for sequence index
// i; it is what any correct finder must probe.
func feedUpdateAddr(t *testing.T, owner common.Address, topic []byte, i uint64) swarm.Address {
	t.Helper()
	a, err := feeds.New(topic, owner).Update(seqIndex(i)).Address()
	if err != nil {
		t.Fatalf("feed update address %d: %v", i, err)
	}
	return a
}

// faultAfterIndex0Store serves the real index-0 chunk and returns err for every
// other probe, modelling a store whose later probes fail (network error,
// timeout, cancellation) rather than proving the index absent.
type faultAfterIndex0Store struct {
	addr0  swarm.Address
	chunk0 swarm.Chunk
	err    error
}

func (s *faultAfterIndex0Store) Get(_ context.Context, a swarm.Address) (swarm.Chunk, error) {
	if !s.addr0.Equal(swarm.ZeroAddress) && a.Equal(s.addr0) {
		return s.chunk0, nil
	}
	return nil, s.err
}

// blockAfterIndex0Store serves index 0 and then blocks until the caller's
// context is done, surfacing the context error on the later probe.
type blockAfterIndex0Store struct {
	addr0  swarm.Address
	chunk0 swarm.Chunk
	once   sync.Once
	probed chan struct{}
}

func (s *blockAfterIndex0Store) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	if a.Equal(s.addr0) {
		return s.chunk0, nil
	}
	s.once.Do(func() { close(s.probed) })
	<-ctx.Done()
	return nil, ctx.Err()
}

// countingStore records the DISTINCT addresses probed.
type countingStore struct {
	*chunkstore.Memory
	mu     sync.Mutex
	probes map[string]struct{}
}

func (s *countingStore) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	s.mu.Lock()
	s.probes[a.ByteString()] = struct{}{}
	s.mu.Unlock()
	return s.Memory.Get(ctx, a)
}

func (s *countingStore) distinct() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.probes)
}

// writeSelectedUpdates writes only the given sequence indices through Bee's own
// putter, so the store has deliberate gaps.
func writeSelectedUpdates(t *testing.T, store *chunkstore.Memory, signer beecrypto.Signer, topic []byte, indices []uint64) {
	t.Helper()
	p, err := feeds.NewPutter(stampingStore{store}, signer, topic)
	if err != nil {
		t.Fatalf("new putter: %v", err)
	}
	for _, i := range indices {
		payload, err := BuildPayload(int64(1000+i), refAt(int(i)))
		if err != nil {
			t.Fatalf("build payload %d: %v", i, err)
		}
		if err := p.Put(context.Background(), seqIndex(i), payload); err != nil {
			t.Fatalf("put update %d: %v", i, err)
		}
	}
}

// TestLatestProbeErrorNotOlderUpdate is the core regression: index 0 exists but
// a later probe fails. The reader MUST return that error rather than silently
// reporting the older index-0 update as "latest".
func TestLatestProbeErrorNotOlderUpdate(t *testing.T) {
	for _, probeErr := range []error{errors.New("boom"), context.DeadlineExceeded} {
		t.Run(probeErr.Error(), func(t *testing.T) {
			signer, owner := newSigner(t)
			mem := chunkstore.NewMemory()
			writeUpdates(t, mem, signer, testTopic(), 5)
			addr0 := feedUpdateAddr(t, owner, testTopic(), 0)
			chunk0, err := mem.Get(context.Background(), addr0)
			if err != nil {
				t.Fatalf("get index 0: %v", err)
			}
			r := &FeedReader{Store: &faultAfterIndex0Store{addr0: addr0, chunk0: chunk0, err: probeErr}}
			_, err = r.Latest(context.Background(), owner, testTopic())
			if !errors.Is(err, probeErr) {
				t.Fatalf("err = %v, want errors.Is(err, %v)", err, probeErr)
			}
			if errors.Is(err, resolve.ErrFeedNotFound) {
				t.Fatal("a probe failure must not be classified as an absent feed")
			}
		})
	}
}

// TestLatestBlockedProbeHonorsContext: a store that blocks past index 0 must
// make Latest return the context error, not the older index-0 update.
func TestLatestBlockedProbeHonorsContext(t *testing.T) {
	signer, owner := newSigner(t)
	mem := chunkstore.NewMemory()
	writeUpdates(t, mem, signer, testTopic(), 5)
	addr0 := feedUpdateAddr(t, owner, testTopic(), 0)
	chunk0, err := mem.Get(context.Background(), addr0)
	if err != nil {
		t.Fatalf("get index 0: %v", err)
	}
	st := &blockAfterIndex0Store{addr0: addr0, chunk0: chunk0, probed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &FeedReader{Store: st}
	done := make(chan error, 1)
	go func() {
		_, err := r.Latest(ctx, owner, testTopic())
		done <- err
	}()
	select {
	case <-st.probed:
	case <-time.After(2 * time.Second):
		t.Fatal("reader never probed past index 0")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if errors.Is(err, resolve.ErrFeedNotFound) {
			t.Fatal("a cancelled lookup must not be classified as an absent feed")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Latest did not return after cancel")
	}
}

// TestLatestBoundedProbesLargeFeed: a 300-update feed resolves to index 299
// with a logarithmic number of distinct probes.
func TestLatestBoundedProbesLargeFeed(t *testing.T) {
	signer, owner := newSigner(t)
	mem := chunkstore.NewMemory()
	writeUpdates(t, mem, signer, testTopic(), 300)
	st := &countingStore{Memory: mem, probes: map[string]struct{}{}}
	r := &FeedReader{Store: st}
	upd, err := r.Latest(context.Background(), owner, testTopic())
	if err != nil {
		t.Fatalf("latest: %v", err)
	}
	if upd.Index != 299 {
		t.Fatalf("index = %d, want 299", upd.Index)
	}
	if got, want := st.distinct(), int(2*math.Log2(300))+4; got > want {
		t.Fatalf("distinct probes = %d, want <= %d", got, want)
	}
}

// TestLatestGapsWhereProbesLand: a gap is corruption and outside the
// contract. These cases pin what the probes do see: a gap the gallop probes land
// on ends the prefix; a gap the gallop jumps over (5 missing, 7 present) is not
// detected and yields the later index. Callers must not rely on either.
func TestLatestGapsWhereProbesLand(t *testing.T) {
	cases := []struct {
		name    string
		indices []uint64
		want    uint64
	}{
		{"gap-at-3", []uint64{0, 1, 2, 4}, 2},
		{"gap-at-1", []uint64{0, 2}, 0},
		{"gap-skipped-by-gallop", []uint64{0, 1, 2, 3, 4, 7}, 7},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			signer, owner := newSigner(t)
			mem := chunkstore.NewMemory()
			writeSelectedUpdates(t, mem, signer, testTopic(), tc.indices)
			r := &FeedReader{Store: mem}
			upd, err := r.Latest(context.Background(), owner, testTopic())
			if err != nil {
				t.Fatalf("latest: %v", err)
			}
			if upd.Index != tc.want {
				t.Fatalf("index = %d, want %d", upd.Index, tc.want)
			}
		})
	}
}

// TestLatestAbsentFeedSentinel: an all-404 store is a conclusively absent feed.
func TestLatestAbsentFeedSentinel(t *testing.T) {
	_, owner := newSigner(t)
	r := &FeedReader{Store: chunkstore.NewMemory()}
	if _, err := r.Latest(context.Background(), owner, testTopic()); !errors.Is(err, resolve.ErrFeedNotFound) {
		t.Fatalf("err = %v, want ErrFeedNotFound", err)
	}
}

// TestLatestIndex0NonNotFoundError: a non-not-found failure on the very first
// probe is an error, never ErrFeedNotFound.
func TestLatestIndex0NonNotFoundError(t *testing.T) {
	_, owner := newSigner(t)
	boom := errors.New("boom")
	r := &FeedReader{Store: &faultAfterIndex0Store{err: boom}}
	_, err := r.Latest(context.Background(), owner, testTopic())
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want errors.Is(err, %v)", err, boom)
	}
	if errors.Is(err, resolve.ErrFeedNotFound) {
		t.Fatal("a probe failure must not be classified as an absent feed")
	}
}

// TestSeqIndexMatchesBeeSequenceIndex checks the local index type produces the
// exact addresses Bee's own sequence updater writes.
func TestSeqIndexMatchesBeeSequenceIndex(t *testing.T) {
	signer, owner := newSigner(t)
	mem := chunkstore.NewMemory()
	upd, err := sequence.NewUpdater(stampingStore{mem}, signer, testTopic())
	if err != nil {
		t.Fatalf("new sequence updater: %v", err)
	}
	for i := 0; i < 3; i++ {
		payload, err := BuildPayload(int64(1000+i), refAt(i))
		if err != nil {
			t.Fatalf("build payload %d: %v", i, err)
		}
		if err := upd.Update(context.Background(), time.Now().Unix(), payload); err != nil {
			t.Fatalf("sequence update %d: %v", i, err)
		}
	}
	for i := uint64(0); i < 3; i++ {
		addr := feedUpdateAddr(t, owner, testTopic(), i)
		if _, err := mem.Get(context.Background(), addr); err != nil {
			t.Fatalf("index %d: local address %s absent from Bee-written store: %v", i, addr, err)
		}
	}
}

// flipStore hides every index >= hideFrom for the first hideGets Gets, then
// serves them: an inconsistent store that first reports the end of the feed and
// then reveals more updates.
type flipStore struct {
	*chunkstore.Memory
	hidden   map[string]bool
	hideGets int
	gets     int
}

func (s *flipStore) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	s.gets++
	if s.gets <= s.hideGets && s.hidden[a.String()] {
		return nil, storage.ErrNotFound
	}
	return s.Memory.Get(ctx, a)
}

// TestLatestInconsistentStoreIsBounded: a store that reports the end of the
// feed during the search and then reveals dozens of later updates must not make
// the lookup walk on; an unexpectedly present k+1 is a malformed feed.
func TestLatestInconsistentStoreIsBounded(t *testing.T) {
	signer, owner := newSigner(t)
	mem := chunkstore.NewMemory()
	writeUpdates(t, mem, signer, testTopic(), 100)
	hidden := map[string]bool{}
	for i := uint64(64); i < 100; i++ {
		hidden[feedUpdateAddr(t, owner, testTopic(), i).String()] = true
	}
	hidden[feedUpdateAddr(t, owner, testTopic(), 127).String()] = true
	// 8 gallop probes + 6 search probes, then the store reveals itself.
	st := &flipStore{Memory: mem, hidden: hidden, hideGets: 14}
	r := &FeedReader{Store: st}
	_, err := r.Latest(context.Background(), owner, testTopic())
	if !errors.Is(err, ErrMalformedFeed) {
		t.Fatalf("err = %v, want ErrMalformedFeed", err)
	}
	if st.gets > 14+maxPrefixAdvance+2 {
		t.Fatalf("gets = %d: the lookup kept walking", st.gets)
	}
}
