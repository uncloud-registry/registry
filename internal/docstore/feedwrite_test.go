package docstore

import (
	"context"
	"encoding/hex"
	"errors"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	beecrypto "github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/feeds"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// feedString is the canonical wire form of the feed owner/topic under test.
func feedString(owner common.Address, topic []byte) string {
	return "feed://" + hex.EncodeToString(owner.Bytes()) + "/" + hex.EncodeToString(topic)
}

// dummyStamper issues a non-nil stamp; the writer never interprets it.
type dummyStamper struct{}

func (dummyStamper) Stamp(context.Context, swarm.Address, swarm.Address) (swarm.Stamp, error) {
	return postage.NewStamp(make([]byte, 32), make([]byte, 8), make([]byte, 8), make([]byte, 65)), nil
}

// panicPutter fails the test if the writer ever performs a Put.
type panicPutter struct{}

func (panicPutter) Put(context.Context, swarm.Chunk) error { panic("put must not happen") }

// errPutter always fails without storing anything.
type errPutter struct{ err error }

func (p errPutter) Put(context.Context, swarm.Chunk) error { return p.err }

// storeThenErrPutter stores the chunk and then returns an error: an ambiguous
// put whose side effect may have applied.
type storeThenErrPutter struct {
	stampingStore
	err error
}

func (p storeThenErrPutter) Put(ctx context.Context, ch swarm.Chunk) error {
	if err := p.stampingStore.Put(ctx, ch); err != nil {
		return err
	}
	return p.err
}

// firstWinsStore models Bee's immutable single-owner chunk store: the first
// write at an address is kept and later writes are silently discarded. Two
// create-only writers racing for index 0 therefore share one address and only
// the first writer's chunk survives.
type firstWinsStore struct {
	*chunkstore.Memory
	mu   sync.Mutex
	seen map[string]bool
}

func (s *firstWinsStore) Put(ctx context.Context, ch swarm.Chunk) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := ch.Address().ByteString()
	if s.seen[key] {
		return nil
	}
	s.seen[key] = true
	return s.Memory.Put(ctx, ch)
}

// hideFirstGetsStore serves a just-written chunk only after hidden Gets have
// been answered with ErrNotFound: an eventually consistent store.
type hideFirstGetsStore struct {
	*chunkstore.Memory
	addr   swarm.Address
	mu     sync.Mutex
	hidden int
	gets   int
}

func (s *hideFirstGetsStore) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	ch, err := s.Memory.Get(ctx, a)
	if err != nil {
		return nil, err
	}
	if a.Equal(s.addr) {
		s.mu.Lock()
		s.gets++
		hide := s.gets <= s.hidden
		s.mu.Unlock()
		if hide {
			return nil, storage.ErrNotFound
		}
	}
	return ch, nil
}

// hideAlwaysStore hides one address forever while accepting writes: a store
// that cannot prove a create even though the write succeeded.
type hideAlwaysStore struct {
	*chunkstore.Memory
	addr swarm.Address
}

func (s *hideAlwaysStore) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	if a.Equal(s.addr) {
		return nil, storage.ErrNotFound
	}
	return s.Memory.Get(ctx, a)
}

// overrideAfterPutStore serves a foreign chunk at one address once the writer
// has stored its own byte-identical-address update: the slot was won by
// another writer between our lookup and our verify.
type overrideAfterPutStore struct {
	*chunkstore.Memory
	addr  swarm.Address
	other swarm.Chunk
	mu    sync.Mutex
	armed bool
}

func (s *overrideAfterPutStore) Put(ctx context.Context, ch swarm.Chunk) error {
	if err := s.Memory.Put(ctx, ch); err != nil {
		return err
	}
	s.mu.Lock()
	s.armed = true
	s.mu.Unlock()
	return nil
}

func (s *overrideAfterPutStore) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	s.mu.Lock()
	armed := s.armed
	s.mu.Unlock()
	if armed && a.Equal(s.addr) {
		return s.other, nil
	}
	return s.Memory.Get(ctx, a)
}

func newTestWriter(mem *chunkstore.Memory, signer beecrypto.Signer, now func() time.Time) *FeedWriter {
	return &FeedWriter{
		Reader: &FeedReader{Store: mem},
		Putter: stampingStore{mem},
		Signer: signer,
		Now:    now,
	}
}

func mustLatest(t *testing.T, r *FeedReader, owner common.Address, topic []byte) Update {
	t.Helper()
	upd, err := r.Latest(context.Background(), owner, topic)
	if err != nil {
		t.Fatalf("latest: %v", err)
	}
	return upd
}

// buildUpdateChunk writes one validly-signed sequence update into a scratch
// store and returns its SOC chunk, so a fake store can serve it as a competing
// update at the same index.
func buildUpdateChunk(t *testing.T, owner common.Address, signer beecrypto.Signer, topic []byte, index uint64, ref swarm.Address) swarm.Chunk {
	t.Helper()
	scratch := chunkstore.NewMemory()
	p, err := feeds.NewPutter(stampingStore{scratch}, signer, topic)
	if err != nil {
		t.Fatalf("new putter: %v", err)
	}
	payload, err := BuildPayload(4242, ref)
	if err != nil {
		t.Fatalf("build payload: %v", err)
	}
	if err := p.Put(context.Background(), seqIndex(index), payload); err != nil {
		t.Fatalf("put: %v", err)
	}
	ch, err := scratch.Get(context.Background(), feedUpdateAddr(t, owner, topic, index))
	if err != nil {
		t.Fatalf("get scratch: %v", err)
	}
	return ch
}

// TestFeedWriterCreateThenUpdate proves the writer lays a gap-free sequence
// 0..3 whose refs round-trip through the reader and whose timestamps are
// strictly increasing even when Now is frozen: max(now, prev+1).
func TestFeedWriterCreateThenUpdate(t *testing.T) {
	signer, owner := newSigner(t)
	topic := testTopic()
	mem := chunkstore.NewMemory()
	fixed := time.Unix(1_700_000_000, 0)
	w := newTestWriter(mem, signer, func() time.Time { return fixed })
	feed := feedString(owner, topic)

	want := []swarm.Address{refAt(0), refAt(1), refAt(2), refAt(3)}
	for i, ref := range want {
		update := FeedUpdate{Feed: feed, Ref: ref.String(), CreateOnly: i == 0}
		if err := w.Update(context.Background(), update); err != nil {
			t.Fatalf("update %d: %v", i, err)
		}
		upd := mustLatest(t, w.Reader, owner, topic)
		if upd.Index != uint64(i) || !upd.Ref.Equal(ref) {
			t.Fatalf("index %d: got index=%d ref=%s, want %s", i, upd.Index, upd.Ref, ref)
		}
		if wantTS := fixed.Unix() + int64(i); upd.Timestamp != wantTS {
			t.Fatalf("index %d: timestamp = %d, want %d (strictly increasing)", i, upd.Timestamp, wantTS)
		}
	}

	ch, err := mem.Get(context.Background(), feedUpdateAddr(t, owner, topic, uint64(len(want)-1)))
	if err != nil {
		t.Fatalf("get final update: %v", err)
	}
	sch, err := soc.FromChunk(ch)
	if err != nil {
		t.Fatalf("soc from chunk: %v", err)
	}
	if got := common.BytesToAddress(sch.OwnerAddress()); got != owner {
		t.Fatalf("recovered owner = %s, want %s", got, owner)
	}
}

// TestFeedWriterCreateOnlyExistingFeed: a create-only update against a feed
// that already has an update is ErrFeedAlreadyExists with ZERO puts.
func TestFeedWriterCreateOnlyExistingFeed(t *testing.T) {
	signer, owner := newSigner(t)
	topic := testTopic()
	mem := chunkstore.NewMemory()
	writeUpdates(t, mem, signer, topic, 1)
	before := mem.Len()

	w := newTestWriter(mem, signer, nil)
	err := w.Update(context.Background(), FeedUpdate{Feed: feedString(owner, topic), Ref: refAt(9).String(), CreateOnly: true})
	if !errors.Is(err, ErrFeedAlreadyExists) {
		t.Fatalf("err = %v, want ErrFeedAlreadyExists", err)
	}
	if mem.Len() != before {
		t.Fatalf("chunk count changed: %d -> %d, want zero puts", before, mem.Len())
	}
}

// TestFeedWriterCreateOnlyRace: two create-only writers race for index 0 over
// one shared, first-wins store. Exactly one wins; the loser is caught by the
// read-back verification as ErrFeedAlreadyExists.
func TestFeedWriterCreateOnlyRace(t *testing.T) {
	signer, owner := newSigner(t)
	topic := testTopic()
	store := &firstWinsStore{Memory: chunkstore.NewMemory(), seen: map[string]bool{}}
	feed := feedString(owner, topic)
	refA, refB := refAt(10), refAt(11)

	type result struct {
		ref swarm.Address
		err error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	run := func(ref swarm.Address) {
		w := &FeedWriter{
			Reader: &FeedReader{Store: store},
			Putter: chunkstore.NewStampingPutter(store, dummyStamper{}),
			Signer: signer,
		}
		<-start
		err := w.Update(context.Background(), FeedUpdate{Feed: feed, Ref: ref.String(), CreateOnly: true})
		results <- result{ref: ref, err: err}
	}
	go run(refA)
	go run(refB)
	close(start)

	var winners, losers int
	var winnerRef swarm.Address
	for i := 0; i < 2; i++ {
		r := <-results
		switch {
		case r.err == nil:
			winners++
			winnerRef = r.ref
		case errors.Is(r.err, ErrFeedAlreadyExists):
			losers++
		default:
			t.Fatalf("unexpected error: %v", r.err)
		}
	}
	if winners != 1 || losers != 1 {
		t.Fatalf("winners=%d losers=%d, want exactly one each", winners, losers)
	}
	upd := mustLatest(t, &FeedReader{Store: store}, owner, topic)
	if !upd.Ref.Equal(winnerRef) {
		t.Fatalf("feed ref = %s, want winner's %s", upd.Ref, winnerRef)
	}
}

// TestFeedWriterUpdateAbsentFeed: a non-create update needs an existing feed.
func TestFeedWriterUpdateAbsentFeed(t *testing.T) {
	signer, owner := newSigner(t)
	mem := chunkstore.NewMemory()
	w := &FeedWriter{Reader: &FeedReader{Store: mem}, Putter: panicPutter{}, Signer: signer}
	err := w.Update(context.Background(), FeedUpdate{Feed: feedString(owner, testTopic()), Ref: refAt(0).String()})
	if !errors.Is(err, resolve.ErrFeedNotFound) {
		t.Fatalf("err = %v, want ErrFeedNotFound", err)
	}
	if mem.Len() != 0 {
		t.Fatalf("chunks written: %d, want zero puts", mem.Len())
	}
}

// TestFeedWriterWrongOwner: a signer that does not own the feed is refused
// before any read or write.
func TestFeedWriterWrongOwner(t *testing.T) {
	_, ownerA := newSigner(t)
	signerB, _ := newSigner(t)
	mem := chunkstore.NewMemory()
	w := &FeedWriter{Reader: &FeedReader{Store: mem}, Putter: panicPutter{}, Signer: signerB}
	if err := w.Update(context.Background(), FeedUpdate{Feed: feedString(ownerA, testTopic()), Ref: refAt(0).String(), CreateOnly: true}); err == nil {
		t.Fatal("want wrong-owner error")
	}
	if mem.Len() != 0 {
		t.Fatalf("chunks written: %d, want zero puts", mem.Len())
	}
}

// TestFeedWriterValidationNoPut: malformed refs and feeds are refused with
// zero puts.
func TestFeedWriterValidationNoPut(t *testing.T) {
	signer, owner := newSigner(t)
	topic := testTopic()
	feed := feedString(owner, topic)

	badRefs := []string{
		"",
		"abc",
		strings.Repeat("a", 63),
		strings.Repeat("a", 65),
		strings.Repeat("g", 64),
	}
	for _, ref := range badRefs {
		mem := chunkstore.NewMemory()
		w := &FeedWriter{Reader: &FeedReader{Store: mem}, Putter: panicPutter{}, Signer: signer}
		if err := w.Update(context.Background(), FeedUpdate{Feed: feed, Ref: ref, CreateOnly: true}); err == nil {
			t.Fatalf("ref %q: want error", ref)
		}
		if mem.Len() != 0 {
			t.Fatalf("ref %q: chunks written: %d, want zero puts", ref, mem.Len())
		}
	}

	badFeeds := []string{
		"",
		"feed://",
		"nope",
		"feed://" + strings.Repeat("a", 39) + "/" + strings.Repeat("b", 64),
		"feed://" + strings.Repeat("A", 40) + "/" + strings.Repeat("b", 64),
	}
	for _, f := range badFeeds {
		mem := chunkstore.NewMemory()
		w := &FeedWriter{Reader: &FeedReader{Store: mem}, Putter: panicPutter{}, Signer: signer}
		if err := w.Update(context.Background(), FeedUpdate{Feed: f, Ref: refAt(0).String(), CreateOnly: true}); err == nil {
			t.Fatalf("feed %q: want error", f)
		}
		if mem.Len() != 0 {
			t.Fatalf("feed %q: chunks written: %d, want zero puts", f, mem.Len())
		}
	}
}

// TestFeedWriterUppercaseRefNormalized: a genuine uppercase 64-hex ref is
// normalised and accepted.
func TestFeedWriterUppercaseRefNormalized(t *testing.T) {
	signer, owner := newSigner(t)
	topic := testTopic()
	mem := chunkstore.NewMemory()
	w := newTestWriter(mem, signer, nil)
	ref := refAt(5)
	err := w.Update(context.Background(), FeedUpdate{Feed: feedString(owner, topic), Ref: strings.ToUpper(ref.String()), CreateOnly: true})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	upd := mustLatest(t, w.Reader, owner, topic)
	if upd.Ref.String() != ref.String() {
		t.Fatalf("ref = %s, want normalised %s", upd.Ref, ref)
	}
}

// TestFeedWriterAmbiguousPut: the putter stores our update and then returns an
// error; the read-back proves the write landed and Update reports success.
func TestFeedWriterAmbiguousPut(t *testing.T) {
	signer, owner := newSigner(t)
	mem := chunkstore.NewMemory()
	putter := storeThenErrPutter{stampingStore: stampingStore{mem}, err: errors.New("ambiguous put")}
	w := &FeedWriter{Reader: &FeedReader{Store: mem}, Putter: putter, Signer: signer}
	if err := w.Update(context.Background(), FeedUpdate{Feed: feedString(owner, testTopic()), Ref: refAt(0).String(), CreateOnly: true}); err != nil {
		t.Fatalf("err = %v, want nil (read-back shows ours)", err)
	}
}

// TestFeedWriterPutErrorNoStore: a put error with nothing stored is returned
// and the feed is unchanged.
func TestFeedWriterPutErrorNoStore(t *testing.T) {
	signer, owner := newSigner(t)
	mem := chunkstore.NewMemory()
	boom := errors.New("put failed")
	w := &FeedWriter{Reader: &FeedReader{Store: mem}, Putter: errPutter{err: boom}, Signer: signer}
	err := w.Update(context.Background(), FeedUpdate{Feed: feedString(owner, testTopic()), Ref: refAt(0).String(), CreateOnly: true})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want it to wrap the put error", err)
	}
	if mem.Len() != 0 {
		t.Fatalf("chunks written: %d, want feed unchanged", mem.Len())
	}
}

// TestFeedWriterReaderErrorNoPut: a non-not-found reader error before the write
// aborts with zero puts.
func TestFeedWriterReaderErrorNoPut(t *testing.T) {
	signer, owner := newSigner(t)
	boom := errors.New("reader boom")
	mem := chunkstore.NewMemory()
	w := &FeedWriter{
		Reader: &FeedReader{Store: &faultAfterIndex0Store{err: boom}},
		Putter: panicPutter{},
		Signer: signer,
	}
	err := w.Update(context.Background(), FeedUpdate{Feed: feedString(owner, testTopic()), Ref: refAt(0).String(), CreateOnly: true})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want errors.Is(err, %v)", err, boom)
	}
	if errors.Is(err, resolve.ErrFeedNotFound) {
		t.Fatal("a reader failure must not be classified as an absent feed")
	}
	if mem.Len() != 0 {
		t.Fatalf("chunks written: %d, want zero puts", mem.Len())
	}
}

// TestFeedWriterContextCancelledNoPut: a context cancelled before the call
// fails with zero puts.
func TestFeedWriterContextCancelledNoPut(t *testing.T) {
	signer, owner := newSigner(t)
	mem := chunkstore.NewMemory()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := &FeedWriter{Reader: &FeedReader{Store: mem}, Putter: panicPutter{}, Signer: signer}
	err := w.Update(ctx, FeedUpdate{Feed: feedString(owner, testTopic()), Ref: refAt(0).String(), CreateOnly: true})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if mem.Len() != 0 {
		t.Fatalf("chunks written: %d, want zero puts", mem.Len())
	}
}

// TestFeedWriterVerifyLag: a store hides the just-written update for two Gets
// and then reveals it; verification succeeds within VerifyAttempts.
func TestFeedWriterVerifyLag(t *testing.T) {
	signer, owner := newSigner(t)
	topic := testTopic()
	mem := chunkstore.NewMemory()
	store := &hideFirstGetsStore{Memory: mem, addr: feedUpdateAddr(t, owner, topic, 0), hidden: 2}
	w := &FeedWriter{
		Reader:         &FeedReader{Store: store},
		Putter:         chunkstore.NewStampingPutter(store, dummyStamper{}),
		Signer:         signer,
		VerifyAttempts: 3,
		VerifyBackoff:  time.Millisecond,
	}
	if err := w.Update(context.Background(), FeedUpdate{Feed: feedString(owner, topic), Ref: refAt(0).String(), CreateOnly: true}); err != nil {
		t.Fatalf("err = %v, want success within VerifyAttempts", err)
	}
}

// TestFeedWriterVerifyLagForever: a store that never reveals the update makes
// verification fail (never a false success), documented as retryable.
func TestFeedWriterVerifyLagForever(t *testing.T) {
	signer, owner := newSigner(t)
	topic := testTopic()
	mem := chunkstore.NewMemory()
	store := &hideFirstGetsStore{Memory: mem, addr: feedUpdateAddr(t, owner, topic, 0), hidden: 1 << 30}
	w := &FeedWriter{
		Reader:         &FeedReader{Store: store},
		Putter:         chunkstore.NewStampingPutter(store, dummyStamper{}),
		Signer:         signer,
		VerifyAttempts: 3,
		VerifyBackoff:  time.Millisecond,
	}
	err := w.Update(context.Background(), FeedUpdate{Feed: feedString(owner, topic), Ref: refAt(0).String(), CreateOnly: true})
	if err == nil {
		t.Fatal("verification must not report success when the update is never visible")
	}
	if !errors.Is(err, resolve.ErrFeedNotFound) {
		t.Fatalf("err = %v, want a retryable ErrFeedNotFound", err)
	}
	if mem.Len() == 0 {
		t.Fatal("the put should have happened")
	}
}

// TestFeedWriterConflict: a store that reveals another writer's ref at our
// expected index is a conflict.
func TestFeedWriterConflict(t *testing.T) {
	signer, owner := newSigner(t)
	topic := testTopic()
	mem := chunkstore.NewMemory()
	writeUpdates(t, mem, signer, topic, 1)

	other := buildUpdateChunk(t, owner, signer, topic, 1, refAt(42))
	store := &overrideAfterPutStore{Memory: mem, addr: feedUpdateAddr(t, owner, topic, 1), other: other}
	w := &FeedWriter{
		Reader: &FeedReader{Store: store},
		Putter: chunkstore.NewStampingPutter(store, dummyStamper{}),
		Signer: signer,
	}
	err := w.Update(context.Background(), FeedUpdate{Feed: feedString(owner, topic), Ref: refAt(2).String()})
	if !errors.Is(err, ErrFeedConflict) {
		t.Fatalf("err = %v, want ErrFeedConflict", err)
	}
}

// TestFeedWriterHostileStoreCannotProveCreate: a store that hides index 0
// forever while accepting the write must not let a create-only update report
// success without verification.
func TestFeedWriterHostileStoreCannotProveCreate(t *testing.T) {
	signer, owner := newSigner(t)
	topic := testTopic()
	mem := chunkstore.NewMemory()
	store := &hideAlwaysStore{Memory: mem, addr: feedUpdateAddr(t, owner, topic, 0)}
	w := &FeedWriter{
		Reader:         &FeedReader{Store: store},
		Putter:         chunkstore.NewStampingPutter(store, dummyStamper{}),
		Signer:         signer,
		VerifyAttempts: 3,
		VerifyBackoff:  time.Millisecond,
	}
	err := w.Update(context.Background(), FeedUpdate{Feed: feedString(owner, topic), Ref: refAt(0).String(), CreateOnly: true})
	if err == nil {
		t.Fatal("must not report success without verification")
	}
	if errors.Is(err, ErrFeedAlreadyExists) {
		t.Fatalf("err = %v, want an uncertain verification error, not already-exists", err)
	}
	if errors.Is(err, ErrFeedConflict) {
		t.Fatalf("err = %v, want an uncertain verification error, not a conflict", err)
	}
	if mem.Len() == 0 {
		t.Fatal("the put should have happened")
	}
}

// getCountingStore counts Gets so a test can prove a rejected update read nothing.
type getCountingStore struct {
	*chunkstore.Memory
	mu   sync.Mutex
	gets int
}

func (s *getCountingStore) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	s.mu.Lock()
	s.gets++
	s.mu.Unlock()
	return s.Memory.Get(ctx, a)
}

type countingPutter struct {
	next storage.Putter
	mu   sync.Mutex
	puts int
}

func (p *countingPutter) Put(ctx context.Context, ch swarm.Chunk) error {
	p.mu.Lock()
	p.puts++
	p.mu.Unlock()
	return p.next.Put(ctx, ch)
}

// TestFeedWriterValidationReadsAndWritesNothing: every validation failure does
// zero Gets and zero Puts (a Memory length check cannot see an overwrite).
func TestFeedWriterValidationReadsAndWritesNothing(t *testing.T) {
	signer, owner := newSigner(t)
	otherSigner, _ := newSigner(t)
	topic := testTopic()
	good := feedString(owner, topic)
	ref := strings.Repeat("ab", 32)
	cases := []struct {
		name   string
		signer beecrypto.Signer
		upd    FeedUpdate
	}{
		{"bad feed", signer, FeedUpdate{Feed: "feed://x/y", Ref: ref}},
		{"short ref", signer, FeedUpdate{Feed: good, Ref: ref[:62]}},
		{"non-hex ref", signer, FeedUpdate{Feed: good, Ref: strings.Repeat("zz", 32)}},
		{"empty ref", signer, FeedUpdate{Feed: good}},
		{"wrong owner", otherSigner, FeedUpdate{Feed: good, Ref: ref}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := &getCountingStore{Memory: chunkstore.NewMemory()}
			cp := &countingPutter{next: stampingStore{st.Memory}}
			w := &FeedWriter{Reader: &FeedReader{Store: st}, Putter: cp, Signer: tc.signer}
			if err := w.Update(context.Background(), tc.upd); err == nil {
				t.Fatal("want an error")
			}
			if st.gets != 0 || cp.puts != 0 {
				t.Fatalf("gets=%d puts=%d, want 0 and 0", st.gets, cp.puts)
			}
		})
	}
}

// TestFeedWriterTypedNilDependencies: a typed-nil signer or putter is a clean
// error before any store access, not a panic.
func TestFeedWriterTypedNilDependencies(t *testing.T) {
	signer, owner := newSigner(t)
	ref := strings.Repeat("ab", 32)
	upd := FeedUpdate{Feed: feedString(owner, testTopic()), Ref: ref}
	mem := chunkstore.NewMemory()
	var nilSigner *typedNilSigner
	var nilPutter *countingPutter
	cases := map[string]*FeedWriter{
		"signer": {Reader: &FeedReader{Store: mem}, Putter: stampingStore{mem}, Signer: nilSigner},
		"putter": {Reader: &FeedReader{Store: mem}, Putter: nilPutter, Signer: signer},
	}
	for name, w := range cases {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic: %v", r)
				}
			}()
			if err := w.Update(context.Background(), upd); err == nil {
				t.Fatal("want an error")
			}
		})
	}
}

type typedNilSigner struct{ beecrypto.Signer }

// TestFeedWriterTimestampOverflow: a head whose timestamp is MaxInt64 cannot be
// followed by prev+1 (it would wrap negative); the writer refuses cleanly and
// puts nothing.
func TestFeedWriterTimestampOverflow(t *testing.T) {
	signer, owner := newSigner(t)
	topic := testTopic()
	mem := chunkstore.NewMemory()
	p, err := feeds.NewPutter(stampingStore{mem}, signer, topic)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := BuildPayload(math.MaxInt64, refAt(1))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Put(context.Background(), seqIndex(0), payload); err != nil {
		t.Fatal(err)
	}
	cp := &countingPutter{next: stampingStore{mem}}
	w := &FeedWriter{Reader: &FeedReader{Store: mem}, Putter: cp, Signer: signer}
	if err := w.Update(context.Background(), FeedUpdate{Feed: feedString(owner, topic), Ref: strings.Repeat("cd", 32)}); err == nil {
		t.Fatal("want an error")
	}
	if cp.puts != 0 {
		t.Fatalf("puts = %d, want 0", cp.puts)
	}
}

// TestFeedWriterOutcomeUnknown: every failure AFTER the put started may have
// committed; it must be classifiable so the caller reconciles before retrying.
func TestFeedWriterOutcomeUnknown(t *testing.T) {
	signer, owner := newSigner(t)
	topic := testTopic()
	ref := strings.Repeat("ab", 32)
	upd := FeedUpdate{Feed: feedString(owner, topic), Ref: ref, CreateOnly: true}
	boom := errors.New("boom")

	t.Run("put error", func(t *testing.T) {
		mem := chunkstore.NewMemory()
		w := &FeedWriter{Reader: &FeedReader{Store: mem}, Putter: errPutter{boom}, Signer: signer}
		err := w.Update(context.Background(), upd)
		if !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, boom) {
			t.Fatalf("err = %v, want ErrOutcomeUnknown wrapping the put error", err)
		}
	})
	t.Run("verify exhausted", func(t *testing.T) {
		mem := chunkstore.NewMemory()
		hide := &hideAlwaysStore{Memory: mem, addr: feedUpdateAddr(t, owner, topic, 0)}
		w := &FeedWriter{Reader: &FeedReader{Store: hide}, Putter: stampingStore{mem}, Signer: signer, VerifyAttempts: 2, VerifyBackoff: time.Millisecond}
		if err := w.Update(context.Background(), upd); !errors.Is(err, ErrOutcomeUnknown) {
			t.Fatalf("err = %v, want ErrOutcomeUnknown", err)
		}
	})
	t.Run("cancel during verify", func(t *testing.T) {
		mem := chunkstore.NewMemory()
		ctx, cancel := context.WithCancel(context.Background())
		hide := &hideAlwaysStore{Memory: mem, addr: feedUpdateAddr(t, owner, topic, 0)}
		cp := cancelAfterPutPutter{next: stampingStore{mem}, cancel: cancel}
		w := &FeedWriter{Reader: &FeedReader{Store: hide}, Putter: cp, Signer: signer, VerifyAttempts: 3, VerifyBackoff: time.Hour}
		err := w.Update(ctx, upd)
		if !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want ErrOutcomeUnknown and context.Canceled", err)
		}
	})
	t.Run("definite outcomes are not unknown", func(t *testing.T) {
		mem := chunkstore.NewMemory()
		w := newTestWriter(mem, signer, nil)
		if err := w.Update(context.Background(), upd); err != nil {
			t.Fatal(err)
		}
		err := w.Update(context.Background(), upd)
		if !errors.Is(err, ErrFeedAlreadyExists) || errors.Is(err, ErrOutcomeUnknown) {
			t.Fatalf("err = %v, want ErrFeedAlreadyExists only", err)
		}
	})
}

type cancelAfterPutPutter struct {
	next   storage.Putter
	cancel context.CancelFunc
}

func (p cancelAfterPutPutter) Put(ctx context.Context, ch swarm.Chunk) error {
	err := p.next.Put(ctx, ch)
	p.cancel()
	return err
}

// hideFirstNGetsAt hides one address for its first n Gets, modelling a gateway
// that withholds an existing head from the pre-write lookup only.
type hideFirstNGetsAt struct {
	*chunkstore.Memory
	addr swarm.Address
	mu   sync.Mutex
	n    int
}

func (s *hideFirstNGetsAt) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	if a.Equal(s.addr) {
		s.mu.Lock()
		hide := s.n > 0
		if hide {
			s.n--
		}
		s.mu.Unlock()
		if hide {
			return nil, storage.ErrNotFound
		}
	}
	return s.Memory.Get(ctx, a)
}

// TestFeedWriterCreateOnlyCannotDetectHiddenHead pins the documented limit:
// when the lookup is served a stale not-found for a head that exists, the writer
// overwrites it and the read-back (which sees the new chunk) reports success.
// The network has no compare-and-swap, so create eligibility must come from the
// caller's own authoritative record. This test fails if the limit is ever
// removed, so the doc comment is updated with it.
func TestFeedWriterCreateOnlyCannotDetectHiddenHead(t *testing.T) {
	signer, owner := newSigner(t)
	topic := testTopic()
	mem := chunkstore.NewMemory()
	first := newTestWriter(mem, signer, nil)
	if err := first.Update(context.Background(), FeedUpdate{Feed: feedString(owner, topic), Ref: strings.Repeat("aa", 32), CreateOnly: true}); err != nil {
		t.Fatal(err)
	}
	st := &hideFirstNGetsAt{Memory: mem, addr: feedUpdateAddr(t, owner, topic, 0), n: 1}
	w := &FeedWriter{Reader: &FeedReader{Store: st}, Putter: stampingStore{mem}, Signer: signer}
	err := w.Update(context.Background(), FeedUpdate{Feed: feedString(owner, topic), Ref: strings.Repeat("bb", 32), CreateOnly: true})
	if err != nil {
		t.Fatalf("err = %v: the documented limit is that a hidden head is overwritten and reported as created", err)
	}
	if got := mustLatest(t, &FeedReader{Store: mem}, owner, topic).Ref.String(); got != strings.Repeat("bb", 32) {
		t.Fatalf("head = %s, want the overwriting ref", got)
	}
}
