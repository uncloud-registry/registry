package docstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	beecrypto "github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/feeds"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// seqIndex is a test-local feeds.Index with the exact sequence encoding
// (8-byte big-endian uint64) so Bee's own feeds.NewPutter/feeds.Id derive the
// identical feed update addresses that sequence.NewAsyncFinder probes.
type seqIndex uint64

func (i seqIndex) MarshalBinary() ([]byte, error) {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(i))
	return b, nil
}

func (i seqIndex) Next(_ int64, _ uint64) feeds.Index { return i + 1 }

func (i seqIndex) String() string { return strconv.FormatUint(uint64(i), 10) }

var _ feeds.Index = seqIndex(0)

// stampingStore puts the chunk into the in-memory store with a dummy non-nil
// stamp; chunkstore.Memory rejects stamp-less chunks, but the reader never
// interprets the stamp.
type stampingStore struct{ *chunkstore.Memory }

func (s stampingStore) Put(ctx context.Context, ch swarm.Chunk) error {
	st := postage.NewStamp(make([]byte, 32), make([]byte, 8), make([]byte, 8), make([]byte, 65))
	return s.Memory.Put(ctx, ch.WithStamp(st))
}

// singleChunkStore serves one chunk for a single requested address and
// ErrNotFound for everything else — a hostile store that answers the feed
// reader's index-0 probe with a different feed's (validly signed) update.
type singleChunkStore struct {
	addr  swarm.Address
	chunk swarm.Chunk
}

func (s singleChunkStore) Get(_ context.Context, a swarm.Address) (swarm.Chunk, error) {
	if a.Equal(s.addr) {
		return s.chunk, nil
	}
	return nil, storage.ErrNotFound
}

// blockingStore blocks until the lookup context is done and then surfaces the
// context error (cancellation or deadline).
type blockingStore struct{}

func (blockingStore) Get(ctx context.Context, _ swarm.Address) (swarm.Chunk, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// panicStore fails the test if the reader ever performs a lookup.
type panicStore struct{}

func (panicStore) Get(context.Context, swarm.Address) (swarm.Chunk, error) {
	panic("lookup must not happen")
}

func newSigner(t *testing.T) (beecrypto.Signer, common.Address) {
	t.Helper()
	key, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	signer := beecrypto.NewDefaultSigner(key)
	owner, err := signer.EthereumAddress()
	if err != nil {
		t.Fatalf("ethereum address: %v", err)
	}
	return signer, owner
}

func testTopic() []byte { return bytes.Repeat([]byte{0x33}, 32) }

func refAt(i int) swarm.Address {
	b := make([]byte, swarm.HashSize)
	binary.BigEndian.PutUint64(b, uint64(i)+1)
	return swarm.NewAddress(b)
}

// writeUpdates writes n contiguous sequence updates (index 0..n-1) through
// Bee's own feeds.Putter and returns each update's reference.
func writeUpdates(t *testing.T, store *chunkstore.Memory, signer beecrypto.Signer, topic []byte, n int) []swarm.Address {
	t.Helper()
	p, err := feeds.NewPutter(stampingStore{store}, signer, topic)
	if err != nil {
		t.Fatalf("new putter: %v", err)
	}
	refs := make([]swarm.Address, n)
	for i := 0; i < n; i++ {
		refs[i] = refAt(i)
		if err := p.Put(context.Background(), seqIndex(i), BuildPayload(int64(1000+i), refs[i])); err != nil {
			t.Fatalf("put update %d: %v", i, err)
		}
	}
	return refs
}

func TestLatestAbsentFeed(t *testing.T) {
	_, owner := newSigner(t)
	r := &FeedReader{Store: chunkstore.NewMemory()}
	if _, err := r.Latest(context.Background(), owner, testTopic()); !errors.Is(err, resolve.ErrFeedNotFound) {
		t.Fatalf("err = %v, want ErrFeedNotFound", err)
	}
}

func TestLatestReturnsLast(t *testing.T) {
	for _, n := range []int{1, 2, 9, 100} {
		signer, owner := newSigner(t)
		mem := chunkstore.NewMemory()
		refs := writeUpdates(t, mem, signer, testTopic(), n)

		r := &FeedReader{Store: mem}
		upd, err := r.Latest(context.Background(), owner, testTopic())
		if err != nil {
			t.Fatalf("n=%d: latest: %v", n, err)
		}
		if upd.Index != uint64(n-1) {
			t.Fatalf("n=%d: index = %d, want %d", n, upd.Index, n-1)
		}
		if !upd.Ref.Equal(refs[n-1]) {
			t.Fatalf("n=%d: ref = %s, want %s", n, upd.Ref, refs[n-1])
		}
		if upd.Timestamp != int64(1000+n-1) {
			t.Fatalf("n=%d: timestamp = %d, want %d", n, upd.Timestamp, 1000+n-1)
		}
	}
}

func TestLatestMalformedPayload(t *testing.T) {
	for _, size := range []int{32, 47, 49, 80} {
		signer, owner := newSigner(t)
		mem := chunkstore.NewMemory()
		p, err := feeds.NewPutter(stampingStore{mem}, signer, testTopic())
		if err != nil {
			t.Fatalf("size=%d: new putter: %v", size, err)
		}
		if err := p.Put(context.Background(), seqIndex(0), make([]byte, size)); err != nil {
			t.Fatalf("size=%d: put: %v", size, err)
		}
		r := &FeedReader{Store: mem}
		if _, err := r.Latest(context.Background(), owner, testTopic()); !errors.Is(err, ErrMalformedFeed) {
			t.Fatalf("size=%d: err = %v, want ErrMalformedFeed", size, err)
		}
	}
}

func TestLatestRejectsForeignFeed(t *testing.T) {
	_, ownerA := newSigner(t)
	signerB, ownerB := newSigner(t)
	topicA := bytes.Repeat([]byte{0x11}, 32)
	topicB := bytes.Repeat([]byte{0x22}, 32)

	foreignMem := chunkstore.NewMemory()
	pB, err := feeds.NewPutter(stampingStore{foreignMem}, signerB, topicB)
	if err != nil {
		t.Fatalf("foreign putter: %v", err)
	}
	if err := pB.Put(context.Background(), seqIndex(0), BuildPayload(7, refAt(0))); err != nil {
		t.Fatalf("foreign put: %v", err)
	}
	addrB, err := feeds.New(topicB, ownerB).Update(seqIndex(0)).Address()
	if err != nil {
		t.Fatalf("foreign address: %v", err)
	}
	foreignChunk, err := foreignMem.Get(context.Background(), addrB)
	if err != nil {
		t.Fatalf("foreign get: %v", err)
	}

	addrA, err := feeds.New(topicA, ownerA).Update(seqIndex(0)).Address()
	if err != nil {
		t.Fatalf("target address: %v", err)
	}

	r := &FeedReader{Store: singleChunkStore{addr: addrA, chunk: foreignChunk}}
	_, err = r.Latest(context.Background(), ownerA, topicA)
	if !errors.Is(err, ErrFeedOwnerMismatch) {
		t.Fatalf("err = %v, want ErrFeedOwnerMismatch", err)
	}
	if !errors.Is(err, ErrMalformedFeed) {
		t.Fatalf("err = %v, want it to wrap ErrMalformedFeed", err)
	}
}

func TestLatestContextCanceled(t *testing.T) {
	_, owner := newSigner(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := &FeedReader{Store: blockingStore{}}
	if _, err := r.Latest(ctx, owner, testTopic()); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func TestLatestLookupTimeout(t *testing.T) {
	_, owner := newSigner(t)
	r := &FeedReader{Store: blockingStore{}, LookupTimeout: 20 * time.Millisecond}
	_, err := r.Latest(context.Background(), owner, testTopic())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if errors.Is(err, resolve.ErrFeedNotFound) {
		t.Fatal("a lookup timeout must not be classified as an absent feed")
	}
}

func TestResolveFeedBadStringNoLookup(t *testing.T) {
	r := &FeedReader{Store: panicStore{}}
	bad := []string{
		"",
		"feed://",
		"nope",
		"feed://abc/def",
		"feed://" + strings.Repeat("a", 40) + "/" + strings.Repeat("A", 64),
	}
	for _, s := range bad {
		if _, err := r.ResolveFeed(context.Background(), s); !errors.Is(err, publish.ErrNotCanonicalFeed) {
			t.Fatalf("feed %q: err = %v, want ErrNotCanonicalFeed", s, err)
		}
	}
}

func TestResolveFeedLowercaseHex(t *testing.T) {
	signer, owner := newSigner(t)
	mem := chunkstore.NewMemory()
	refs := writeUpdates(t, mem, signer, testTopic(), 1)

	feed := "feed://" + hex.EncodeToString(owner.Bytes()) + "/" + hex.EncodeToString(testTopic())
	if !publish.IsCanonicalFeed(feed) {
		t.Fatalf("test feed %q is not canonical", feed)
	}
	r := &FeedReader{Store: mem}
	got, err := r.ResolveFeed(context.Background(), feed)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if got != refs[0].String() {
		t.Fatalf("ref = %q, want %q", got, refs[0].String())
	}
	if len(got) != 64 || got != strings.ToLower(got) {
		t.Fatalf("ref = %q, want lowercase 64-hex", got)
	}
}

func TestLatestHex(t *testing.T) {
	signer, owner := newSigner(t)
	mem := chunkstore.NewMemory()
	refs := writeUpdates(t, mem, signer, testTopic(), 2)

	r := &FeedReader{Store: mem}
	upd, err := r.LatestHex(context.Background(), hex.EncodeToString(owner.Bytes()), hex.EncodeToString(testTopic()))
	if err != nil {
		t.Fatalf("latest hex: %v", err)
	}
	if upd.Index != 1 || !upd.Ref.Equal(refs[1]) {
		t.Fatalf("got index=%d ref=%s, want index=1 ref=%s", upd.Index, upd.Ref, refs[1])
	}
}
