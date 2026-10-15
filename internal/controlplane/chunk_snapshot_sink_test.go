package controlplane

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/spec"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// snapshotSinkWorld is the chunk-network snapshot sink fixture: the real
// stamping chunk object store and the shared bootstrap feed updater, all over
// one verifying chunk store so every write is proven to be stamped by the
// registry key.
type snapshotSinkWorld struct {
	*chunkFeedWorld
	chunks  *verifyingChunkStore
	objects *ChunkObjectStore
	reader  *docstore.FeedReader
	sink    *ChunkSnapshotSink
	batchID [32]byte
}

func newSnapshotSinkWorld(t *testing.T) *snapshotSinkWorld {
	t.Helper()
	w := newChunkFeedWorld(t)
	var batchID [32]byte
	copy(batchID[:], decodeBatchHex(t, w.batch))

	chunks := newVerifyingChunkStore(w.owner)
	objects := NewChunkObjectStore(w.store, chunks, w.stamper)
	reader := &docstore.FeedReader{Store: chunks}
	updater := &ChunkRegistryFeedUpdater{
		Keys: w.service, Store: w.store, Chunks: chunks, Stamps: w.stamper, Reader: reader,
	}
	boot := &BootstrapFeedUpdater{Inner: updater, Store: w.store}
	sink := &ChunkSnapshotSink{Store: w.store, Objects: objects, Feeds: boot, Resolve: reader}
	return &snapshotSinkWorld{
		chunkFeedWorld: w, chunks: chunks, objects: objects, reader: reader, sink: sink, batchID: batchID,
	}
}

// newPlainSnapshotSink builds a snapshot sink over an arbitrary chunk store with
// the shared updater/reader, for tests that need more than one registry.
func newPlainSnapshotSink(w *chunkFeedWorld, chunks chunkstore.Store) *ChunkSnapshotSink {
	objects := NewChunkObjectStore(w.store, chunks, w.stamper)
	reader := &docstore.FeedReader{Store: chunks}
	updater := &ChunkRegistryFeedUpdater{
		Keys: w.service, Store: w.store, Chunks: chunks, Stamps: w.stamper, Reader: reader,
	}
	return &ChunkSnapshotSink{
		Store: w.store, Objects: objects,
		Feeds: &BootstrapFeedUpdater{Inner: updater, Store: w.store}, Resolve: reader,
	}
}

func decodeBatchHex(t *testing.T, s string) []byte {
	t.Helper()
	raw, err := hex.DecodeString(s)
	if err != nil || len(raw) != 32 {
		t.Fatalf("decode batch hex: %v", err)
	}
	return raw
}

func mustEncodeSegment(t *testing.T, seg stamper.Segment) []byte {
	t.Helper()
	data, err := stamper.EncodeSegment(seg)
	if err != nil {
		t.Fatalf("EncodeSegment: %v", err)
	}
	return data
}

func testEntries(n int, start byte) [][32]byte {
	out := make([][32]byte, n)
	for i := range out {
		out[i][0] = start + byte(i)
		out[i][31] = 0xEE
	}
	return out
}

func rootSegment(batch [32]byte) stamper.Segment {
	return stamper.Segment{
		FirstSeq: 1, BatchID: batch,
		Root:    &stamper.BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
		Entries: testEntries(3, 1),
	}
}

func childSegment(batch [32]byte, prev swarm.Address) stamper.Segment {
	var p [32]byte
	copy(p[:], prev.Bytes())
	return stamper.Segment{Previous: p, FirstSeq: 4, BatchID: batch, Entries: testEntries(2, 4)}
}

func publishFirst(t *testing.T, w *snapshotSinkWorld) swarm.Address {
	t.Helper()
	ref, err := w.sink.PutSegment(context.Background(), w.batchID, mustEncodeSegment(t, rootSegment(w.batchID)))
	if err != nil {
		t.Fatalf("PutSegment root: %v", err)
	}
	if err := w.sink.PublishHead(context.Background(), w.batchID, ref); err != nil {
		t.Fatalf("PublishHead root: %v", err)
	}
	return ref
}

func feedTopicHex(t *testing.T, feed string) string {
	t.Helper()
	_, topic, err := publish.ParseCanonicalFeed(feed)
	if err != nil {
		t.Fatalf("parse canonical feed: %v", err)
	}
	return topic
}

func resolveFeed(t *testing.T, reader *docstore.FeedReader, feed string) (docstore.Update, error) {
	t.Helper()
	ownerHex, topicHex, err := publish.ParseCanonicalFeed(feed)
	if err != nil {
		t.Fatalf("parse canonical feed: %v", err)
	}
	raw, err := hex.DecodeString(topicHex)
	if err != nil {
		t.Fatalf("decode topic: %v", err)
	}
	return reader.Latest(context.Background(), common.HexToAddress(ownerHex), raw)
}

func TestChunkSnapshotSinkConformance(t *testing.T) {
	var _ stamper.SegmentSink = (*ChunkSnapshotSink)(nil)
	var _ stamper.HeadReader = (*ChunkSnapshotSink)(nil)
}

func TestChunkSnapshotSinkRoundTrip(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)
	batch := w.batchID

	rootData := mustEncodeSegment(t, rootSegment(batch))
	rootRef, err := w.sink.PutSegment(ctx, batch, rootData)
	if err != nil {
		t.Fatalf("PutSegment root: %v", err)
	}
	if len(rootRef.Bytes()) != 32 || rootRef.Equal(swarm.ZeroAddress) {
		t.Fatalf("PutSegment ref = %s, want a strict 32-byte non-zero ref", rootRef)
	}
	got, err := w.sink.ReadSegment(ctx, rootRef)
	if err != nil {
		t.Fatalf("ReadSegment root: %v", err)
	}
	if !bytes.Equal(got, rootData) {
		t.Fatalf("ReadSegment = %d bytes, want %d", len(got), len(rootData))
	}

	// Absent before the first publish.
	if head, ok, err := w.sink.ReadHead(ctx, batch); err != nil || ok {
		t.Fatalf("ReadHead before publish = (%s,%v,%v), want absent", head, ok, err)
	}
	if err := w.sink.PublishHead(ctx, batch, rootRef); err != nil {
		t.Fatalf("PublishHead root: %v", err)
	}
	head, ok, err := w.sink.ReadHead(ctx, batch)
	if err != nil || !ok || !head.Equal(rootRef) {
		t.Fatalf("ReadHead = (%s,%v,%v), want root", head, ok, err)
	}

	// The EXACT deterministic feed must be the one holding the head.
	feed := spec.SnapshotFeedRef(w.registry.FeedOwnerAddress, batch)
	directRef, err := w.reader.ResolveFeed(ctx, feed)
	if err != nil {
		t.Fatalf("resolve deterministic feed: %v", err)
	}
	if directRef != rootRef.String() {
		t.Fatalf("deterministic feed holds %s, want %s", directRef, rootRef)
	}
	otherBatch := batch
	otherBatch[0] ^= 0xFF
	if _, err := w.reader.ResolveFeed(ctx, spec.SnapshotFeedRef(w.registry.FeedOwnerAddress, otherBatch)); err == nil {
		t.Fatal("a different batch's snapshot feed must not resolve")
	}

	// A second segment advances the head.
	childData := mustEncodeSegment(t, childSegment(batch, rootRef))
	childRef, err := w.sink.PutSegment(ctx, batch, childData)
	if err != nil {
		t.Fatalf("PutSegment child: %v", err)
	}
	if err := w.sink.PublishHead(ctx, batch, childRef); err != nil {
		t.Fatalf("PublishHead child: %v", err)
	}
	head, ok, err = w.sink.ReadHead(ctx, batch)
	if err != nil || !ok || !head.Equal(childRef) {
		t.Fatalf("ReadHead after advance = (%s,%v,%v), want child", head, ok, err)
	}
	if _, err := w.sink.ReadSegment(ctx, childRef); err != nil {
		t.Fatalf("ReadSegment child: %v", err)
	}
}

func TestChunkSnapshotSinkRejectsMismatchedEmbeddedBatch(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)

	other := w.batchID
	other[0] ^= 0xFF
	data := mustEncodeSegment(t, rootSegment(other))

	beforeGets, beforePuts := w.chunks.counts()
	_, err := w.sink.PutSegment(ctx, w.batchID, data)
	if !errors.Is(err, stamper.ErrBadSegment) {
		t.Fatalf("mismatched embedded batch err = %v, want ErrBadSegment", err)
	}
	afterGets, afterPuts := w.chunks.counts()
	if afterPuts != beforePuts || afterGets != beforeGets {
		t.Fatalf("mismatch must have no side effect: gets %d->%d puts %d->%d", beforeGets, afterGets, beforePuts, afterPuts)
	}
}

func TestChunkSnapshotSinkRejectsMalformedAndOversizedPreSideEffect(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)

	t.Run("malformed", func(t *testing.T) {
		_, before := w.chunks.counts()
		if _, err := w.sink.PutSegment(ctx, w.batchID, []byte("not a segment")); !errors.Is(err, stamper.ErrBadSegment) {
			t.Fatalf("malformed err = %v, want ErrBadSegment", err)
		}
		if _, after := w.chunks.counts(); after != before {
			t.Fatalf("malformed must have no side effect: puts %d->%d", before, after)
		}
	})

	t.Run("oversized", func(t *testing.T) {
		sink := *w.sink
		sink.MaxSegmentBytes = 100
		data := mustEncodeSegment(t, childSegment(w.batchID, swarm.NewAddress(bytes32(0x11))))
		if len(data) <= 100 {
			t.Fatalf("test data must exceed the bound, got %d", len(data))
		}
		_, before := w.chunks.counts()
		if _, err := sink.PutSegment(ctx, w.batchID, data); !errors.Is(err, stamper.ErrBadSegment) {
			t.Fatalf("oversized err = %v, want ErrBadSegment", err)
		}
		if _, after := w.chunks.counts(); after != before {
			t.Fatalf("oversized must have no side effect: puts %d->%d", before, after)
		}
	})
}

func TestChunkSnapshotSinkUnknownBatchPreSideEffect(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)

	var unknown [32]byte
	unknown[0] = 0x5A
	data := mustEncodeSegment(t, rootSegment(unknown))

	_, before := w.chunks.counts()
	_, err := w.sink.PutSegment(ctx, unknown, data)
	if !errors.Is(err, ErrUnknownStampBatch) {
		t.Fatalf("unknown batch err = %v, want ErrUnknownStampBatch", err)
	}
	if _, after := w.chunks.counts(); after != before {
		t.Fatalf("unknown batch must have no side effect: puts %d->%d", before, after)
	}
	if err := w.sink.PublishHead(ctx, unknown, swarm.NewAddress(bytes32(0x22))); !errors.Is(err, ErrUnknownStampBatch) {
		t.Fatalf("unknown batch publish err = %v, want ErrUnknownStampBatch", err)
	}
}

func TestChunkSnapshotSinkOwnerComesOnlyFromTable(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	second := seedSecondRegistry(t, w.store, w.registry.OwnerUserID)
	chunks := chunkstore.NewMemory()
	sink := newPlainSnapshotSink(w, chunks)

	var batchB [32]byte
	batchB[0] = 0x42
	insertStampBatch(t, w.store.DB, batchB, second.ID, 20, nil)

	ref, err := sink.PutSegment(ctx, batchB, mustEncodeSegment(t, rootSegment(batchB)))
	if err != nil {
		t.Fatalf("PutSegment foreign-owned batch: %v", err)
	}
	if err := sink.PublishHead(ctx, batchB, ref); err != nil {
		t.Fatalf("PublishHead foreign-owned batch: %v", err)
	}

	// The head lives on the SECOND registry's deterministic feed.
	feedB := spec.SnapshotFeedRef(second.FeedOwnerAddress, batchB)
	got, err := sink.Resolve.ResolveFeed(ctx, feedB)
	if err != nil {
		t.Fatalf("resolve second registry feed: %v", err)
	}
	if got != ref.String() {
		t.Fatalf("second registry feed holds %s, want %s", got, ref)
	}
	// The first registry's feed for the same batch is untouched.
	feedA := spec.SnapshotFeedRef(w.registry.FeedOwnerAddress, batchB)
	if _, err := sink.Resolve.ResolveFeed(ctx, feedA); !errors.Is(err, resolve.ErrFeedNotFound) {
		t.Fatalf("foreign feed err = %v, want ErrFeedNotFound", err)
	}
}

type feedResolverFunc func(context.Context, string) (string, error)

func (f feedResolverFunc) ResolveFeed(ctx context.Context, feed string) (string, error) {
	return f(ctx, feed)
}

func TestChunkSnapshotSinkReadHeadAbsentVsDependency(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)

	absent := *w.sink
	absent.Resolve = feedResolverFunc(func(context.Context, string) (string, error) {
		return "", fmt.Errorf("gateway down: %w", resolve.ErrFeedNotFound)
	})
	head, ok, err := absent.ReadHead(ctx, w.batchID)
	if err != nil || ok || !head.Equal(swarm.ZeroAddress) {
		t.Fatalf("absent head = (%s,%v,%v), want (zero,false,nil)", head, ok, err)
	}

	broken := *w.sink
	broken.Resolve = feedResolverFunc(func(context.Context, string) (string, error) {
		return "", errors.New("gateway 502 boom")
	})
	if _, _, err := broken.ReadHead(ctx, w.batchID); err == nil {
		t.Fatal("a dependency failure must not be reported as an absent head")
	} else if strings.Contains(err.Error(), "gateway 502 boom") {
		t.Fatalf("dependency error leaked raw text: %v", err)
	}

	malformed := *w.sink
	malformed.Resolve = feedResolverFunc(func(context.Context, string) (string, error) {
		return "not-a-ref", nil
	})
	if _, _, err := malformed.ReadHead(ctx, w.batchID); err == nil {
		t.Fatal("a malformed resolved ref must be an error")
	}
}

func TestChunkSnapshotSinkBoundedReadRejectsOversize(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)

	big := make([]byte, 512)
	if _, err := rand.Read(big); err != nil {
		t.Fatalf("rand: %v", err)
	}
	ref, err := w.objects.PutForRegistry(ctx, w.registry.ID, big, w.batch)
	if err != nil {
		t.Fatalf("put big object: %v", err)
	}
	addr, err := parseSnapshotRef(ref)
	if err != nil {
		t.Fatalf("parse big ref: %v", err)
	}

	sink := *w.sink
	sink.MaxSegmentBytes = 128
	got, err := sink.ReadSegment(ctx, addr)
	if err == nil {
		t.Fatalf("oversized read must fail, got %d bytes", len(got))
	}
	if got != nil {
		t.Fatalf("oversized read must not return a truncated payload, got %d bytes", len(got))
	}

	if _, err := sink.ReadSegment(ctx, swarm.NewAddress(bytes32(0x33))); !errors.Is(err, stamper.ErrSegmentNotFound) {
		t.Fatalf("absent segment err = %v, want ErrSegmentNotFound", err)
	}
	if _, err := sink.ReadSegment(ctx, swarm.NewAddress(nil)); !errors.Is(err, errSnapshotBadRef) {
		t.Fatalf("empty ref err = %v, want errSnapshotBadRef", err)
	}
	if err := sink.PublishHead(ctx, w.batchID, swarm.ZeroAddress); !errors.Is(err, errSnapshotBadRef) {
		t.Fatalf("zero head ref err = %v, want errSnapshotBadRef", err)
	}
}

func TestChunkSnapshotSinkBootstrapSemantics(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)
	feed := spec.SnapshotFeedRef(w.registry.FeedOwnerAddress, w.batchID)
	topic := feedTopicHex(t, feed)

	rootRef := publishFirst(t, w)
	state, recorded, found, err := w.store.FeedCreated(ctx, w.registry.ID, topic)
	if err != nil {
		t.Fatalf("FeedCreated: %v", err)
	}
	if !found || state != FeedCreateDone {
		t.Fatalf("first publish record = (found=%v state=%q), want done", found, state)
	}
	if recorded != rootRef.String() {
		t.Fatalf("recorded create ref = %q, want %s", recorded, rootRef)
	}
	upd, err := resolveFeed(t, w.reader, feed)
	if err != nil || upd.Index != 0 || upd.Ref.String() != rootRef.String() {
		t.Fatalf("first head = (%+v,%v), want index 0 root", upd, err)
	}

	// A later head advances the same feed.
	childRef, err := w.sink.PutSegment(ctx, w.batchID, mustEncodeSegment(t, childSegment(w.batchID, rootRef)))
	if err != nil {
		t.Fatalf("PutSegment child: %v", err)
	}
	if err := w.sink.PublishHead(ctx, w.batchID, childRef); err != nil {
		t.Fatalf("PublishHead child: %v", err)
	}
	upd, err = resolveFeed(t, w.reader, feed)
	if err != nil || upd.Index != 1 || upd.Ref.String() != childRef.String() {
		t.Fatalf("advanced head = (%+v,%v), want index 1 child", upd, err)
	}
	if state, _, found, _ := w.store.FeedCreated(ctx, w.registry.ID, topic); !found || state != FeedCreateDone {
		t.Fatalf("record after advance = (found=%v state=%q), want done", found, state)
	}

	// Retrying the SAME intended head is idempotent: no new index, same head.
	if err := w.sink.PublishHead(ctx, w.batchID, childRef); err != nil {
		t.Fatalf("retry same head: %v", err)
	}
	upd, err = resolveFeed(t, w.reader, feed)
	if err != nil || upd.Index != 1 || upd.Ref.String() != childRef.String() {
		t.Fatalf("retried head = (%+v,%v), want the SAME index 1 child", upd, err)
	}
}

func TestChunkSnapshotSinkNilDependenciesFailClosed(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)
	data := mustEncodeSegment(t, rootSegment(w.batchID))
	ref := swarm.NewAddress(bytes32(0x44))

	mutations := map[string]func(*ChunkSnapshotSink){
		"nil store":         func(s *ChunkSnapshotSink) { s.Store = nil },
		"typed nil store":   func(s *ChunkSnapshotSink) { s.Store = (*Store)(nil) },
		"nil objects":       func(s *ChunkSnapshotSink) { s.Objects = nil },
		"typed nil objects": func(s *ChunkSnapshotSink) { s.Objects = (*ChunkObjectStore)(nil) },
		"nil feeds":         func(s *ChunkSnapshotSink) { s.Feeds = nil },
		"typed nil feeds":   func(s *ChunkSnapshotSink) { s.Feeds = (*BootstrapFeedUpdater)(nil) },
		"nil resolve":       func(s *ChunkSnapshotSink) { s.Resolve = nil },
		"typed nil resolve": func(s *ChunkSnapshotSink) { s.Resolve = (*docstore.FeedReader)(nil) },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			s := *w.sink
			mutate(&s)
			if _, err := s.PutSegment(ctx, w.batchID, data); err == nil {
				t.Fatal("PutSegment must fail closed")
			}
			if err := s.PublishHead(ctx, w.batchID, ref); err == nil {
				t.Fatal("PublishHead must fail closed")
			}
			if _, _, err := s.ReadHead(ctx, w.batchID); err == nil {
				t.Fatal("ReadHead must fail closed")
			}
			if _, err := s.ReadSegment(ctx, ref); err == nil {
				t.Fatal("ReadSegment must fail closed")
			}
		})
	}

	var nilSink *ChunkSnapshotSink
	if _, err := nilSink.PutSegment(ctx, w.batchID, data); err == nil {
		t.Fatal("a nil sink must fail closed")
	}
	if _, err := nilSink.ReadSegment(ctx, ref); err == nil {
		t.Fatal("a nil sink must fail closed on read")
	}
}

func TestChunkSnapshotSinkContextPropagation(t *testing.T) {
	w := newSnapshotSinkWorld(t)
	data := mustEncodeSegment(t, rootSegment(w.batchID))
	ref := swarm.NewAddress(bytes32(0x55))

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	deadline, stop := context.WithTimeout(context.Background(), 0)
	defer stop()
	<-deadline.Done()

	assertClass := func(t *testing.T, name string, want error, call func(ctx context.Context) error) {
		t.Helper()
		if err := call(cancelled); !errors.Is(err, want) {
			t.Fatalf("%s cancelled err = %v, want %v", name, err, want)
		}
		if err := call(deadline); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%s deadline err = %v, want DeadlineExceeded", name, err)
		}
	}

	assertClass(t, "PutSegment", context.Canceled, func(ctx context.Context) error {
		_, err := w.sink.PutSegment(ctx, w.batchID, data)
		return err
	})
	assertClass(t, "PublishHead", context.Canceled, func(ctx context.Context) error {
		return w.sink.PublishHead(ctx, w.batchID, ref)
	})
	assertClass(t, "ReadHead", context.Canceled, func(ctx context.Context) error {
		_, _, err := w.sink.ReadHead(ctx, w.batchID)
		return err
	})
	assertClass(t, "ReadSegment", context.Canceled, func(ctx context.Context) error {
		_, err := w.sink.ReadSegment(ctx, ref)
		return err
	})
}

// markerDocumentStore returns errors that embed every string the sink must
// never leak, so the sink's fixed, data-free errors can be proven.
type markerDocumentStore struct{ marker string }

func (m markerDocumentStore) PutForRegistry(context.Context, int64, []byte, string) (string, error) {
	return "", errors.New(m.marker)
}

func (m markerDocumentStore) ReadBounded(context.Context, string, int64) ([]byte, error) {
	return nil, errors.New(m.marker)
}

func TestChunkSnapshotSinkErrorsAreDataFree(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)
	marker := "MARKER/" + w.batch + "/" + w.owner + "/" + w.registry.Slug + "/http://gateway.invalid/" + strings.Repeat("ab", 32)

	objects := markerDocumentStore{marker: marker}
	sink := *w.sink
	sink.Objects = objects

	if _, err := sink.PutSegment(ctx, w.batchID, mustEncodeSegment(t, rootSegment(w.batchID))); err == nil {
		t.Fatal("upload must fail")
	} else if strings.Contains(err.Error(), "MARKER") || strings.Contains(err.Error(), w.batch) || strings.Contains(err.Error(), w.owner) || strings.Contains(err.Error(), w.registry.Slug) || strings.Contains(err.Error(), "http") {
		t.Fatalf("put error leaks data: %v", err)
	}

	ref := swarm.NewAddress(bytes32(0x66))
	if _, err := sink.ReadSegment(ctx, ref); err == nil {
		t.Fatal("read must fail")
	} else if strings.Contains(err.Error(), "MARKER") || strings.Contains(err.Error(), hex.EncodeToString(ref.Bytes())) || strings.Contains(err.Error(), "http") {
		t.Fatalf("read error leaks data: %v", err)
	}

	if _, err := w.sink.PutSegment(ctx, w.batchID, []byte("garbage")); err == nil {
		t.Fatal("malformed must fail")
	} else if strings.Contains(err.Error(), w.batch) || strings.Contains(err.Error(), w.owner) {
		t.Fatalf("validation error leaks data: %v", err)
	}
}

func bytes32(b byte) []byte {
	out := make([]byte, 32)
	for i := range out {
		out[i] = b
	}
	return out
}
