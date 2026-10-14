package controlplane

import (
	"context"
	"errors"
	"testing"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	registryswarm "github.com/uncloud-registry/registry/internal/swarm"
)

func TestBootstrapFeedUpdaterFirstPublishCreates(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	chunks := newCountingStore()
	upd := w.updater(chunks, &docstore.FeedReader{Store: chunks})
	b := &BootstrapFeedUpdater{Inner: upd, Store: w.store}

	ref0 := randHexN(t, 32)
	if err := b.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, false); err != nil {
		t.Fatalf("first publish: %v", err)
	}

	state, recorded, found, err := w.store.FeedCreated(ctx, w.registry.ID, w.topic)
	if err != nil || !found || state != FeedCreateDone {
		t.Fatalf("record after first publish: found=%v state=%q err=%v, want done", found, state, err)
	}
	if recorded != ref0 {
		t.Fatalf("recorded ref = %q, want %q", recorded, ref0)
	}
	latest, err := (&docstore.FeedReader{Store: chunks}).LatestHex(ctx, w.owner, w.topic)
	if err != nil {
		t.Fatalf("read head: %v", err)
	}
	if latest.Index != 0 || latest.Ref.String() != ref0 {
		t.Fatalf("head after first publish: index=%d ref=%s, want 0/%s", latest.Index, latest.Ref, ref0)
	}
}

func TestBootstrapFeedUpdaterSecondRefAdvances(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	chunks := newCountingStore()
	upd := w.updater(chunks, &docstore.FeedReader{Store: chunks})
	b := &BootstrapFeedUpdater{Inner: upd, Store: w.store}

	ref0 := randHexN(t, 32)
	if err := b.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, false); err != nil {
		t.Fatalf("first publish: %v", err)
	}
	ref1 := randHexN(t, 32)
	if err := b.UpdateRegistryFeed(ctx, w.registry, w.feed, ref1, w.batch, false); err != nil {
		t.Fatalf("advance: %v", err)
	}
	latest, err := (&docstore.FeedReader{Store: chunks}).LatestHex(ctx, w.owner, w.topic)
	if err != nil {
		t.Fatalf("read head: %v", err)
	}
	if latest.Index != 1 || latest.Ref.String() != ref1 {
		t.Fatalf("head after advance: index=%d ref=%s, want 1/%s", latest.Index, latest.Ref, ref1)
	}
}

func TestBootstrapFeedUpdaterRetrySameRefAfterCommitZeroPuts(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	chunks := newCountingStore()
	upd := w.updater(chunks, &docstore.FeedReader{Store: chunks})
	b := &BootstrapFeedUpdater{Inner: upd, Store: w.store}

	ref0 := randHexN(t, 32)
	// The create already committed (record done, head = ref0).
	if err := b.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, false); err != nil {
		t.Fatalf("first publish: %v", err)
	}
	_, putsBefore := chunks.counts()

	if err := b.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, false); err != nil {
		t.Fatalf("retry of same ref: %v", err)
	}
	if _, putsAfter := chunks.counts(); putsAfter != putsBefore {
		t.Fatalf("retry of same ref must not put: before=%d after=%d", putsBefore, putsAfter)
	}
	latest, err := (&docstore.FeedReader{Store: chunks}).LatestHex(ctx, w.owner, w.topic)
	if err != nil || latest.Index != 0 || latest.Ref.String() != ref0 {
		t.Fatalf("head after retry: index=%d ref=%s (%v), want 0/%s", latest.Index, latest.Ref, err, ref0)
	}
}

func TestBootstrapFeedUpdaterPendingRecordSameRefCompletesZeroExtraPuts(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	mem := chunkstore.NewMemory()
	putter := &storeThenFail{inner: mem}
	read := &hidingStore{inner: mem, hide: true}
	upd := w.updater(putter, &docstore.FeedReader{Store: read})
	b := &BootstrapFeedUpdater{Inner: upd, Store: w.store}

	ref0 := randHexN(t, 32)
	if err := b.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, false); !errors.Is(err, docstore.ErrOutcomeUnknown) {
		t.Fatalf("ambiguous first publish: err = %v, want ErrOutcomeUnknown", err)
	}
	state, _, found, err := w.store.FeedCreated(ctx, w.registry.ID, w.topic)
	if err != nil || !found || state != FeedCreatePending {
		t.Fatalf("record after ambiguous publish: found=%v state=%q err=%v, want pending", found, state, err)
	}
	putsBefore := putter.putCount()

	// The chunk really landed; reveal it and retry the same ref.
	read.setHide(false)
	if err := b.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, false); err != nil {
		t.Fatalf("retry with pending record: %v", err)
	}
	if got := putter.putCount(); got != putsBefore {
		t.Fatalf("pending-record retry must reconcile, not re-put: puts %d -> %d", putsBefore, got)
	}
	state, _, found, err = w.store.FeedCreated(ctx, w.registry.ID, w.topic)
	if err != nil || !found || state != FeedCreateDone {
		t.Fatalf("record after retry: found=%v state=%q err=%v, want done", found, state, err)
	}
}

func TestBootstrapFeedUpdaterDoneRecordHiddenHeadCreateOnly(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	mem := chunkstore.NewMemory()
	upd := w.updater(mem, &docstore.FeedReader{Store: mem})
	ref0 := randHexN(t, 32)
	if err := upd.UpdateRegistryFeed(ctx, w.registry, w.feed, ref0, w.batch, true); err != nil {
		t.Fatalf("seed create: %v", err)
	}

	hidden := newHidingStore(true)
	b := &BootstrapFeedUpdater{Inner: w.updater(hidden, &docstore.FeedReader{Store: hidden}), Store: w.store}
	err := b.UpdateRegistryFeed(ctx, w.registry, w.feed, randHexN(t, 32), w.batch, true)
	if !errors.Is(err, registryswarm.ErrFeedAlreadyExists) {
		t.Fatalf("createOnly=true on a done record: err = %v, want ErrFeedAlreadyExists", err)
	}
	gets, puts := hidden.counts()
	if gets != 0 || puts != 0 {
		t.Fatalf("record refusal must do zero chunk access: gets=%d puts=%d", gets, puts)
	}
}

func TestBootstrapFeedUpdaterReconcilerShapedFlow(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	vs := newVerifyingChunkStore(w.owner)
	objects := NewChunkObjectStore(w.store, vs, w.stamper)

	policy := []byte(`{"version":1,"defaultAccess":"deny"}`)
	ref, err := objects.Put(ctx, policy, w.batch)
	if err != nil {
		t.Fatalf("upload policy: %v", err)
	}

	upd := w.updater(vs, &docstore.FeedReader{Store: vs})
	b := &BootstrapFeedUpdater{Inner: upd, Store: w.store}
	if err := b.UpdateRegistryFeed(ctx, w.registry, w.feed, ref, w.batch, false); err != nil {
		t.Fatalf("publish feed: %v", err)
	}

	resolved, err := (&docstore.FeedReader{Store: vs}).ResolveFeed(ctx, w.feed)
	if err != nil {
		t.Fatalf("resolve feed: %v", err)
	}
	if resolved != ref {
		t.Fatalf("resolved ref = %q, want %q", resolved, ref)
	}
	got, err := objects.Get(ctx, ref)
	if err != nil {
		t.Fatalf("read policy: %v", err)
	}
	if string(got) != string(policy) {
		t.Fatalf("read policy = %q, want %q", got, policy)
	}
}
