package controlplane

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"

	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/spec"
)

// repoIndexTestBatch is a valid 64-hex postage batch id. The signer passes the
// request batch id as the repo index stamp, and EnsureRepo only accepts a
// 64-hex batch or the management sentinel — so the create-path tests must use a
// real-looking batch rather than the "batch-1" fixture default.
const repoIndexTestBatch = "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd"

// recordingRepoIndex is a FeedSigner RepoIndex fake that records every
// EnsureRepo call and fails all of them with one fixed error.
type recordingRepoIndex struct {
	mu    sync.Mutex
	calls []repoIndexCall
	err   error
}

type repoIndexCall struct {
	reg   Registry
	repo  string
	stamp string
}

func (r *recordingRepoIndex) EnsureRepo(_ context.Context, reg Registry, repo, stamp string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, repoIndexCall{reg: reg, repo: repo, stamp: stamp})
	return r.err
}

func (r *recordingRepoIndex) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

// orderedFeedUpdater records the exact ORDER of feed updates and delegates to
// the world's MemoryRegistryFeedStore, so a test can prove the index feed is
// written before the repo-state feed.
type orderedFeedUpdater struct {
	inner *MemoryRegistryFeedStore
	mu    sync.Mutex
	order []string
}

func (u *orderedFeedUpdater) UpdateRegistryFeed(ctx context.Context, reg Registry, feed, ref, batchID string, createOnly bool) error {
	u.mu.Lock()
	u.order = append(u.order, feed)
	u.mu.Unlock()
	return u.inner.UpdateRegistryFeed(ctx, reg, feed, ref, batchID, createOnly)
}

func (u *orderedFeedUpdater) feeds() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.order...)
}

// attachRealRepoIndex wires a REAL RepoIndexWriter over the world: the same
// shared ordering updater for both the signer's state writes and the writer's
// index writes, the world feed store as the writer's resolver, an in-memory
// object store for the index document, and the world's durable Store as the
// stale-head guard. It returns the ordering updater and the index feed ref.
func attachRealRepoIndex(t *testing.T, w *feedTestWorld, objs *repoIndexObjectStore) (*orderedFeedUpdater, string) {
	t.Helper()
	updater := &orderedFeedUpdater{inner: w.feedStore}
	w.signer.Feeds = updater
	w.signer.RepoIndex = &RepoIndexWriter{
		Documents:  objs,
		Feeds:      updater,
		Resolve:    w.feedStore,
		Heads:      w.store,
		NameClaims: w.store,
	}
	return updater, spec.RepoIndexFeedRef(w.registry.FeedOwnerAddress)
}

// newRepoIndexCreateWorld builds the standard generation-zero creation fixture
// for the given protocol. The repo-state feed is conclusively absent, so the
// commit is a generation-zero CREATE (create==true).
func newRepoIndexCreateWorld(t *testing.T, bound bool) (*feedTestWorld, publish.FeedCommitRequest) {
	t.Helper()
	req := validCommitReq(1, repoIndexTestBatch)
	fx := simpleArtifact(t, '1', '2', '3', 100, 100)
	w := newFeedTestWorld(t, req, feedDocSet{
		currentRef: refHex('b'), currentGen: 0, targetRef: refHex('a'), targetGen: 1, stampRef: refHex('c'),
		targetTags: map[string]string{"latest": "sha256:" + refHex('a')},
		artifact:   &fx,
	})
	req.RegistryID = w.registry.ID
	w.fillTopic(&req)
	if bound {
		pubID := req.OperationID
		req.OperationID = publish.ComputeCommitAttemptID(pubID, req.RegistryID, req.Owner, req.Topic, req.Reference, req.ExpectedGeneration)
		req.PublicationID = pubID
	}
	// Generation-zero creation: the repository feed has never been written.
	delete(w.feedStore.Feeds, w.repoTopic)
	return w, req
}

// newRepoIndexAdvanceWorld builds the standard generation-0 -> 1 ADVANCE
// fixture (the repo feed already exists), so the commit is NOT a creation.
func newRepoIndexAdvanceWorld(t *testing.T, bound bool) (*feedTestWorld, publish.FeedCommitRequest) {
	t.Helper()
	req := validCommitReq(1, repoIndexTestBatch)
	fx := simpleArtifact(t, '4', '5', '6', 100, 100)
	w := newFeedTestWorld(t, req, feedDocSet{
		currentRef: refHex('b'), currentGen: 0, targetRef: refHex('a'), targetGen: 1, stampRef: refHex('c'),
		targetTags: map[string]string{"latest": "sha256:" + refHex('a')},
		artifact:   &fx,
	})
	req.RegistryID = w.registry.ID
	w.fillTopic(&req)
	if bound {
		pubID := req.OperationID
		req.OperationID = publish.ComputeCommitAttemptID(pubID, req.RegistryID, req.Owner, req.Topic, req.Reference, req.ExpectedGeneration)
		req.PublicationID = pubID
	}
	return w, req
}

func decodeWorldIndex(t *testing.T, w *feedTestWorld, objs *repoIndexObjectStore, indexFeed string) spec.RepoIndexDocument {
	t.Helper()
	ref := w.feedStore.Feeds[indexFeed]
	if ref == "" {
		t.Fatal("repo index feed was not written")
	}
	data, ok := objs.refs[ref]
	if !ok {
		t.Fatalf("repo index document %q was not stored", ref)
	}
	doc, err := spec.DecodeRepoIndexDocument(data)
	if err != nil {
		t.Fatalf("decode repo index: %v", err)
	}
	return doc
}

// TestFeedSignerRegistersRepoInIndexOnCreate proves the generation-zero create
// path registers the repository in the v1:repos index BEFORE writing the
// state feed, with the request batch id as the entry's stamp. Both the bound
// (PublicationID-bearing) and the legacy protocols are covered.
func TestFeedSignerRegistersRepoInIndexOnCreate(t *testing.T) {
	for _, bound := range []bool{false, true} {
		name := "legacy"
		if bound {
			name = "bound"
		}
		t.Run(name, func(t *testing.T) {
			w, req := newRepoIndexCreateWorld(t, bound)
			objs := &repoIndexObjectStore{refs: map[string][]byte{}}
			updater, indexFeed := attachRealRepoIndex(t, w, objs)

			if _, err := w.signer.Commit(context.Background(), req); err != nil {
				t.Fatalf("generation-zero commit: %v", err)
			}
			// The state feed advanced exactly once, to the target.
			if got := w.feedStore.Feeds[w.repoTopic]; got != publish.CanonicalReference(req.Reference) {
				t.Fatalf("state feed not advanced: got %q want %q", got, req.Reference)
			}
			// The index feed update landed BEFORE the state feed update.
			order := updater.feeds()
			if len(order) != 2 || order[0] != indexFeed || order[1] != w.repoTopic {
				t.Fatalf("feed update order = %v, want [index, state] = [%s %s]", order, indexFeed, w.repoTopic)
			}
			// The index records the repo with the request batch as its stamp.
			doc := decodeWorldIndex(t, w, objs, indexFeed)
			entry, ok := doc.Repos[testRepo]
			if !ok {
				t.Fatalf("repo %q missing from the index: %+v", testRepo, doc.Repos)
			}
			if entry.Stamp != req.BatchID {
				t.Fatalf("index stamp = %q, want the request batch %q", entry.Stamp, req.BatchID)
			}
			if entry.StateFeed != spec.RepoStateFeedRef(w.registry.FeedOwnerAddress, testRepo) {
				t.Fatalf("index stateFeed = %q", entry.StateFeed)
			}
		})
	}
}

// TestFeedSignerDoesNotRegisterRepoWhenNotCreate proves a non-create
// (generation-0 -> 1 advance) commit never calls EnsureRepo: only the
// generation-zero create path registers a repository.
func TestFeedSignerDoesNotRegisterRepoWhenNotCreate(t *testing.T) {
	for _, bound := range []bool{false, true} {
		name := "legacy"
		if bound {
			name = "bound"
		}
		t.Run(name, func(t *testing.T) {
			w, req := newRepoIndexAdvanceWorld(t, bound)
			ri := &recordingRepoIndex{}
			w.signer.RepoIndex = ri

			if _, err := w.signer.Commit(context.Background(), req); err != nil {
				t.Fatalf("advance commit: %v", err)
			}
			if n := ri.callCount(); n != 0 {
				t.Fatalf("a non-create commit made %d EnsureRepo calls, want 0", n)
			}
			if got := w.feedStore.Feeds[w.repoTopic]; got != publish.CanonicalReference(req.Reference) {
				t.Fatalf("state feed not advanced: got %q", got)
			}
		})
	}
}

// TestFeedSignerRepoIndexFailureIsRetryableAndStateWriteSkipped proves a
// generic EnsureRepo failure is the retryable backend class, happens BEFORE any
// state-feed write, and that a retry after the failure is fixed succeeds with
// exactly one index entry. Both protocols are covered.
func TestFeedSignerRepoIndexFailureIsRetryableAndStateWriteSkipped(t *testing.T) {
	for _, bound := range []bool{false, true} {
		name := "legacy"
		if bound {
			name = "bound"
		}
		t.Run(name, func(t *testing.T) {
			w, req := newRepoIndexCreateWorld(t, bound)
			objs := &repoIndexObjectStore{refs: map[string][]byte{}, failPut: true}
			updater, indexFeed := attachRealRepoIndex(t, w, objs)

			_, err := w.signer.Commit(context.Background(), req)
			if !errors.Is(err, errFeedSignerBackend) {
				t.Fatalf("generic repo index failure must be retryable backend, got %v", err)
			}
			if errors.Is(err, errFeedSignerGenerationConflict) {
				t.Fatal("a repo index failure must never be a generation conflict")
			}
			if _, ok := w.feedStore.Feeds[w.repoTopic]; ok {
				t.Fatal("no state feed write may happen when EnsureRepo fails")
			}
			if got := updater.feeds(); len(got) != 0 {
				t.Fatalf("no feed update at all may happen when EnsureRepo fails, got %v", got)
			}

			// Fix the injected failure and retry the SAME request: the index is
			// written exactly once and the state feed advances.
			objs.failPut = false
			if _, err := w.signer.Commit(context.Background(), req); err != nil {
				t.Fatalf("retry after fixing the repo index failure: %v", err)
			}
			doc := decodeWorldIndex(t, w, objs, indexFeed)
			if len(doc.Repos) != 1 {
				t.Fatalf("index repo count = %d, want 1", len(doc.Repos))
			}
			if _, ok := doc.Repos[testRepo]; !ok {
				t.Fatalf("repo %q missing from the retried index", testRepo)
			}
			if got := w.feedStore.Feeds[w.repoTopic]; got != publish.CanonicalReference(req.Reference) {
				t.Fatalf("retry did not advance the state feed: got %q", got)
			}
		})
	}
}

// TestFeedSignerRepoIndexLimitIsNotRetryable proves ErrRepoLimit surfaces as
// the dedicated non-retryable, non-generation-conflict sentinel with zero
// state-feed writes.
func TestFeedSignerRepoIndexLimitIsNotRetryable(t *testing.T) {
	w, req := newRepoIndexCreateWorld(t, false)
	w.signer.RepoIndex = &recordingRepoIndex{err: ErrRepoLimit}

	_, err := w.signer.Commit(context.Background(), req)
	if !errors.Is(err, errFeedSignerRepoLimit) {
		t.Fatalf("ErrRepoLimit must map to errFeedSignerRepoLimit, got %v", err)
	}
	if errors.Is(err, errFeedSignerBackend) {
		t.Fatal("ErrRepoLimit must not be the retryable backend class")
	}
	if errors.Is(err, errFeedSignerGenerationConflict) {
		t.Fatal("ErrRepoLimit must not be a generation conflict")
	}
	if _, ok := w.feedStore.Feeds[w.repoTopic]; ok {
		t.Fatal("zero state feed writes must happen when EnsureRepo refuses at the cap")
	}
	if got := mapFeedSignerError(errFeedSignerRepoLimit); got != http.StatusConflict {
		t.Fatalf("errFeedSignerRepoLimit maps to %d, want %d", got, http.StatusConflict)
	}
}

// TestFeedSignerRepoIndexStaleHeadIsRetryable proves a stale index head
// (ErrRepoIndexStale) is the retryable backend class with zero state-feed
// writes.
func TestFeedSignerRepoIndexStaleHeadIsRetryable(t *testing.T) {
	w, req := newRepoIndexCreateWorld(t, false)
	w.signer.RepoIndex = &recordingRepoIndex{err: ErrRepoIndexStale}

	_, err := w.signer.Commit(context.Background(), req)
	if !errors.Is(err, errFeedSignerBackend) {
		t.Fatalf("stale index head must be retryable backend, got %v", err)
	}
	if errors.Is(err, errFeedSignerRepoLimit) {
		t.Fatal("a stale index head must not be the repo-limit class")
	}
	if _, ok := w.feedStore.Feeds[w.repoTopic]; ok {
		t.Fatal("zero state feed writes must happen on a stale index head")
	}
}

// TestFeedSignerNilRepoIndexUnchanged proves the chunk-mode default (RepoIndex
// nil) behaves exactly as before: a generation-zero create still succeeds and
// advances the state feed with no index write attempted.
func TestFeedSignerNilRepoIndexUnchanged(t *testing.T) {
	w, req := newRepoIndexCreateWorld(t, false)
	if w.signer.RepoIndex != nil {
		t.Fatal("the world signer's RepoIndex must default to nil")
	}

	if _, err := w.signer.Commit(context.Background(), req); err != nil {
		t.Fatalf("chunk-mode generation-zero commit: %v", err)
	}
	if got := w.feedStore.Feeds[w.repoTopic]; got != publish.CanonicalReference(req.Reference) {
		t.Fatalf("state feed not advanced: got %q", got)
	}
}

// TestFeedSignerRepoIndexForwardsBatchAsStamp documents that the signer
// forwards the exact request batch id as the index stamp of the created repo.
func TestFeedSignerRepoIndexForwardsBatchAsStamp(t *testing.T) {
	w, req := newRepoIndexCreateWorld(t, false)
	ri := &recordingRepoIndex{}
	w.signer.RepoIndex = ri

	if _, err := w.signer.Commit(context.Background(), req); err != nil {
		t.Fatalf("commit with valid batch: %v", err)
	}
	if n := ri.callCount(); n != 1 {
		t.Fatalf("EnsureRepo calls = %d, want 1", n)
	}
	call := ri.calls[0]
	if call.repo != testRepo {
		t.Fatalf("EnsureRepo repo = %q, want %q", call.repo, testRepo)
	}
	if call.stamp != req.BatchID {
		t.Fatalf("EnsureRepo stamp = %q, want the request batch %q", call.stamp, req.BatchID)
	}
}

// The index feed is stamped with the policy-proven REQUEST batch, never the
// registry's stored default: a ready registry whose default is empty (settings
// skip the ownership check for an empty batch) must still register repos.
func TestFeedSignerRepoIndexUsesRequestBatchNotStoredDefault(t *testing.T) {
	w, req := newRepoIndexCreateWorld(t, false)
	ri := &recordingRepoIndex{}
	w.signer.RepoIndex = ri

	if _, err := w.signer.Commit(context.Background(), req); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if n := ri.callCount(); n != 1 {
		t.Fatalf("EnsureRepo calls = %d, want 1", n)
	}
	if got := ri.calls[0].reg.DefaultStampBatchID; got != req.BatchID {
		t.Fatalf("registry passed to EnsureRepo carries batch %q, want the request batch %q", got, req.BatchID)
	}
}
