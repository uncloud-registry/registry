package controlplane

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/spec"
)

// repoIndexObjectStore is an in-memory ObjectStore that counts puts and gets so
// tests can assert that a refused or idempotent EnsureRepo performs ZERO writes.
type repoIndexObjectStore struct {
	mu      sync.Mutex
	refs    map[string][]byte
	puts    int
	gets    int
	failPut bool
	failGet bool
}

func (s *repoIndexObjectStore) Put(_ context.Context, data []byte, _ string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.puts++
	if s.failPut {
		return "", errors.New("injected put failure")
	}
	ref := fmt.Sprintf("ref-%d", s.puts)
	cp := make([]byte, len(data))
	copy(cp, data)
	s.refs[ref] = cp
	return ref, nil
}

func (s *repoIndexObjectStore) Get(_ context.Context, ref string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets++
	if s.failGet {
		return nil, errors.New("injected get failure")
	}
	data, ok := s.refs[ref]
	if !ok {
		return nil, errors.New("injected unknown ref")
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	return cp, nil
}

func (s *repoIndexObjectStore) putCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.puts
}

func (s *repoIndexObjectStore) getCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gets
}

// repoIndexFeedStore is the combined updater+resolver over the existing
// MemoryRegistryFeedStore, with a write counter and one-shot failure injection.
type repoIndexFeedStore struct {
	*MemoryRegistryFeedStore
	mu       sync.Mutex
	updates  int
	failOnce bool
}

func (s *repoIndexFeedStore) UpdateRegistryFeed(ctx context.Context, reg Registry, feed, ref, batchID string, createOnly bool) error {
	s.mu.Lock()
	s.updates++
	fail := s.failOnce
	s.failOnce = false
	s.mu.Unlock()
	if fail {
		return errors.New("injected feed update failure")
	}
	return s.MemoryRegistryFeedStore.UpdateRegistryFeed(ctx, reg, feed, ref, batchID, createOnly)
}

func (s *repoIndexFeedStore) updateCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.updates
}

func (s *repoIndexFeedStore) failNextUpdate() {
	s.mu.Lock()
	s.failOnce = true
	s.mu.Unlock()
}

func newRepoIndexWriter(t *testing.T, maxRepos int) (*RepoIndexWriter, *repoIndexObjectStore, *repoIndexFeedStore, Registry) {
	t.Helper()
	objs := &repoIndexObjectStore{refs: map[string][]byte{}}
	feeds := &repoIndexFeedStore{MemoryRegistryFeedStore: &MemoryRegistryFeedStore{Feeds: map[string]string{}}}
	w := &RepoIndexWriter{
		Documents: objs,
		Feeds:     feeds,
		Resolve:   feeds,
		MaxRepos:  maxRepos,
		Now:       func() time.Time { return time.Date(2026, 10, 14, 12, 0, 0, 0, time.UTC) },
	}
	reg := Registry{
		ID:                  1,
		Host:                "team.example.com",
		FeedOwnerAddress:    "0x" + strings.Repeat("ab", 20),
		DefaultStampBatchID: strings.Repeat("cd", 32),
	}
	return w, objs, feeds, reg
}

func readRepoIndex(t *testing.T, objs *repoIndexObjectStore, feeds *repoIndexFeedStore, reg Registry) spec.RepoIndexDocument {
	t.Helper()
	feed := spec.RepoIndexFeedRef(reg.FeedOwnerAddress)
	feeds.mu.Lock()
	ref, ok := feeds.Feeds[feed]
	feeds.mu.Unlock()
	if !ok {
		t.Fatalf("index feed %q was not written", feed)
	}
	objs.mu.Lock()
	data, ok := objs.refs[ref]
	objs.mu.Unlock()
	if !ok {
		t.Fatalf("index document ref %q was not stored", ref)
	}
	doc, err := spec.DecodeRepoIndexDocument(data)
	if err != nil {
		t.Fatalf("decode stored index: %v", err)
	}
	return doc
}

func TestRepoIndexWriterFirstRepoCreatesIndex(t *testing.T) {
	t.Parallel()

	w, objs, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()

	if err := w.EnsureRepo(ctx, reg, "backend/api", spec.RepoIndexStampManagement); err != nil {
		t.Fatalf("EnsureRepo: %v", err)
	}

	doc := readRepoIndex(t, objs, feeds, reg)
	if doc.Version != 1 || doc.Registry != reg.Host {
		t.Fatalf("unexpected document header: %+v", doc)
	}
	entry, ok := doc.Repos["backend/api"]
	if !ok {
		t.Fatal("backend/api missing from index")
	}
	if entry.StateFeed != spec.RepoStateFeedRef(reg.FeedOwnerAddress, "backend/api") {
		t.Fatalf("stateFeed = %q", entry.StateFeed)
	}
	if entry.CreatedAt != "2026-10-14T12:00:00Z" {
		t.Fatalf("createdAt = %q", entry.CreatedAt)
	}
	if entry.Stamp != spec.RepoIndexStampManagement {
		t.Fatalf("stamp = %q", entry.Stamp)
	}
	if objs.putCalls() != 1 || feeds.updateCalls() != 1 {
		t.Fatalf("puts=%d updates=%d, want 1/1", objs.putCalls(), feeds.updateCalls())
	}
}

func TestRepoIndexWriterAddsSecondRepoCanonically(t *testing.T) {
	t.Parallel()

	w, objs, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()

	if err := w.EnsureRepo(ctx, reg, "backend/api", spec.RepoIndexStampManagement); err != nil {
		t.Fatalf("first EnsureRepo: %v", err)
	}
	stampB := strings.Repeat("ab", 32)
	if err := w.EnsureRepo(ctx, reg, "frontend/web", stampB); err != nil {
		t.Fatalf("second EnsureRepo: %v", err)
	}

	doc := readRepoIndex(t, objs, feeds, reg)
	if len(doc.Repos) != 2 {
		t.Fatalf("repo count = %d want 2", len(doc.Repos))
	}
	if doc.Repos["frontend/web"].Stamp != stampB {
		t.Fatalf("second stamp = %q", doc.Repos["frontend/web"].Stamp)
	}
	if doc.Repos["frontend/web"].CreatedAt != "2026-10-14T12:00:00Z" {
		t.Fatalf("second createdAt = %q", doc.Repos["frontend/web"].CreatedAt)
	}
	// The stored bytes must be exactly the canonical encoding of the document.
	want, err := doc.Encode()
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	stored := readRepoIndexBytes(t, objs, feeds, reg)
	if string(stored) != string(want) {
		t.Fatalf("stored bytes are not canonical:\n%s\n%s", stored, want)
	}
	if objs.putCalls() != 2 || feeds.updateCalls() != 2 {
		t.Fatalf("puts=%d updates=%d, want 2/2", objs.putCalls(), feeds.updateCalls())
	}
}

func readRepoIndexBytes(t *testing.T, objs *repoIndexObjectStore, feeds *repoIndexFeedStore, reg Registry) []byte {
	t.Helper()
	feed := spec.RepoIndexFeedRef(reg.FeedOwnerAddress)
	feeds.mu.Lock()
	ref := feeds.Feeds[feed]
	feeds.mu.Unlock()
	objs.mu.Lock()
	defer objs.mu.Unlock()
	return objs.refs[ref]
}

func TestRepoIndexWriterIdempotentNoWrites(t *testing.T) {
	t.Parallel()

	w, objs, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()

	if err := w.EnsureRepo(ctx, reg, "backend/api", spec.RepoIndexStampManagement); err != nil {
		t.Fatalf("first EnsureRepo: %v", err)
	}
	putsAfterFirst := objs.putCalls()
	updatesAfterFirst := feeds.updateCalls()

	// A repeat with a different stamp must be a no-op: the stored entry keeps
	// its original stamp.
	if err := w.EnsureRepo(ctx, reg, "backend/api", strings.Repeat("ef", 32)); err != nil {
		t.Fatalf("repeat EnsureRepo: %v", err)
	}
	if objs.putCalls() != putsAfterFirst || feeds.updateCalls() != updatesAfterFirst {
		t.Fatalf("repeat wrote: puts=%d updates=%d (were %d/%d)", objs.putCalls(), feeds.updateCalls(), putsAfterFirst, updatesAfterFirst)
	}
	doc := readRepoIndex(t, objs, feeds, reg)
	if doc.Repos["backend/api"].Stamp != spec.RepoIndexStampManagement {
		t.Fatalf("entry was modified: stamp = %q", doc.Repos["backend/api"].Stamp)
	}
}

func TestRepoIndexWriterConcurrentReposNoLostUpdate(t *testing.T) {
	t.Parallel()

	w, objs, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()

	const n = 20
	errCh := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := w.EnsureRepo(ctx, reg, fmt.Sprintf("repo-%02d", i), spec.RepoIndexStampManagement); err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent EnsureRepo: %v", err)
	}

	doc := readRepoIndex(t, objs, feeds, reg)
	if len(doc.Repos) != n {
		t.Fatalf("repo count = %d want %d (lost update)", len(doc.Repos), n)
	}
	if feeds.updateCalls() != n {
		t.Fatalf("feed updates = %d want %d", feeds.updateCalls(), n)
	}
}

func TestRepoIndexWriterCapRejects(t *testing.T) {
	t.Parallel()

	w, objs, feeds, reg := newRepoIndexWriter(t, 3)
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		if err := w.EnsureRepo(ctx, reg, fmt.Sprintf("repo-%d", i), spec.RepoIndexStampManagement); err != nil {
			t.Fatalf("EnsureRepo %d: %v", i, err)
		}
	}
	putsAtCap := objs.putCalls()
	updatesAtCap := feeds.updateCalls()

	err := w.EnsureRepo(ctx, reg, "repo-over", spec.RepoIndexStampManagement)
	if !errors.Is(err, ErrRepoLimit) {
		t.Fatalf("err = %v, want ErrRepoLimit", err)
	}
	if objs.putCalls() != putsAtCap || feeds.updateCalls() != updatesAtCap {
		t.Fatalf("cap rejection wrote: puts=%d updates=%d", objs.putCalls(), feeds.updateCalls())
	}
	doc := readRepoIndex(t, objs, feeds, reg)
	if len(doc.Repos) != 3 {
		t.Fatalf("cap rejection changed the index: %d repos", len(doc.Repos))
	}
	if _, ok := doc.Repos["repo-over"]; ok {
		t.Fatal("rejected repo was stored")
	}
}

func TestRepoIndexWriterRetryAfterFeedFailureNoDuplicate(t *testing.T) {
	t.Parallel()

	w, objs, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()

	if err := w.EnsureRepo(ctx, reg, "repo-a", spec.RepoIndexStampManagement); err != nil {
		t.Fatalf("repo-a: %v", err)
	}
	feeds.failNextUpdate()
	if err := w.EnsureRepo(ctx, reg, "repo-b", spec.RepoIndexStampManagement); err == nil {
		t.Fatal("expected injected feed failure")
	}
	// Retry: the feed still points at repo-a's document, so repo-b is added
	// once and the first attempt's orphaned document is never referenced.
	if err := w.EnsureRepo(ctx, reg, "repo-b", spec.RepoIndexStampManagement); err != nil {
		t.Fatalf("retry repo-b: %v", err)
	}

	doc := readRepoIndex(t, objs, feeds, reg)
	if len(doc.Repos) != 2 {
		t.Fatalf("repo count = %d want 2", len(doc.Repos))
	}
	if _, ok := doc.Repos["repo-a"]; !ok {
		t.Fatal("repo-a lost")
	}
	if _, ok := doc.Repos["repo-b"]; !ok {
		t.Fatal("repo-b missing")
	}
}

func TestRepoIndexWriterCorruptIndexRejectedNoWrites(t *testing.T) {
	t.Parallel()

	w, objs, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()

	feed := spec.RepoIndexFeedRef(reg.FeedOwnerAddress)
	objs.mu.Lock()
	objs.refs["garbage"] = []byte("this is not json")
	objs.mu.Unlock()
	feeds.mu.Lock()
	feeds.Feeds[feed] = "garbage"
	feeds.mu.Unlock()

	if err := w.EnsureRepo(ctx, reg, "repo-a", spec.RepoIndexStampManagement); err == nil {
		t.Fatal("expected corrupt-index error")
	}
	if objs.putCalls() != 0 || feeds.updateCalls() != 0 {
		t.Fatalf("corrupt index was overwritten: puts=%d updates=%d", objs.putCalls(), feeds.updateCalls())
	}
}

func TestRepoIndexWriterRegistriesIndependent(t *testing.T) {
	t.Parallel()

	w, _, _, regA := newRepoIndexWriter(t, 0)
	regB := Registry{
		ID:                  2,
		Host:                "other.example.com",
		FeedOwnerAddress:    "0x" + strings.Repeat("ef", 20),
		DefaultStampBatchID: strings.Repeat("12", 32),
	}

	// Hold registry A's writer lock; registry B must not block on it.
	unlock := w.lock(regA.ID)
	defer unlock()

	done := make(chan error, 1)
	go func() {
		done <- w.EnsureRepo(context.Background(), regB, "repo-b", spec.RepoIndexStampManagement)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("registry B EnsureRepo: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("registry B blocked by registry A's lock")
	}
}

func TestRepoIndexWriterInvalidInputNoReadsWrites(t *testing.T) {
	t.Parallel()

	w, objs, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()

	badOwner := reg
	badOwner.FeedOwnerAddress = ""

	cases := []struct {
		name  string
		reg   Registry
		repo  string
		stamp string
	}{
		{"dotdot repo", reg, "../etc", spec.RepoIndexStampManagement},
		{"uppercase repo", reg, "Backend/API", spec.RepoIndexStampManagement},
		{"empty repo", reg, "", spec.RepoIndexStampManagement},
		{"bad stamp", reg, "repo", "nope"},
		{"short stamp", reg, "repo", "abcd"},
		{"empty owner", badOwner, "repo", spec.RepoIndexStampManagement},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			if err := w.EnsureRepo(ctx, tc.reg, tc.repo, tc.stamp); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
	if objs.getCalls() != 0 || objs.putCalls() != 0 || feeds.updateCalls() != 0 {
		t.Fatalf("invalid input touched the store: gets=%d puts=%d updates=%d", objs.getCalls(), objs.putCalls(), feeds.updateCalls())
	}
}
