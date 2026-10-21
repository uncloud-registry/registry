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
	mu        sync.Mutex
	refs      map[string][]byte
	puts      int
	gets      int
	failPut   bool
	failGet   bool
	beforePut func()
}

func (s *repoIndexObjectStore) Put(_ context.Context, data []byte, _ string) (string, error) {
	s.mu.Lock()
	gate := s.beforePut
	s.mu.Unlock()
	if gate != nil {
		gate()
	}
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
	landFail bool
}

// landButFailNext makes the next update LAND and still return an error.
func (s *repoIndexFeedStore) landButFailNext() {
	s.mu.Lock()
	s.landFail = true
	s.mu.Unlock()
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
	err := s.MemoryRegistryFeedStore.UpdateRegistryFeed(ctx, reg, feed, ref, batchID, createOnly)
	s.mu.Lock()
	land := s.landFail
	s.landFail = false
	s.mu.Unlock()
	if land && err == nil {
		return errors.New("injected lost outcome")
	}
	return err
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

type testRepoNameClaims struct {
	mu    sync.Mutex
	claim *RepoNameClaim
	next  int
}

func (s *testRepoNameClaims) AcquireRepoNameClaim(_ context.Context, registryID int64, name, kind string, ownerID int64, now time.Time, lease time.Duration) (RepoNameClaim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.claim != nil && s.claim.LeaseExpiresAt.After(now) {
		return RepoNameClaim{}, ErrRepoNameClaimed
	}
	s.next++
	claim := RepoNameClaim{
		RegistryID: registryID, Name: name, OwnerKind: kind, OwnerID: ownerID,
		Token: fmt.Sprintf("claim-%d", s.next), LeaseExpiresAt: now.Add(lease),
	}
	s.claim = &claim
	return claim, nil
}

func (s *testRepoNameClaims) RenewRepoNameClaim(_ context.Context, claim RepoNameClaim, now time.Time, lease time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.claim == nil || s.claim.Token != claim.Token || !s.claim.LeaseExpiresAt.After(now) {
		return ErrRepoNameClaimLost
	}
	s.claim.LeaseExpiresAt = now.Add(lease)
	return nil
}

func (s *testRepoNameClaims) ValidateRepoNameClaim(_ context.Context, claim RepoNameClaim, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.claim == nil || s.claim.Token != claim.Token || !s.claim.LeaseExpiresAt.After(now) {
		return ErrRepoNameClaimLost
	}
	return nil
}

func (s *testRepoNameClaims) ReleaseRepoNameClaim(_ context.Context, claim RepoNameClaim, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.claim == nil || s.claim.Token != claim.Token || !s.claim.LeaseExpiresAt.After(now) {
		return ErrRepoNameClaimLost
	}
	s.claim = nil
	return nil
}

func newRepoIndexWriter(t *testing.T, maxRepos int) (*RepoIndexWriter, *repoIndexObjectStore, *repoIndexFeedStore, Registry) {
	t.Helper()
	objs := &repoIndexObjectStore{refs: map[string][]byte{}}
	feeds := &repoIndexFeedStore{MemoryRegistryFeedStore: &MemoryRegistryFeedStore{Feeds: map[string]string{}}}
	w := &RepoIndexWriter{
		Documents:  objs,
		Feeds:      feeds,
		Resolve:    feeds,
		Heads:      newMemRepoIndexHeads(),
		NameClaims: &testRepoNameClaims{},
		MaxRepos:   maxRepos,
		Now:        func() time.Time { return time.Date(2026, 10, 14, 12, 0, 0, 0, time.UTC) },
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

func TestRepoIndexWriterRequiresDurableNameClaims(t *testing.T) {
	w, objs, _, reg := newRepoIndexWriter(t, 0)
	w.NameClaims = nil
	if err := w.EnsureRepo(context.Background(), reg, "backend-api", spec.RepoIndexStampManagement); err == nil {
		t.Fatal("EnsureRepo without durable name claims succeeded")
	}
	if objs.putCalls() != 0 {
		t.Fatalf("document puts = %d, want zero", objs.putCalls())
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
	unlock, err := w.lock(context.Background(), regA.ID)
	if err != nil {
		t.Fatal(err)
	}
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

// memRepoIndexHeads is an in-memory RepoIndexHeads.
type memRepoIndexHeads struct {
	mu                sync.Mutex
	confirmed, intent map[string]string
	intendedCalls     int
	confirmedCalls    int
}

func newMemRepoIndexHeads() *memRepoIndexHeads {
	return &memRepoIndexHeads{confirmed: map[string]string{}, intent: map[string]string{}}
}

func (m *memRepoIndexHeads) writeCounts() (int, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.intendedCalls, m.confirmedCalls
}

func (m *memRepoIndexHeads) key(id int64, feed string) string { return fmt.Sprintf("%d|%s", id, feed) }

func (m *memRepoIndexHeads) RepoIndexHeads(_ context.Context, id int64, feed string) (string, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.confirmed[m.key(id, feed)], m.intent[m.key(id, feed)], nil
}
func (m *memRepoIndexHeads) SetRepoIndexIntended(_ context.Context, id int64, feed, ref string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.intendedCalls++
	m.intent[m.key(id, feed)] = ref
	return nil
}
func (m *memRepoIndexHeads) ConfirmRepoIndexHead(_ context.Context, id int64, feed, ref string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.confirmedCalls++
	m.confirmed[m.key(id, feed)] = ref
	return nil
}

// A gateway that serves an OLD index (or hides the head) after later writes
// must be refused, never extended: extending would drop repos added since.
func TestRepoIndexWriterStaleHeadRefused(t *testing.T) {
	t.Parallel()
	w, objs, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()
	for _, r := range []string{"a", "b"} {
		if err := w.EnsureRepo(ctx, reg, r, spec.RepoIndexStampManagement); err != nil {
			t.Fatal(err)
		}
	}
	feed := spec.RepoIndexFeedRef(reg.FeedOwnerAddress)
	cur := feeds.Feeds[feed]
	// Stale: the feed shows the first document again.
	feeds.Feeds[feed] = "ref-1"
	puts, ups := objs.putCalls(), feeds.updateCalls()
	err := w.EnsureRepo(ctx, reg, "c", spec.RepoIndexStampManagement)
	if !errors.Is(err, ErrRepoIndexStale) {
		t.Fatalf("stale head: err = %v, want ErrRepoIndexStale", err)
	}
	if objs.putCalls() != puts || feeds.updateCalls() != ups {
		t.Fatal("a stale head must cause zero writes")
	}
	// Hidden: the feed resolves as absent after a confirmed head.
	delete(feeds.Feeds, feed)
	if err := w.EnsureRepo(ctx, reg, "c", spec.RepoIndexStampManagement); !errors.Is(err, ErrRepoIndexStale) {
		t.Fatalf("hidden head: err = %v, want ErrRepoIndexStale", err)
	}
	// Restored: normal service resumes with nothing lost.
	feeds.Feeds[feed] = cur
	if err := w.EnsureRepo(ctx, reg, "c", spec.RepoIndexStampManagement); err != nil {
		t.Fatal(err)
	}
	if got := readRepoIndex(t, objs, feeds, reg); len(got.Repos) != 3 {
		t.Fatalf("repos = %d, want 3", len(got.Repos))
	}
}

// An update that landed but whose outcome was lost (error returned, head moved)
// is recognised through the recorded intent and extended, not refused.
func TestRepoIndexWriterLandedButUnconfirmedUpdateAccepted(t *testing.T) {
	t.Parallel()
	w, objs, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()
	if err := w.EnsureRepo(ctx, reg, "a", spec.RepoIndexStampManagement); err != nil {
		t.Fatal(err)
	}
	feeds.landButFailNext()
	if err := w.EnsureRepo(ctx, reg, "b", spec.RepoIndexStampManagement); err == nil {
		t.Fatal("expected the injected failure")
	}
	if err := w.EnsureRepo(ctx, reg, "c", spec.RepoIndexStampManagement); err != nil {
		t.Fatalf("landed-but-unconfirmed head must be accepted: %v", err)
	}
	if got := readRepoIndex(t, objs, feeds, reg); len(got.Repos) != 3 {
		t.Fatalf("repos = %d, want 3 (a, b, c)", len(got.Repos))
	}
}

// The writer never publishes an index its own decoder rejects. The store is
// seeded with a document just under the cap (building it entry by entry would be
// quadratic), then one more repository must be refused by size.
func TestRepoIndexWriterSelfReadableAtSizeCap(t *testing.T) {
	t.Parallel()
	w, objs, feeds, reg := newRepoIndexWriter(t, 1_000_000)
	ctx := context.Background()
	doc := spec.RepoIndexDocument{Version: 1, Registry: reg.Host, Repos: map[string]spec.RepoIndexEntry{}}
	long := strings.Repeat("x", 190)
	entry := spec.RepoIndexEntry{
		StateFeed: spec.RepoStateFeedRef(reg.FeedOwnerAddress, "r"),
		CreatedAt: "2026-10-14T12:00:00Z",
		Stamp:     spec.RepoIndexStampManagement,
	}
	// Size the fill from one entry's encoded cost: linear, not quadratic.
	doc.Repos[fmt.Sprintf("%s/r%06d", long, 0)] = entry
	one, err := doc.Encode()
	if err != nil {
		t.Fatal(err)
	}
	empty, _ := spec.RepoIndexDocument{Version: 1, Registry: reg.Host, Repos: map[string]spec.RepoIndexEntry{}}.Encode()
	per := len(one) - len(empty) + 1 // + the separating comma
	n := (spec.RepoIndexDocumentMaxBytes - len(empty)) / per
	for i := 0; i < n; i++ {
		doc.Repos[fmt.Sprintf("%s/r%06d", long, i)] = entry
	}
	// Trim until the seed decodes, then it sits within one entry of the cap.
	for {
		b, _ := doc.Encode()
		if len(b) <= spec.RepoIndexDocumentMaxBytes {
			break
		}
		delete(doc.Repos, fmt.Sprintf("%s/r%06d", long, len(doc.Repos)-1))
	}
	data, _ := doc.Encode()
	ref, err := objs.Put(ctx, data, "")
	if err != nil {
		t.Fatal(err)
	}
	feed := spec.RepoIndexFeedRef(reg.FeedOwnerAddress)
	feeds.Feeds[feed] = ref
	if err := w.Heads.ConfirmRepoIndexHead(ctx, reg.ID, feed, ref); err != nil {
		t.Fatal(err)
	}
	ups := feeds.updateCalls()
	if err := w.EnsureRepo(ctx, reg, strings.Repeat("y", 190)+"/over", spec.RepoIndexStampManagement); !errors.Is(err, ErrRepoLimit) {
		t.Fatalf("over-cap add: err = %v, want ErrRepoLimit", err)
	}
	if feeds.updateCalls() != ups {
		t.Fatal("an over-cap add must not update the feed")
	}
	if _, err := spec.DecodeRepoIndexDocument(data); err != nil {
		t.Fatalf("the seeded index must decode: %v", err)
	}
}

// Validation happens before the resolver is touched; a mismatched registry in
// the stored document is refused with zero writes.
func TestRepoIndexWriterValidatesBeforeResolveAndChecksRegistry(t *testing.T) {
	t.Parallel()
	w, objs, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()
	counting := &countingResolver{inner: feeds}
	w.Resolve = counting
	bad := reg
	bad.FeedOwnerAddress = "0xnothex"
	if err := w.EnsureRepo(ctx, bad, "repo", spec.RepoIndexStampManagement); err == nil {
		t.Fatal("expected invalid owner error")
	}
	bad = reg
	bad.DefaultStampBatchID = "short"
	if err := w.EnsureRepo(ctx, bad, "repo", spec.RepoIndexStampManagement); err == nil {
		t.Fatal("expected invalid batch error")
	}
	if counting.n != 0 {
		t.Fatalf("resolver called %d times before validation", counting.n)
	}
	if err := w.EnsureRepo(ctx, reg, "a", spec.RepoIndexStampManagement); err != nil {
		t.Fatal(err)
	}
	other := reg
	other.Host = "other.example.com"
	puts, ups := objs.putCalls(), feeds.updateCalls()
	if err := w.EnsureRepo(ctx, other, "b", spec.RepoIndexStampManagement); err == nil {
		t.Fatal("a document for another registry host must be refused")
	}
	if objs.putCalls() != puts || feeds.updateCalls() != ups {
		t.Fatal("registry mismatch must cause zero writes")
	}
}

type countingResolver struct {
	inner FeedResolver
	n     int
}

func (c *countingResolver) ResolveFeed(ctx context.Context, f string) (string, error) {
	c.n++
	return c.inner.ResolveFeed(ctx, f)
}

// A resolver failure other than not-found must never be read as "empty index".
func TestRepoIndexWriterResolveErrorIsNotEmptyIndex(t *testing.T) {
	t.Parallel()
	w, objs, feeds, reg := newRepoIndexWriter(t, 0)
	w.Resolve = errResolver{}
	if err := w.EnsureRepo(context.Background(), reg, "a", spec.RepoIndexStampManagement); err == nil {
		t.Fatal("expected the resolver error")
	}
	if objs.putCalls() != 0 || feeds.updateCalls() != 0 {
		t.Fatal("a resolver error must cause zero writes")
	}
}

type errResolver struct{}

func (errResolver) ResolveFeed(context.Context, string) (string, error) {
	return "", errors.New("gateway exploded")
}

// An update that LANDED but was never confirmed, followed by a temporarily
// hidden head, must neither drop the landed repo nor wedge the index: the
// recorded intended document is the base while the head is absent.
func TestRepoIndexWriterLandedUnconfirmedThenHiddenKeepsLandedRepo(t *testing.T) {
	t.Parallel()
	w, objs, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()
	feed := spec.RepoIndexFeedRef(reg.FeedOwnerAddress)

	feeds.landButFailNext()
	if err := w.EnsureRepo(ctx, reg, "a", spec.RepoIndexStampManagement); err == nil {
		t.Fatal("expected the injected lost outcome")
	}
	landed := feeds.Feeds[feed]
	delete(feeds.Feeds, feed) // the gateway hides it for now

	if err := w.EnsureRepo(ctx, reg, "b", spec.RepoIndexStampManagement); err != nil {
		t.Fatalf("hidden head after a landed update must not wedge: %v", err)
	}
	got := readRepoIndex(t, objs, feeds, reg)
	if _, ok := got.Repos["a"]; !ok || len(got.Repos) != 2 {
		t.Fatalf("repos = %v, want the landed repo a plus b", got.Repos)
	}
	// The landed head reappearing later (a stale view) is refused, not extended.
	feeds.Feeds[feed] = landed
	if err := w.EnsureRepo(ctx, reg, "c", spec.RepoIndexStampManagement); !errors.Is(err, ErrRepoIndexStale) {
		t.Fatalf("stale landed head: err = %v, want ErrRepoIndexStale", err)
	}
}

func TestRepoIndexWriterRepairRequiresDurableNameClaim(t *testing.T) {
	t.Parallel()
	w, _, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()
	feeds.failNextUpdate()
	if err := w.EnsureRepo(ctx, reg, "a", spec.RepoIndexStampManagement); err == nil {
		t.Fatal("expected the injected failure")
	}

	now := w.now().UTC()
	claim, err := w.NameClaims.AcquireRepoNameClaim(ctx, reg.ID, "a", RepoNameClaimKindCreate, 1, now, time.Minute)
	if err != nil {
		t.Fatalf("acquire competing claim: %v", err)
	}
	updates := feeds.updateCalls()
	if err := w.EnsureRepo(ctx, reg, "a", spec.RepoIndexStampManagement); !errors.Is(err, ErrRepoNameReserved) {
		t.Fatalf("repair with competing claim error = %v, want reserved", err)
	}
	if feeds.updateCalls() != updates {
		t.Fatal("repair published without owning the durable name claim")
	}
	if err := w.NameClaims.ReleaseRepoNameClaim(ctx, claim, now); err != nil {
		t.Fatalf("release competing claim: %v", err)
	}
	if err := w.EnsureRepo(ctx, reg, "a", spec.RepoIndexStampManagement); err != nil {
		t.Fatalf("repair after claim release: %v", err)
	}
}

func TestRepoIndexWriterVisibleIntentConfirmationRequiresDurableNameClaim(t *testing.T) {
	t.Parallel()
	w, _, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()
	feeds.landButFailNext()
	if err := w.EnsureRepo(ctx, reg, "a", spec.RepoIndexStampManagement); err == nil {
		t.Fatal("expected the injected lost outcome")
	}

	now := w.now().UTC()
	claim, err := w.NameClaims.AcquireRepoNameClaim(ctx, reg.ID, "a", RepoNameClaimKindCreate, 1, now, time.Minute)
	if err != nil {
		t.Fatalf("acquire competing claim: %v", err)
	}
	heads := w.Heads.(*memRepoIndexHeads)
	_, confirmed := heads.writeCounts()
	if err := w.EnsureRepo(ctx, reg, "a", spec.RepoIndexStampManagement); !errors.Is(err, ErrRepoNameReserved) {
		t.Fatalf("confirmation with competing claim error = %v, want reserved", err)
	}
	if _, got := heads.writeCounts(); got != confirmed {
		t.Fatal("visible intended head was confirmed without owning the durable name claim")
	}
	if err := w.WithRepoWriteLock(ctx, reg, "a", func(spec.RepoIndexEntry, bool) error {
		return w.EnsureRepoForClaimLocked(ctx, reg, "a", spec.RepoIndexStampManagement, 1, claim)
	}); err != nil {
		t.Fatalf("exact owner confirmation: %v", err)
	}
	if _, got := heads.writeCounts(); got != confirmed+1 {
		t.Fatalf("confirmed head writes = %d, want %d", got, confirmed+1)
	}
}

func TestRepoIndexWriterExtendsVisibleIntentWithoutWedgingOnFailure(t *testing.T) {
	t.Parallel()
	w, objs, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()
	feeds.landButFailNext()
	if err := w.EnsureRepo(ctx, reg, "a", spec.RepoIndexStampManagement); err == nil {
		t.Fatal("expected the injected lost outcome")
	}
	feeds.failNextUpdate()
	if err := w.EnsureRepo(ctx, reg, "b", spec.RepoIndexStampManagement); err == nil {
		t.Fatal("expected the definite extension failure")
	}
	if err := w.EnsureRepo(ctx, reg, "b", spec.RepoIndexStampManagement); err != nil {
		t.Fatalf("retry after extension failure: %v", err)
	}
	if got := readRepoIndex(t, objs, feeds, reg); len(got.Repos) != 2 {
		t.Fatalf("repos = %v, want a and b", got.Repos)
	}
}

// A hidden head with an intent whose update NEVER landed must not wedge either.
func TestRepoIndexWriterIntentNeverLandedThenAbsentProceeds(t *testing.T) {
	t.Parallel()
	w, objs, feeds, reg := newRepoIndexWriter(t, 0)
	ctx := context.Background()
	feeds.failNextUpdate()
	if err := w.EnsureRepo(ctx, reg, "a", spec.RepoIndexStampManagement); err == nil {
		t.Fatal("expected the injected failure")
	}
	if err := w.EnsureRepo(ctx, reg, "b", spec.RepoIndexStampManagement); err != nil {
		t.Fatalf("retry after a definite failure: %v", err)
	}
	if got := readRepoIndex(t, objs, feeds, reg); len(got.Repos) != 2 {
		t.Fatalf("repos = %v, want a and b", got.Repos)
	}
}
