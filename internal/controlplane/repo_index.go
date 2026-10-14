package controlplane

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/spec"
)

// DefaultMaxReposPerRegistry is the number of repositories a single registry's
// index holds when RepoIndexWriter.MaxRepos is left unset (0).
const DefaultMaxReposPerRegistry = 10000

// ErrRepoLimit is returned by EnsureRepo when the registry's repo index is at
// its configured maximum. It is a stable, data-free sentinel: the index is
// never truncated to make room, and no write is performed.
var ErrRepoLimit = errors.New("registry repo index is at capacity")

// RepoIndexWriter maintains the per-registry RepoIndexDocument behind the
// v1:repos feed. It is the single writer of that feed: one keyed mutex per
// registry id serialises EnsureRepo calls so concurrent first pushes to
// different repos cannot lose an update (the feed's sequence index has exactly
// one writer).
//
// It is a read-modify-write over the merged adapters: Resolve+Documents read
// the current index, putDocument uploads the canonical next document, and Feeds
// (the BootstrapFeedUpdater, which creates on first use) points the index feed
// at it. Every validation runs before any read or write, and every returned
// error is data-free: no refs, URLs, repo names or stamps cross the boundary.
type RepoIndexWriter struct {
	// Documents is the writable/readable object store for the index document.
	Documents ObjectStore
	// Feeds writes the index feed update (create-on-first-use semantics).
	Feeds RegistryFeedUpdater
	// Resolve resolves the index feed to the ref currently stored at it so the
	// current document can be read and extended.
	Resolve FeedResolver
	// MaxRepos caps the repositories per registry. 0 means
	// DefaultMaxReposPerRegistry.
	MaxRepos int
	// Now is the injectable clock for the entry createdAt.
	Now func() time.Time

	mu    sync.Mutex
	locks map[string]*repoIndexLock
}

// repoIndexLock is one registry-keyed writer lock with a reference count so the
// map entry is reclaimed once no writer holds it (the same pattern as
// ChunkRegistryFeedUpdater.lockFeed).
type repoIndexLock struct {
	mu   sync.Mutex
	refs int
}

// lock returns the unlock for the registry's writer lock. Callers must hold it
// for the whole EnsureRepo call.
func (w *RepoIndexWriter) lock(registryID int64) func() {
	key := fmt.Sprintf("%d", registryID)
	w.mu.Lock()
	if w.locks == nil {
		w.locks = map[string]*repoIndexLock{}
	}
	l := w.locks[key]
	if l == nil {
		l = &repoIndexLock{}
		w.locks[key] = l
	}
	l.refs++
	w.mu.Unlock()
	l.mu.Lock()
	return func() {
		l.mu.Unlock()
		w.mu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(w.locks, key)
		}
		w.mu.Unlock()
	}
}

// EnsureRepo adds repo to the registry's index if it is not already present.
// It is idempotent: when the repo is already recorded the stored entry is left
// untouched and NO read of the document body beyond what is needed to decide is
// performed. A full index (len == MaxRepos) is refused with ErrRepoLimit and
// never truncated. A corrupt or mismatched index is refused, never overwritten.
func (w *RepoIndexWriter) EnsureRepo(ctx context.Context, reg Registry, repo string, stamp string) error {
	// 1. Validate everything before any read or write.
	if w == nil || w.Documents == nil || w.Feeds == nil || w.Resolve == nil {
		return dataFreeRepoIndex("ensure repo", errors.New("repo index writer is not configured"))
	}
	if !spec.IsValidRepoName(repo) {
		return errors.New("repo index writer: invalid repository name")
	}
	if !spec.IsValidRepoIndexStamp(stamp) {
		return errors.New("repo index writer: invalid stamp")
	}
	if reg.FeedOwnerAddress == "" || reg.Host == "" {
		return errors.New("repo index writer: registry is missing its feed owner or host")
	}

	maxRepos := w.MaxRepos
	if maxRepos <= 0 {
		maxRepos = DefaultMaxReposPerRegistry
	}

	// 2. One writer per registry for the whole read-modify-write.
	unlock := w.lock(reg.ID)
	defer unlock()

	indexFeed := spec.RepoIndexFeedRef(reg.FeedOwnerAddress)

	var doc spec.RepoIndexDocument
	ref, err := w.Resolve.ResolveFeed(ctx, indexFeed)
	switch {
	case errors.Is(err, resolve.ErrFeedNotFound):
		// No feed yet: start a fresh index.
		doc = spec.RepoIndexDocument{
			Version:  1,
			Registry: reg.Host,
			Repos:    map[string]spec.RepoIndexEntry{},
		}
	case err != nil:
		return dataFreeRepoIndex("resolve repo index feed", err)
	default:
		data, gerr := w.Documents.Get(ctx, ref)
		if gerr != nil {
			return dataFreeRepoIndex("read repo index document", gerr)
		}
		decoded, derr := spec.DecodeRepoIndexDocument(data)
		if derr != nil {
			return dataFreeRepoIndex("decode repo index document", derr)
		}
		if decoded.Registry != reg.Host {
			return dataFreeRepoIndex("verify repo index document", errors.New("repo index registry mismatch"))
		}
		doc = decoded
	}

	// 3. Idempotent: an existing entry is never modified.
	if _, ok := doc.Repos[repo]; ok {
		return nil
	}

	// 4. Cap: refuse rather than truncate.
	if len(doc.Repos) >= maxRepos {
		return ErrRepoLimit
	}

	doc.Repos[repo] = spec.RepoIndexEntry{
		StateFeed: spec.RepoStateFeedRef(reg.FeedOwnerAddress, repo),
		CreatedAt: w.now().UTC().Format(time.RFC3339),
		Stamp:     stamp,
	}
	data, err := doc.Encode()
	if err != nil {
		return dataFreeRepoIndex("encode repo index document", err)
	}
	ref2, err := putDocument(ctx, w.Documents, reg, data)
	if err != nil {
		return dataFreeRepoIndex("upload repo index document", err)
	}
	if err := w.Feeds.UpdateRegistryFeed(ctx, reg, indexFeed, ref2, reg.DefaultStampBatchID, false); err != nil {
		return dataFreeRepoIndex("update repo index feed", err)
	}
	return nil
}

func (w *RepoIndexWriter) now() time.Time {
	if w.Now == nil {
		return time.Now()
	}
	return w.Now()
}

// repoIndexError carries a FIXED message plus the sentinel that classifies it.
// The wrapped raw error is dropped: getter, resolver and updater errors can
// embed refs or gateway URLs that must not cross this boundary.
type repoIndexError struct {
	msg  string
	kind error
}

func (e *repoIndexError) Error() string { return e.msg }
func (e *repoIndexError) Unwrap() error { return e.kind }

// dataFreeRepoIndex maps err to a data-free error that keeps only the classes
// callers act on: cancellation, deadline, and the ambiguous-outcome class. Any
// other cause is dropped.
func dataFreeRepoIndex(op string, err error) error {
	var kind error
	switch {
	case errors.Is(err, context.Canceled):
		kind = context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		kind = context.DeadlineExceeded
	case errors.Is(err, docstore.ErrOutcomeUnknown):
		kind = docstore.ErrOutcomeUnknown
	}
	return &repoIndexError{msg: "repo index writer: " + op + " failed", kind: kind}
}
