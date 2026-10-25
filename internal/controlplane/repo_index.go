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
//
// The encoded index must stay within spec.RepoIndexDocumentMaxBytes (1 MiB) or
// the decoder would reject the writer's own output; an entry is roughly
// 190-250 bytes plus the name, so about 3-4 thousand repositories fit. The
// default is below that, and EnsureRepo additionally refuses by encoded size.
const DefaultMaxReposPerRegistry = 2000

// ErrRepoLimit is returned by EnsureRepo when the registry's repo index is at
// its configured maximum. It is a stable, data-free sentinel: the index is
// never truncated to make room, and no write is performed.
// ErrRepoIndexStale is returned when the resolved index head is not one this
// writer recorded (a stale, foreign or hidden answer). Nothing is written.
var ErrRepoIndexStale = errors.New("repo index head does not match the recorded head")

var ErrRepoLimit = errors.New("registry repo index is at capacity")

// ErrRepoNameReserved is returned when a durable repository-creation intent
// owns the name but the caller is not the matching publication path.
var ErrRepoNameReserved = errors.New("repository name is durably reserved")

// RepoIndexReservations exposes the durable repository-name reservation.
type RepoIndexReservations interface {
	FindActiveRepositoryCreate(ctx context.Context, registryID int64, name string) (RepositoryCreate, bool, error)
}

// RepoNameClaims is the shared durable name-claim authority. Production binds
// it to the same SQLite Store for every RepoIndexWriter instance.
type RepoNameClaims interface {
	AcquireRepoNameClaim(ctx context.Context, registryID int64, name, kind string, ownerID int64, now time.Time, lease time.Duration) (RepoNameClaim, error)
	RenewRepoNameClaim(ctx context.Context, claim RepoNameClaim, now time.Time, lease time.Duration) error
	ValidateRepoNameClaim(ctx context.Context, claim RepoNameClaim, now time.Time) error
	ReleaseRepoNameClaim(ctx context.Context, claim RepoNameClaim, now time.Time) error
}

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
	// Heads is the durable stale-head guard. It is required: without it a
	// stale gateway answer could silently roll the catalog back.
	Heads RepoIndexHeads
	// Now is the injectable clock for the entry createdAt.
	Now func() time.Time
	// Reservations is the durable repository-name intent. Explicit publication
	// must match the exact intent id.
	Reservations RepoIndexReservations
	// NameClaims is the shared durable name claim. Normal pushes acquire it
	// before publication; explicit publication validates its exact claim.
	NameClaims RepoNameClaims
	// AfterNameCheck is TEST-ONLY. It runs after the index check and before the
	// durable name claim, allowing deterministic concurrent pre-work barriers.
	AfterNameCheck func()

	mu    sync.Mutex
	locks map[string]*repoIndexLock
}

// repoIndexLock is one registry-keyed writer lock with a reference count so the
// map entry is reclaimed once no writer holds it (the same pattern as
// ChunkRegistryFeedUpdater.lockFeed).
type repoIndexLock struct {
	token chan struct{}
	refs  int
}

// lock returns a context-aware unlock for the registry's writer lock. Callers
// must hold it for the whole EnsureRepo call.
func (w *RepoIndexWriter) lock(ctx context.Context, registryID int64) (func(), error) {
	key := fmt.Sprintf("%d", registryID)
	w.mu.Lock()
	if w.locks == nil {
		w.locks = map[string]*repoIndexLock{}
	}
	l := w.locks[key]
	if l == nil {
		l = &repoIndexLock{token: make(chan struct{}, 1)}
		l.token <- struct{}{}
		w.locks[key] = l
	}
	l.refs++
	w.mu.Unlock()
	select {
	case <-l.token:
		return func() {
			l.token <- struct{}{}
			w.mu.Lock()
			l.refs--
			if l.refs == 0 {
				delete(w.locks, key)
			}
			w.mu.Unlock()
		}, nil
	case <-ctx.Done():
		w.mu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(w.locks, key)
		}
		w.mu.Unlock()
		return nil, ctx.Err()
	}
}

// WithRepoWriteLock runs fn while holding the registry's single-writer lock,
// after loading/validating the current index and exposing the requested repo's
// existing entry. Creation callers use this to decide "already exists" and to
// reserve/purchase/publish without another writer slipping between the decision
// and the write.
func (w *RepoIndexWriter) WithRepoWriteLock(ctx context.Context, reg Registry, repo string, fn func(entry spec.RepoIndexEntry, exists bool) error) error {
	if err := w.validateRepoIndex(reg, repo); err != nil {
		return err
	}
	unlock, err := w.lock(ctx, reg.ID)
	if err != nil {
		return err
	}
	defer unlock()
	doc, _, err := w.loadRepoIndexLocked(ctx, reg)
	if err != nil {
		return err
	}
	entry, exists := doc.Repos[repo]
	return fn(entry, exists)
}

// EnsureRepo adds repo to the registry's index if it is not already present.
// It is idempotent: when the repo is already recorded the stored entry is left
// untouched and NO read of the document body beyond what is needed to decide is
// performed. A full index (len == MaxRepos) is refused with ErrRepoLimit and
// never truncated. A corrupt or mismatched index is refused, never overwritten.
func (w *RepoIndexWriter) EnsureRepo(ctx context.Context, reg Registry, repo string, stamp string) error {
	if err := w.validateRepoIndex(reg, repo); err != nil {
		return err
	}
	if !spec.IsValidRepoIndexStamp(stamp) {
		return errors.New("repo index writer: invalid stamp")
	}
	unlock, err := w.lock(ctx, reg.ID)
	if err != nil {
		return err
	}
	defer unlock()
	return w.ensureRepoLocked(ctx, reg, repo, stamp, 0, RepoNameClaim{})
}

// EnsureRepoLocked is EnsureRepo without acquiring the writer lock. The caller
// MUST already hold it via WithRepoWriteLock. It is still idempotent and leaves
// an existing entry untouched.
func (w *RepoIndexWriter) EnsureRepoLocked(ctx context.Context, reg Registry, repo string, stamp string) error {
	if !spec.IsValidRepoIndexStamp(stamp) {
		return errors.New("repo index writer: invalid stamp")
	}
	return w.ensureRepoLocked(ctx, reg, repo, stamp, 0, RepoNameClaim{})
}

// EnsureRepoForClaimLocked publishes a name owned by the matching durable
// reservation and exact live name claim. The caller MUST hold the writer lock.
func (w *RepoIndexWriter) EnsureRepoForClaimLocked(ctx context.Context, reg Registry, repo string, stamp string, reservationID int64, claim RepoNameClaim) error {
	if !spec.IsValidRepoIndexStamp(stamp) || reservationID <= 0 || claim.Token == "" {
		return errors.New("repo index writer: invalid reservation stamp")
	}
	return w.ensureRepoLocked(ctx, reg, repo, stamp, reservationID, claim)
}

func (w *RepoIndexWriter) validateRepoIndex(reg Registry, repo string) error {
	if w == nil || isNilDependency(w.Documents) || isNilDependency(w.Feeds) || isNilDependency(w.Resolve) || isNilDependency(w.Heads) || isNilDependency(w.NameClaims) {
		return dataFreeRepoIndex("ensure repo", errors.New("repo index writer is not configured"))
	}
	if !spec.IsValidRepoName(repo) {
		return errors.New("repo index writer: invalid repository name")
	}
	if reg.Host == "" || len(spec.NormalizeOwner(reg.FeedOwnerAddress)) != 40 || !isHexString(spec.NormalizeOwner(reg.FeedOwnerAddress)) {
		return errors.New("repo index writer: registry has no valid feed owner or host")
	}
	if len(reg.DefaultStampBatchID) != 64 || !isHexString(reg.DefaultStampBatchID) {
		return errors.New("repo index writer: registry has no valid default stamp batch")
	}
	return nil
}

func (w *RepoIndexWriter) ensureRepoLocked(ctx context.Context, reg Registry, repo string, stamp string, reservationID int64, explicitClaim RepoNameClaim) (err error) {
	doc, repair, err := w.loadRepoIndexLocked(ctx, reg)
	if err != nil {
		return err
	}

	_, repoExists := doc.Repos[repo]
	if repoExists && repair.ref == "" {
		return nil
	}

	var ownedClaim RepoNameClaim
	if reservationID > 0 {
		ownedClaim = explicitClaim
		if err := w.NameClaims.ValidateRepoNameClaim(ctx, ownedClaim, w.now().UTC()); err != nil {
			return ErrRepoNameReserved
		}
		if w.Reservations != nil {
			reserved, ok, err := w.Reservations.FindActiveRepositoryCreate(ctx, reg.ID, repo)
			if err != nil {
				return dataFreeRepoIndex("read repository reservation", err)
			}
			if !ok || reserved.ID != reservationID {
				return ErrRepoNameReserved
			}
		}
	} else {
		if w.AfterNameCheck != nil {
			w.AfterNameCheck()
		}
		claim, err := w.NameClaims.AcquireRepoNameClaim(ctx, reg.ID, repo, RepoNameClaimKindPush, 0, w.now().UTC(), DefaultRepoNameClaimLease)
		if err != nil {
			if errors.Is(err, ErrRepoNameClaimed) {
				return ErrRepoNameReserved
			}
			return dataFreeRepoIndex("claim repository name", err)
		}
		ownedClaim = claim
		defer func() {
			if releaseErr := w.NameClaims.ReleaseRepoNameClaim(ctx, claim, w.now().UTC()); releaseErr != nil && err == nil {
				err = dataFreeRepoIndex("release repository name claim", releaseErr)
			}
		}()
	}
	if repair.ref != "" {
		indexFeed := spec.RepoIndexFeedRef(reg.FeedOwnerAddress)
		if repair.updateFeed {
			if err := w.Feeds.UpdateRegistryFeed(ctx, reg, indexFeed, repair.ref, reg.DefaultStampBatchID, false); err != nil {
				return dataFreeRepoIndex("update repo index feed", err)
			}
		}
		if err := w.Heads.ConfirmRepoIndexHead(ctx, reg.ID, indexFeed, repair.ref); err != nil {
			return dataFreeRepoIndex("confirm repo index head", err)
		}
	}
	if repoExists {
		return nil
	}

	maxRepos := w.MaxRepos
	if maxRepos <= 0 {
		maxRepos = DefaultMaxReposPerRegistry
	}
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
	if len(data) > spec.RepoIndexDocumentMaxBytes {
		return ErrRepoLimit
	}
	ref2, err := putDocument(ctx, w.Documents, reg, data)
	if err != nil {
		return dataFreeRepoIndex("upload repo index document", err)
	}
	indexFeed := spec.RepoIndexFeedRef(reg.FeedOwnerAddress)
	// Record the intent BEFORE the update: if the update's outcome is lost, the
	// next call still recognises the head it may have produced.
	if err := w.Heads.SetRepoIndexIntended(ctx, reg.ID, indexFeed, ref2); err != nil {
		return dataFreeRepoIndex("record repo index intent", err)
	}
	if err := w.Feeds.UpdateRegistryFeed(ctx, reg, indexFeed, ref2, reg.DefaultStampBatchID, false); err != nil {
		return dataFreeRepoIndex("update repo index feed", err)
	}
	if err := w.Heads.ConfirmRepoIndexHead(ctx, reg.ID, indexFeed, ref2); err != nil {
		return dataFreeRepoIndex("confirm repo index head", err)
	}
	return nil
}

type repoIndexRepair struct {
	ref        string
	updateFeed bool
}

// loadRepoIndexLocked resolves and validates the current index document. The
// caller MUST hold the registry writer lock. It reports pending repair work but
// never publishes or confirms it; the caller must first own the name claim.
func (w *RepoIndexWriter) loadRepoIndexLocked(ctx context.Context, reg Registry) (spec.RepoIndexDocument, repoIndexRepair, error) {
	indexFeed := spec.RepoIndexFeedRef(reg.FeedOwnerAddress)
	confirmed, intended, herr := w.Heads.RepoIndexHeads(ctx, reg.ID, indexFeed)
	if herr != nil {
		return spec.RepoIndexDocument{}, repoIndexRepair{}, dataFreeRepoIndex("read repo index heads", herr)
	}
	ref, err := w.Resolve.ResolveFeed(ctx, indexFeed)
	known := func(r string) bool { return r != "" && (r == confirmed || r == intended) }
	switch {
	case errors.Is(err, resolve.ErrFeedNotFound) && confirmed != "":
		return spec.RepoIndexDocument{}, repoIndexRepair{}, dataFreeRepoIndex("verify repo index head", ErrRepoIndexStale)
	case err == nil && !known(ref):
		return spec.RepoIndexDocument{}, repoIndexRepair{}, dataFreeRepoIndex("verify repo index head", ErrRepoIndexStale)
	case errors.Is(err, resolve.ErrFeedNotFound) && intended != "":
		// Nothing confirmed, the head is not visible, but an update was
		// intended: it may have landed (outcome lost) and be hidden for now.
		// Base on the intended document so a landed repo is never dropped and
		// the index is never wedged; if it never landed, the document only
		// holds a repo the signer is about to register anyway.
		data, gerr := w.Documents.Get(ctx, intended)
		if gerr != nil {
			return spec.RepoIndexDocument{}, repoIndexRepair{}, dataFreeRepoIndex("read intended repo index document", gerr)
		}
		decoded, derr := spec.DecodeRepoIndexDocument(data)
		if derr != nil {
			return spec.RepoIndexDocument{}, repoIndexRepair{}, dataFreeRepoIndex("decode intended repo index document", derr)
		}
		if decoded.Registry != reg.Host {
			return spec.RepoIndexDocument{}, repoIndexRepair{}, dataFreeRepoIndex("verify repo index document", errors.New("repo index registry mismatch"))
		}
		return decoded, repoIndexRepair{ref: intended, updateFeed: true}, nil
	case errors.Is(err, resolve.ErrFeedNotFound):
		return spec.RepoIndexDocument{
			Version:  1,
			Registry: reg.Host,
			Repos:    map[string]spec.RepoIndexEntry{},
		}, repoIndexRepair{}, nil
	case err != nil:
		return spec.RepoIndexDocument{}, repoIndexRepair{}, dataFreeRepoIndex("resolve repo index feed", err)
	default:
		data, gerr := w.Documents.Get(ctx, ref)
		if gerr != nil {
			return spec.RepoIndexDocument{}, repoIndexRepair{}, dataFreeRepoIndex("read repo index document", gerr)
		}
		decoded, derr := spec.DecodeRepoIndexDocument(data)
		if derr != nil {
			return spec.RepoIndexDocument{}, repoIndexRepair{}, dataFreeRepoIndex("decode repo index document", derr)
		}
		if decoded.Registry != reg.Host {
			return spec.RepoIndexDocument{}, repoIndexRepair{}, dataFreeRepoIndex("verify repo index document", errors.New("repo index registry mismatch"))
		}
		if ref != confirmed {
			return decoded, repoIndexRepair{ref: ref}, nil
		}
		return decoded, repoIndexRepair{}, nil
	}
}

// HasRepo reports whether repo is already present in the registry's index. It
// is read-only and performs the same head/stale/corruption checks as EnsureRepo,
// so a caller can refuse to purchase a dedicated batch for an existing repo
// before any chain write. It never creates or repairs an index.
func (w *RepoIndexWriter) HasRepo(ctx context.Context, reg Registry, repo string) (bool, error) {
	if err := w.validateRepoIndex(reg, repo); err != nil {
		return false, err
	}
	unlock, err := w.lock(ctx, reg.ID)
	if err != nil {
		return false, err
	}
	defer unlock()
	doc, _, err := w.loadRepoIndexLocked(ctx, reg)
	if err != nil {
		return false, err
	}
	_, ok := doc.Repos[repo]
	return ok, nil
}

// ListRepos returns the registry's current repository index entries keyed by
// canonical name. It is read-only: it performs the same head/stale/corruption
// checks as EnsureRepo but never creates or repairs an index, and an index that
// does not exist yet reads as empty.
func (w *RepoIndexWriter) ListRepos(ctx context.Context, reg Registry) (map[string]spec.RepoIndexEntry, error) {
	if w == nil || isNilDependency(w.Documents) || isNilDependency(w.Feeds) || isNilDependency(w.Resolve) || isNilDependency(w.Heads) || isNilDependency(w.NameClaims) {
		return nil, dataFreeRepoIndex("list repos", errors.New("repo index writer is not configured"))
	}
	if reg.Host == "" {
		return nil, errors.New("repo index writer: registry has no host")
	}
	unlock, err := w.lock(ctx, reg.ID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	doc, _, err := w.loadRepoIndexLocked(ctx, reg)
	if err != nil {
		return nil, err
	}
	out := make(map[string]spec.RepoIndexEntry, len(doc.Repos))
	for name, entry := range doc.Repos {
		out[name] = entry
	}
	return out, nil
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
	if errors.Is(err, ErrRepoIndexStale) {
		kind = ErrRepoIndexStale
	}
	return &repoIndexError{msg: "repo index writer: " + op + " failed", kind: kind}
}
