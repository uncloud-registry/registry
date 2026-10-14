package docstore

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"reflect"
	"time"

	"github.com/ethereum/go-ethereum/common"
	beecrypto "github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/feeds"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// NOTE(task 3.11): internal/swarm currently defines its own FeedUpdate and
// ErrFeedAlreadyExists. docstore must not import internal/swarm (the dependency
// direction is one-way), so the writer keeps its own names here with matching
// semantics. When internal/swarm is deleted (Task 3.11) it should alias these
// definitions instead of duplicating them.

// FeedUpdate is the explicit, complete description of ONE sequence-feed update:
// the canonical feed identifier, the 64-hex immutable content reference, and
// the creation intent. It mirrors internal/swarm.FeedUpdate's create-only
// semantics; the writer must not import internal/swarm, so the names are
// defined here for Task 3.11 to alias.
type FeedUpdate struct {
	// Feed is the canonical "feed://<40 lowercase hex owner>/<64 lowercase hex
	// topic>" wire form. Anything else is rejected before any read or write.
	Feed string
	// Ref is the immutable content reference: exactly 64 hex characters
	// (32 bytes). A genuine uppercase ref is normalised to lowercase.
	Ref string
	// CreateOnly writes the feed's FIRST update (index 0) only. It reports
	// ErrFeedAlreadyExists — and never overwrites — if the feed already exists.
	CreateOnly bool
}

// ErrFeedAlreadyExists is the stable create-only outcome: the feed already held
// an authenticated update at lookup time, or the read-back showed another ref
// at index 0. It is never a success. It carries no ref/index/owner data. It does
// NOT promise that nothing was overwritten (see the FeedWriter preconditions).
var ErrFeedAlreadyExists = errors.New("docstore: feed already exists")

// ErrOutcomeUnknown marks every failure after the put started (put error,
// verification exhausted, cancellation): the update MAY have committed. The
// caller must read the feed and reconcile before retrying; a blind retry of a
// regular update appends the same ref again at the next index.
var ErrOutcomeUnknown = errors.New("docstore: feed update outcome unknown")

// ErrFeedConflict is the non-create-only outcome of a lost slot: the expected
// next index already holds another writer's update, or the feed advanced past
// it. The writer never re-puts automatically.
var ErrFeedConflict = errors.New("docstore: feed update conflict")

// Defaults for read-back verification after a successful put. They bound the
// eventual-consistency window; a caller may override them per writer.
const (
	defaultVerifyAttempts = 3
	defaultVerifyBackoff  = 200 * time.Millisecond
)

// PRECONDITIONS (the network gives no compare-and-swap):
//   - Bee keeps no first-writer-wins slot for a single-owner chunk: a later stamp
//     with a newer timestamp REPLACES a same-address SOC, even in an immutable
//     batch, and different gateways may serve the old and the new version. So a
//     lookup that says "not found" (a gateway can hide a head) followed by a put
//     can overwrite a live head, and the read-back will then show the new value.
//   - The CALLER is the authority: it must know whether the feed may be created
//     (its own record of creation), and it must serialise all writers of a feed
//     (one writer per feed across processes). Under those two rules the writer is
//     correct; without them it can overwrite or fork a feed and still return nil.
//   - Every error wrapping ErrOutcomeUnknown may have committed; read the feed and
//     reconcile before retrying.
//   - A later legitimate update landing before the read-back is reported as a
//     conflict (the read-back sees only the latest index); with one writer per
//     feed that cannot happen.
//
// FeedWriter signs and puts the next update of a Swarm sequence feed into a
// chunk store, with no Bee node HTTP API. It is the writer counterpart of
// FeedReader: the reader is the oracle that verifies what the writer wrote.
//
// The writer validates every input BEFORE any read or write, so a rejected
// update has zero side effects. Because a gateway's not-found is not proof of
// absence, a create-only update only reports success after a bounded read-back
// proves index 0 holds this update's reference.
type FeedWriter struct {
	// Reader resolves the current latest update (and, in create-only mode,
	// provides the authenticated positive evidence that a feed exists).
	Reader *FeedReader
	// Putter stores the signed update. It MUST already stamp chunks; the
	// caller composes chunkstore.NewStampingPutter.
	Putter storage.Putter
	// Signer signs each update. Its Ethereum address must equal the feed owner.
	Signer beecrypto.Signer
	// Now supplies the wall clock; nil means time.Now. It is consulted for the
	// update timestamp (Unix seconds).
	Now func() time.Time
	// VerifyAttempts is the read-back retry bound; zero means
	// defaultVerifyAttempts.
	VerifyAttempts int
	// VerifyBackoff is the delay between read-back attempts; zero means
	// defaultVerifyBackoff. The sleep is context-aware.
	VerifyBackoff time.Duration
}

// Update signs and puts ONE sequence-feed update.
//
// Validation is total and happens first: the feed must be canonical, the ref
// exactly 64 hex (normalised), the signer present, and the signer's Ethereum
// address must equal the feed owner. Any failure is data-free and performs ZERO
// reads and puts.
//
// A create-only update reads first: an authenticated update (or any lookup
// error other than not-found) aborts, with the former mapped to
// ErrFeedAlreadyExists and zero puts. It then writes index 0 and only reports
// success once the read-back shows index 0 with this ref; a different ref at
// index 0, or any index above 0, is ErrFeedAlreadyExists. A store that never
// reveals index 0 makes verification fail (retryable), never a false success.
//
// A non-create update requires an existing feed: not-found aborts with an error
// wrapping resolve.ErrFeedNotFound and zero puts. It writes latest.Index+1 and
// reports success only once the read-back shows that index with this ref; a
// different ref, or a later index, is ErrFeedConflict.
//
// Timestamps (Unix seconds, as Bee uses) are ts = max(Now().Unix(),
// prev.Timestamp+1) relative to the head this writer SAW; a rolled-back view can
// yield a value not above a later published one, and a head at MaxInt64 is
// refused rather than wrapped.
//
// A put error is returned wrapped with %w after a single read-back attempt: if
// that read shows this update landed, the put is treated as an ambiguous
// success; otherwise the put error is returned. The writer never re-puts
// automatically.
func (w *FeedWriter) Update(ctx context.Context, update FeedUpdate) error {
	// 1. Validate everything before any Get or Put.
	ownerHex, topicHex, err := parseCanonicalFeed(update.Feed)
	if err != nil {
		return fmt.Errorf("docstore: feed update: %w", err)
	}
	ref, err := parseFeedRef(update.Ref)
	if err != nil {
		return err
	}
	if w == nil || isNilDep(w.Signer) {
		return errors.New("docstore: feed writer signer is not configured")
	}
	if w.Reader == nil || isNilDep(w.Reader.Store) {
		return errors.New("docstore: feed writer reader is not configured")
	}
	if isNilDep(w.Putter) {
		return errors.New("docstore: feed writer putter is not configured")
	}
	ownerAddr, err := w.Signer.EthereumAddress()
	if err != nil {
		return errors.New("docstore: feed writer signer has no ethereum address")
	}
	if ownerAddr != common.HexToAddress(ownerHex) {
		return errors.New("docstore: feed owner does not match the signer owner")
	}
	topic, err := hex.DecodeString(topicHex)
	if err != nil {
		return fmt.Errorf("docstore: feed update: %w", ErrNotCanonicalFeed)
	}

	// A context already cancelled must fail before any read or write, even over
	// a store that ignores context.
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("docstore: feed update: %w", err)
	}

	// 3/4. Resolve the next index (and, for create-only, the existence check).
	next, prev, err := w.nextIndex(ctx, ownerAddr, topic, update.CreateOnly)
	if err != nil {
		return err
	}

	// 2. Strictly monotonic timestamp.
	ts := w.now().Unix()
	if prev != nil && ts <= prev.Timestamp {
		if prev.Timestamp == math.MaxInt64 {
			return errors.New("docstore: feed head timestamp is at its maximum; refusing to wrap")
		}
		ts = prev.Timestamp + 1
	}

	putter, err := feeds.NewPutter(w.Putter, w.Signer, topic)
	if err != nil {
		return fmt.Errorf("docstore: feed putter: %w", err)
	}
	payload, err := BuildPayload(ts, ref)
	if err != nil {
		return err
	}

	// 5. Put, then verify.
	if err := putter.Put(ctx, seqIndex(next), payload); err != nil {
		// Ambiguous put: the chunk may have landed before the error surfaced.
		// A single read-back decides; there is no retry.
		if w.readBack(ctx, ownerAddr, topic, next, ref) {
			return nil
		}
		return fmt.Errorf("docstore: feed put: %w: %w", ErrOutcomeUnknown, err)
	}

	return w.verify(ctx, ownerAddr, topic, next, ref, update.CreateOnly)
}

// nextIndex resolves the sequence index the update must use.
//
// For create-only it returns index 0 only when the feed is conclusively absent;
// authenticated positive evidence aborts with ErrFeedAlreadyExists and every
// other lookup error aborts unchanged. For a non-create update an absent feed
// aborts with an error wrapping resolve.ErrFeedNotFound.
func (w *FeedWriter) nextIndex(ctx context.Context, owner common.Address, topic []byte, createOnly bool) (uint64, *Update, error) {
	latest, err := w.Reader.Latest(ctx, owner, topic)
	if err != nil {
		if errors.Is(err, resolve.ErrFeedNotFound) {
			if createOnly {
				return 0, nil, nil
			}
			return 0, nil, fmt.Errorf("docstore: feed update requires an existing feed: %w", resolve.ErrFeedNotFound)
		}
		return 0, nil, fmt.Errorf("docstore: feed update: %w", err)
	}
	if createOnly {
		return 0, nil, fmt.Errorf("docstore: feed update: %w", ErrFeedAlreadyExists)
	}
	return latest.Index + 1, &latest, nil
}

// readBack reports whether a single lookup already shows OUR update at index.
// It is used only for the ambiguous-put decision.
func (w *FeedWriter) readBack(ctx context.Context, owner common.Address, topic []byte, index uint64, ref swarm.Address) bool {
	upd, err := w.Reader.Latest(ctx, owner, topic)
	if err != nil {
		return false
	}
	return upd.Index == index && upd.Ref.Equal(ref)
}

// verify is the bounded read-back after a successful put. It retries only while
// the store has not caught up (not-found or an index below the expected one)
// and never re-puts. A matching index+ref is success; a different ref at the
// same index, or a later index, is a lost slot; an exhausted retry bound or a
// non-not-found lookup error is a retryable error, never a false success.
func (w *FeedWriter) verify(ctx context.Context, owner common.Address, topic []byte, index uint64, ref swarm.Address, createOnly bool) error {
	attempts := w.VerifyAttempts
	if attempts <= 0 {
		attempts = defaultVerifyAttempts
	}
	backoff := w.VerifyBackoff
	if backoff <= 0 {
		backoff = defaultVerifyBackoff
	}

	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			if err := sleepContext(ctx, backoff); err != nil {
				return fmt.Errorf("docstore: feed verify: %w: %w", ErrOutcomeUnknown, err)
			}
		}
		upd, err := w.Reader.Latest(ctx, owner, topic)
		if err != nil {
			if errors.Is(err, resolve.ErrFeedNotFound) {
				lastErr = err
				continue
			}
			return fmt.Errorf("docstore: feed verify: %w: %w", ErrOutcomeUnknown, err)
		}
		switch {
		case upd.Index == index:
			if upd.Ref.Equal(ref) {
				return nil
			}
			return w.lostSlot(createOnly)
		case upd.Index < index:
			lastErr = fmt.Errorf("docstore: feed is at index %d, expected %d: %w", upd.Index, index, resolve.ErrFeedNotFound)
		default:
			return w.lostSlot(createOnly)
		}
	}

	if lastErr == nil {
		lastErr = errors.New("docstore: feed update was not observed in the store")
	}
	return fmt.Errorf("docstore: feed update not verified after %d attempts: %w: %w", attempts, ErrOutcomeUnknown, lastErr)
}

// lostSlot classifies a slot won by another writer (or a feed advanced past the
// expected index): already-exists for create-only, conflict otherwise.
func (w *FeedWriter) lostSlot(createOnly bool) error {
	if createOnly {
		return fmt.Errorf("docstore: feed update: %w", ErrFeedAlreadyExists)
	}
	return fmt.Errorf("docstore: feed update: %w", ErrFeedConflict)
}

// isNilDep reports a nil interface or an interface holding a nil pointer, so a
// misconfigured writer fails with an error instead of a nil dereference.
func isNilDep(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Ptr, reflect.Map, reflect.Slice, reflect.Func, reflect.Interface, reflect.Chan:
		return rv.IsNil()
	}
	return false
}

// now returns the configured clock or time.Now.
func (w *FeedWriter) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

// sleepContext waits for d or until ctx is done, whichever comes first.
func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// parseFeedRef validates a 64-hex immutable reference (either case) and returns
// its 32-byte address. A genuine uppercase ref is accepted: the address is the
// normalised form.
func parseFeedRef(s string) (swarm.Address, error) {
	if len(s) != 2*swarm.HashSize || !isHex(s) {
		return swarm.ZeroAddress, errors.New("docstore: feed update ref must be exactly 64 hex characters")
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return swarm.ZeroAddress, errors.New("docstore: feed update ref must be exactly 64 hex characters")
	}
	return swarm.NewAddress(b), nil
}

// isHex reports whether s is exactly s's length of hex characters of either
// case (the caller checks the length).
func isHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return len(s) > 0
}
