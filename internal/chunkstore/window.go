package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// Item mirrors stamper.Item: Addr is the chunk address the stamp signs, ID the
// identity address (Bee's storage.IdentityAddress) that keys the stamp slot.
type Item struct{ Addr, ID swarm.Address }

// BatchStamper stamps a whole window in one call. The concrete implementation
// is the control-plane client's adapter (internal/stamper/client), so that
// chunkstore never imports the stamper packages.
type BatchStamper interface {
	StampMany(ctx context.Context, items []Item) ([]swarm.Stamp, error)
}

const (
	defaultWindow      = 512
	maxWindow          = 2048
	defaultConcurrency = 8
	maxConcurrency     = 64
)

var errWindowClosed = errors.New("chunkstore: windowed putter closed")

// WindowedPutter batches chunks from Bee's splitter, stamps each full window
// with ONE BatchStamper call, and uploads the window concurrently.
//
// Pipeline: a flush (a) takes the buffered window (duplicates already removed),
// (b) stamps it with one StampMany call, (c) waits until the PREVIOUS window's
// uploads have fully finished (returning their sticky error if any), and
// (d) starts this window's uploads on up to concurrency workers in the
// background, then returns without waiting for them. The public Flush flushes
// the partial window and only then waits for all uploads.
//
// While window k uploads, the caller fills window k+1 and window k+1 is
// stamped; window k+1's uploads never start before window k's uploads finish.
// That ordering is what keeps SOC revisions of one identity ordered, and it
// bounds memory to TWO windows of payload (one buffered or stamped, one
// uploading) plus the chunks of callers blocked on the lock. This holds by
// construction (one payload copy per chunk); no test measures heap.
// Each chunk is copied exactly once.
//
// IMPORTANT: Flush MUST be called after Split. Forgetting it leaves the last
// partial window UNSTORED (a dropped file); Put only triggers a flush when the
// window fills.
//
// Put/Flush/Close are safe for concurrent use (a mutex guards the state; the
// stamp call may run under it). Bee's splitter calls Put sequentially, so
// contention is not expected. Put copies the caller's chunk, so the caller's
// buffer is free to reuse as soon as Put returns.
//
// Context ownership: values on the caller's ctx do not reach uploads. A
// Put/Flush ctx governs only stamping and how long THAT call waits; the
// background uploads run on a putter-owned context and outlive the call that
// started them until they finish, fail, or Close cancels them. A cancelled
// request therefore never turns a started (or pending) upload into silent data
// loss: the group records the shortfall and the putter goes sticky.
//
// Slot burn: a window whose stamping succeeded but whose uploads failed keeps
// its slots reserved at the control plane; a retry of the same chunks reuses
// them because the control plane keys slots by identity address. Put and
// flushLocked harvest a finished, failed window before stamping the next one,
// so a failure is not followed by a fresh stamp. A failure that happens WHILE
// the next window is being stamped is still only noticed at the await step.
type WindowedPutter struct {
	next        storage.Putter
	stamper     BatchStamper
	window      int
	concurrency int

	life       context.Context
	lifeCancel context.CancelCauseFunc

	mu       sync.Mutex
	buf      []buffered
	seen     map[string]int
	inflight *uploadGroup
	sticky   error
	closeErr bool // sticky was set by Close's own cancellation
	closed   bool
}

var _ storage.Putter = (*WindowedPutter)(nil)

type buffered struct {
	ch swarm.Chunk
	id swarm.Address
}

// NewWindowedPutter builds a putter. window <= 0 means 512, > 2048 means 2048;
// concurrency <= 0 means 8, > 64 means 64.
func NewWindowedPutter(next storage.Putter, s BatchStamper, window, concurrency int) *WindowedPutter {
	return NewWindowedPutterContext(context.Background(), next, s, window, concurrency)
}

// NewWindowedPutterContext is NewWindowedPutter with an explicit parent for the
// putter's lifetime: the background uploads (and stamping interrupted by Close)
// end when parent ends, in addition to Close. A deadline on parent therefore
// bounds the WHOLE upload, including gateway PUTs that outlive the Put/Flush
// call that started them. Values on parent still do not reach uploads' callers'
// contexts. A nil parent means context.Background().
func NewWindowedPutterContext(parent context.Context, next storage.Putter, s BatchStamper, window, concurrency int) *WindowedPutter {
	if parent == nil {
		parent = context.Background()
	}
	switch {
	case window <= 0:
		window = defaultWindow
	case window > maxWindow:
		window = maxWindow
	}
	switch {
	case concurrency <= 0:
		concurrency = defaultConcurrency
	case concurrency > maxConcurrency:
		concurrency = maxConcurrency
	}
	life, lifeCancel := context.WithCancelCause(parent)
	return &WindowedPutter{
		next:        next,
		stamper:     s,
		window:      window,
		concurrency: concurrency,
		life:        life,
		lifeCancel:  lifeCancel,
		seen:        make(map[string]int),
	}
}

// Put buffers a copy of ch. It returns without a network call until the window
// fills; the Put that fills it runs the flush and returns its error. The
// identity address is computed here, and a chunk whose identity cannot be
// computed is rejected by this Put without poisoning the putter.
func (w *WindowedPutter) Put(ctx context.Context, ch swarm.Chunk) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.harvestLocked()
	if w.sticky != nil {
		if w.closeErr {
			return errWindowClosed
		}
		return w.sticky
	}
	if w.closed {
		return errWindowClosed
	}
	// Compute the identity address and copy the chunk only after the sticky and
	// closed checks: a malformed chunk after a failure reports the failure, and
	// callers waiting on the lock hold no payload copy.
	id, err := storage.IdentityAddress(ch)
	if err != nil {
		return fmt.Errorf("identity address %s: %w", ch.Address(), err)
	}
	// A CAC's identity is the caller's own address slice; clone it so a reused
	// caller buffer cannot change the stamping identity.
	id = swarm.NewAddress(append([]byte(nil), id.Bytes()...))
	cp := copyChunkShell(ch)

	key := ch.Address().ByteString()
	if i, ok := w.seen[key]; ok {
		b := w.buf[i]
		if b.id.Equal(id) && bytes.Equal(b.ch.Data(), cp.Data()) {
			return nil // duplicate: stamped and uploaded once
		}
		// Same address but different identity or data is a SOC revision. It
		// must not be dropped or reordered: flush the current window first so
		// the revisions land in different windows with ordered uploads.
		if err := w.flushLocked(ctx, false); err != nil {
			return err
		}
	}
	w.seen[key] = len(w.buf)
	w.buf = append(w.buf, buffered{ch: cp, id: id})
	if len(w.buf) >= w.window {
		return w.flushLocked(ctx, false)
	}
	return nil
}

// Flush flushes any partial window and waits for all in-flight uploads,
// returning the sticky error if any. Calling it with nothing buffered and no
// uploads in flight is a no-op returning nil. After a successful Flush the
// putter is reusable for a new file.
func (w *WindowedPutter) Flush(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flushLocked(ctx, true)
}

// Close cancels in-flight work, waits for the upload workers to exit, and
// returns a sticky error if any. It is safe to call multiple times and after
// Flush. After Close, Put returns an error. Cancelling the putter-owned context
// first is what interrupts a Put/Flush blocked in stamping or in the upload
// await. Close returns an upload failure that really happened before Close, but
// not the cancellation Close itself caused: the putter goes closed (new chunks
// are refused with errWindowClosed), not sticky, for its own cancel.
func (w *WindowedPutter) Close() error {
	w.lifeCancel(errWindowClosed)
	w.mu.Lock()
	w.closed = true
	w.buf = nil
	w.seen = make(map[string]int)
	grp := w.inflight
	w.mu.Unlock()

	if grp != nil {
		grp.cancel()
		<-grp.done
		w.mu.Lock()
		if w.inflight == grp {
			w.inflight = nil
		}
		if gerr := grp.err(); gerr != nil {
			w.setStickyLocked(gerr, grp.closedByPutter())
		}
		err := w.closeResultLocked()
		w.mu.Unlock()
		return err
	}
	w.mu.Lock()
	err := w.closeResultLocked()
	w.mu.Unlock()
	return err
}

// closeResultLocked is the sticky failure unless Close's own cancellation
// caused it.
func (w *WindowedPutter) closeResultLocked() error {
	if w.closeErr {
		return nil
	}
	return w.sticky
}

// closeCaused reports whether err is the cancellation Close itself caused: the
// putter's lifetime is cancelled and err is a cancellation (or the close cause).
// A genuine failure that merely happens after Close started is not matched.
func closeCaused(life context.Context, err error) bool {
	return life.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, errWindowClosed))
}

// setStickyLocked records the first failure and notes whether it was caused by
// the putter being closed, which Close must not report as a failure.
func (w *WindowedPutter) setStickyLocked(err error, byClose bool) {
	// First failure wins, except that a genuine one replaces a Close-caused
	// cancellation, which must never hide it.
	if w.sticky == nil || (w.closeErr && !byClose) {
		w.sticky, w.closeErr = err, byClose
	}
}

// harvestLocked adopts the error of an already-finished upload group into
// sticky without waiting. An earlier window whose uploads failed must stop a
// later window from being stamped (burning its slots), so Put and flushLocked
// call this before touching the buffer.
func (w *WindowedPutter) harvestLocked() {
	grp := w.inflight
	if grp == nil {
		return
	}
	select {
	case <-grp.done:
		if err := grp.err(); err != nil {
			w.setStickyLocked(err, grp.closedByPutter())
		}
		w.inflight = nil
	default:
	}
}

// flushLocked runs steps a-d. final is true for the public Flush, which also
// waits for this window's uploads.
func (w *WindowedPutter) flushLocked(ctx context.Context, final bool) error {
	w.harvestLocked()
	if w.sticky != nil {
		if w.closeErr {
			return errWindowClosed
		}
		return w.sticky
	}
	if w.closed {
		return errWindowClosed
	}
	if len(w.buf) == 0 {
		if final {
			return w.awaitInflightLocked(ctx)
		}
		return nil
	}
	// A public Flush that arrives with a dead ctx must not detach and stamp a
	// window it can never wait for: the buffered chunks would look stored.
	if final && ctx.Err() != nil {
		w.setStickyLocked(fmt.Errorf("window of %d chunks not stamped: %w", len(w.buf), ctx.Err()), false)
		return w.sticky
	}

	buf := w.buf
	w.buf = nil
	w.seen = make(map[string]int)

	// (b) stamp the whole window in one call. Derive the stamping ctx from the
	// caller's ctx AND the putter's lifetime, so Close interrupts a stamper that
	// blocks while this call holds w.mu.
	sctx, stop := context.WithCancel(ctx)
	defer stop()
	stopAfter := context.AfterFunc(w.life, stop)
	defer stopAfter()
	items := make([]Item, len(buf))
	for i, b := range buf {
		items[i] = Item{Addr: b.ch.Address(), ID: b.id}
	}
	stamps, err := w.stamper.StampMany(sctx, items)
	if err != nil {
		w.setStickyLocked(fmt.Errorf("stamp window of %d chunks first %s: %w", len(buf), buf[0].ch.Address(), err), ctx.Err() == nil && closeCaused(w.life, err))
		return w.sticky
	}
	if err := checkWindowStamps(stamps, len(buf), buf[0].ch.Address()); err != nil {
		w.sticky = err
		return w.sticky
	}

	// (c) wait for the previous window's uploads; return their sticky error.
	if w.inflight != nil {
		if err := w.awaitInflightLocked(ctx); err != nil {
			// A real upload error is already sticky and stays first; a ctx
			// error here means this stamped window may never be uploaded, so
			// it, too, must be sticky.
			w.setStickyLocked(fmt.Errorf("window of %d chunks stamped but not uploaded (slots stay reserved): %w", len(buf), err), ctx.Err() == nil && closeCaused(w.life, err))
			return w.sticky
		}
		if w.sticky != nil {
			return w.sticky
		}
	}

	chunks := make([]swarm.Chunk, len(buf))
	for i, b := range buf {
		chunks[i] = b.ch.WithStamp(stamps[i])
	}
	// (d) start this window's uploads in the background, owned by the putter.
	w.inflight = w.startUploads(chunks)
	if final {
		return w.awaitInflightLocked(ctx)
	}
	return nil
}

// awaitInflightLocked waits for the single in-flight upload group, returning a
// sticky error if the group failed, ctx.Err() promptly if ctx is cancelled, or
// the putter's own cause if Close cancelled the putter, so that a caller
// blocked here does not keep w.mu against Close.
func (w *WindowedPutter) awaitInflightLocked(ctx context.Context) error {
	grp := w.inflight
	if grp == nil {
		return w.sticky
	}
	select {
	case <-grp.done:
		if err := grp.err(); err != nil {
			w.setStickyLocked(err, grp.closedByPutter())
		}
		w.inflight = nil
		return w.sticky
	case <-w.life.Done():
		return context.Cause(w.life)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func checkWindowStamps(stamps []swarm.Stamp, want int, first swarm.Address) error {
	if len(stamps) != want {
		return fmt.Errorf("stamp window of %d chunks first %s: got %d stamps", want, first, len(stamps))
	}
	for i, s := range stamps {
		if s == nil || len(s.Index()) == 0 {
			return fmt.Errorf("stamp window of %d chunks first %s: empty stamp at %d", want, first, i)
		}
	}
	return nil
}

// uploadGroup tracks one window's background uploads. stop is closed on the
// first error so no worker starts a chunk after that; already in-flight chunks
// complete.
type uploadGroup struct {
	done     chan struct{}
	stop     chan struct{}
	cancel   context.CancelFunc
	life     context.Context
	stopOnce sync.Once

	mu         sync.Mutex
	errv       error
	afterClose bool // errv is the cancellation Close caused, not a real failure
	put        int  // successful next.Put calls in this group
	wg         sync.WaitGroup
}

func (g *uploadGroup) err() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.errv
}

func (g *uploadGroup) setErr(err error) {
	g.mu.Lock()
	byClose := closeCaused(g.life, err)
	// First error wins, except that a genuine failure replaces a recorded
	// Close-caused cancellation, which must never hide it.
	if g.errv == nil || (g.afterClose && !byClose) {
		g.errv = err
		g.afterClose = byClose
	}
	g.mu.Unlock()
	g.stopOnce.Do(func() { close(g.stop) })
}

// closedByPutter reports whether the group's first error was recorded after the
// putter's lifetime was cancelled, i.e. caused by Close rather than a real
// upload failure.
func (g *uploadGroup) closedByPutter() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.afterClose
}

// noteStored records one chunk the worker successfully handed to next.
func (g *uploadGroup) noteStored() {
	g.mu.Lock()
	g.put++
	g.mu.Unlock()
}

func (g *uploadGroup) stored() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.put
}

func (g *uploadGroup) stopped() bool {
	select {
	case <-g.stop:
		return true
	default:
		return false
	}
}

// startUploads launches up to w.concurrency workers over chunks and returns
// immediately. The workers run on a context derived from the putter's lifetime
// (NOT from any caller's ctx), so uploads outlive the Put/Flush that triggered
// them; cancel() (used by Close) releases them.
func (w *WindowedPutter) startUploads(chunks []swarm.Chunk) *uploadGroup {
	grpCtx, cancel := context.WithCancel(w.life)
	grp := &uploadGroup{done: make(chan struct{}), stop: make(chan struct{}), cancel: cancel, life: w.life}
	work := make(chan swarm.Chunk)

	// Feeder.
	grp.wg.Add(1)
	go func() {
		defer grp.wg.Done()
		defer close(work)
		for _, ch := range chunks {
			select {
			case work <- ch:
			case <-grp.stop:
				return
			case <-grpCtx.Done():
				return
			}
		}
	}()

	workers := w.concurrency
	if workers > len(chunks) {
		workers = len(chunks)
	}
	for i := 0; i < workers; i++ {
		grp.wg.Add(1)
		go func() {
			defer grp.wg.Done()
			for {
				select {
				case <-grpCtx.Done():
					return
				case <-grp.stop:
					return
				case ch, ok := <-work:
					if !ok {
						return
					}
					if grpCtx.Err() != nil || grp.stopped() {
						return
					}
					if err := w.next.Put(grpCtx, ch); err != nil {
						grp.setErr(fmt.Errorf("upload %s: %w", ch.Address(), err))
						return
					}
					grp.noteStored()
				}
			}
		}()
	}

	go func() {
		grp.wg.Wait()
		// A group that stopped without an explicit error (its own ctx was
		// cancelled) still owes the caller the chunks it did not store; record
		// that so the shortfall can never look like success.
		if grp.err() == nil && grp.stored() != len(chunks) {
			grp.setErr(fmt.Errorf("uploads incomplete: %d of %d chunks stored: %w",
				grp.stored(), len(chunks), context.Cause(grpCtx)))
		}
		// Release the derived context so a long-lived parent (e.g.
		// context.Background) does not retain this window's children.
		grp.cancel()
		close(grp.done)
	}()
	return grp
}
