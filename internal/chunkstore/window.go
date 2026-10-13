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
// bounds memory to TWO windows: one being buffered or stamped, one uploading.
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
// them because the control plane keys slots by identity address.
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
	life, lifeCancel := context.WithCancelCause(context.Background())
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
	id, err := storage.IdentityAddress(ch)
	if err != nil {
		return fmt.Errorf("identity address %s: %w", ch.Address(), err)
	}
	cp := copyChunkShell(ch)

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sticky != nil {
		return w.sticky
	}
	if w.closed {
		return errWindowClosed
	}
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
// returns the sticky error if any. It is safe to call multiple times and after
// Flush. After Close, Put returns an error. Cancelling the putter-owned context
// first means an in-flight upload group cannot end as a silent success; Close
// reports the abandoned work even though it does not make the putter sticky
// (new chunks are refused with errWindowClosed, not the upload error).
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
		err := w.sticky
		if err == nil {
			err = grp.err()
		}
		w.mu.Unlock()
		return err
	}
	w.mu.Lock()
	err := w.sticky
	w.mu.Unlock()
	return err
}

// flushLocked runs steps a-d. final is true for the public Flush, which also
// waits for this window's uploads.
func (w *WindowedPutter) flushLocked(ctx context.Context, final bool) error {
	if w.sticky != nil {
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
		w.sticky = fmt.Errorf("window of %d chunks not stamped: %w", len(w.buf), ctx.Err())
		return w.sticky
	}

	buf := w.buf
	w.buf = nil
	w.seen = make(map[string]int)

	// (b) stamp the whole window in one call.
	items := make([]Item, len(buf))
	for i, b := range buf {
		items[i] = Item{Addr: b.ch.Address(), ID: b.id}
	}
	stamps, err := w.stamper.StampMany(ctx, items)
	if err != nil {
		w.sticky = fmt.Errorf("stamp window of %d chunks first %s: %w", len(buf), buf[0].ch.Address(), err)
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
			if w.sticky == nil {
				w.sticky = fmt.Errorf("window of %d chunks stamped but not uploaded (slots stay reserved): %w", len(buf), err)
			}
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
// sticky error if the group failed, or ctx.Err() promptly if ctx is cancelled
// before the uploads drain.
func (w *WindowedPutter) awaitInflightLocked(ctx context.Context) error {
	grp := w.inflight
	if grp == nil {
		return w.sticky
	}
	select {
	case <-grp.done:
		if err := grp.err(); err != nil && w.sticky == nil {
			w.sticky = err
		}
		w.inflight = nil
		return w.sticky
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
	stopOnce sync.Once

	mu   sync.Mutex
	errv error
	put  int // successful next.Put calls in this group
	wg   sync.WaitGroup
}

func (g *uploadGroup) err() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.errv
}

func (g *uploadGroup) setErr(err error) {
	g.mu.Lock()
	if g.errv == nil {
		g.errv = err
	}
	g.mu.Unlock()
	g.stopOnce.Do(func() { close(g.stop) })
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
	grp := &uploadGroup{done: make(chan struct{}), stop: make(chan struct{}), cancel: cancel}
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
