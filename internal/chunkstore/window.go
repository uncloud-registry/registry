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
// Slot burn: a window whose stamping succeeded but whose uploads failed keeps
// its slots reserved at the control plane; a retry of the same chunks reuses
// them because the control plane keys slots by identity address.
type WindowedPutter struct {
	next        storage.Putter
	stamper     BatchStamper
	window      int
	concurrency int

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
	return &WindowedPutter{
		next:        next,
		stamper:     s,
		window:      window,
		concurrency: concurrency,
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
// Flush. After Close, Put returns an error.
func (w *WindowedPutter) Close() error {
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
			return err
		}
		if w.sticky != nil {
			return w.sticky
		}
	}

	chunks := make([]swarm.Chunk, len(buf))
	for i, b := range buf {
		chunks[i] = b.ch.WithStamp(stamps[i])
	}
	// (d) start this window's uploads in the background.
	w.inflight = w.startUploads(ctx, chunks)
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

func (g *uploadGroup) stopped() bool {
	select {
	case <-g.stop:
		return true
	default:
		return false
	}
}

// startUploads launches up to w.concurrency workers over chunks and returns
// immediately. The workers use a context derived from ctx; cancel() (used by
// Close) releases them.
func (w *WindowedPutter) startUploads(ctx context.Context, chunks []swarm.Chunk) *uploadGroup {
	grpCtx, cancel := context.WithCancel(ctx)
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
				}
			}
		}()
	}

	go func() {
		grp.wg.Wait()
		// Release the derived context so a long-lived parent (e.g.
		// context.Background) does not retain this window's children.
		grp.cancel()
		close(grp.done)
	}()
	return grp
}
