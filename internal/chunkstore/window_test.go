package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// ---------------------------------------------------------------------------
// Fakes.
// ---------------------------------------------------------------------------

// fakeBatchStamper records every StampMany call and returns one fixed stamp per
// item unless overridden.
type fakeBatchStamper struct {
	mu     sync.Mutex
	calls  [][]Item
	err    error
	stamps func(items []Item) ([]swarm.Stamp, error)
}

func (f *fakeBatchStamper) StampMany(_ context.Context, items []Item) ([]swarm.Stamp, error) {
	f.mu.Lock()
	cp := make([]Item, len(items))
	copy(cp, items)
	f.calls = append(f.calls, cp)
	fn := f.stamps
	err := f.err
	f.mu.Unlock()

	if fn != nil {
		return fn(items)
	}
	if err != nil {
		return nil, err
	}
	out := make([]swarm.Stamp, len(items))
	for i := range out {
		out[i] = fixedStamp()
	}
	return out, nil
}

func (f *fakeBatchStamper) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeBatchStamper) totalItems() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		n += len(c)
	}
	return n
}

// blockingBatchStamper blocks every StampMany until its ctx is done, so a test
// can hold a Put/Flush inside stamping while Close runs.
type blockingBatchStamper struct {
	started chan struct{}
	once    sync.Once
	mu      sync.Mutex
	calls   int
}

func newBlockingBatchStamper() *blockingBatchStamper {
	return &blockingBatchStamper{started: make(chan struct{})}
}

func (b *blockingBatchStamper) StampMany(ctx context.Context, items []Item) ([]swarm.Stamp, error) {
	b.mu.Lock()
	b.calls++
	b.mu.Unlock()
	b.once.Do(func() { close(b.started) })
	<-ctx.Done()
	return nil, ctx.Err()
}

// putEvent is one start/done marker from recordPutter.
type putEvent struct {
	seq   int
	phase string
	addr  swarm.Address
	data  []byte
}

// recordPutter records stored chunks and start/done events. gate, when non-nil,
// blocks every Put until it is closed (or ctx is done). onPut may inject a
// per-chunk error before storing.
type recordPutter struct {
	mu       sync.Mutex
	gate     chan struct{}
	onPut    func(swarm.Chunk) error
	stored   []swarm.Chunk
	events   []putEvent
	seq      int
	calls    int
	uploaded atomic.Int64
}

func (p *recordPutter) Put(ctx context.Context, ch swarm.Chunk) error {
	p.mu.Lock()
	p.calls++
	p.seq++
	p.events = append(p.events, putEvent{seq: p.seq, phase: "start", addr: ch.Address(), data: append([]byte(nil), ch.Data()...)})
	gate := p.gate
	p.mu.Unlock()

	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if p.onPut != nil {
		if err := p.onPut(ch); err != nil {
			return err
		}
	}
	p.mu.Lock()
	p.seq++
	p.events = append(p.events, putEvent{seq: p.seq, phase: "done", addr: ch.Address(), data: append([]byte(nil), ch.Data()...)})
	p.stored = append(p.stored, ch)
	p.mu.Unlock()
	p.uploaded.Add(1)
	return nil
}

func (p *recordPutter) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

func (p *recordPutter) storedLen() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.stored)
}

func (p *recordPutter) snapshotEvents() []putEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]putEvent(nil), p.events...)
}

// countStartsFor counts start events whose data matches one of the given.
func (p *recordPutter) countStartsFor(datas [][]byte) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, ev := range p.events {
		if ev.phase != "start" {
			continue
		}
		for _, d := range datas {
			if bytes.Equal(ev.data, d) {
				n++
				break
			}
		}
	}
	return n
}

func testChunk(t *testing.T, i int) swarm.Chunk {
	t.Helper()
	ch, err := cac.New([]byte(fmt.Sprintf("window-chunk-%d", i)))
	if err != nil {
		t.Fatal(err)
	}
	return ch
}

func testChunks(t *testing.T, n int) []swarm.Chunk {
	t.Helper()
	out := make([]swarm.Chunk, n)
	for i := range out {
		out[i] = testChunk(t, i)
	}
	return out
}

// waitFor polls cond until true or the deadline expires.
func waitFor(t *testing.T, what string, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// waitGoroutines polls until the goroutine count returns to at most baseline.
func waitGoroutines(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseline {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("goroutines did not return to baseline: %d > %d", runtime.NumGoroutine(), baseline)
}

// waitGroupDone polls until the in-flight upload group has finished (success or
// failure), so a test can observe the group before triggering the next window.
func waitGroupDone(t *testing.T, w *WindowedPutter, d time.Duration) {
	t.Helper()
	waitFor(t, "upload group to finish", d, func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		g := w.inflight
		if g == nil {
			return true
		}
		select {
		case <-g.done:
			return true
		default:
			return false
		}
	})
}

// ---------------------------------------------------------------------------
// (a) Split 10,000 chunks through the putter into Memory; Join byte-exact;
// stamp calls == ceil(n/512).
// ---------------------------------------------------------------------------

func TestWindowedPutterSplitJoinAndStampCount(t *testing.T) {
	const size = 10000 * swarm.ChunkSize
	data := seededBytes(t, size, 1)
	mem := NewMemory()
	fs := &fakeBatchStamper{}
	w := NewWindowedPutter(mem, fs, 512, 8)

	root, err := Split(context.Background(), w, bytes.NewReader(data), redundancy.NONE)
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	if err := w.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	n := mem.Len()
	if n < 10000 {
		t.Fatalf("split produced %d chunks, want at least 10000", n)
	}
	wantCalls := (n + 511) / 512
	if got := fs.callCount(); got != wantCalls {
		t.Fatalf("stamp calls = %d, want ceil(%d/512) = %d", got, n, wantCalls)
	}
	if got := fs.callCount(); got >= n {
		t.Fatalf("stamper called per chunk: %d calls for %d chunks", got, n)
	}
	if got := fs.totalItems(); got != n {
		t.Fatalf("stamped items = %d, want %d", got, n)
	}
	rc, gotSize, err := Join(context.Background(), mem, root, redundancy.NONE)
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	if gotSize != int64(size) {
		t.Fatalf("reported size = %d, want %d", gotSize, size)
	}
	if got := readAll(t, rc); !bytes.Equal(got, data) {
		t.Fatal("round trip bytes differ")
	}
}

// ---------------------------------------------------------------------------
// (b) Memory bound: peak buffered-or-stamped-but-not-uploaded <= 2*window.
// A blocked next-putter lets the test observe the pipeline stall at two windows.
// ---------------------------------------------------------------------------

func TestWindowedPutterMemoryBound(t *testing.T) {
	const window = 4
	const total = 20
	chunks := testChunks(t, total)
	gate := make(chan struct{})
	np := &recordPutter{gate: gate}
	fs := &fakeBatchStamper{}
	w := NewWindowedPutter(np, fs, window, 4)

	var started, peak atomic.Int64
	stopMonitor := make(chan struct{})
	monitorDone := make(chan struct{})
	go func() {
		defer close(monitorDone)
		for {
			select {
			case <-stopMonitor:
				return
			default:
			}
			cur := started.Load() - np.uploaded.Load()
			for {
				old := peak.Load()
				if cur <= old || peak.CompareAndSwap(old, cur) {
					break
				}
			}
			time.Sleep(time.Millisecond)
		}
	}()

	loopDone := make(chan error, 1)
	go func() {
		for i := range chunks {
			started.Add(1)
			if err := w.Put(context.Background(), chunks[i]); err != nil {
				loopDone <- err
				return
			}
		}
		loopDone <- w.Flush(context.Background())
	}()

	// With uploads blocked, the pipeline stalls once two windows are in memory.
	waitFor(t, "two windows buffered", 3*time.Second, func() bool { return started.Load() == window*2 })
	time.Sleep(100 * time.Millisecond)
	if got := started.Load(); got != window*2 {
		t.Fatalf("started = %d while uploads blocked, want %d (memory not bounded)", got, window*2)
	}
	outstanding := started.Load() - np.uploaded.Load()
	if outstanding > 2*window {
		t.Fatalf("outstanding = %d, want <= %d", outstanding, 2*window)
	}
	if outstanding <= window {
		t.Fatalf("outstanding = %d, want > %d (no overlap, flush is waiting for its own uploads)", outstanding, window)
	}

	close(gate)
	if err := <-loopDone; err != nil {
		t.Fatalf("put loop: %v", err)
	}
	close(stopMonitor)
	<-monitorDone
	if got := peak.Load(); got > 2*window {
		t.Fatalf("peak in-memory chunks = %d, want <= %d", got, 2*window)
	}
	if got := np.storedLen(); got != total {
		t.Fatalf("stored = %d, want %d", got, total)
	}
}

// ---------------------------------------------------------------------------
// (c) Overlap: window k+1 is stamped while window k uploads, but window k+1
// uploads never start before window k's uploads all return.
// ---------------------------------------------------------------------------

func TestWindowedPutterPipelineOverlap(t *testing.T) {
	const window = 2
	chunks := testChunks(t, 4)
	gate := make(chan struct{})
	np := &recordPutter{gate: gate}
	fs := &fakeBatchStamper{}
	w := NewWindowedPutter(np, fs, window, 1)

	done := make(chan error, 1)
	go func() {
		for i := range chunks {
			if err := w.Put(context.Background(), chunks[i]); err != nil {
				done <- err
				return
			}
		}
		done <- w.Flush(context.Background())
	}()

	// Window 2's stamp call must start while window 1's uploads are blocked.
	waitFor(t, "window 2 stamped", 3*time.Second, func() bool { return fs.callCount() == 2 })
	if got := np.countStartsFor([][]byte{chunks[2].Data(), chunks[3].Data()}); got != 0 {
		t.Fatalf("window 2 uploads started (%d) while window 1 was blocked", got)
	}

	close(gate)
	if err := <-done; err != nil {
		t.Fatalf("put loop: %v", err)
	}

	// Every window 2 start must have a higher sequence than every window 1 done.
	w1done, w2start := -1, -1
	for _, ev := range np.snapshotEvents() {
		switch {
		case ev.phase == "done" && (bytes.Equal(ev.data, chunks[0].Data()) || bytes.Equal(ev.data, chunks[1].Data())):
			if ev.seq > w1done {
				w1done = ev.seq
			}
		case ev.phase == "start" && (bytes.Equal(ev.data, chunks[2].Data()) || bytes.Equal(ev.data, chunks[3].Data())):
			if w2start == -1 || ev.seq < w2start {
				w2start = ev.seq
			}
		}
	}
	if w1done == -1 || w2start == -1 {
		t.Fatalf("missing events: w1done=%d w2start=%d", w1done, w2start)
	}
	if w2start < w1done {
		t.Fatalf("window 2 upload started (seq %d) before window 1 finished (seq %d)", w2start, w1done)
	}
}

// ---------------------------------------------------------------------------
// (d) A failing upload is sticky, names the chunk, wraps the cause, keeps the
// ErrPermanent class, and stops further uploads.
// ---------------------------------------------------------------------------

func TestWindowedPutterUploadFailureSticky(t *testing.T) {
	const window = 4
	chunks := testChunks(t, 12)
	sentinel := fmt.Errorf("gateway rejected: %w", ErrPermanent)
	failAddr := chunks[6].Address() // 3rd chunk of window 2
	np := &recordPutter{onPut: func(ch swarm.Chunk) error {
		if ch.Address().Equal(failAddr) {
			return sentinel
		}
		return nil
	}}
	fs := &fakeBatchStamper{}
	w := NewWindowedPutter(np, fs, window, 1)

	for i := 0; i < 8; i++ {
		if err := w.Put(context.Background(), chunks[i]); err != nil {
			t.Fatalf("put %d: unexpected error %v", i, err)
		}
	}
	// Window 2's uploads have already failed. A following window must NOT be
	// stamped: the failure is harvested as sticky first.
	waitGroupDone(t, w, 3*time.Second)
	stampsBefore := fs.callCount()
	err := w.Put(context.Background(), chunks[8])
	if !errors.Is(err, sentinel) {
		t.Fatalf("put 8 = %v, want the sticky upload error", err)
	}
	if got := fs.callCount(); got != stampsBefore {
		t.Fatalf("stamper called %d times after a failed window, want %d", got, stampsBefore)
	}
	if !errors.Is(err, ErrPermanent) {
		t.Fatalf("sticky error = %v, want errors.Is ErrPermanent", err)
	}
	if !bytes.Contains([]byte(err.Error()), []byte(failAddr.String())) {
		t.Fatalf("sticky error %q does not name %s", err, failAddr)
	}

	callsAfter := np.callCount()
	if err := w.Put(context.Background(), chunks[9]); !errors.Is(err, sentinel) {
		t.Fatalf("later Put = %v, want the sticky error", err)
	}
	if err := w.Flush(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("later Flush = %v, want the sticky error", err)
	}
	if err := w.Close(); !errors.Is(err, sentinel) {
		t.Fatalf("Close = %v, want the sticky error", err)
	}
	if got := np.callCount(); got != callsAfter {
		t.Fatalf("uploads after the error: calls = %d, want %d", got, callsAfter)
	}
}

// ---------------------------------------------------------------------------
// (d2) A failed window burns slots: a following full window must not be stamped
// before the failure is harvested.
// ---------------------------------------------------------------------------

func TestWindowedPutterNoStampAfterFailedWindow(t *testing.T) {
	const window = 2
	chunks := testChunks(t, 4)
	sentinel := errors.New("upload rejected")
	np := &recordPutter{onPut: func(ch swarm.Chunk) error {
		if ch.Address().Equal(chunks[0].Address()) {
			return sentinel
		}
		return nil
	}}
	fs := &fakeBatchStamper{}
	w := NewWindowedPutter(np, fs, window, 1)

	if err := w.Put(context.Background(), chunks[0]); err != nil {
		t.Fatalf("put 0: %v", err)
	}
	if err := w.Put(context.Background(), chunks[1]); err != nil {
		t.Fatalf("put 1: %v", err)
	}
	// Window 1's upload fails; wait until the group is really finished.
	waitGroupDone(t, w, 3*time.Second)

	stampsBefore := fs.callCount()
	// A following full window must not be stamped: each Put observes the sticky
	// failure instead.
	for i := 2; i < 4; i++ {
		if err := w.Put(context.Background(), chunks[i]); !errors.Is(err, sentinel) {
			t.Fatalf("put %d = %v, want the sticky upload error", i, err)
		}
	}
	if got := fs.callCount(); got != stampsBefore {
		t.Fatalf("stamper called %d times after a failed window, want %d", got, stampsBefore)
	}
}

// ---------------------------------------------------------------------------
// (e) Stamp result shape errors: count mismatch, nil/empty stamp, stamper error.
// Nothing from a bad window is uploaded and nothing panics.
// ---------------------------------------------------------------------------

func TestWindowedPutterStampResultErrors(t *testing.T) {
	const window = 3
	chunks := testChunks(t, window)

	mkStamps := func(f func(items []Item) ([]swarm.Stamp, error)) *fakeBatchStamper {
		return &fakeBatchStamper{stamps: f}
	}

	cases := []struct {
		name string
		fs   *fakeBatchStamper
	}{
		{"too few", mkStamps(func(items []Item) ([]swarm.Stamp, error) { return make([]swarm.Stamp, len(items)-1), nil })},
		{"too many", mkStamps(func(items []Item) ([]swarm.Stamp, error) {
			out := make([]swarm.Stamp, len(items)+1)
			for i := range out {
				out[i] = fixedStamp()
			}
			return out, nil
		})},
		{"nil stamp", mkStamps(func(items []Item) ([]swarm.Stamp, error) {
			out := make([]swarm.Stamp, len(items))
			for i := range out {
				out[i] = fixedStamp()
			}
			out[0] = nil
			return out, nil
		})},
		{"empty stamp", mkStamps(func(items []Item) ([]swarm.Stamp, error) {
			out := make([]swarm.Stamp, len(items))
			for i := range out {
				out[i] = fixedStamp()
			}
			out[1] = emptyStamp()
			return out, nil
		})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			np := &recordPutter{}
			w := NewWindowedPutter(np, tc.fs, window, 2)
			var err error
			for i := range chunks {
				err = w.Put(context.Background(), chunks[i])
			}
			if err == nil {
				t.Fatal("expected an error from the filling Put")
			}
			if got := np.callCount(); got != 0 {
				t.Fatalf("uploaded %d chunks from a bad window, want 0", got)
			}
			if got := np.storedLen(); got != 0 {
				t.Fatalf("stored %d chunks from a bad window, want 0", got)
			}
		})
	}

	t.Run("stamper error is sticky and names window size and first address", func(t *testing.T) {
		sentinel := errors.New("stamp exploded")
		np := &recordPutter{}
		w := NewWindowedPutter(np, &fakeBatchStamper{err: sentinel}, window, 2)
		var err error
		for i := range chunks {
			err = w.Put(context.Background(), chunks[i])
		}
		if !errors.Is(err, sentinel) {
			t.Fatalf("err = %v, want it to wrap the stamper error", err)
		}
		if !bytes.Contains([]byte(err.Error()), []byte(fmt.Sprintf("%d chunks", window))) {
			t.Fatalf("error %q does not name the window size", err)
		}
		if !bytes.Contains([]byte(err.Error()), []byte(chunks[0].Address().String())) {
			t.Fatalf("error %q does not name the first address", err)
		}
		if later := w.Flush(context.Background()); !errors.Is(later, sentinel) {
			t.Fatalf("later Flush = %v, want sticky", later)
		}
		if later := w.Close(); !errors.Is(later, sentinel) {
			t.Fatalf("Close = %v, want sticky", later)
		}
	})
}

// emptyStamp is a valid swarm.Stamp value whose index is zero-length.
func emptyStamp() swarm.Stamp { return zeroStamp{} }

type zeroStamp struct{}

func (zeroStamp) BatchID() []byte                { return nil }
func (zeroStamp) Index() []byte                  { return nil }
func (zeroStamp) Sig() []byte                    { return nil }
func (zeroStamp) Timestamp() []byte              { return nil }
func (zeroStamp) Clone() swarm.Stamp             { return zeroStamp{} }
func (zeroStamp) Hash() ([]byte, error)          { return nil, nil }
func (zeroStamp) MarshalBinary() ([]byte, error) { return nil, nil }
func (zeroStamp) UnmarshalBinary([]byte) error   { return nil }

// ---------------------------------------------------------------------------
// (f) Duplicates and SOC revisions.
// ---------------------------------------------------------------------------

func TestWindowedPutterDuplicates(t *testing.T) {
	t.Run("identical chunk is stamped and uploaded once", func(t *testing.T) {
		np := &recordPutter{}
		fs := &fakeBatchStamper{}
		w := NewWindowedPutter(np, fs, 8, 2)
		ch := testChunk(t, 1)
		for i := 0; i < 3; i++ {
			if err := w.Put(context.Background(), ch); err != nil {
				t.Fatalf("put %d: %v", i, err)
			}
		}
		if err := w.Flush(context.Background()); err != nil {
			t.Fatalf("flush: %v", err)
		}
		if got := fs.callCount(); got != 1 {
			t.Fatalf("stamp calls = %d, want 1", got)
		}
		if got := fs.totalItems(); got != 1 {
			t.Fatalf("stamped items = %d, want 1", got)
		}
		if got := np.callCount(); got != 1 {
			t.Fatalf("uploads = %d, want 1", got)
		}
	})

	t.Run("same address different data flushes and orders revisions", func(t *testing.T) {
		key, err := crypto.GenerateSecp256k1Key()
		if err != nil {
			t.Fatal(err)
		}
		signer := crypto.NewDefaultSigner(key)
		id := make([]byte, swarm.HashSize)
		for i := range id {
			id[i] = byte(i + 1)
		}
		rev1 := socRevisionOf(t, signer, id, []byte("revision one"))
		rev2 := socRevisionOf(t, signer, id, []byte("revision two"))
		if !rev1.Address().Equal(rev2.Address()) {
			t.Fatal("precondition: same owner+id must share an address")
		}

		np := &recordPutter{}
		fs := &fakeBatchStamper{}
		w := NewWindowedPutter(np, fs, 8, 2)
		if err := w.Put(context.Background(), rev1); err != nil {
			t.Fatalf("put rev1: %v", err)
		}
		if err := w.Put(context.Background(), rev2); err != nil {
			t.Fatalf("put rev2: %v", err)
		}
		if err := w.Flush(context.Background()); err != nil {
			t.Fatalf("flush: %v", err)
		}
		if got := fs.callCount(); got != 2 {
			t.Fatalf("stamp calls = %d, want 2 (one window per revision)", got)
		}
		// Both revisions must have been uploaded, in order.
		var s1, s2 = -1, -1
		for _, ev := range np.snapshotEvents() {
			if ev.phase != "done" {
				continue
			}
			if bytes.Equal(ev.data, rev1.Data()) && (s1 == -1 || ev.seq < s1) {
				s1 = ev.seq
			}
			if bytes.Equal(ev.data, rev2.Data()) && (s2 == -1 || ev.seq < s2) {
				s2 = ev.seq
			}
		}
		if s1 == -1 || s2 == -1 {
			t.Fatalf("a revision was lost: rev1=%d rev2=%d", s1, s2)
		}
		if s1 > s2 {
			t.Fatalf("revision 1 uploaded at seq %d after revision 2 at seq %d", s1, s2)
		}
	})
}

// ---------------------------------------------------------------------------
// (f2) Close interrupts a Put/Flush blocked in stamping or in the upload await,
// even when the call passed context.Background().
// ---------------------------------------------------------------------------

func TestWindowedPutterCloseInterruptsBlockedCalls(t *testing.T) {
	t.Run("blocked in Flush await", func(t *testing.T) {
		baseline := runtime.NumGoroutine()
		const window = 2
		chunks := testChunks(t, window)
		gate := make(chan struct{})
		np := &recordPutter{gate: gate}
		w := NewWindowedPutter(np, &fakeBatchStamper{}, window, 1)

		if err := w.Put(context.Background(), chunks[0]); err != nil {
			t.Fatalf("put 0: %v", err)
		}
		if err := w.Put(context.Background(), chunks[1]); err != nil {
			t.Fatalf("put 1: %v", err)
		}
		waitFor(t, "window 1 uploading", 3*time.Second, func() bool { return np.callCount() == 1 })

		flushDone := make(chan error, 1)
		go func() { flushDone <- w.Flush(context.Background()) }()
		time.Sleep(50 * time.Millisecond) // let Flush reach the upload await

		closeStart := time.Now()
		closeDone := make(chan error, 1)
		go func() { closeDone <- w.Close() }()
		if cerr := recvTimeout(t, closeDone, 500*time.Millisecond); cerr != nil {
			t.Fatalf("Close returned its own cancellation: %v", cerr)
		}
		if elapsed := time.Since(closeStart); elapsed > 500*time.Millisecond {
			t.Fatalf("Close returned after %s, want < 500ms", elapsed)
		}
		if err := recvTimeout(t, flushDone, 500*time.Millisecond); err == nil {
			t.Fatal("Flush returned nil, want a non-nil error")
		}
		waitGoroutines(t, baseline)
	})

	t.Run("blocked in StampMany", func(t *testing.T) {
		baseline := runtime.NumGoroutine()
		const window = 2
		chunks := testChunks(t, window)
		np := &recordPutter{}
		bs := newBlockingBatchStamper()
		w := NewWindowedPutter(np, bs, window, 1)

		if err := w.Put(context.Background(), chunks[0]); err != nil {
			t.Fatalf("put 0: %v", err)
		}
		putDone := make(chan error, 1)
		go func() { putDone <- w.Put(context.Background(), chunks[1]) }()
		recvTimeout(t, bs.started, 3*time.Second)

		closeStart := time.Now()
		closeDone := make(chan error, 1)
		go func() { closeDone <- w.Close() }()
		if cerr := recvTimeout(t, closeDone, 500*time.Millisecond); cerr != nil {
			t.Fatalf("Close returned its own cancellation: %v", cerr)
		}
		if elapsed := time.Since(closeStart); elapsed > 500*time.Millisecond {
			t.Fatalf("Close returned after %s, want < 500ms", elapsed)
		}
		if err := recvTimeout(t, putDone, 500*time.Millisecond); err == nil {
			t.Fatal("Put returned nil, want a non-nil error")
		}
		waitGoroutines(t, baseline)
	})
}

// ---------------------------------------------------------------------------
// (g) Cancel during Flush returns promptly; Close releases the workers.
// ---------------------------------------------------------------------------

func TestWindowedPutterCancelDuringFlush(t *testing.T) {
	baseline := runtime.NumGoroutine()
	const window = 2
	chunks := testChunks(t, window)
	gate := make(chan struct{})
	np := &recordPutter{gate: gate}
	w := NewWindowedPutter(np, &fakeBatchStamper{}, window, 1)

	for i := range chunks {
		if err := w.Put(context.Background(), chunks[i]); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	// Window 1 uploads are now blocked on the gate.
	waitFor(t, "uploads blocked", 3*time.Second, func() bool { return np.callCount() == 1 })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Flush(ctx) }()
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("flush = %v, want context.Canceled", err)
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("flush returned after %s, want < 500ms", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Flush did not return promptly after cancel")
	}

	// Close cancels the uploads still blocked on the gate; that cancellation is
	// Close's own, so Close does not report it as an upload failure.
	if err := w.Close(); err != nil {
		t.Fatalf("close after cancelled flush = %v, want nil", err)
	}
	waitGoroutines(t, baseline)
}

// ---------------------------------------------------------------------------
// (h) Flush is required; a flush with nothing buffered is a no-op; reuse works.
// ---------------------------------------------------------------------------

func TestWindowedPutterFlushRequired(t *testing.T) {
	baseline := runtime.NumGoroutine()
	const window = 4
	chunks := testChunks(t, 6)
	np := &recordPutter{}
	fs := &fakeBatchStamper{}
	w := NewWindowedPutter(np, fs, window, 2)

	for i := 0; i < 3; i++ {
		if err := w.Put(context.Background(), chunks[i]); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	if got := np.storedLen(); got != 0 {
		t.Fatalf("stored %d before Flush, want 0 (partial window is not stored)", got)
	}
	if got := fs.callCount(); got != 0 {
		t.Fatalf("stamper called %d times before Flush, want 0", got)
	}
	if err := w.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if got := np.storedLen(); got != 3 {
		t.Fatalf("stored after Flush = %d, want 3", got)
	}
	if err := w.Flush(context.Background()); err != nil {
		t.Fatalf("empty flush: %v", err)
	}
	if got := fs.callCount(); got != 1 {
		t.Fatalf("empty flush called the stamper: calls = %d, want 1", got)
	}

	for i := 3; i < 5; i++ {
		if err := w.Put(context.Background(), chunks[i]); err != nil {
			t.Fatalf("reuse put %d: %v", i, err)
		}
	}
	if err := w.Flush(context.Background()); err != nil {
		t.Fatalf("reuse flush: %v", err)
	}
	if got := np.storedLen(); got != 5 {
		t.Fatalf("stored after reuse = %d, want 5", got)
	}
	if got := fs.callCount(); got != 2 {
		t.Fatalf("stamp calls after reuse = %d, want 2", got)
	}
	waitGoroutines(t, baseline)
}

// ---------------------------------------------------------------------------
// (i) Put copies the caller's chunk; an uncomputable identity does not poison.
// ---------------------------------------------------------------------------

func TestWindowedPutterCopiesAndRejectsBadChunk(t *testing.T) {
	np := &recordPutter{}
	fs := &fakeBatchStamper{}
	w := NewWindowedPutter(np, fs, 4, 2)

	ch := testChunk(t, 1)
	wantData := append([]byte(nil), ch.Data()...)
	wantAddr := append([]byte(nil), ch.Address().Bytes()...)
	if err := w.Put(context.Background(), ch); err != nil {
		t.Fatalf("put: %v", err)
	}
	ch.Data()[0] ^= 0xff
	ch.Address().Bytes()[0] ^= 0xff
	if err := w.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if got := np.storedLen(); got != 1 {
		t.Fatalf("stored = %d, want 1", got)
	}
	stored := np.stored[0]
	if !bytes.Equal(stored.Data(), wantData) {
		t.Fatal("stored chunk data changed with the caller's buffer")
	}
	if !bytes.Equal(stored.Address().Bytes(), wantAddr) {
		t.Fatal("stored chunk address changed with the caller's buffer")
	}

	// A chunk whose identity address cannot be computed is rejected by Put and
	// does not poison the putter.
	bad := swarm.NewChunk(swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)), []byte("not a valid chunk"))
	err := w.Put(context.Background(), bad)
	if err == nil {
		t.Fatal("expected an identity-address error")
	}
	if !bytes.Contains([]byte(err.Error()), []byte(bad.Address().String())) {
		t.Fatalf("error %q does not name the chunk address", err)
	}
	good := testChunk(t, 2)
	if err := w.Put(context.Background(), good); err != nil {
		t.Fatalf("put after bad chunk: %v", err)
	}
	if err := w.Flush(context.Background()); err != nil {
		t.Fatalf("flush after bad chunk: %v", err)
	}
	if got := np.storedLen(); got != 2 {
		t.Fatalf("stored = %d, want 2", got)
	}
}

// ---------------------------------------------------------------------------
// (j) Concurrent Puts under -race; clamp tests.
// ---------------------------------------------------------------------------

func TestWindowedPutterConcurrentPuts(t *testing.T) {
	const workers = 4
	const perWorker = 200
	const window = 64
	np := &recordPutter{}
	fs := &fakeBatchStamper{}
	w := NewWindowedPutter(np, fs, window, 8)

	all := testChunks(t, workers*perWorker)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	for g := 0; g < workers; g++ {
		workerChunks := all[g*perWorker : (g+1)*perWorker]
		wg.Add(1)
		go func(cs []swarm.Chunk) {
			defer wg.Done()
			for _, ch := range cs {
				if err := w.Put(context.Background(), ch); err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					return
				}
			}
		}(workerChunks)
	}
	wg.Wait()
	mu.Lock()
	err := firstErr
	mu.Unlock()
	if err != nil {
		t.Fatalf("concurrent put: %v", err)
	}
	if err := w.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if got := np.storedLen(); got != workers*perWorker {
		t.Fatalf("stored = %d, want %d", got, workers*perWorker)
	}
	if got := fs.totalItems(); got != workers*perWorker {
		t.Fatalf("stamped items = %d, want %d", got, workers*perWorker)
	}
}

func TestWindowedPutterClamps(t *testing.T) {
	cases := []struct {
		win, conc int
		wantWin   int
		wantConc  int
	}{
		{0, 0, 512, 8},
		{-1, -1, 512, 8},
		{3000, 100, 2048, 64},
		{2048, 64, 2048, 64},
		{128, 4, 128, 4},
		{1, 1, 1, 1},
	}
	for _, tc := range cases {
		w := NewWindowedPutter(nil, nil, tc.win, tc.conc)
		if w.window != tc.wantWin || w.concurrency != tc.wantConc {
			t.Fatalf("NewWindowedPutter(%d,%d) = (%d,%d), want (%d,%d)",
				tc.win, tc.conc, w.window, w.concurrency, tc.wantWin, tc.wantConc)
		}
	}
}

// recvTimeout receives from ch or fails the test after d.
func recvTimeout[T any](t *testing.T, ch <-chan T, d time.Duration) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(d):
		var zero T
		t.Fatalf("timed out after %s waiting on channel", d)
		return zero
	}
}

// ---------------------------------------------------------------------------
// (k) A caller ctx cancelled while a stamped window waits for the previous
// window's uploads must never be silent: the failure is sticky, so Flush/Put
// afterwards cannot report success while chunks are missing. (The group
// invariant itself is TestUploadGroupIncompleteIsAnError.)
// ---------------------------------------------------------------------------

func TestWindowedPutterCancelledUploadIsNeverSilent(t *testing.T) {
	baseline := runtime.NumGoroutine()
	const window = 2
	chunks := testChunks(t, 4)
	gate := make(chan struct{})
	np := &recordPutter{gate: gate}
	fs := &fakeBatchStamper{}
	w := NewWindowedPutter(np, fs, window, 1)

	// Window 1 (chunks 0,1) starts uploading and its single worker blocks.
	if err := w.Put(context.Background(), chunks[0]); err != nil {
		t.Fatalf("put 0: %v", err)
	}
	if err := w.Put(context.Background(), chunks[1]); err != nil {
		t.Fatalf("put 1: %v", err)
	}
	waitFor(t, "window 1 uploading", 3*time.Second, func() bool { return np.callCount() == 1 })

	ctx, cancel := context.WithCancel(context.Background())
	if err := w.Put(ctx, chunks[2]); err != nil {
		t.Fatalf("put 2: %v", err)
	}
	// Chunk 3 fills window 2: it stamps, then waits for window 1, which is
	// blocked on the gate.
	putDone := make(chan error, 1)
	go func() { putDone <- w.Put(ctx, chunks[3]) }()
	waitFor(t, "window 2 stamped", 3*time.Second, func() bool { return fs.callCount() == 2 })

	time.Sleep(100 * time.Millisecond)
	cancel()
	if err := recvTimeout(t, putDone, 3*time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("put 3 = %v, want an error wrapping context.Canceled", err)
	}

	// Release window 1. Window 2 was stamped but never uploaded; the failure
	// must remain visible.
	close(gate)
	if err := w.Flush(context.Background()); err == nil {
		t.Fatal("Flush returned nil while window 2 is missing")
	}
	if err := w.Put(context.Background(), chunks[0]); err == nil {
		t.Fatal("Put after the missing-chunk failure returned nil")
	}
	if err := w.Close(); err == nil {
		t.Fatal("Close after the missing-chunk failure returned nil")
	}
	waitGoroutines(t, baseline)
}

// ---------------------------------------------------------------------------
// (l) Uploads outlive the request ctx that started them: cancelling the ctx
// after Put returns does not abort the background uploads.
// ---------------------------------------------------------------------------

func TestWindowedPutterUploadsOutliveRequestCtx(t *testing.T) {
	baseline := runtime.NumGoroutine()
	const window = 2
	chunks := testChunks(t, 2)
	gate := make(chan struct{})
	np := &recordPutter{gate: gate}
	w := NewWindowedPutter(np, &fakeBatchStamper{}, window, 2)

	ctx, cancel := context.WithCancel(context.Background())
	if err := w.Put(ctx, chunks[0]); err != nil {
		t.Fatalf("put 0: %v", err)
	}
	if err := w.Put(ctx, chunks[1]); err != nil {
		t.Fatalf("put 1: %v", err)
	}
	// The request's context is gone the moment the filling Put returned.
	cancel()
	waitFor(t, "uploads started", 3*time.Second, func() bool { return np.callCount() >= 1 })

	// The uploads are the putter's now: releasing the gate stores everything.
	close(gate)
	if err := w.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if got := np.storedLen(); got != len(chunks) {
		t.Fatalf("stored = %d, want %d", got, len(chunks))
	}
	waitGoroutines(t, baseline)
}

// ---------------------------------------------------------------------------
// (m) A public Flush entered with an already-cancelled ctx is sticky: the
// putter does not silently look clean afterwards.
// ---------------------------------------------------------------------------

func TestWindowedPutterFlushWithCancelledCtxIsSticky(t *testing.T) {
	const window = 2
	chunks := testChunks(t, 1)
	np := &recordPutter{}
	w := NewWindowedPutter(np, &fakeBatchStamper{}, window, 1)

	if err := w.Put(context.Background(), chunks[0]); err != nil {
		t.Fatalf("put: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := w.Flush(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Flush(cancelled) = %v, want an error wrapping context.Canceled", err)
	}
	if err := w.Flush(context.Background()); err == nil {
		t.Fatal("Flush(background) returned nil; the cancelled flush was not sticky")
	}
}

// ---------------------------------------------------------------------------
// (n) Close abandons in-flight and buffered work; when it does, nothing
// reports success. Close is not sticky: new chunks are refused with
// errWindowClosed, and storedLen is short of what was Put.
// ---------------------------------------------------------------------------

func TestWindowedPutterCloseAbandonsWorkNotSilently(t *testing.T) {
	baseline := runtime.NumGoroutine()
	const window = 2
	chunks := testChunks(t, 3)
	gate := make(chan struct{})
	np := &recordPutter{gate: gate}
	w := NewWindowedPutter(np, &fakeBatchStamper{}, window, 1)

	if err := w.Put(context.Background(), chunks[0]); err != nil {
		t.Fatalf("put 0: %v", err)
	}
	if err := w.Put(context.Background(), chunks[1]); err != nil {
		t.Fatalf("put 1: %v", err)
	}
	waitFor(t, "window 1 uploading", 3*time.Second, func() bool { return np.callCount() == 1 })
	// Chunk 2 stays buffered: Close must abandon it too.
	if err := w.Put(context.Background(), chunks[2]); err != nil {
		t.Fatalf("put 2: %v", err)
	}

	// Close cancels the in-flight window. That cancellation is Close's own, so
	// Close returns nil rather than blaming the abandoned uploads.
	if err := w.Close(); err != nil {
		t.Fatalf("Close = %v, want nil (its own cancellation is not a failure)", err)
	}
	// Close leaves the putter closed, not sticky: new chunks are refused with
	// errWindowClosed.
	if err := w.Put(context.Background(), chunks[0]); !errors.Is(err, errWindowClosed) {
		t.Fatalf("Put after Close = %v, want errWindowClosed", err)
	}
	if got := np.storedLen(); got >= len(chunks) {
		t.Fatalf("stored = %d, want fewer than %d (Close abandons unflushed work)", got, len(chunks))
	}
	waitGoroutines(t, baseline)
}

// ---------------------------------------------------------------------------
// (o) Close reports a REAL failure that happened before it, but not the
// cancellation Close itself triggered.
// ---------------------------------------------------------------------------

func TestWindowedPutterCloseReportsRealFailureNotOwnCancel(t *testing.T) {
	t.Run("real upload failure completed before Close is returned", func(t *testing.T) {
		baseline := runtime.NumGoroutine()
		const window = 2
		chunks := testChunks(t, 2)
		sentinel := errors.New("upload rejected")
		np := &recordPutter{onPut: func(swarm.Chunk) error { return sentinel }}
		w := NewWindowedPutter(np, &fakeBatchStamper{}, window, 1)

		if err := w.Put(context.Background(), chunks[0]); err != nil {
			t.Fatalf("put 0: %v", err)
		}
		if err := w.Put(context.Background(), chunks[1]); err != nil {
			t.Fatalf("put 1: %v", err)
		}
		waitGroupDone(t, w, 3*time.Second)

		if err := w.Close(); !errors.Is(err, sentinel) {
			t.Fatalf("Close = %v, want the real upload error", err)
		}
		waitGoroutines(t, baseline)
	})

	t.Run("healthy gated uploads abandoned by Close report nil", func(t *testing.T) {
		baseline := runtime.NumGoroutine()
		const window = 2
		chunks := testChunks(t, 2)
		gate := make(chan struct{})
		np := &recordPutter{gate: gate}
		w := NewWindowedPutter(np, &fakeBatchStamper{}, window, 1)

		if err := w.Put(context.Background(), chunks[0]); err != nil {
			t.Fatalf("put 0: %v", err)
		}
		if err := w.Put(context.Background(), chunks[1]); err != nil {
			t.Fatalf("put 1: %v", err)
		}
		waitFor(t, "window 1 uploading", 3*time.Second, func() bool { return np.callCount() == 1 })

		closeDone := make(chan error, 1)
		go func() { closeDone <- w.Close() }()
		if err := recvTimeout(t, closeDone, 3*time.Second); err != nil {
			t.Fatalf("Close = %v, want nil (its own cancellation is not a failure)", err)
		}
		if err := w.Put(context.Background(), chunks[0]); !errors.Is(err, errWindowClosed) {
			t.Fatalf("Put after Close = %v, want errWindowClosed", err)
		}
		waitGoroutines(t, baseline)
	})
}

// ---------------------------------------------------------------------------
// (p) A sticky failure is checked before the identity address, so a malformed
// chunk after a failure returns the sticky error, not an identity error.
// ---------------------------------------------------------------------------

func TestWindowedPutterStickyErrorBeforeIdentity(t *testing.T) {
	const window = 2
	chunks := testChunks(t, 2)
	sentinel := errors.New("upload rejected")
	np := &recordPutter{onPut: func(swarm.Chunk) error { return sentinel }}
	w := NewWindowedPutter(np, &fakeBatchStamper{}, window, 1)

	if err := w.Put(context.Background(), chunks[0]); err != nil {
		t.Fatalf("put 0: %v", err)
	}
	if err := w.Put(context.Background(), chunks[1]); err != nil {
		t.Fatalf("put 1: %v", err)
	}
	waitGroupDone(t, w, 3*time.Second)
	if err := w.Flush(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("Flush = %v, want the sticky upload error", err)
	}

	bad := swarm.NewChunk(swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)), []byte("not a valid chunk"))
	err := w.Put(context.Background(), bad)
	if !errors.Is(err, sentinel) {
		t.Fatalf("Put(bad) after a sticky failure = %v, want the sticky error", err)
	}
	if bytes.Contains([]byte(err.Error()), []byte(bad.Address().String())) {
		t.Fatalf("Put(bad) = %v, want the sticky error, got the identity error", err)
	}
}

// ---------------------------------------------------------------------------
// (q) Three SOC revisions of one address land in three windows whose uploads
// are strictly ordered; a revision arriving while its predecessor's window is
// still uploading (gated) is stored only after the predecessor.
// ---------------------------------------------------------------------------

func TestWindowedPutterSOCRevisionOrdering(t *testing.T) {
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatal(err)
	}
	signer := crypto.NewDefaultSigner(key)
	id := make([]byte, swarm.HashSize)
	for i := range id {
		id[i] = byte(i + 1)
	}
	rev1 := socRevisionOf(t, signer, id, []byte("revision one"))
	rev2 := socRevisionOf(t, signer, id, []byte("revision two"))
	rev3 := socRevisionOf(t, signer, id, []byte("revision three"))
	if !rev1.Address().Equal(rev2.Address()) || !rev1.Address().Equal(rev3.Address()) {
		t.Fatal("precondition: same owner+id must share an address")
	}

	gate := make(chan struct{})
	np := &recordPutter{gate: gate}
	fs := &fakeBatchStamper{}
	w := NewWindowedPutter(np, fs, 2, 1)

	if err := w.Put(context.Background(), rev1); err != nil {
		t.Fatalf("put rev1: %v", err)
	}
	// rev2 flushes [rev1]; window 1's uploads are gated.
	if err := w.Put(context.Background(), rev2); err != nil {
		t.Fatalf("put rev2: %v", err)
	}
	waitFor(t, "window 1 uploading", 3*time.Second, func() bool { return np.callCount() == 1 })

	// rev3 flushes [rev2]: it is stamped, then must wait for rev1 to be stored.
	put3 := make(chan error, 1)
	go func() { put3 <- w.Put(context.Background(), rev3) }()
	waitFor(t, "window 2 stamped", 3*time.Second, func() bool { return fs.callCount() == 2 })
	select {
	case err := <-put3:
		t.Fatalf("rev3 stored before rev1 finished: %v", err)
	default:
	}
	if got := np.countStartsFor([][]byte{rev2.Data(), rev3.Data()}); got != 0 {
		t.Fatalf("window 2/3 uploaded (%d) before rev1 finished", got)
	}

	close(gate)
	if err := recvTimeout(t, put3, 3*time.Second); err != nil {
		t.Fatalf("put rev3: %v", err)
	}
	if err := w.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if got := fs.callCount(); got != 3 {
		t.Fatalf("stamp calls = %d, want 3 (one window per revision)", got)
	}
	if got := np.storedLen(); got != 3 {
		t.Fatalf("stored = %d, want 3", got)
	}

	firstStart := func(data []byte) int {
		m := -1
		for _, ev := range np.snapshotEvents() {
			if ev.phase == "start" && bytes.Equal(ev.data, data) {
				if m == -1 || ev.seq < m {
					m = ev.seq
				}
			}
		}
		return m
	}
	lastDone := func(data []byte) int {
		m := -1
		for _, ev := range np.snapshotEvents() {
			if ev.phase == "done" && bytes.Equal(ev.data, data) {
				if ev.seq > m {
					m = ev.seq
				}
			}
		}
		return m
	}
	r1d, r2s, r2d, r3s := lastDone(rev1.Data()), firstStart(rev2.Data()), lastDone(rev2.Data()), firstStart(rev3.Data())
	if r1d == -1 || r2s == -1 || r2d == -1 || r3s == -1 {
		t.Fatalf("missing events: r1done=%d r2start=%d r2done=%d r3start=%d", r1d, r2s, r2d, r3s)
	}
	if !(r1d < r2s && r2d < r3s) {
		t.Fatalf("revisions not strictly ordered: r1done=%d r2start=%d r2done=%d r3start=%d", r1d, r2s, r2d, r3s)
	}
}

// ---------------------------------------------------------------------------
// Review 2: identity aliasing and Close classification.
// ---------------------------------------------------------------------------

// A CAC's identity address is the caller's own address slice; the putter must
// not retain it, or a reused caller buffer corrupts the stamping identity.
func TestWindowedPutterIdentityNotAliased(t *testing.T) {
	fs := &fakeBatchStamper{}
	w := NewWindowedPutter(&recordPutter{}, fs, 2, 1)
	defer w.Close()
	ch := testChunk(t, 7)
	want := append([]byte(nil), ch.Address().Bytes()...)
	if err := w.Put(context.Background(), ch); err != nil {
		t.Fatalf("put: %v", err)
	}
	ch.Address().Bytes()[0] ^= 0xff // caller reuses its address buffer
	if err := w.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if len(fs.calls) != 1 || len(fs.calls[0]) != 1 {
		t.Fatalf("stamper calls = %v", fs.calls)
	}
	it := fs.calls[0][0]
	if !bytes.Equal(it.ID.Bytes(), want) || !bytes.Equal(it.Addr.Bytes(), want) {
		t.Fatalf("stamp item addr=%x id=%x, want both %x", it.Addr.Bytes(), it.ID.Bytes(), want)
	}
}

// errPutter blocks until its ctx is done, then fails with a real (non-cancel)
// error, as a network failure racing with Close would.
type errPutter struct {
	started chan struct{}
	once    sync.Once
	err     error
}

func (p *errPutter) Put(ctx context.Context, _ swarm.Chunk) error {
	p.once.Do(func() { close(p.started) })
	<-ctx.Done()
	return p.err
}

// A genuine failure that is merely recorded after Close cancelled must still
// be returned by Close.
func TestWindowedPutterCloseReturnsGenuineConcurrentFailure(t *testing.T) {
	boom := errors.New("backend exploded")
	np := &errPutter{started: make(chan struct{}), err: boom}
	w := NewWindowedPutter(np, &fakeBatchStamper{}, 1, 1)
	if err := w.Put(context.Background(), testChunk(t, 3)); err != nil {
		t.Fatalf("put: %v", err)
	}
	recvTimeout(t, np.started, 3*time.Second)
	closeDone := make(chan error, 1)
	go func() { closeDone <- w.Close() }()
	if err := recvTimeout(t, closeDone, 3*time.Second); !errors.Is(err, boom) {
		t.Fatalf("Close = %v, want the genuine failure", err)
	}
}

// A cancellation recorded first must not hide a genuine failure that follows.
func TestUploadGroupGenuineErrorReplacesCloseCancellation(t *testing.T) {
	life, cancel := context.WithCancelCause(context.Background())
	g := &uploadGroup{stop: make(chan struct{}), life: life}
	cancel(errWindowClosed)
	g.setErr(fmt.Errorf("upload: %w", context.Canceled))
	boom := errors.New("backend exploded")
	g.setErr(boom)
	if !errors.Is(g.err(), boom) || g.closedByPutter() {
		t.Fatalf("err=%v closedByPutter=%v, want the genuine failure", g.err(), g.closedByPutter())
	}
}

// cancelAfterFirst stores one chunk successfully, then cancels the putter's
// lifetime, so the worker exits between chunks without ever seeing an error.
type cancelAfterFirst struct {
	mu     sync.Mutex
	n      int
	cancel func()
}

func (p *cancelAfterFirst) Put(_ context.Context, _ swarm.Chunk) error {
	p.mu.Lock()
	p.n++
	first := p.n == 1
	p.mu.Unlock()
	if first {
		p.cancel()
	}
	return nil
}

// The group-completion invariant: a group whose workers stop because the
// putter's lifetime was cancelled, with no put error, must report the
// shortfall and never look clean.
func TestUploadGroupIncompleteIsAnError(t *testing.T) {
	cp := &cancelAfterFirst{}
	w := NewWindowedPutter(cp, &fakeBatchStamper{}, 4, 1)
	cp.cancel = func() { w.lifeCancel(errWindowClosed) }
	chunks := testChunks(t, 3)
	for i := range chunks {
		chunks[i] = chunks[i].WithStamp(fixedStamp())
	}
	grp := w.startUploads(chunks)
	recvTimeout(t, grp.done, 3*time.Second)
	cp.mu.Lock()
	n := cp.n
	cp.mu.Unlock()
	if n >= 3 {
		t.Fatalf("puts = %d, test did not interrupt the group", n)
	}
	if grp.err() == nil {
		t.Fatalf("group stopped after %d of 3 puts but reported success", n)
	}
}

// A Close-caused sticky recorded by a blocked Flush must not hide a genuine
// group failure that finalizes afterwards.
func TestWindowedPutterCloseReturnsGenuineFailureBehindCloseSticky(t *testing.T) {
	w := NewWindowedPutter(&recordPutter{}, &fakeBatchStamper{}, 2, 1)
	boom := errors.New("backend exploded")
	grp := &uploadGroup{done: make(chan struct{}), stop: make(chan struct{}), cancel: func() {}, life: w.life}
	w.mu.Lock()
	w.inflight = grp
	// A Flush blocked in await saw Close's cancellation first.
	w.lifeCancel(errWindowClosed)
	w.setStickyLocked(context.Cause(w.life), closeCaused(w.life, context.Cause(w.life)))
	w.mu.Unlock()
	if !w.closeErr {
		t.Fatal("setup: sticky should be Close-caused")
	}
	grp.setErr(boom) // the group then finalizes with a genuine failure
	close(grp.done)
	if err := w.Close(); !errors.Is(err, boom) {
		t.Fatalf("Close = %v, want the genuine failure", err)
	}
	if err := w.Put(context.Background(), testChunk(t, 1)); !errors.Is(err, boom) {
		t.Fatalf("Put after Close = %v, want the genuine failure", err)
	}
}

// blockUntilCtxPutter blocks every Put until the ctx it is given ends.
type blockUntilCtxPutter struct{ started chan struct{} }

func (p *blockUntilCtxPutter) Put(ctx context.Context, _ swarm.Chunk) error {
	select {
	case p.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return ctx.Err()
}

// A parent deadline given at construction governs the background gateway
// uploads, not only the Put/Flush calls: a hung gateway cannot outlive it.
func TestWindowedPutterParentDeadlineBoundsUploads(t *testing.T) {
	parent, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	next := &blockUntilCtxPutter{started: make(chan struct{}, 1)}
	w := NewWindowedPutterContext(parent, next, &fakeBatchStamper{}, 4, 2)
	defer w.Close()

	for _, ch := range testChunks(t, 2) {
		if err := w.Put(context.Background(), ch); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	done := make(chan error, 1)
	go func() { done <- w.Flush(context.Background()) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("flush err = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("flush outlived the parent deadline: uploads are not bound to it")
	}
}

func TestWindowedPutterNilParentMeansBackground(t *testing.T) {
	w := NewWindowedPutterContext(nil, NewMemory(), &fakeBatchStamper{}, 4, 2) //nolint:staticcheck
	defer w.Close()
	for _, ch := range testChunks(t, 2) {
		if err := w.Put(context.Background(), ch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
}
