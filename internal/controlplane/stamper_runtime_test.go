package controlplane

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/stamper"
)

// ---- fakes ----

type fakeStates struct {
	states  []StampBatchState
	listErr error
}

func (f *fakeStates) ListStampBatchIDs(ctx context.Context) ([][32]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f.listErr != nil {
		return nil, f.listErr
	}
	ids := make([][32]byte, 0, len(f.states))
	for _, s := range f.states {
		ids = append(ids, s.ID)
	}
	return ids, nil
}

func (f *fakeStates) ListStampBatchStates(ctx context.Context) ([]StampBatchState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return f.states, f.listErr
}

type fakeRecoverer struct {
	mu           sync.Mutex
	order        *[]string
	restores     [][32]byte
	restoreErr   error
	prewarms     int
	prewarmErr   error
	floors       int
	floorErr     error
	prewarmBlock chan struct{}
}

func (f *fakeRecoverer) RestoreBatch(_ context.Context, _ stamper.SegmentSink, batchID [32]byte, _ stamper.RestoreOptions) (stamper.RestoreResult, error) {
	f.mu.Lock()
	f.restores = append(f.restores, batchID)
	if f.order != nil {
		*f.order = append(*f.order, "restore")
	}
	f.mu.Unlock()
	return stamper.RestoreResult{}, f.restoreErr
}

func (f *fakeRecoverer) Prewarm(ctx context.Context) (stamper.PrewarmResult, error) {
	if f.prewarmBlock != nil {
		select {
		case <-f.prewarmBlock:
		case <-ctx.Done():
			return stamper.PrewarmResult{}, ctx.Err()
		}
	}
	f.mu.Lock()
	f.prewarms++
	if f.order != nil {
		*f.order = append(*f.order, "prewarm")
	}
	f.mu.Unlock()
	return stamper.PrewarmResult{}, f.prewarmErr
}

func (f *fakeRecoverer) RaiseClockFloor(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	f.floors++
	if f.order != nil {
		*f.order = append(*f.order, "clock")
	}
	f.mu.Unlock()
	return f.floorErr
}

func (f *fakeRecoverer) restoreCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.restores)
}

type fakeSnapshotter struct {
	mu        sync.Mutex
	order     *[]string
	forces    [][32]byte
	forceErr  error
	runCalls  int
	runIDs    [][32]byte
	runErr    error
	listerErr error
}

func (f *fakeSnapshotter) SnapshotBatch(_ context.Context, batchID [32]byte, force bool) (stamper.SnapshotResult, error) {
	f.mu.Lock()
	if force {
		f.forces = append(f.forces, batchID)
	}
	if f.order != nil {
		*f.order = append(*f.order, "snapshot")
	}
	f.mu.Unlock()
	return stamper.SnapshotResult{}, f.forceErr
}

func (f *fakeSnapshotter) Run(ctx context.Context, batches func(context.Context) ([][32]byte, error), _ time.Duration) error {
	f.mu.Lock()
	f.runCalls++
	f.mu.Unlock()
	if f.runErr != nil {
		return f.runErr
	}
	ids, err := batches(ctx)
	f.mu.Lock()
	f.runIDs = ids
	f.listerErr = err
	f.mu.Unlock()
	<-ctx.Done()
	return ctx.Err()
}

func (f *fakeSnapshotter) forceCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.forces)
}

type fakeSink struct {
	head          *swarm.Address
	readHeadErr   error
	readHeadCalls int
}

func (f *fakeSink) PutSegment(context.Context, [32]byte, []byte) (swarm.Address, error) {
	return swarm.ZeroAddress, nil
}
func (f *fakeSink) PublishHead(context.Context, [32]byte, swarm.Address) error { return nil }
func (f *fakeSink) ReadHead(context.Context, [32]byte) (swarm.Address, bool, error) {
	f.readHeadCalls++
	if f.readHeadErr != nil {
		return swarm.ZeroAddress, false, f.readHeadErr
	}
	if f.head == nil {
		return swarm.ZeroAddress, false, nil
	}
	return *f.head, true, nil
}
func (f *fakeSink) ReadSegment(context.Context, swarm.Address) ([]byte, error) { return nil, nil }

func batchID(b byte) [32]byte {
	var id [32]byte
	id[0] = b
	return id
}

func newSinkWithHead() *fakeSink {
	buf := make([]byte, 32)
	buf[0] = 0xAB
	addr := swarm.NewAddress(buf)
	return &fakeSink{head: &addr}
}

func newTestRuntime(order *[]string, states []StampBatchState, rec *fakeRecoverer, snap *fakeSnapshotter, sink *fakeSink) *StamperRuntime {
	rec.order = order
	snap.order = order
	return &StamperRuntime{
		Recoverer:   rec,
		Snapshotter: snap,
		Sink:        sink,
		States:      &fakeStates{states: states},
		MaxTail:     stamper.MaxItemsPerRequest,
	}
}

// ---- tests ----

// TestRuntimeOrderRestoreSnapshotPrewarm pins the recovery order for a pristine
// batch with an existing head: restore, then a forced snapshot, then prewarm.
func TestRuntimeOrderRestoreSnapshotPrewarm(t *testing.T) {
	var order []string
	rec := &fakeRecoverer{}
	snap := &fakeSnapshotter{}
	id := batchID(0x01)
	rt := newTestRuntime(&order, []StampBatchState{{ID: id}}, rec, snap, newSinkWithHead())

	if err := rt.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	pos := map[string]int{}
	for i, s := range order {
		pos[s] = i
	}
	if _, ok := pos["restore"]; !ok {
		t.Fatalf("order missing restore: %v", order)
	}
	if _, ok := pos["snapshot"]; !ok {
		t.Fatalf("order missing forced snapshot: %v", order)
	}
	if _, ok := pos["prewarm"]; !ok {
		t.Fatalf("order missing prewarm: %v", order)
	}
	if !(pos["restore"] < pos["snapshot"] && pos["snapshot"] < pos["prewarm"]) {
		t.Fatalf("order must be restore < snapshot < prewarm: %v", order)
	}
	if rec.restoreCount() != 1 || snap.forceCount() != 1 || rec.prewarms != 1 {
		t.Fatalf("counts restore=%d snapshot=%d prewarm=%d, want 1/1/1", rec.restoreCount(), snap.forceCount(), rec.prewarms)
	}
}

// TestRuntimeClockFloorBeforePrewarm pins wiring precondition 8 / Task 3.9c
// item 3: the durable timestamp floor is raised to current time BEFORE prewarm
// (and therefore before any listener), so a backwards wall clock cannot issue a
// stamp older than one already persisted. It also stays after the
// restore/forced-snapshot recovery.
func TestRuntimeClockFloorBeforePrewarm(t *testing.T) {
	var order []string
	rec := &fakeRecoverer{}
	snap := &fakeSnapshotter{}
	id := batchID(0x0A)
	rt := newTestRuntime(&order, []StampBatchState{{ID: id}}, rec, snap, newSinkWithHead())

	if err := rt.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	pos := map[string]int{}
	for i, s := range order {
		pos[s] = i
	}
	if _, ok := pos["clock"]; !ok {
		t.Fatalf("order missing the clock floor: %v", order)
	}
	if !(pos["snapshot"] < pos["clock"] && pos["clock"] < pos["prewarm"]) {
		t.Fatalf("order must be snapshot < clock floor < prewarm: %v", order)
	}
}

// TestRuntimeStaleRestoreHeadStillForcesSnapshot proves an ErrRestoreHeadStale
// result is not fatal: the forced snapshot still runs and Start succeeds.
func TestRuntimeStaleRestoreHeadStillForcesSnapshot(t *testing.T) {
	var order []string
	rec := &fakeRecoverer{restoreErr: errors.Join(stamper.ErrRestoreHeadStale, errors.New("publish failed"))}
	snap := &fakeSnapshotter{}
	id := batchID(0x02)
	rt := newTestRuntime(&order, []StampBatchState{{ID: id}}, rec, snap, newSinkWithHead())

	if err := rt.Start(context.Background()); err != nil {
		t.Fatalf("Start with stale head: %v", err)
	}
	if snap.forceCount() != 1 {
		t.Fatalf("forced snapshots = %d, want 1", snap.forceCount())
	}
}

// TestRuntimeRestoreFailureAborts proves a non-stale restore failure aborts
// startup before any forced snapshot or prewarm.
func TestRuntimeRestoreFailureAborts(t *testing.T) {
	var order []string
	rec := &fakeRecoverer{restoreErr: errors.New("restore blew up")}
	snap := &fakeSnapshotter{}
	rt := newTestRuntime(&order, []StampBatchState{{ID: batchID(0x03)}}, rec, snap, newSinkWithHead())

	if err := rt.Start(context.Background()); err == nil {
		t.Fatal("Start must fail when restore fails")
	}
	if snap.forceCount() != 0 || rec.prewarms != 0 {
		t.Fatalf("after restore failure: snapshots=%d prewarms=%d, want 0/0", snap.forceCount(), rec.prewarms)
	}
}

// TestRuntimeForcedSnapshotFailureBlocksReadiness proves a failed forced
// snapshot aborts startup and leaves the runtime not ready.
func TestRuntimeForcedSnapshotFailureBlocksReadiness(t *testing.T) {
	var order []string
	rec := &fakeRecoverer{}
	snap := &fakeSnapshotter{forceErr: errors.New("snapshot failed")}
	rt := newTestRuntime(&order, []StampBatchState{{ID: batchID(0x04)}}, rec, snap, newSinkWithHead())

	if err := rt.Start(context.Background()); err == nil {
		t.Fatal("Start must fail when the forced snapshot fails")
	}
	if rec.prewarms != 0 {
		t.Fatalf("prewarm ran after a failed forced snapshot")
	}
	if err := rt.Run(context.Background()); !errors.Is(err, ErrStamperRuntimeNotStarted) {
		t.Fatalf("Run after failed Start = %v, want ErrStamperRuntimeNotStarted", err)
	}
}

// TestRuntimePristineNoHeadSkipsRestore proves a new batch (pristine, no head)
// is not restored and does not block readiness.
func TestRuntimePristineNoHeadSkipsRestore(t *testing.T) {
	var order []string
	rec := &fakeRecoverer{}
	snap := &fakeSnapshotter{}
	rt := newTestRuntime(&order, []StampBatchState{{ID: batchID(0x05)}}, rec, snap, &fakeSink{})

	if err := rt.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if rec.restoreCount() != 0 {
		t.Fatalf("restore ran for a new batch")
	}
	if snap.forceCount() != 0 {
		t.Fatalf("forced snapshot ran for a new batch")
	}
	if rec.prewarms != 1 {
		t.Fatalf("prewarm count = %d, want 1", rec.prewarms)
	}
}

// TestRuntimeNonPristineForcedBeforePrewarm proves nonempty local state is
// force-snapshotted before prewarm.
func TestRuntimeNonPristineForcedBeforePrewarm(t *testing.T) {
	var order []string
	rec := &fakeRecoverer{}
	snap := &fakeSnapshotter{}
	id := batchID(0x06)
	rt := newTestRuntime(&order, []StampBatchState{{ID: id, ItemCount: 3, SnapshotSeq: 3, HasSnapshotRef: true}}, rec, snap, &fakeSink{})

	if err := rt.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if snap.forceCount() != 1 {
		t.Fatalf("forced snapshots = %d, want 1", snap.forceCount())
	}
	pos := map[string]int{}
	for i, s := range order {
		pos[s] = i
	}
	if !(pos["snapshot"] < pos["prewarm"]) {
		t.Fatalf("forced snapshot must precede prewarm: %v", order)
	}
}

// TestRuntimeDelegatesHeadReconciliationToSnapshotter proves the runtime no
// longer pre-rejects a non-pristine batch with an unborn cursor and a remote
// head (the normal first-snapshot publish-before-CAS crash): it delegates to the
// Snapshotter's remote-head reconciliation, whose valid crash case recovers and
// whose unrelated-head refusal surfaces fail-closed and data-free.
func TestRuntimeDelegatesHeadReconciliationToSnapshotter(t *testing.T) {
	id := batchID(0x07)

	t.Run("valid crash is delegated, not pre-rejected", func(t *testing.T) {
		var order []string
		rec := &fakeRecoverer{}
		snap := &fakeSnapshotter{}
		rt := newTestRuntime(&order, []StampBatchState{{ID: id, ItemCount: 5}}, rec, snap, newSinkWithHead())
		if err := rt.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		if snap.forceCount() != 1 {
			t.Fatalf("forced snapshots = %d, want 1 (runtime must delegate, not pre-reject)", snap.forceCount())
		}
	})

	t.Run("snapshotter head conflict fails closed and data-free", func(t *testing.T) {
		var order []string
		rec := &fakeRecoverer{}
		snap := &fakeSnapshotter{forceErr: stamper.ErrSnapshotHeadConflict}
		rt := newTestRuntime(&order, []StampBatchState{{ID: id, ItemCount: 5}}, rec, snap, newSinkWithHead())
		err := rt.Start(context.Background())
		if !errors.Is(err, stamper.ErrSnapshotHeadConflict) {
			t.Fatalf("err = %v, want stamper.ErrSnapshotHeadConflict", err)
		}
		if rec.prewarms != 0 {
			t.Fatal("prewarm must not run after a head conflict")
		}
	})
}

// TestRuntimeListFailureAborts proves a batch-listing failure aborts startup.
func TestRuntimeListFailureAborts(t *testing.T) {
	rec := &fakeRecoverer{}
	snap := &fakeSnapshotter{}
	rt := &StamperRuntime{
		Recoverer:   rec,
		Snapshotter: snap,
		Sink:        &fakeSink{},
		States:      &fakeStates{listErr: errors.New("list failed")},
		MaxTail:     stamper.MaxItemsPerRequest,
	}
	if err := rt.Start(context.Background()); err == nil {
		t.Fatal("Start must fail when listing fails")
	}
	if rec.prewarms != 0 || snap.forceCount() != 0 {
		t.Fatal("no snapshot/prewarm may run after a listing failure")
	}
}

// TestRuntimeCancellationAbortsStart proves a cancelled context returns before
// any recovery work.
func TestRuntimeCancellationAbortsStart(t *testing.T) {
	var order []string
	rec := &fakeRecoverer{}
	snap := &fakeSnapshotter{}
	rt := newTestRuntime(&order, []StampBatchState{{ID: batchID(0x08)}}, rec, snap, newSinkWithHead())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := rt.Start(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start err = %v, want context.Canceled", err)
	}
	if rec.restoreCount() != 0 || snap.forceCount() != 0 || rec.prewarms != 0 {
		t.Fatalf("cancelled Start did work: restores=%d snapshots=%d prewarms=%d", rec.restoreCount(), snap.forceCount(), rec.prewarms)
	}
}

// TestRuntimeStartRejectsSecondCall proves a second Start is rejected without
// duplicating recovery work.
func TestRuntimeStartRejectsSecondCall(t *testing.T) {
	var order []string
	rec := &fakeRecoverer{}
	snap := &fakeSnapshotter{}
	rt := newTestRuntime(&order, []StampBatchState{{ID: batchID(0x09)}}, rec, snap, newSinkWithHead())

	if err := rt.Start(context.Background()); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	if err := rt.Start(context.Background()); !errors.Is(err, ErrStamperRuntimeStarted) {
		t.Fatalf("second Start err = %v, want ErrStamperRuntimeStarted", err)
	}
	if rec.restoreCount() != 1 || snap.forceCount() != 1 || rec.prewarms != 1 {
		t.Fatalf("second Start duplicated work: restores=%d snapshots=%d prewarms=%d", rec.restoreCount(), snap.forceCount(), rec.prewarms)
	}
}

// TestRuntimeRunBeforeStartFailsClosed proves Run cannot start before Start.
func TestRuntimeRunBeforeStartFailsClosed(t *testing.T) {
	rt := &StamperRuntime{Recoverer: &fakeRecoverer{}, Snapshotter: &fakeSnapshotter{}, Sink: &fakeSink{}, States: &fakeStates{}}
	if err := rt.Run(context.Background()); !errors.Is(err, ErrStamperRuntimeNotStarted) {
		t.Fatalf("Run err = %v, want ErrStamperRuntimeNotStarted", err)
	}
}

// TestRuntimeRunDrivesOneLoopWithDeterministicLister proves Run drives exactly
// one Snapshotter.Run and hands it the same deterministic lister.
func TestRuntimeRunDrivesOneLoopWithDeterministicLister(t *testing.T) {
	var order []string
	rec := &fakeRecoverer{}
	snap := &fakeSnapshotter{}
	want := batchID(0x0A)
	rt := newTestRuntime(&order, []StampBatchState{{ID: want}}, rec, snap, newSinkWithHead())
	if err := rt.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rt.Run(ctx) }()

	deadline := time.After(5 * time.Second)
	for {
		snap.mu.Lock()
		ran := snap.runCalls == 1 && snap.runIDs != nil
		gotIDs := snap.runIDs
		snap.mu.Unlock()
		if ran {
			if len(gotIDs) != 1 || gotIDs[0] != want {
				t.Fatalf("lister ids = %x, want [%x]", gotIDs, want)
			}
			break
		}
		select {
		case <-deadline:
			t.Fatal("Run did not drive the lister")
		case <-time.After(time.Millisecond):
		}
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run after cancel = %v, want nil", err)
	}
	snap.mu.Lock()
	defer snap.mu.Unlock()
	if snap.runCalls != 1 {
		t.Fatalf("Run calls = %d, want exactly 1", snap.runCalls)
	}
}

// TestNewStamperRuntimeBuildsOneSnapshotter proves the constructor builds
// exactly one Snapshotter over the given Service and sink.
func TestNewStamperRuntimeBuildsOneSnapshotter(t *testing.T) {
	store := newFileBackedProvisioningStore(t)
	gate := &sync.Mutex{}
	svc := stamper.NewService(store.DB, stamper.Options{
		WriteGate: gate,
		MaxTail:   uint64(stamper.MaxItemsPerRequest),
	})
	sink := &fakeSink{}
	rt, err := NewStamperRuntime(svc, sink, store, uint64(stamper.MaxItemsPerRequest), stamper.SnapshotOptions{})
	if err != nil {
		t.Fatalf("NewStamperRuntime: %v", err)
	}
	if rt.Snapshotter == nil {
		t.Fatal("NewStamperRuntime must build one Snapshotter")
	}
	if rt.Sink != stamper.SegmentSink(sink) {
		t.Fatal("runtime sink must be the one handed in")
	}
	if rt.States != StamperBatchStateReader(store) {
		t.Fatal("runtime states must be the store")
	}
}

// TestNewStamperRuntimeRejectsNilDependencies proves the constructor fails
// closed, data-free, on a nil concrete Service (before NewSnapshotter would
// dereference it) and on nil/typed-nil sink or state readers, instead of
// building a runtime that panics when started.
func TestNewStamperRuntimeRejectsNilDependencies(t *testing.T) {
	store := newFileBackedProvisioningStore(t)
	svc := stamper.NewService(store.DB, stamper.Options{
		WriteGate: &sync.Mutex{},
		MaxTail:   uint64(stamper.MaxItemsPerRequest),
	})
	sink := &fakeSink{}

	assertRejected := func(name string, rt *StamperRuntime, err error) {
		t.Helper()
		if rt != nil || !errors.Is(err, errStamperRuntimeNotConfigured) {
			t.Fatalf("%s: rt=%v err=%v, want nil runtime and both errStamperRuntimeNotConfigured", name, rt, err)
		}
		if errors.Is(err, errStamperRuntimeNotConfigured) && err.Error() != errStamperRuntimeNotConfigured.Error() {
			t.Fatalf("%s: constructor error must be data-free, got %q", name, err.Error())
		}
	}
	rt, err := NewStamperRuntime(nil, sink, store, 0, stamper.SnapshotOptions{})
	assertRejected("nil service", rt, err)
	var nilSink *fakeSink
	rt, err = NewStamperRuntime(svc, nilSink, store, 0, stamper.SnapshotOptions{})
	assertRejected("typed-nil sink", rt, err)
	var nilStates *fakeStates
	rt, err = NewStamperRuntime(svc, sink, nilStates, 0, stamper.SnapshotOptions{})
	assertRejected("typed-nil states", rt, err)
}

// TestRuntimeTypedNilDependencyFailsClosed proves a runtime assembled by hand
// with a typed-nil interface dependency is refused by Start and Run rather than
// panicking when the dependency is invoked.
func TestRuntimeTypedNilDependencyFailsClosed(t *testing.T) {
	var nilRecoverer *fakeRecoverer
	rt := &StamperRuntime{
		Recoverer:   nilRecoverer,
		Snapshotter: &fakeSnapshotter{},
		Sink:        &fakeSink{},
		States:      &fakeStates{},
	}
	if err := rt.Start(context.Background()); !errors.Is(err, errStamperRuntimeNotConfigured) {
		t.Fatalf("Start err = %v, want errStamperRuntimeNotConfigured", err)
	}
	if err := rt.Run(context.Background()); !errors.Is(err, errStamperRuntimeNotConfigured) {
		t.Fatalf("Run err = %v, want errStamperRuntimeNotConfigured", err)
	}
}

// snapAddr builds an address whose leading 16 bits select the bucket, so
// distinct buckets give distinct replay slots.
func snapAddr(bucket uint16, tag uint16) [32]byte {
	var a [32]byte
	a[0] = byte(bucket >> 8)
	a[1] = byte(bucket)
	a[2] = byte(tag >> 8)
	a[3] = byte(tag)
	return a
}

// TestRuntimeRealRestoreThenForcedSnapshot exercises the recovery path against a
// real stamper.Service and a real store: a pristine local batch whose sink
// holds a head is restored, then force-snapshotted, then prewarmed, and the head
// ends on the committed snapshot_ref.
func TestRuntimeRealRestoreThenForcedSnapshot(t *testing.T) {
	ctx := context.Background()
	w := newStampWorld(t)
	id := batchBytes(0x51)
	insertStampBatch(t, w.store.DB, id, w.registry.ID, 20, nil)

	// A prior snapshot chain with three entries, published in a MemorySink.
	sink := &stamper.MemorySink{}
	entries := [][32]byte{snapAddr(1, 0), snapAddr(2, 0), snapAddr(3, 0)}
	data, err := stamper.EncodeSegment(stamper.Segment{
		FirstSeq: 1, BatchID: id,
		Root:    &stamper.BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
		Entries: entries,
	})
	if err != nil {
		t.Fatalf("encode root: %v", err)
	}
	ref, err := sink.PutSegment(ctx, id, data)
	if err != nil {
		t.Fatalf("put root: %v", err)
	}
	if err := sink.PublishHead(ctx, id, ref); err != nil {
		t.Fatalf("publish root: %v", err)
	}

	svc := stamper.NewService(w.store.DB, stamper.Options{
		Keys:      &FeedKeySource{Service: w.service},
		WriteGate: w.gate,
		MaxTail:   uint64(stamper.MaxItemsPerRequest),
	})
	rt, err := NewStamperRuntime(svc, sink, w.store, uint64(stamper.MaxItemsPerRequest), stamper.SnapshotOptions{})
	if err != nil {
		t.Fatalf("NewStamperRuntime: %v", err)
	}
	if err := rt.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := countStampItems(t, w.store.DB, id); got != len(entries) {
		t.Fatalf("restored items = %d, want %d", got, len(entries))
	}
	var snapSeq int64
	var snapRef []byte
	if err := w.store.DB.QueryRow(`select snapshot_seq, snapshot_ref from stamp_batches where batch_id = ?`, id[:]).Scan(&snapSeq, &snapRef); err != nil {
		t.Fatalf("read snapshot state: %v", err)
	}
	if snapSeq != int64(len(entries)) {
		t.Fatalf("snapshot_seq = %d, want %d", snapSeq, len(entries))
	}
	head, ok, err := sink.ReadHead(ctx, id)
	if err != nil || !ok {
		t.Fatalf("read head: ok=%v err=%v", ok, err)
	}
	if !head.Equal(swarm.NewAddress(snapRef)) {
		t.Fatalf("head %s did not heal to snapshot_ref %x", head, snapRef)
	}
}

// TestRuntimeRealStaleHeadHealed proves ErrRestoreHeadStale is healed by the
// forced snapshot: the marker publish fails once, the forced snapshot
// re-publishes the committed snapshot_ref, and Start still succeeds.
func TestRuntimeRealStaleHeadHealed(t *testing.T) {
	ctx := context.Background()
	w := newStampWorld(t)
	id := batchBytes(0x52)
	insertStampBatch(t, w.store.DB, id, w.registry.ID, 20, nil)

	sink := &stamper.MemorySink{}
	entries := [][32]byte{snapAddr(7, 0), snapAddr(8, 0)}
	data, err := stamper.EncodeSegment(stamper.Segment{
		FirstSeq: 1, BatchID: id,
		Root:    &stamper.BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
		Entries: entries,
	})
	if err != nil {
		t.Fatalf("encode root: %v", err)
	}
	ref, err := sink.PutSegment(ctx, id, data)
	if err != nil {
		t.Fatalf("put root: %v", err)
	}
	if err := sink.PublishHead(ctx, id, ref); err != nil {
		t.Fatalf("publish root: %v", err)
	}
	// Fail the FIRST publish (the restore marker) and allow the next (the
	// forced snapshot's heal).
	var publishes int
	sink.BeforePublish = func(context.Context) error {
		publishes++
		if publishes == 1 {
			return errors.New("injected marker publish failure")
		}
		return nil
	}

	svc := stamper.NewService(w.store.DB, stamper.Options{
		Keys:      &FeedKeySource{Service: w.service},
		WriteGate: w.gate,
		MaxTail:   uint64(stamper.MaxItemsPerRequest),
	})
	rt, err := NewStamperRuntime(svc, sink, w.store, uint64(stamper.MaxItemsPerRequest), stamper.SnapshotOptions{})
	if err != nil {
		t.Fatalf("NewStamperRuntime: %v", err)
	}
	if err := rt.Start(ctx); err != nil {
		t.Fatalf("Start with stale head: %v", err)
	}
	// The sink-level failure hook is done; the head must now match the
	// committed snapshot_ref.
	sink.BeforePublish = nil
	var snapRef []byte
	if err := w.store.DB.QueryRow(`select snapshot_ref from stamp_batches where batch_id = ?`, id[:]).Scan(&snapRef); err != nil {
		t.Fatalf("read snapshot_ref: %v", err)
	}
	head, ok, err := sink.ReadHead(ctx, id)
	if err != nil || !ok {
		t.Fatalf("read head: ok=%v err=%v", ok, err)
	}
	if !head.Equal(swarm.NewAddress(snapRef)) {
		t.Fatalf("stale head was not healed: head %s ref %x", head, snapRef)
	}
}

// TestRuntimeRealNonemptyTailForcedBeforePrewarm exercises a non-pristine batch
// end to end: the pending tail is snapshotted before readiness.
func TestRuntimeRealNonemptyTailForcedBeforePrewarm(t *testing.T) {
	ctx := context.Background()
	w := newStampWorld(t)
	id := batchBytes(0x53)
	insertStampBatch(t, w.store.DB, id, w.registry.ID, 20, nil)
	for seq := 1; seq <= 4; seq++ {
		idAddr := snapAddr(uint16(seq), 1)
		itemAddr := snapAddr(uint16(seq), 2)
		if _, err := w.store.DB.Exec(
			`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx) values (?, ?, ?, ?, ?, ?)`,
			id[:], seq, idAddr[:], itemAddr[:], seq, 0); err != nil {
			t.Fatalf("insert item: %v", err)
		}
	}

	sink := &stamper.MemorySink{}
	svc := stamper.NewService(w.store.DB, stamper.Options{
		Keys:      &FeedKeySource{Service: w.service},
		WriteGate: w.gate,
		MaxTail:   uint64(stamper.MaxItemsPerRequest),
	})
	rt, err := NewStamperRuntime(svc, sink, w.store, uint64(stamper.MaxItemsPerRequest), stamper.SnapshotOptions{})
	if err != nil {
		t.Fatalf("NewStamperRuntime: %v", err)
	}
	if err := rt.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	var snapSeq int64
	if err := w.store.DB.QueryRow(`select snapshot_seq from stamp_batches where batch_id = ?`, id[:]).Scan(&snapSeq); err != nil {
		t.Fatalf("read snapshot_seq: %v", err)
	}
	if snapSeq != 4 {
		t.Fatalf("snapshot_seq = %d, want 4 (pending tail made durable before readiness)", snapSeq)
	}
	if _, ok, err := sink.ReadHead(ctx, id); err != nil || !ok {
		t.Fatalf("forced snapshot must publish a head: ok=%v err=%v", ok, err)
	}
}

// TestRuntimeStartupErrorsAreDataFree proves a startup failure preserves its
// class but never echoes the raw error (which may carry a reference or batch
// id).
func TestRuntimeStartupErrorsAreDataFree(t *testing.T) {
	const marker = "SECRET-REF-deadbeef"
	rec := &fakeRecoverer{restoreErr: fmt.Errorf("%s: %w", marker, stamper.ErrRestore)}
	snap := &fakeSnapshotter{}
	rt := newTestRuntime(nil, []StampBatchState{{ID: batchID(0x0B)}}, rec, snap, newSinkWithHead())

	err := rt.Start(context.Background())
	if err == nil {
		t.Fatal("expected a startup failure")
	}
	if strings.Contains(err.Error(), marker) {
		t.Fatalf("startup error leaks the raw error: %v", err)
	}
	if !errors.Is(err, stamper.ErrRestore) {
		t.Fatalf("startup error lost its class: %v", err)
	}
}
