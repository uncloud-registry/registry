package controlplane

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/uncloud-registry/registry/internal/stamper"
)

// StamperBatchStateReader lists the stamp batches and their local reservation
// state. The production implementation is *Store (ListStampBatchIDs /
// ListStampBatchStates). The runtime only ever sees data-free ids and counts.
type StamperBatchStateReader interface {
	ListStampBatchIDs(ctx context.Context) ([][32]byte, error)
	ListStampBatchStates(ctx context.Context) ([]StampBatchState, error)
}

// StamperRecoverer is the reservation-core recovery surface the runtime drives:
// restore, clock floor, and prewarm. The production implementation is
// *stamper.Service.
type StamperRecoverer interface {
	RestoreBatch(ctx context.Context, sink stamper.SegmentSink, batchID [32]byte, opts stamper.RestoreOptions) (stamper.RestoreResult, error)
	Prewarm(ctx context.Context) (stamper.PrewarmResult, error)
	RaiseClockFloor(ctx context.Context) error
}

// StamperSnapshotter is the snapshot-writer surface: one forced snapshot per
// batch and one loop. The production implementation is *stamper.Snapshotter.
type StamperSnapshotter interface {
	SnapshotBatch(ctx context.Context, batchID [32]byte, force bool) (stamper.SnapshotResult, error)
	Run(ctx context.Context, batches func(context.Context) ([][32]byte, error), every time.Duration) error
}

// Runtime lifecycle sentinels.
var (
	// ErrStamperRuntimeStarted is returned by a second Start.
	ErrStamperRuntimeStarted = errors.New("stamper runtime: already started")
	// ErrStamperRuntimeNotStarted is returned by Run before Start succeeded.
	ErrStamperRuntimeNotStarted = errors.New("stamper runtime: Run called before Start")
	// ErrStamperRuntimeRunning is returned by a second Run: there is exactly one
	// snapshot loop.
	ErrStamperRuntimeRunning = errors.New("stamper runtime: snapshot loop already running")
	// errStamperRuntimeNotConfigured is the fail-closed class for a runtime
	// missing any dependency.
	errStamperRuntimeNotConfigured = errors.New("stamper runtime is not configured")
)

// StamperRuntime coordinates the one production stamper Service: it recovers
// each batch synchronously before any listener or background traffic starts,
// seeds the clock floor, prewarms, and then drives exactly one snapshot loop.
// It owns no goroutine of its own; Start is synchronous and Run blocks until the
// context ends, so the process joins the loop by cancelling the context.
type StamperRuntime struct {
	Recoverer   StamperRecoverer
	Snapshotter StamperSnapshotter
	Sink        stamper.SegmentSink
	States      StamperBatchStateReader
	// MaxTail is the Service's unsnapshotted-tail bound; the restore margin is
	// derived from it with stamper.MarginForTail so it is never hardcoded.
	MaxTail uint64
	// SnapshotOptions are the options the one Snapshotter was built with, kept
	// so wiring can prove the OnError reporter is non-nil.
	SnapshotOptions stamper.SnapshotOptions

	mu          sync.Mutex
	startCalled bool
	ready       bool
	runCalled   bool
}

// NewStamperRuntime builds the one runtime for a Service and sink. It builds
// exactly one Snapshotter (which adopts the sink as the Service's head reader,
// guarding Reserve) and returns it. A nil Service (checked directly, before any
// dereference in NewSnapshotter) or a nil/typed-nil sink or state reader is a
// configuration error returned data-free, never a panic.
func NewStamperRuntime(svc *stamper.Service, sink stamper.SegmentSink, states StamperBatchStateReader, maxTail uint64, opts stamper.SnapshotOptions) (*StamperRuntime, error) {
	if svc == nil {
		return nil, errStamperRuntimeNotConfigured
	}
	if isNilDependency(sink) || isNilDependency(states) {
		return nil, errStamperRuntimeNotConfigured
	}
	return &StamperRuntime{
		Recoverer:       svc,
		Snapshotter:     stamper.NewSnapshotter(svc, sink, opts),
		Sink:            sink,
		States:          states,
		MaxTail:         maxTail,
		SnapshotOptions: opts,
	}, nil
}

func (r *StamperRuntime) configured() bool {
	return r != nil && !isNilDependency(r.Recoverer) && !isNilDependency(r.Snapshotter) &&
		!isNilDependency(r.Sink) && !isNilDependency(r.States)
}

// Start performs synchronous readiness: restore/force-snapshot each batch, seed
// the clock floor, then prewarm. It returns only when every stage succeeded; any
// failure aborts data-free and leaves the runtime not ready. A second call is
// rejected, so recovery work never runs twice.
func (r *StamperRuntime) Start(ctx context.Context) error {
	if !r.configured() {
		return errStamperRuntimeNotConfigured
	}
	r.mu.Lock()
	if r.startCalled {
		r.mu.Unlock()
		return ErrStamperRuntimeStarted
	}
	r.startCalled = true
	r.mu.Unlock()

	if err := r.recover(ctx); err != nil {
		return err
	}
	if err := r.Recoverer.RaiseClockFloor(ctx); err != nil {
		return runtimeDataFree("clock floor", err)
	}
	if _, err := r.Recoverer.Prewarm(ctx); err != nil {
		return runtimeDataFree("prewarm", err)
	}

	r.mu.Lock()
	r.ready = true
	r.mu.Unlock()
	return nil
}

// recover reconciles every batch before readiness.
func (r *StamperRuntime) recover(ctx context.Context) error {
	states, err := r.States.ListStampBatchStates(ctx)
	if err != nil {
		return runtimeDataFree("list batches", err)
	}
	margin := stamper.MarginForTail(r.maxTail())
	for i := range states {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.recoverOne(ctx, states[i], margin); err != nil {
			return err
		}
	}
	return nil
}

// recoverOne reconciles one batch:
//   - pristine with an existing head: restore, then ALWAYS a forced snapshot
//     (including after ErrRestoreHeadStale) so a stale head heals and the
//     restored tail is durable;
//   - pristine with no head: a new batch, nothing to do;
//   - non-pristine: a forced snapshot makes the pending tail durable. The
//     snapshotter itself validates the remote head, so the valid unborn-cursor
//     publish-before-CAS crash (head present, cursor still zero) is recovered by
//     CAS-advancing the cursor; an unrelated newer head fails closed there with
//     ErrSnapshotHeadConflict rather than being overwritten.
func (r *StamperRuntime) recoverOne(ctx context.Context, st StampBatchState, margin uint16) error {
	if st.Pristine() {
		_, ok, err := r.Sink.ReadHead(ctx, st.ID)
		if err != nil {
			return runtimeDataFree("read head", err)
		}
		if !ok {
			return nil
		}
		if _, err := r.Recoverer.RestoreBatch(ctx, r.Sink, st.ID, stamper.RestoreOptions{Margin: margin}); err != nil && !errors.Is(err, stamper.ErrRestoreHeadStale) {
			return runtimeDataFree("restore", err)
		}
		if _, err := r.Snapshotter.SnapshotBatch(ctx, st.ID, true); err != nil {
			return runtimeDataFree("forced snapshot after restore", err)
		}
		return nil
	}

	if _, err := r.Snapshotter.SnapshotBatch(ctx, st.ID, true); err != nil {
		return runtimeDataFree("forced snapshot", err)
	}
	return nil
}

// stamperRuntimeError is a fixed-message error that preserves only the classes
// a caller acts on. The wrapped raw error is dropped: a startup failure may
// otherwise carry a reference, batch id, gateway body, or key material.
type stamperRuntimeError struct {
	msg  string
	kind error
}

func (e *stamperRuntimeError) Error() string { return e.msg }
func (e *stamperRuntimeError) Unwrap() error { return e.kind }

// runtimeDataFree maps err to a data-free startup error, preserving context
// cancellation/deadline and the stamper sentinels via errors.Is.
func runtimeDataFree(op string, err error) error {
	var kind error
	switch {
	case errors.Is(err, context.Canceled):
		kind = context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		kind = context.DeadlineExceeded
	case errors.Is(err, stamper.ErrSnapshotHeadConflict):
		kind = stamper.ErrSnapshotHeadConflict
	case errors.Is(err, stamper.ErrRestoreHeadStale):
		kind = stamper.ErrRestoreHeadStale
	case errors.Is(err, stamper.ErrRestore):
		kind = stamper.ErrRestore
	case errors.Is(err, stamper.ErrSnapshotState):
		kind = stamper.ErrSnapshotState
	case errors.Is(err, stamper.ErrSnapshotConflict):
		kind = stamper.ErrSnapshotConflict
	case errors.Is(err, stamper.ErrSnapshotGap):
		kind = stamper.ErrSnapshotGap
	case errors.Is(err, stamper.ErrSegmentNotFound):
		kind = stamper.ErrSegmentNotFound
	case errors.Is(err, stamper.ErrChainBroken):
		kind = stamper.ErrChainBroken
	case errors.Is(err, stamper.ErrBadSegment):
		kind = stamper.ErrBadSegment
	case errors.Is(err, errStampBatchList):
		kind = errStampBatchList
	case errors.Is(err, errStampBatchIDLen):
		kind = errStampBatchIDLen
	case errors.Is(err, errStampBatchState):
		kind = errStampBatchState
	}
	return &stamperRuntimeError{msg: "stamper runtime: " + op + " failed", kind: kind}
}

// Run drives exactly one snapshot loop with this runtime's deterministic batch
// lister. It requires a successful Start and may be called once. A normal
// context cancellation ends the loop with a nil result: shutdown is not a
// failure and is neither logged nor counted by the caller.
func (r *StamperRuntime) Run(ctx context.Context) error {
	if !r.configured() {
		return errStamperRuntimeNotConfigured
	}
	r.mu.Lock()
	if !r.ready {
		r.mu.Unlock()
		return ErrStamperRuntimeNotStarted
	}
	if r.runCalled {
		r.mu.Unlock()
		return ErrStamperRuntimeRunning
	}
	r.runCalled = true
	r.mu.Unlock()
	err := r.Snapshotter.Run(ctx, r.States.ListStampBatchIDs, 0)
	if err != nil && ctx.Err() == nil {
		return err
	}
	return nil
}

func (r *StamperRuntime) maxTail() uint64 {
	if r.MaxTail > 0 {
		return r.MaxTail
	}
	return uint64(stamper.MaxItemsPerRequest)
}
