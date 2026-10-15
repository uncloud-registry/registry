package stamper

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// defaultSnapshotLoopEvery is the Run tick period when the caller passes a
// non-positive duration.
const defaultSnapshotLoopEvery = 30 * time.Second

// Run drives periodic snapshotting until ctx ends. On every tick it lists the
// batches through batches, snapshots each with SnapshotBatch(ctx, id, false),
// and, when SnapshotOptions.CompactEvery is positive, calls CompactBatch for
// each batch every N-th tick. A failure (or panic) on one batch is recorded and
// reported through SnapshotOptions.OnError if set, but never stops the loop or
// skips the other batches. Run returns ctx.Err() when the context ends; it
// never returns nil.
func (s *Snapshotter) Run(ctx context.Context, batches func(context.Context) ([][32]byte, error), every time.Duration) error {
	if every <= 0 {
		every = defaultSnapshotLoopEvery
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()

	// lastErr keeps the most recent failure per batch; a zero batch ID holds a
	// failure listing the batches. The loop is single-goroutine, so no lock is
	// needed here.
	lastErr := map[[32]byte]error{}
	var tick uint64
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
		tick++

		ids, err := s.listBatches(ctx, batches)
		if err != nil {
			lastErr[[32]byte{}] = err
			s.reportError(ctx, [32]byte{}, err)
			continue
		}
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := s.snapshotOne(ctx, id); err != nil {
				lastErr[id] = err
				s.reportError(ctx, id, err)
			}
		}
		if s.opts.CompactEvery > 0 && tick%uint64(s.opts.CompactEvery) == 0 {
			for _, id := range ids {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := s.compactOne(ctx, id); err != nil {
					lastErr[id] = err
					s.reportError(ctx, id, err)
				}
			}
		}
	}
}

// listBatches calls batches, turning a panic into an error so a bad lister
// cannot kill the loop.
func (s *Snapshotter) listBatches(ctx context.Context, batches func(context.Context) ([][32]byte, error)) (ids [][32]byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("stamper: snapshot loop: list batches panicked: %v", r)
		}
	}()
	return batches(ctx)
}

// snapshotOne snapshots one batch, turning a panic into an error.
func (s *Snapshotter) snapshotOne(ctx context.Context, id [32]byte) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("stamper: snapshot loop: batch %x panicked: %v", id, r)
		}
	}()
	_, err = s.SnapshotBatch(ctx, id, false)
	return err
}

// compactOne compacts one batch, turning a panic into an error.
func (s *Snapshotter) compactOne(ctx context.Context, id [32]byte) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("stamper: snapshot loop: compact batch %x panicked: %v", id, r)
		}
	}()
	_, err = s.CompactBatch(ctx, id)
	return err
}

// reportError invokes the optional OnError callback, swallowing a panic from the
// callback so a bad reporter cannot kill the loop.
//
// A cancellation or deadline that the loop context caused is not a failure:
// during a normal shutdown the lister or SnapshotBatch returns ctx.Err() before
// the loop observes ctx.Done(), and reporting it would log and increment the
// error metric on every clean stop. Such an error is suppressed only while the
// loop context is done; an independent cancellation-like error returned by a
// dependency while the loop context is still live is reported as before.
func (s *Snapshotter) reportError(ctx context.Context, id [32]byte, err error) {
	if s.opts.OnError == nil {
		return
	}
	if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return
	}
	defer func() { _ = recover() }()
	s.opts.OnError(id, err)
}
