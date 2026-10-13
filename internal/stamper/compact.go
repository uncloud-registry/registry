package stamper

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// ErrCompact is wrapped by every compaction-specific failure.
var ErrCompact = errors.New("stamper: compaction failed")

// CompactResult reports what one CompactBatch call found and wrote.
type CompactResult struct {
	Before int
	After  int
	Head   swarm.Address
}

func compactError(inner error, format string, args ...any) error {
	msg := fmt.Sprintf(format, args...)
	if inner == nil {
		return fmt.Errorf("stamper: compact: %s: %w", msg, ErrCompact)
	}
	return fmt.Errorf("stamper: compact: %s: %w: %w", msg, ErrCompact, inner)
}

// sameReplay reports whether two replays are identical in rows, counters and
// last seq.
func sameReplay(a, b ReplayResult) bool {
	if a.LastSeq != b.LastSeq || len(a.Rows) != len(b.Rows) || len(a.Counts) != len(b.Counts) {
		return false
	}
	for i := range a.Rows {
		if a.Rows[i] != b.Rows[i] {
			return false
		}
	}
	for i := range a.Counts {
		if a.Counts[i] != b.Counts[i] {
			return false
		}
	}
	return true
}

// PlanCompaction merges runs of adjacent entry segments (input oldest first,
// as WalkChain returns) into segments of at most maxEntries entries. The first
// output segment keeps Root. Every restore marker is kept as its own segment,
// in order, with its Advance unchanged and never merged with another marker.
// Entry runs, including the root's own entries, are merged greedily. FirstSeq
// is recomputed contiguously from 1: an entry consumes its count, a marker
// takes the next seq but consumes none. Previous is left ZERO in every output
// segment; the caller fills it as it writes. It never returns more segments
// than the input. It errors when segs is empty, segs[0] is not a root, or
// maxEntries is below 1.
//
// Keeping every marker at its position is what makes the merge safe: a marker
// advances every bucket counter, so dropping one would replay later entries to
// lower counters and hand out slots a restore already used.
func PlanCompaction(segs []Segment, maxEntries int) ([]Segment, error) {
	if len(segs) == 0 {
		return nil, fmt.Errorf("stamper: compact: empty chain: %w", ErrCompact)
	}
	if segs[0].Root == nil {
		return nil, fmt.Errorf("stamper: compact: oldest segment is not a root: %w", ErrCompact)
	}
	if maxEntries < 1 || uint64(maxEntries) > math.MaxUint32 {
		return nil, fmt.Errorf("stamper: compact: max entries %d out of range: %w", maxEntries, ErrCompact)
	}
	// Merging never splits a segment: an input larger than the cap would break
	// the "never more segments than the input" contract.
	for i := range segs {
		if len(segs[i].Entries) > maxEntries {
			return nil, fmt.Errorf("stamper: compact: segment %d has %d entries, over the cap %d: %w",
				i, len(segs[i].Entries), maxEntries, ErrCompact)
		}
	}

	out := make([]Segment, 0, len(segs))
	var seq uint64 = 1
	i := 0
	var rem [][32]byte
	for i < len(segs) {
		if len(rem) == 0 && segs[i].Restore {
			out = append(out, Segment{
				FirstSeq: seq,
				Restore:  true,
				Advance:  segs[i].Advance,
				BatchID:  segs[i].BatchID,
			})
			i++
			continue
		}
		merged := Segment{FirstSeq: seq, BatchID: segs[i].BatchID}
		if len(out) == 0 {
			merged.Root = segs[0].Root
		}
		for len(merged.Entries) < maxEntries {
			if len(rem) == 0 {
				if i >= len(segs) || segs[i].Restore {
					break
				}
				rem = segs[i].Entries
				if len(rem) == 0 {
					i++
					continue
				}
			}
			room := maxEntries - len(merged.Entries)
			if room >= len(rem) {
				merged.Entries = append(merged.Entries, rem...)
				seq += uint64(len(rem))
				rem = nil
				i++
			} else {
				merged.Entries = append(merged.Entries, rem[:room]...)
				seq += uint64(room)
				rem = rem[room:]
			}
		}
		out = append(out, merged)
	}
	return out, nil
}

func (s *Snapshotter) CompactBatch(ctx context.Context, batchID [32]byte) (CompactResult, error) {
	if err := ctx.Err(); err != nil {
		return CompactResult{}, err
	}
	sb := s.acquire(batchID)
	defer sb.mu.Unlock()

	batch, snapSeq, snapRef, err := s.loadBatch(ctx, batchID)
	if err != nil {
		return CompactResult{}, err
	}
	if snapRef == nil {
		return CompactResult{}, nil
	}
	loadedRef := *snapRef

	limit := uint64(1) << batch.Depth
	if s.opts.CompactMaxEntries < limit {
		limit = s.opts.CompactMaxEntries
	}
	segs, err := WalkChain(ctx, s.sink, batchID, swarm.NewAddress(loadedRef[:]), 0, limit)
	if err != nil {
		return CompactResult{}, compactError(err, "walk chain")
	}
	planner := s.planner
	if planner == nil {
		planner = PlanCompaction
	}
	plan, err := planner(segs, s.opts.CompactSegmentEntries)
	if err != nil {
		return CompactResult{}, compactError(err, "plan")
	}
	before, after := len(segs), len(plan)
	if after >= before {
		return CompactResult{Before: before, After: after, Head: swarm.NewAddress(loadedRef[:])}, nil
	}

	root := segs[0].Root
	origReplay, err := ReplayChain(segs, root.BucketDepth, root.Depth)
	if err != nil {
		return CompactResult{}, compactError(err, "replay input")
	}
	planReplay, err := ReplayChain(plan, root.BucketDepth, root.Depth)
	if err != nil {
		return CompactResult{}, compactError(err, "replay plan")
	}
	if !sameReplay(origReplay, planReplay) {
		return CompactResult{}, compactError(nil, "compacted chain replays differently")
	}

	var prev [32]byte
	var newTop swarm.Address
	for i := range plan {
		seg := plan[i]
		seg.Previous = prev
		data, err := EncodeSegment(seg)
		if err != nil {
			return CompactResult{}, compactError(err, "encode segment %d", i)
		}
		ref, err := s.sink.PutSegment(ctx, batchID, data)
		if err != nil {
			return CompactResult{}, compactError(err, "put segment %d", i)
		}
		copy(prev[:], ref.Bytes())
		newTop = ref
	}

	// Order: put every segment, commit the new snapshot_ref, THEN publish. The old
	// and the compacted chain replay identically, so committing first is safe,
	// and a lost compare-and-swap has published nothing: no repair is needed and
	// no head can be rolled back. A crash between the commit and the publish
	// leaves the head on the old chain, which the next SnapshotBatch heals.

	if g := s.svc.writeGate; g != nil {
		g.Lock()
	}
	updateErr := s.svc.writeTx(ctx, func(ctx context.Context, c *sql.Conn) (func(), error) {
		res, err := c.ExecContext(ctx,
			`update stamp_batches set snapshot_ref = ? where batch_id = ? and snapshot_seq = ? and snapshot_ref is ?`,
			newTop.Bytes(), batchID[:], int64(snapSeq), loadedRef[:])
		if err != nil {
			return nil, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n != 1 {
			return nil, ErrSnapshotConflict
		}
		return nil, nil
	})
	if g := s.svc.writeGate; g != nil {
		g.Unlock()
	}
	if updateErr != nil {
		return CompactResult{}, updateErr
	}
	if err := s.sink.PublishHead(ctx, batchID, newTop); err != nil {
		// Committed but not published: the database is authoritative and the next
		// snapshot publishes snapshot_ref even with nothing pending.
		return CompactResult{Before: before, After: after, Head: newTop}, compactError(err, "publish head after commit")
	}
	return CompactResult{Before: before, After: after, Head: newTop}, nil
}
