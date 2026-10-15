package stamper

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// A crash after publish, then more reservations: the recovery adopts the
// already-published deterministic child (CAS-advancing to it without
// republishing) and chains the later reservations on it, so nothing is lost.
func TestSnapshotterCrashThenMoreReservations(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(701)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)
	svc := NewService(db, Options{})
	sink := &MemorySink{}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatal(err)
	}
	_, oldRef := snapState(t, db, batchID)
	insertItemRow(t, db, batchID, 3, i32(3), addr(0, 3), 0, 2)
	insertItemRow(t, db, batchID, 4, i32(4), addr(0, 4), 0, 3)
	fail := true
	svc.commitHook = func(*sql.Conn) error {
		if fail {
			fail = false
			return errors.New("simulated crash")
		}
		return nil
	}
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err == nil {
		t.Fatal("want crash")
	}
	orphan, _, _ := sink.ReadHead(ctx, batchID)
	// more reservations arrive before the repair
	insertItemRow(t, db, batchID, 5, i32(5), addr(0, 5), 0, 4)
	insertItemRow(t, db, batchID, 6, i32(6), addr(0, 6), 0, 5)
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("repair: %v", err)
	}
	head, _, _ := sink.ReadHead(ctx, batchID)
	if head.Equal(orphan) {
		t.Fatal("head did not advance past the adopted child")
	}
	segs := chainSegments(t, ctx, sink, batchID)
	if len(segs) != 3 || segs[1].Previous != prevOf(swarm.NewAddress(oldRef)) {
		t.Fatalf("chain not rooted on the old ref: %d segments", len(segs))
	}
	assertAddrsEqual(t, chainEntries(t, ctx, sink, batchID), dbAddrs(t, db, batchID))
	seq, ref := snapState(t, db, batchID)
	if seq != 6 || !swarm.NewAddress(ref).Equal(head) {
		t.Fatalf("db not caught up: %d", seq)
	}
}
