package stamper

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A MaxTail-bound service must refuse a reservation that would grow the
// unsnapshotted tail past the cap, writing nothing, while still serving reuses.
func TestReserveMaxTailRefusesOverBound(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(9501)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{MaxTail: 5})

	items := make([]Item, 5)
	for i := range items {
		items[i] = cac(addr(uint16(i), 1))
	}
	if _, err := svc.Reserve(ctx, batchID, items); err != nil {
		t.Fatalf("reserve 5: %v", err)
	}

	sixth := cac(addr(100, 0))
	if _, err := svc.Reserve(ctx, batchID, []Item{sixth}); !errors.Is(err, ErrSnapshotBehind) {
		t.Fatalf("6th new item err = %v, want ErrSnapshotBehind", err)
	}
	if n := countRows(t, db, batchID); n != 5 {
		t.Fatalf("rows = %d, want 5 (no insert when refused)", n)
	}

	// The cache still serves: a reuse-only call returns the original rows.
	res, err := svc.Reserve(ctx, batchID, items)
	if err != nil {
		t.Fatalf("reuse after refusal: %v", err)
	}
	for i, r := range res {
		if !r.Reused {
			t.Fatalf("item %d not reused: %+v", i, r)
		}
	}

	// Once the tail is snapshotted, the same new item fits.
	sink := &MemorySink{}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if _, err := svc.Reserve(ctx, batchID, []Item{sixth}); err != nil {
		t.Fatalf("reserve after snapshot: %v", err)
	}
}

// A pure-reuse call must never be refused, even when the tail is already over
// the cap (pre-existing rows reserved without a bound).
func TestReserveMaxTailReuseNotRefused(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(9502)
	insertBatchRow(t, db, batchID, 20, nil)

	items := make([]Item, 8)
	for i := range items {
		a := addr(uint16(i), 2)
		items[i] = cac(a)
		insertItemRow(t, db, batchID, i+1, a, a, i, 0)
	}
	svc := NewService(db, Options{MaxTail: 5})

	res, err := svc.Reserve(ctx, batchID, items)
	if err != nil {
		t.Fatalf("reuse over cap: %v", err)
	}
	for i, r := range res {
		if !r.Reused {
			t.Fatalf("item %d not reused: %+v", i, r)
		}
	}
	// A new item is still refused while the tail stands at 8 > 5.
	if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(200, 0))}); !errors.Is(err, ErrSnapshotBehind) {
		t.Fatalf("new item err = %v, want ErrSnapshotBehind", err)
	}
}

// A request that would push the tail over the cap is refused as a whole: no
// partial insert.
func TestReserveMaxTailRefusesWholeRequest(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(9503)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{MaxTail: 5})

	first := make([]Item, 4)
	for i := range first {
		first[i] = cac(addr(uint16(i), 3))
	}
	if _, err := svc.Reserve(ctx, batchID, first); err != nil {
		t.Fatalf("reserve 4: %v", err)
	}
	add := []Item{cac(addr(300, 0)), cac(addr(301, 0)), cac(addr(302, 0))}
	if _, err := svc.Reserve(ctx, batchID, add); !errors.Is(err, ErrSnapshotBehind) {
		t.Fatalf("3-new err = %v, want ErrSnapshotBehind", err)
	}
	if n := countRows(t, db, batchID); n != 4 {
		t.Fatalf("rows = %d, want 4 (no partial insert)", n)
	}
}

// MaxTail 0 is the default and means unlimited: no tail ever refuses.
func TestReserveMaxTailZeroUnlimited(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(9504)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{MaxTail: 0})

	for round := 0; round < 3; round++ {
		items := make([]Item, 1000)
		for i := range items {
			n := round*1000 + i
			items[i] = cac(addr(uint16(n%65536), uint16(n/65536)))
		}
		if _, err := svc.Reserve(ctx, batchID, items); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
	}
	if n := countRows(t, db, batchID); n != 3000 {
		t.Fatalf("rows = %d, want 3000", n)
	}
}

// A request mixing a reused item with new ones is refused whole when the new
// rows overflow the tail, and the first success after a snapshot continues the
// sequence and bucket index exactly (no phantom row, no skipped index).
func TestTailRefusalMixedRequestLeavesNoTrace(t *testing.T) {
	ctx := context.Background()
	batchID := i32(9302)
	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{MaxTail: 3})
	sn := NewSnapshotter(svc, &MemorySink{}, SnapshotOptions{Every: 1, Now: time.Now})
	first := addr(5, 1)
	if _, err := svc.Reserve(ctx, batchID, []Item{cac(first), cac(addr(5, 2)), cac(addr(5, 3))}); err != nil {
		t.Fatal(err)
	}
	var rowsBefore int
	_ = db.QueryRow(`select count(*) from stamp_items where batch_id = ?`, batchID[:]).Scan(&rowsBefore)
	// one reused + two new: tail would be 5 > 3.
	_, err := svc.Reserve(ctx, batchID, []Item{cac(first), cac(addr(5, 4)), cac(addr(5, 5))})
	if !errors.Is(err, ErrSnapshotBehind) {
		t.Fatalf("got %v, want ErrSnapshotBehind", err)
	}
	var rowsAfter int
	_ = db.QueryRow(`select count(*) from stamp_items where batch_id = ?`, batchID[:]).Scan(&rowsAfter)
	if rowsAfter != rowsBefore {
		t.Fatalf("rows %d -> %d: a refused request inserted rows", rowsBefore, rowsAfter)
	}
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatal(err)
	}
	res, err := svc.Reserve(ctx, batchID, []Item{cac(addr(5, 4))})
	if err != nil {
		t.Fatal(err)
	}
	if res[0].Seq != int64(rowsBefore)+1 || res[0].Index != 3 {
		t.Fatalf("after the refusal got seq %d idx %d, want seq %d idx 3", res[0].Seq, res[0].Index, rowsBefore+1)
	}
}
