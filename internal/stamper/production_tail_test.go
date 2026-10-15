package stamper

import (
	"context"
	"errors"
	"testing"
)

// TestProductionMaxTailFitsFullRequestThenRefuses pins the production
// configuration: MaxTail = MaxItemsPerRequest (2048) accepts a full-size request
// into an empty batch, and the next fresh reservation is refused until a
// snapshot drains the tail. The Snapshotter's due count clamps to half the
// bound.
func TestProductionMaxTailFitsFullRequestThenRefuses(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(9502)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{MaxTail: uint64(MaxItemsPerRequest)})

	items := make([]Item, MaxItemsPerRequest)
	for i := range items {
		items[i] = cac(addr(uint16(i), 0))
	}
	if _, err := svc.Reserve(ctx, batchID, items); err != nil {
		t.Fatalf("reserve full request of %d: %v", MaxItemsPerRequest, err)
	}

	next := cac(addr(uint16(MaxItemsPerRequest+1), 0))
	if _, err := svc.Reserve(ctx, batchID, []Item{next}); !errors.Is(err, ErrSnapshotBehind) {
		t.Fatalf("reservation past the bound err = %v, want ErrSnapshotBehind", err)
	}

	sink := &MemorySink{}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{})
	if sn.opts.Every != uint64(MaxItemsPerRequest)/2 {
		t.Fatalf("snapshotter due count = %d, want half MaxTail %d", sn.opts.Every, MaxItemsPerRequest/2)
	}
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("forced snapshot: %v", err)
	}
	if _, err := svc.Reserve(ctx, batchID, []Item{next}); err != nil {
		t.Fatalf("reserve after snapshot: %v", err)
	}
}
