package stamper

import (
	"context"
	"errors"
	"testing"
	"time"
)

// With MaxTail set, a snapshotter built with default options must snapshot as
// soon as the tail nears the bound; otherwise Reserve refuses until the
// 10-minute interval and nothing drains the tail.
func TestSnapshotterDrainsTailBeforeTheBound(t *testing.T) {
	ctx := context.Background()
	batchID := i32(9301)
	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, 20, nil)
	const maxTail = 8
	svc := NewService(db, Options{MaxTail: maxTail})
	sn := NewSnapshotter(svc, &MemorySink{}, SnapshotOptions{Now: time.Now}) // default Every
	for i := 0; i < maxTail; i++ {
		if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(uint16(i), uint16(i)))}); err != nil {
			t.Fatalf("reserve %d: %v", i, err)
		}
	}
	if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(100, 100))}); !errors.Is(err, ErrSnapshotBehind) {
		t.Fatalf("want ErrSnapshotBehind at the bound, got %v", err)
	}
	res, err := sn.SnapshotBatch(ctx, batchID, false) // the loop's call: not forced
	if err != nil {
		t.Fatal(err)
	}
	if res.Entries == 0 {
		t.Fatal("an unforced snapshot at the bound wrote nothing: the loop could not drain the tail")
	}
	if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(100, 100))}); err != nil {
		t.Fatalf("reserve after the snapshot: %v", err)
	}
}
