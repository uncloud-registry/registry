package stamper

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"sync"
	"testing"
	"time"
)

// TestRaiseClockFloorRaisesAndPersists is the startup-clock behavior: a Service
// with no persisted mark persists a floor of at least the current wall clock
// before anyone can stamp.
func TestRaiseClockFloorRaisesAndPersists(t *testing.T) {
	db := newIssuerTestDB(t)
	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	ctx := context.Background()

	svc := NewService(db, Options{Now: func() time.Time { return base }})
	if err := svc.RaiseClockFloor(ctx); err != nil {
		t.Fatalf("raise clock floor: %v", err)
	}
	var hw int64
	if err := db.QueryRow(`select high_water from stamp_clock where id = 1`).Scan(&hw); err != nil {
		t.Fatalf("read high_water: %v", err)
	}
	if hw < base.UnixNano() {
		t.Fatalf("high_water = %d, want >= %d", hw, base.UnixNano())
	}
}

// TestRaiseClockFloorNeverLowers an existing mark: a second Service whose clock
// is behind the persisted mark must leave it untouched and unerrored.
func TestRaiseClockFloorNeverLowers(t *testing.T) {
	db := newIssuerTestDB(t)
	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	ctx := context.Background()

	first := NewService(db, Options{Now: func() time.Time { return base }})
	if err := first.RaiseClockFloor(ctx); err != nil {
		t.Fatalf("first raise: %v", err)
	}
	var before int64
	if err := db.QueryRow(`select high_water from stamp_clock where id = 1`).Scan(&before); err != nil {
		t.Fatalf("read high_water: %v", err)
	}

	behind := NewService(db, Options{Now: func() time.Time { return base.Add(-time.Hour) }})
	if err := behind.RaiseClockFloor(ctx); err != nil {
		t.Fatalf("behind raise: %v", err)
	}
	var after int64
	if err := db.QueryRow(`select high_water from stamp_clock where id = 1`).Scan(&after); err != nil {
		t.Fatalf("read high_water: %v", err)
	}
	if after != before {
		t.Fatalf("mark moved: before=%d after=%d", before, after)
	}
}

// TestRaiseClockFloorThenStampIsAboveFloor proves the floor is authoritative:
// after raising the floor, a stamp issued by a Service with a backwards clock
// carries a timestamp strictly above the floor.
func TestRaiseClockFloorThenStampIsAboveFloor(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(7001)
	insertBatchRow(t, db, batchID, 20, nil)
	ks := newFakeKeySource(t)
	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	ctx := context.Background()

	svc := NewService(db, Options{Keys: ks, Now: func() time.Time { return base }})
	if err := svc.RaiseClockFloor(ctx); err != nil {
		t.Fatalf("raise clock floor: %v", err)
	}
	var floor int64
	if err := db.QueryRow(`select high_water from stamp_clock where id = 1`).Scan(&floor); err != nil {
		t.Fatalf("read high_water: %v", err)
	}

	back := NewService(db, Options{Keys: ks, Now: func() time.Time { return base.Add(-time.Hour) }})
	stamps, err := back.StampMany(ctx, 1, batchID, []Item{cac(addr(0x7101, 1))})
	if err != nil {
		t.Fatalf("stamp after floor: %v", err)
	}
	if ts := int64(stampTS(t, stamps[0])); ts <= floor {
		t.Fatalf("stamp timestamp %d is not above floor %d", ts, floor)
	}
}

// TestRaiseClockFloorCancelledPreservesContext proves cancellation is returned
// and nothing is persisted.
func TestRaiseClockFloorCancelledPreservesContext(t *testing.T) {
	db := newIssuerTestDB(t)
	svc := NewService(db, Options{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := svc.RaiseClockFloor(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	var n int
	if err := db.QueryRow(`select count(*) from stamp_clock`).Scan(&n); err != nil {
		t.Fatalf("count stamp_clock: %v", err)
	}
	if n != 0 {
		t.Fatalf("cancelled raise persisted %d rows, want 0", n)
	}
}

// TestRaiseClockFloorRejectsUnstampableClock pins the startup range guard: a
// clock that cannot seed a valid successor (at or before the Unix epoch, a
// wrapped negative UnixNano, or exactly math.MaxInt64) and an already-persisted
// impossible mark at math.MaxInt64 must all fail closed with errTimestampRange
// so readiness is never reported, and none of them may write the mark.
func TestRaiseClockFloorRejectsUnstampableClock(t *testing.T) {
	ctx := context.Background()

	clockRows := func(t *testing.T, db *sql.DB) (int, int64) {
		t.Helper()
		var n int
		if err := db.QueryRow(`select count(*) from stamp_clock`).Scan(&n); err != nil {
			t.Fatalf("count stamp_clock: %v", err)
		}
		var hw int64
		if err := db.QueryRow(`select coalesce(max(high_water), 0) from stamp_clock`).Scan(&hw); err != nil {
			t.Fatalf("max high_water: %v", err)
		}
		return n, hw
	}

	t.Run("epoch clock", func(t *testing.T) {
		db := newIssuerTestDB(t)
		svc := NewService(db, Options{Now: func() time.Time { return time.Unix(0, 0) }})
		if err := svc.RaiseClockFloor(ctx); !errors.Is(err, errTimestampRange) {
			t.Fatalf("err = %v, want errTimestampRange", err)
		}
		if n, _ := clockRows(t, db); n != 0 {
			t.Fatalf("rejected raise persisted %d rows, want 0", n)
		}
	})

	t.Run("negative clock", func(t *testing.T) {
		db := newIssuerTestDB(t)
		svc := NewService(db, Options{Now: func() time.Time { return time.Unix(-1, 0) }})
		if err := svc.RaiseClockFloor(ctx); !errors.Is(err, errTimestampRange) {
			t.Fatalf("err = %v, want errTimestampRange", err)
		}
		if n, _ := clockRows(t, db); n != 0 {
			t.Fatalf("rejected raise persisted %d rows, want 0", n)
		}
	})

	t.Run("maxint now", func(t *testing.T) {
		db := newIssuerTestDB(t)
		svc := NewService(db, Options{Now: func() time.Time { return time.Unix(0, math.MaxInt64) }})
		if err := svc.RaiseClockFloor(ctx); !errors.Is(err, errTimestampRange) {
			t.Fatalf("err = %v, want errTimestampRange", err)
		}
		if n, _ := clockRows(t, db); n != 0 {
			t.Fatalf("rejected raise persisted %d rows, want 0", n)
		}
	})

	t.Run("stored maxint mark", func(t *testing.T) {
		db := newIssuerTestDB(t)
		if _, err := db.Exec(`insert into stamp_clock (id, high_water) values (1, ?)`, int64(math.MaxInt64)); err != nil {
			t.Fatalf("seed mark: %v", err)
		}
		base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
		svc := NewService(db, Options{Now: func() time.Time { return base }})
		if err := svc.RaiseClockFloor(ctx); !errors.Is(err, errTimestampRange) {
			t.Fatalf("err = %v, want errTimestampRange", err)
		}
		n, hw := clockRows(t, db)
		if n != 1 || hw != math.MaxInt64 {
			t.Fatalf("impossible stored mark changed: rows=%d high_water=%d", n, hw)
		}
	})
}

// TestRaiseClockFloorSerialisesOnWriteGate proves the write takes the shared
// WriteGate: with the gate held the call blocks, and completes after release.
func TestRaiseClockFloorSerialisesOnWriteGate(t *testing.T) {
	db := newIssuerTestDB(t)
	gate := &sync.Mutex{}
	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	svc := NewService(db, Options{WriteGate: gate, Now: func() time.Time { return base }})

	done := make(chan error, 1)
	gate.Lock()
	go func() { done <- svc.RaiseClockFloor(context.Background()) }()
	select {
	case err := <-done:
		gate.Unlock()
		t.Fatalf("RaiseClockFloor completed while the write gate was held: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	gate.Unlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RaiseClockFloor after release: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RaiseClockFloor did not complete after gate release")
	}
}
