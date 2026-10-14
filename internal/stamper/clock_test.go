package stamper

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/postage"
)

// stampTS decodes the UnixNano timestamp a serialised stamp carries.
func stampTS(t *testing.T, raw []byte) uint64 {
	t.Helper()
	var s postage.Stamp
	if err := s.UnmarshalBinary(raw); err != nil {
		t.Fatalf("unmarshal stamp: %v", err)
	}
	return postage.TimestampFromBytes(s.Timestamp())
}

// TestClockRestartDoesNotGoBackwards is the restart simulation: a Service issues
// stamps at T, then a NEW Service on the SAME database (fresh in-memory state)
// runs with the clock stepped back to T-1h. Every timestamp it hands out must be
// strictly greater than the highest one already issued, because the persisted
// high-water mark wins over the backwards clock.
func TestClockRestartDoesNotGoBackwards(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(4001)
	insertBatchRow(t, db, batchID, 20, nil)
	ks := newFakeKeySource(t)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ctx := context.Background()

	first := NewService(db, Options{Keys: ks, Now: func() time.Time { return base }})
	stamps1, err := first.StampMany(ctx, 1, batchID, []Item{cac(addr(0x9101, 1)), cac(addr(0x9102, 1))})
	if err != nil {
		t.Fatalf("first service: %v", err)
	}
	prevMax := uint64(0)
	for _, raw := range stamps1 {
		if ts := stampTS(t, raw); ts > prevMax {
			prevMax = ts
		}
	}

	second := NewService(db, Options{Keys: ks, Now: func() time.Time { return base.Add(-time.Hour) }})
	stamps2, err := second.StampMany(ctx, 1, batchID, []Item{cac(addr(0x9103, 1))})
	if err != nil {
		t.Fatalf("second service: %v", err)
	}
	for i, raw := range stamps2 {
		if ts := stampTS(t, raw); ts <= prevMax {
			t.Fatalf("restart went backwards at %d: ts=%d <= previous max %d", i, ts, prevMax)
		}
	}
}

// TestClockPersistFailureReturnsNoStamps proves a failed high-water write is
// fatal to the call: the error surfaces, no stamps are returned, and a retry
// (once the write works) succeeds. The failure is injected through commitExec's
// SECOND commit, which is the high-water write; the first commit is the
// reservation, which must still be durable.
func TestClockPersistFailureReturnsNoStamps(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(4002)
	insertBatchRow(t, db, batchID, 20, nil)
	ks := newFakeKeySource(t)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	svc := NewService(db, Options{Keys: ks, Now: func() time.Time { return base }})
	ctx := context.Background()

	var commits int32
	svc.commitExec = func(ctx context.Context, c *sql.Conn) error {
		if atomic.AddInt32(&commits, 1) == 2 {
			return errors.New("injected clock persist failure")
		}
		_, err := c.ExecContext(ctx, `commit`)
		return err
	}

	items := []Item{cac(addr(0x9201, 1)), cac(addr(0x9202, 1))}
	stamps, err := svc.StampMany(ctx, 1, batchID, items)
	if err == nil {
		t.Fatal("expected the injected clock persist failure to surface")
	}
	if stamps != nil {
		t.Fatalf("failed persist returned %d stamps, want none", len(stamps))
	}
	if n := countRows(t, db, batchID); n != len(items) {
		t.Fatalf("failed persist left %d rows, want %d burned", n, len(items))
	}

	// The write works now: a retry succeeds and reuses the burned indexes.
	svc.commitExec = nil
	retry, err := svc.StampMany(ctx, 1, batchID, items)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if len(retry) != len(items) {
		t.Fatalf("retry returned %d stamps, want %d", len(retry), len(items))
	}
	got := stampSlots(t, retry)
	if got[0] != [2]uint32{0x9201, 0} || got[1] != [2]uint32{0x9202, 0} {
		t.Fatalf("retry slots = %v, want [{0x9201 0} {0x9202 0}]", got)
	}
}

// TestClockSchemaTriggers pins the stamp_clock guard triggers: high_water may
// only strictly increase, the single row may never be deleted or replaced, and a
// rejected write leaves the stored value byte-identical.
func TestClockSchemaTriggers(t *testing.T) {
	db := newIssuerTestDB(t)

	if _, err := db.Exec(`insert into stamp_clock (id, high_water) values (1, 5)`); err != nil {
		t.Fatalf("first insert: %v", err)
	}

	t.Run("raise-works", func(t *testing.T) {
		if _, err := db.Exec(`update stamp_clock set high_water = 7 where id = 1`); err != nil {
			t.Fatalf("raising high_water must work: %v", err)
		}
	})

	t.Run("lower-refused", func(t *testing.T) {
		if _, err := db.Exec(`update stamp_clock set high_water = 3 where id = 1`); err == nil {
			t.Fatal("lowering high_water must be refused")
		}
	})

	t.Run("equal-refused", func(t *testing.T) {
		if _, err := db.Exec(`update stamp_clock set high_water = 7 where id = 1`); err == nil {
			t.Fatal("an equal high_water must be refused")
		}
	})

	t.Run("delete-refused", func(t *testing.T) {
		if _, err := db.Exec(`delete from stamp_clock where id = 1`); err == nil {
			t.Fatal("deleting the high-water mark must be refused")
		}
	})

	t.Run("second-insert-refused", func(t *testing.T) {
		if _, err := db.Exec(`insert into stamp_clock (id, high_water) values (1, 9)`); err == nil {
			t.Fatal("a second insert must be refused")
		}
	})

	t.Run("replace-refused", func(t *testing.T) {
		if _, err := db.Exec(`insert or replace into stamp_clock (id, high_water) values (1, 9)`); err == nil {
			t.Fatal("INSERT OR REPLACE must be refused")
		}
	})

	var hw int64
	var rows int
	if err := db.QueryRow(`select count(*) from stamp_clock`).Scan(&rows); err != nil {
		t.Fatalf("count stamp_clock: %v", err)
	}
	if err := db.QueryRow(`select high_water from stamp_clock where id = 1`).Scan(&hw); err != nil {
		t.Fatalf("read stamp_clock: %v", err)
	}
	if rows != 1 || hw != 7 {
		t.Fatalf("rejected writes changed stamp_clock: rows=%d high_water=%d, want rows=1 hw=7", rows, hw)
	}
}

// TestClockTwoServicesSharePersistedMark runs two independent Services over one
// database. The second starts only after the first has persisted, with a clock
// far behind: it must load the persisted mark and still issue strictly greater
// timestamps, and the persisted value must never move backwards.
func TestClockTwoServicesSharePersistedMark(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(4003)
	insertBatchRow(t, db, batchID, 20, nil)
	ks := newFakeKeySource(t)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ctx := context.Background()

	a := NewService(db, Options{Keys: ks, Now: func() time.Time { return base }})
	stampsA, err := a.StampMany(ctx, 1, batchID, []Item{cac(addr(0x9301, 1)), cac(addr(0x9302, 1))})
	if err != nil {
		t.Fatalf("service A: %v", err)
	}
	var persisted int64
	if err := db.QueryRow(`select high_water from stamp_clock where id = 1`).Scan(&persisted); err != nil {
		t.Fatalf("read persisted mark after A: %v", err)
	}
	for i, raw := range stampsA {
		if int64(stampTS(t, raw)) > persisted {
			t.Fatalf("service A did not persist item %d: ts=%d > persisted=%d", i, stampTS(t, raw), persisted)
		}
	}

	b := NewService(db, Options{Keys: ks, Now: func() time.Time { return base.Add(-3 * time.Hour) }})
	stampsB, err := b.StampMany(ctx, 1, batchID, []Item{cac(addr(0x9303, 1)), cac(addr(0x9304, 1))})
	if err != nil {
		t.Fatalf("service B: %v", err)
	}
	prevMax := uint64(0)
	for _, raw := range stampsA {
		if ts := stampTS(t, raw); ts > prevMax {
			prevMax = ts
		}
	}
	for i, raw := range stampsB {
		if ts := stampTS(t, raw); ts <= prevMax {
			t.Fatalf("service B went backwards at %d: ts=%d <= %d", i, ts, prevMax)
		}
	}

	var after int64
	if err := db.QueryRow(`select high_water from stamp_clock where id = 1`).Scan(&after); err != nil {
		t.Fatalf("read persisted mark after B: %v", err)
	}
	if after < persisted {
		t.Fatalf("persisted mark moved backwards: %d -> %d", persisted, after)
	}
	maxB := uint64(0)
	for _, raw := range stampsB {
		if ts := stampTS(t, raw); ts > maxB {
			maxB = ts
		}
	}
	if int64(maxB) != after {
		t.Fatalf("persisted mark %d does not match the largest issued timestamp %d", after, maxB)
	}
}
