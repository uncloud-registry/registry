package stamper

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// floorsBlob builds a 4*65536-byte little-endian floors blob with the given
// bucket -> floor entries (all other buckets are 0).
func floorsBlob(t *testing.T, entries map[uint32]uint32) []byte {
	t.Helper()
	b := make([]byte, 4*(1<<16))
	for bucket, floor := range entries {
		if bucket >= 1<<16 {
			t.Fatalf("bucket %d out of range", bucket)
		}
		binary.LittleEndian.PutUint32(b[int(bucket)*4:], floor)
	}
	return b
}

// insertFloor appends one stamp_floors row with plain SQL (tests do not go
// through a production helper).
func insertFloor(t *testing.T, db *sql.DB, batchID [32]byte, epoch int, blob []byte) {
	t.Helper()
	if _, err := db.Exec(`insert into stamp_floors (batch_id, epoch, floors) values (?, ?, ?)`,
		batchID[:], epoch, blob); err != nil {
		t.Fatalf("insert floor epoch=%d: %v", epoch, err)
	}
}

// (a) a floor of 5 on bucket 7, no rows: the next Reserve in that bucket
// starts at idx 5.
func TestFloorsReserveStartsAtFloor(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(3001)
	insertBatchRow(t, db, batchID, 20, nil)
	insertFloor(t, db, batchID, 1, floorsBlob(t, map[uint32]uint32{7: 5}))

	svc := NewService(db, Options{})
	res, err := svc.Reserve(context.Background(), batchID, []Item{cac(addr(7, 1))})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if res[0].Reused || res[0].Bucket != 7 || res[0].Index != 5 {
		t.Fatalf("got %+v, want bucket 7 idx 5 (not reused)", res[0])
	}
}

// (b) a floor below the row-derived count never lowers the counter.
func TestFloorsBelowRowCountDoesNotLower(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(3002)
	insertBatchRow(t, db, batchID, 20, nil)
	// One row in bucket 7 at idx 3 => derived count 4.
	insertItemRow(t, db, batchID, 1, i32(1), addr(7, 1), 7, 3)
	// A lower floor must not pull the counter back down.
	insertFloor(t, db, batchID, 1, floorsBlob(t, map[uint32]uint32{7: 2}))

	svc := NewService(db, Options{})
	res, err := svc.Reserve(context.Background(), batchID, []Item{cac(addr(7, 2))})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if res[0].Index != 4 {
		t.Fatalf("floor lowered the counter: idx=%d, want 4", res[0].Index)
	}
}

// (c) two epochs fold with an elementwise max across buckets.
func TestFloorsTwoEpochsElementwiseMax(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(3003)
	insertBatchRow(t, db, batchID, 20, nil)
	insertFloor(t, db, batchID, 1, floorsBlob(t, map[uint32]uint32{3: 5, 4: 1}))
	insertFloor(t, db, batchID, 2, floorsBlob(t, map[uint32]uint32{3: 2, 4: 9}))

	svc := NewService(db, Options{})
	res, err := svc.Reserve(context.Background(), batchID, []Item{
		cac(addr(3, 1)),
		cac(addr(4, 1)),
	})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if res[0].Bucket != 3 || res[0].Index != 5 {
		t.Fatalf("bucket 3: %+v, want idx 5 (max of 5 and 2)", res[0])
	}
	if res[1].Bucket != 4 || res[1].Index != 9 {
		t.Fatalf("bucket 4: %+v, want idx 9 (max of 1 and 9)", res[1])
	}
}

// (d) a floor written behind the service's back is noticed by the stale probe
// and honoured by the next Reserve.
func TestFloorsStaleProbeSeesNewEpoch(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(3004)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{})
	ctx := context.Background()

	// Prime the cache: no rows, no floors -> idx 0.
	first, err := svc.Reserve(ctx, batchID, []Item{cac(addr(7, 1))})
	if err != nil {
		t.Fatalf("prime: %v", err)
	}
	if first[0].Index != 0 {
		t.Fatalf("prime idx = %d, want 0", first[0].Index)
	}

	// Behind the service's back: a floor of 5 on bucket 7.
	insertFloor(t, db, batchID, 1, floorsBlob(t, map[uint32]uint32{7: 5}))

	next, err := svc.Reserve(ctx, batchID, []Item{cac(addr(7, 2))})
	if err != nil {
		t.Fatalf("reserve after stale floor: %v", err)
	}
	if next[0].Index != 5 {
		t.Fatalf("stale floor not seen: idx=%d, want 5", next[0].Index)
	}
}

// (e) the stamp_floors triggers: UPDATE, DELETE, INSERT OR REPLACE, a wrong
// epoch, and a wrong blob length each fail, and a rejected write changes
// nothing.
func TestFloorsTriggers(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(3005)
	insertBatchRow(t, db, batchID, 20, nil)
	insertFloor(t, db, batchID, 1, floorsBlob(t, map[uint32]uint32{7: 5}))

	before := floorRows(t, db, batchID)

	t.Run("update", func(t *testing.T) {
		_, err := db.Exec(`update stamp_floors set floors = ? where batch_id = ? and epoch = 1`,
			floorsBlob(t, map[uint32]uint32{7: 9}), batchID[:])
		if err == nil {
			t.Fatal("UPDATE on stamp_floors must be aborted")
		}
		if !strings.Contains(err.Error(), "append-only") {
			t.Fatalf("UPDATE error should name append-only, got %q", err)
		}
	})

	t.Run("delete", func(t *testing.T) {
		if _, err := db.Exec(`delete from stamp_floors where batch_id = ?`, batchID[:]); err == nil {
			t.Fatal("DELETE on stamp_floors must be aborted")
		}
	})

	t.Run("insert-or-replace", func(t *testing.T) {
		if _, err := db.Exec(`insert or replace into stamp_floors (batch_id, epoch, floors) values (?, 1, ?)`,
			batchID[:], floorsBlob(t, map[uint32]uint32{7: 9})); err == nil {
			t.Fatal("INSERT OR REPLACE on a conflicting (batch_id, epoch) must be aborted")
		}
	})

	t.Run("wrong-epoch", func(t *testing.T) {
		// max epoch is 1, so the next allowed epoch is exactly 2.
		if _, err := db.Exec(`insert into stamp_floors (batch_id, epoch, floors) values (?, 3, ?)`,
			batchID[:], floorsBlob(t, nil)); err == nil {
			t.Fatal("a non-consecutive epoch must be aborted")
		}
	})

	t.Run("nonpositive-epoch", func(t *testing.T) {
		batchID2 := i32(3006)
		insertBatchRow(t, db, batchID2, 20, nil)
		if _, err := db.Exec(`insert into stamp_floors (batch_id, epoch, floors) values (?, 2, ?)`,
			batchID2[:], floorsBlob(t, nil)); err == nil {
			t.Fatal("the first epoch must be exactly 1")
		}
	})

	t.Run("wrong-length", func(t *testing.T) {
		batchID3 := i32(3007)
		insertBatchRow(t, db, batchID3, 20, nil)
		if _, err := db.Exec(`insert into stamp_floors (batch_id, epoch, floors) values (?, 1, zeroblob(10))`,
			batchID3[:]); err == nil {
			t.Fatal("a floors blob of the wrong length must be aborted")
		}
	})

	if after := floorRows(t, db, batchID); after != before {
		t.Fatalf("rejected writes changed stamp_floors:\n--- before ---\n%s--- after ---\n%s", before, after)
	}
}

// (g) a floor above the bucket's capacity is accepted but makes the bucket
// full: Reserve returns ErrBucketFull, never a panic.
func TestFloorsAboveCapacityBucketFull(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(3008)
	insertBatchRow(t, db, batchID, 17, nil) // upper bound per bucket = 2
	insertFloor(t, db, batchID, 1, floorsBlob(t, map[uint32]uint32{0: 5}))

	svc := NewService(db, Options{})
	_, err := svc.Reserve(context.Background(), batchID, []Item{cac(addr(0, 1))})
	if !errors.Is(err, ErrBucketFull) {
		t.Fatalf("got %v, want ErrBucketFull", err)
	}
	if n := countRows(t, db, batchID); n != 0 {
		t.Fatalf("bucket-full floor wrote %d rows", n)
	}
}

// floorRows renders every stamp_floors row as stable text.
func floorRows(t *testing.T, db *sql.DB, batchID [32]byte) string {
	t.Helper()
	rows, err := db.Query(`select epoch, floors from stamp_floors where batch_id = ? order by epoch`, batchID[:])
	if err != nil {
		t.Fatalf("dump stamp_floors: %v", err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var epoch int
		var floors []byte
		if err := rows.Scan(&epoch, &floors); err != nil {
			t.Fatalf("scan stamp_floors: %v", err)
		}
		b.WriteString(fmt.Sprintf("%d/%x\n", epoch, floors))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return b.String()
}
