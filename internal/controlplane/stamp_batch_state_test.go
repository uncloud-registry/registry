package controlplane

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
)

func batchBytes(fill byte) [32]byte {
	var b [32]byte
	for i := range b {
		b[i] = fill
	}
	return b
}

// TestListStampBatchIDsDeterministic proves ids come back in ascending byte
// order regardless of insertion order, so the snapshot loop's worklist is
// deterministic.
func TestListStampBatchIDsDeterministic(t *testing.T) {
	ctx := context.Background()
	w := newStampWorld(t)
	high := batchBytes(0xF0)
	low := batchBytes(0x01)
	mid := batchBytes(0x80)
	for _, id := range [][32]byte{high, low, mid} {
		insertStampBatch(t, w.store.DB, id, w.registry.ID, 20, nil)
	}

	got, err := w.store.ListStampBatchIDs(ctx)
	if err != nil {
		t.Fatalf("ListStampBatchIDs: %v", err)
	}
	want := [][32]byte{low, mid, high}
	if len(got) != len(want) {
		t.Fatalf("got %d ids, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("id[%d] = %x, want %x", i, got[i], want[i])
		}
	}
}

// TestListStampBatchStatesReportsLocalState pins the count/seq/ref projection.
func TestListStampBatchStatesReportsLocalState(t *testing.T) {
	ctx := context.Background()
	w := newStampWorld(t)
	empty := batchBytes(0x11)
	populated := batchBytes(0x22)
	insertStampBatch(t, w.store.DB, empty, w.registry.ID, 20, nil)
	insertStampBatch(t, w.store.DB, populated, w.registry.ID, 20, nil)

	for seq := 1; seq <= 3; seq++ {
		idAddr := batchBytes(byte(seq))
		itemAddr := batchBytes(byte(0x40 + seq))
		if _, err := w.store.DB.Exec(
			`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx) values (?, ?, ?, ?, ?, ?)`,
			populated[:], seq, idAddr[:], itemAddr[:], 1, seq-1); err != nil {
			t.Fatalf("insert item: %v", err)
		}
	}
	var ref [32]byte
	ref[0] = 0x99
	if _, err := w.store.DB.Exec(
		`update stamp_batches set snapshot_seq = ?, snapshot_ref = ? where batch_id = ?`,
		3, ref[:], populated[:]); err != nil {
		t.Fatalf("set snapshot state: %v", err)
	}

	states, err := w.store.ListStampBatchStates(ctx)
	if err != nil {
		t.Fatalf("ListStampBatchStates: %v", err)
	}
	if len(states) != 2 {
		t.Fatalf("got %d states, want 2", len(states))
	}
	if states[0].ID != empty || states[1].ID != populated {
		t.Fatalf("states not in ascending id order: %x, %x", states[0].ID, states[1].ID)
	}
	if !states[0].Pristine() || states[0].ItemCount != 0 || states[0].SnapshotSeq != 0 || states[0].HasSnapshotRef {
		t.Fatalf("empty state = %+v, want pristine", states[0])
	}
	if states[1].Pristine() {
		t.Fatal("populated batch must not be pristine")
	}
	if states[1].ItemCount != 3 || states[1].SnapshotSeq != 3 || !states[1].HasSnapshotRef || states[1].FloorCount != 0 {
		t.Fatalf("populated state = %+v", states[1])
	}
}

// TestListStampBatchStatesCountsFloors proves the floor row count is reported.
func TestListStampBatchStatesCountsFloors(t *testing.T) {
	ctx := context.Background()
	w := newStampWorld(t)
	id := batchBytes(0x33)
	insertStampBatch(t, w.store.DB, id, w.registry.ID, 20, nil)
	floors := make([]byte, 4*65536)
	if _, err := w.store.DB.Exec(`insert into stamp_floors (batch_id, epoch, floors) values (?, 1, ?)`, id[:], floors); err != nil {
		t.Fatalf("insert floor: %v", err)
	}

	states, err := w.store.ListStampBatchStates(ctx)
	if err != nil {
		t.Fatalf("ListStampBatchStates: %v", err)
	}
	if len(states) != 1 || states[0].FloorCount != 1 {
		t.Fatalf("states = %+v, want one state with one floor", states)
	}
}

// TestListStampBatchStatesCancellation proves a cancelled context surfaces as
// context.Canceled through errors.Is.
func TestListStampBatchStatesCancellation(t *testing.T) {
	w := newStampWorld(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := w.store.ListStampBatchStates(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("ListStampBatchStates err = %v, want context.Canceled", err)
	}
	if _, err := w.store.ListStampBatchIDs(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("ListStampBatchIDs err = %v, want context.Canceled", err)
	}
}

// TestListStampBatchErrorsAreDataFree proves a failed list does not leak SQL,
// table names, or batch ids.
func TestListStampBatchErrorsAreDataFree(t *testing.T) {
	ctx := context.Background()
	w := newStampWorld(t)
	if _, err := w.store.DB.Exec(`drop table stamp_items`); err != nil {
		t.Fatalf("drop stamp_items: %v", err)
	}
	_, err := w.store.ListStampBatchStates(ctx)
	if err == nil {
		t.Fatal("expected a list failure")
	}
	for _, leak := range []string{"stamp_items", "select", "no such table", "sql"} {
		if strings.Contains(strings.ToLower(err.Error()), leak) {
			t.Fatalf("error leaks %q: %v", leak, err)
		}
	}
}

// TestListStampBatchIDsRejectsShortID proves a stored id that is not exactly 32
// bytes fails the whole list closed rather than being returned.
func TestListStampBatchIDsRejectsShortID(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("sqlite", "file:state_short_id?mode=memory&cache=shared")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`create table stamp_batches (batch_id blob, snapshot_seq integer not null default 0, snapshot_ref blob)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`create table stamp_items (batch_id blob)`); err != nil {
		t.Fatalf("create stamp_items: %v", err)
	}
	if _, err := db.Exec(`create table stamp_floors (batch_id blob)`); err != nil {
		t.Fatalf("create stamp_floors: %v", err)
	}
	if _, err := db.Exec(`insert into stamp_batches (batch_id) values (?)`, []byte{0x01, 0x02}); err != nil {
		t.Fatalf("insert short id: %v", err)
	}
	store := &Store{DB: db}
	if _, err := store.ListStampBatchIDs(ctx); !errors.Is(err, errStampBatchIDLen) {
		t.Fatalf("ListStampBatchIDs err = %v, want errStampBatchIDLen", err)
	}
	if _, err := store.ListStampBatchStates(ctx); !errors.Is(err, errStampBatchIDLen) {
		t.Fatalf("ListStampBatchStates err = %v, want errStampBatchIDLen", err)
	}
}
