package stamper

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

// newIssuerTestDBAt opens a FILE-backed database (never shared-cache memory) in
// t.TempDir() with the stampers pragmas, installs a registries stub and the real
// SchemaSQL, and returns the db and its DSN so a test can open a second
// connection to the same file.
func newIssuerTestDBAt(t *testing.T) (*sql.DB, string) {
	t.Helper()
	return openIssuerTestDB(t, 5000)
}

func openIssuerTestDB(t *testing.T, busyTimeoutMS int) (*sql.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "stamper.db")
	dsn := fmt.Sprintf("file:%s?_pragma=foreign_keys(1)&_pragma=busy_timeout(%d)", path, busyTimeoutMS)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(32)
	if _, err := db.Exec(`create table registries (id integer primary key autoincrement)`); err != nil {
		t.Fatalf("create registries stub: %v", err)
	}
	if _, err := db.Exec(SchemaSQL); err != nil {
		t.Fatalf("install stamper schema: %v", err)
	}
	if _, err := db.Exec(strings.Join(FloorSchemaStatements, ";\n") + ";"); err != nil {
		t.Fatalf("install stamper floor schema: %v", err)
	}
	if _, err := db.Exec(strings.Join(ClockSchemaStatements, ";\n") + ";"); err != nil {
		t.Fatalf("install stamper clock schema: %v", err)
	}
	if _, err := db.Exec(`insert into registries (id) values (1)`); err != nil {
		t.Fatalf("seed registry: %v", err)
	}
	return db, dsn
}

func newIssuerTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, _ := newIssuerTestDBAt(t)
	return db
}

func openRawDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("open second sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(2)
	return db
}

// insertBatchRow installs one stamp_batches row. expires may be nil (NULL).
func insertBatchRow(t *testing.T, db *sql.DB, batchID [32]byte, depth uint8, expires *time.Time) {
	t.Helper()
	var exp any
	if expires != nil {
		exp = expires.UTC().Format(time.RFC3339)
	}
	if _, err := db.Exec(`insert into stamp_batches
		(batch_id, registry_id, depth, bucket_depth, immutable, expires_at, created_at)
		values (?, 1, ?, 16, 1, ?, '2026-01-01T00:00:00Z')`, batchID[:], depth, exp); err != nil {
		t.Fatalf("insert batch: %v", err)
	}
}

func insertItemRow(t *testing.T, db *sql.DB, batchID [32]byte, seq int, id, addr [32]byte, bucket, idx int) {
	t.Helper()
	if _, err := db.Exec(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx)
		values (?, ?, ?, ?, ?, ?)`, batchID[:], seq, id[:], addr[:], bucket, idx); err != nil {
		t.Fatalf("insert item seq=%d bucket=%d idx=%d: %v", seq, bucket, idx, err)
	}
}

func countRows(t *testing.T, db *sql.DB, batchID [32]byte) int {
	t.Helper()
	var n int
	if err := db.QueryRow(`select count(*) from stamp_items where batch_id = ?`, batchID[:]).Scan(&n); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	return n
}

// i32 builds a distinct 32-byte value from a small integer (tail bytes).
func i32(v int) [32]byte {
	var a [32]byte
	binary.BigEndian.PutUint64(a[24:], uint64(v))
	return a
}

// addr builds an address whose top 16 bits are bucket (so toBucket(16, addr) ==
// bucket); tag differentiates addresses in the same bucket.
func addr(bucket uint16, tag uint16) [32]byte {
	var a [32]byte
	binary.BigEndian.PutUint16(a[0:], bucket)
	binary.BigEndian.PutUint16(a[2:], tag)
	return a
}

func cac(addr [32]byte) Item { return Item{Addr: addr, ID: addr} }

func hasState(s *Service, batchID [32]byte) bool {
	s.mu.Lock()
	st := s.states[batchID]
	loaded := false
	if st != nil {
		st.mu.Lock()
		loaded = st.loaded
		st.mu.Unlock()
	}
	s.mu.Unlock()
	return loaded
}

// (a) toBucket must equal Bee's index math, pinned to explicit vectors.
func TestToBucketVectors(t *testing.T) {
	cases := []struct {
		name   string
		addr   [32]byte
		depth  uint8
		expect uint32
	}{
		{"1234", [32]byte{0x12, 0x34, 0x56, 0x78}, 16, 0x1234},
		{"zero", [32]byte{0x00, 0x00, 0x00, 0x00}, 16, 0},
		{"full", [32]byte{0xff, 0xff, 0xff, 0xff}, 16, 65535},
	}
	for _, tc := range cases {
		if got := toBucket(tc.depth, tc.addr); got != tc.expect {
			t.Fatalf("%s: toBucket(%d, %x) = %d, want %d", tc.name, tc.depth, tc.addr[:4], got, tc.expect)
		}
	}
	// An explicit independent computation of Bee's formula.
	var a [32]byte
	copy(a[:], []byte{0xab, 0xcd, 0xef, 0x01})
	want := binary.BigEndian.Uint32(a[:4]) >> (32 - 16)
	if got := toBucket(16, a); got != want {
		t.Fatalf("toBucket cross-check = %d, want %d", got, want)
	}
}

// (b) same-bucket addresses get dense, gapless indexes.
func TestReserveSequentialSameBucket(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(1)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{})

	items := []Item{
		{Addr: addr(0x1234, 1), ID: i32(11)},
		{Addr: addr(0x1234, 2), ID: i32(12)},
		{Addr: addr(0x1234, 3), ID: i32(13)},
	}
	res, err := svc.Reserve(context.Background(), batchID, items)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if len(res) != 3 {
		t.Fatalf("got %d reservations, want 3", len(res))
	}
	for i, r := range res {
		if r.Bucket != 0x1234 {
			t.Fatalf("item %d bucket = %d, want 0x1234", i, r.Bucket)
		}
		if r.Index != uint32(i) {
			t.Fatalf("item %d index = %d, want %d", i, r.Index, i)
		}
		if r.Seq != int64(i+1) {
			t.Fatalf("item %d seq = %d, want %d", i, r.Seq, i+1)
		}
		if r.Reused {
			t.Fatalf("item %d unexpectedly reused", i)
		}
	}
}

// (c) 64 goroutines x 100 distinct addresses on a depth-20 batch while another
// goroutine writes to the registries stub: no duplicate (bucket,idx) and the
// set equals what the DB holds, with each bucket's indexes exactly 0..count-1.
func TestReserveConcurrentDistinctIndexes(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(100)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{})

	const (
		goroutines = 64
		perG       = 100
		chunk      = 10
	)
	type slotKey struct{ bucket, idx uint32 }

	var counter int64
	var wg sync.WaitGroup
	results := make(chan []Reservation, goroutines)
	errCh := make(chan error, goroutines+1)
	done := make(chan struct{})

	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			if _, err := db.Exec(`insert into registries (id) values (NULL)`); err != nil {
				if !isBusyOrLocked(err) {
					errCh <- fmt.Errorf("unrelated writer: %w", err)
					return
				}
			}
			// Unpaced this writer starves the stampers (observed: the test
			// times out at 60s without -race), so yield the file write lock.
			time.Sleep(time.Millisecond)
		}
	}()

	genAddr := func(rng *rand.Rand) [32]byte {
		var a [32]byte
		if _, err := rng.Read(a[:24]); err != nil {
			t.Errorf("rand read: %v", err)
		}
		n := atomic.AddInt64(&counter, 1)
		binary.BigEndian.PutUint64(a[24:], uint64(n))
		return a
	}

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			items := make([]Item, 0, perG)
			for i := 0; i < perG; i++ {
				a := genAddr(rng)
				items = append(items, cac(a))
			}
			out := make([]Reservation, 0, perG)
			for i := 0; i < perG; i += chunk {
				res, err := svc.Reserve(context.Background(), batchID, items[i:i+chunk])
				if err != nil {
					errCh <- fmt.Errorf("goroutine %d chunk %d: %w", seed, i, err)
					return
				}
				out = append(out, res...)
			}
			results <- out
		}(int64(g + 1))
	}

	wg.Wait()
	close(done)
	writerWG.Wait()
	close(results)
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent run: %v", err)
	}

	seen := map[slotKey]int{}
	var total int
	for out := range results {
		for _, r := range out {
			if r.Reused {
				t.Fatalf("unexpected reuse for %x", r.ID)
			}
			seen[slotKey{r.Bucket, r.Index}]++
			total++
		}
	}
	if total != goroutines*perG {
		t.Fatalf("reserved %d items, want %d", total, goroutines*perG)
	}
	for k, n := range seen {
		if n != 1 {
			t.Fatalf("(bucket,idx)=(%d,%d) handed out %d times", k.bucket, k.idx, n)
		}
	}

	// The DB must hold exactly the same set, and each bucket's indexes must be
	// exactly 0..count-1.
	rows, err := db.Query(`select bucket, idx from stamp_items where batch_id = ?`, batchID[:])
	if err != nil {
		t.Fatalf("query db slots: %v", err)
	}
	defer rows.Close()
	dbSeen := map[slotKey]int{}
	perBucket := map[uint32][]uint32{}
	for rows.Next() {
		var bucket, idx int64
		if err := rows.Scan(&bucket, &idx); err != nil {
			t.Fatal(err)
		}
		dbSeen[slotKey{uint32(bucket), uint32(idx)}]++
		perBucket[uint32(bucket)] = append(perBucket[uint32(bucket)], uint32(idx))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(dbSeen) != len(seen) {
		t.Fatalf("DB holds %d distinct slots, reservations had %d", len(dbSeen), len(seen))
	}
	for k := range seen {
		if dbSeen[k] != 1 {
			t.Fatalf("reserved slot (%d,%d) not present exactly once in DB", k.bucket, k.idx)
		}
	}
	for bucket, idxs := range perBucket {
		got := append([]uint32(nil), idxs...)
		for i := 0; i < len(got); i++ {
			for j := i + 1; j < len(got); j++ {
				if got[j] < got[i] {
					got[i], got[j] = got[j], got[i]
				}
			}
		}
		for want, v := range got {
			if v != uint32(want) {
				t.Fatalf("bucket %d indexes not dense 0..n-1: %v", bucket, idxs)
			}
		}
	}
}

// (d) reuse within and across calls, the SOC pair, and ErrIDConflict.
func TestReserveReuseAndIDConflict(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(2)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{})
	ctx := context.Background()

	first, err := svc.Reserve(ctx, batchID, []Item{{Addr: addr(0, 1), ID: i32(1001)}})
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	if first[0].Reused || first[0].Index != 0 || first[0].Bucket != 0 {
		t.Fatalf("first: %+v", first[0])
	}

	again, err := svc.Reserve(ctx, batchID, []Item{{Addr: addr(0, 1), ID: i32(1001)}})
	if err != nil {
		t.Fatalf("reuse reserve: %v", err)
	}
	if !again[0].Reused || again[0].Index != 0 || again[0].Bucket != 0 {
		t.Fatalf("reuse: %+v", again[0])
	}
	if n := countRows(t, db, batchID); n != 1 {
		t.Fatalf("reuse added a row: count=%d", n)
	}

	// Duplicate within one call: second occurrence is reused, no second row.
	dup, err := svc.Reserve(ctx, batchID, []Item{
		{Addr: addr(0, 2), ID: i32(1002)},
		{Addr: addr(0, 2), ID: i32(1002)},
	})
	if err != nil {
		t.Fatalf("dup reserve: %v", err)
	}
	if dup[0].Reused || dup[0].Index != 1 {
		t.Fatalf("dup[0]: %+v", dup[0])
	}
	if !dup[1].Reused || dup[1].Index != 1 || dup[1].Bucket != 0 {
		t.Fatalf("dup[1]: %+v", dup[1])
	}
	if n := countRows(t, db, batchID); n != 2 {
		t.Fatalf("dup added a row: count=%d", n)
	}

	// SOC pair: same Addr, different ID -> different indexes in same bucket.
	soc, err := svc.Reserve(ctx, batchID, []Item{
		{Addr: addr(0, 3), ID: i32(2001)},
		{Addr: addr(0, 3), ID: i32(2002)},
	})
	if err != nil {
		t.Fatalf("soc reserve: %v", err)
	}
	if soc[0].Bucket != 0 || soc[1].Bucket != 0 || soc[0].Index == soc[1].Index {
		t.Fatalf("soc pair not distinct in one bucket: %+v %+v", soc[0], soc[1])
	}

	// Established ID re-presented with an address in a different bucket.
	_, _ = svc.Reserve(ctx, batchID, []Item{{Addr: addr(5, 1), ID: i32(3001)}})
	_, err = svc.Reserve(ctx, batchID, []Item{{Addr: addr(6, 1), ID: i32(3001)}})
	if !errors.Is(err, ErrIDConflict) {
		t.Fatalf("expected ErrIDConflict across calls, got %v", err)
	}

	// Conflict within one call: same ID, two addrs in different buckets.
	_, err = svc.Reserve(ctx, batchID, []Item{
		{Addr: addr(7, 1), ID: i32(4001)},
		{Addr: addr(8, 1), ID: i32(4001)},
	})
	if !errors.Is(err, ErrIDConflict) {
		t.Fatalf("expected ErrIDConflict within a call, got %v", err)
	}
	// The first item of the conflicted call must not have been reserved.
	beforeRows := countRows(t, db, batchID)
	if _, err := svc.Reserve(ctx, batchID, []Item{{Addr: addr(7, 1), ID: i32(4001)}}); err != nil {
		t.Fatalf("reserve after conflict: %v", err)
	}
	if n := countRows(t, db, batchID); n != beforeRows+1 {
		t.Fatalf("conflict leaked a reservation: before=%d after=%d", beforeRows, n)
	}
}

// (e) a full bucket fails loudly and a mixed call reserves NOTHING.
func TestReserveBucketFullAllOrNothing(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(3)
	insertBatchRow(t, db, batchID, 17, nil) // 2 slots per bucket
	svc := NewService(db, Options{})
	ctx := context.Background()

	// First two IDs hash to bucket 0 (top 2 bytes 00 00), taking idx 0 and 1.
	res, err := svc.Reserve(ctx, batchID, []Item{
		{Addr: addr(0, 1), ID: i32(1)},
		{Addr: addr(0, 2), ID: i32(2)},
	})
	if err != nil {
		t.Fatalf("fill reserve: %v", err)
	}
	if res[0].Index != 0 || res[1].Index != 1 {
		t.Fatalf("unexpected fill indexes: %+v", res)
	}

	_, err = svc.Reserve(ctx, batchID, []Item{{Addr: addr(0, 3), ID: i32(3)}})
	if !errors.Is(err, ErrBucketFull) {
		t.Fatalf("expected ErrBucketFull, got %v", err)
	}
	if n := countRows(t, db, batchID); n != 2 {
		t.Fatalf("bucket-full call wrote a row: count=%d", n)
	}

	// Mixed call: a valid bucket-1 item plus a full bucket-0 item.
	_, err = svc.Reserve(ctx, batchID, []Item{
		{Addr: addr(1, 1), ID: i32(4)},
		{Addr: addr(0, 4), ID: i32(5)},
	})
	if !errors.Is(err, ErrBucketFull) {
		t.Fatalf("expected ErrBucketFull on mixed call, got %v", err)
	}
	if n := countRows(t, db, batchID); n != 2 {
		t.Fatalf("mixed call wrote a row: count=%d", n)
	}

	// The valid item later gets exactly the index it would have had.
	after, err := svc.Reserve(ctx, batchID, []Item{{Addr: addr(1, 1), ID: i32(4)}})
	if err != nil {
		t.Fatalf("reserve valid after failure: %v", err)
	}
	if after[0].Bucket != 1 || after[0].Index != 0 || after[0].Seq != 3 {
		t.Fatalf("valid item got %+v, want bucket 1 idx 0 seq 3", after[0])
	}
}

// (f) a forced commit failure leaves memory untouched and evicts cached state;
// the retry yields exactly the indexes the first attempt would have.
func TestReserveCommitFailureEvictsState(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(4)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{})

	var once sync.Once
	svc.commitHook = func(*sql.Conn) error {
		var err error
		once.Do(func() { err = errors.New("forced commit failure") })
		return err
	}

	items := []Item{
		{Addr: addr(0, 1), ID: i32(1)},
		{Addr: addr(0, 2), ID: i32(2)},
		{Addr: addr(1, 1), ID: i32(3)},
	}
	_, err := svc.Reserve(context.Background(), batchID, items)
	if err == nil {
		t.Fatal("expected the forced commit failure to surface")
	}
	if n := countRows(t, db, batchID); n != 0 {
		t.Fatalf("failed commit left %d rows", n)
	}
	if hasState(svc, batchID) {
		t.Fatal("cached state was not evicted after a commit failure")
	}

	// Disable the hook and retry: the same indexes, no skipped slot.
	svc.commitHook = nil
	res, err := svc.Reserve(context.Background(), batchID, items)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if res[0].Index != 0 || res[1].Index != 1 || res[2].Index != 0 {
		t.Fatalf("retry indexes %d,%d,%d want 0,1,0", res[0].Index, res[1].Index, res[2].Index)
	}
	if res[0].Seq != 1 || res[1].Seq != 2 || res[2].Seq != 3 {
		t.Fatalf("retry seqs %d,%d,%d want 1,2,3", res[0].Seq, res[1].Seq, res[2].Seq)
	}
}

// (g) crash simulation: a fresh Service on the same DB continues exactly.
func TestReserveCrashSimulation(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(5)
	insertBatchRow(t, db, batchID, 20, nil)
	ctx := context.Background()

	svc1 := NewService(db, Options{})
	items1 := []Item{
		{Addr: addr(0, 1), ID: i32(1)},
		{Addr: addr(0, 2), ID: i32(2)},
	}
	res1, err := svc1.Reserve(ctx, batchID, items1)
	if err != nil {
		t.Fatalf("svc1: %v", err)
	}

	svc2 := NewService(db, Options{})
	res2, err := svc2.Reserve(ctx, batchID, items1)
	if err != nil {
		t.Fatalf("svc2 reuse: %v", err)
	}
	for i := range items1 {
		if !res2[i].Reused || res2[i].Bucket != res1[i].Bucket || res2[i].Index != res1[i].Index {
			t.Fatalf("after restart item %d: got %+v want reused %+v", i, res2[i], res1[i])
		}
	}
	if n := countRows(t, db, batchID); n != 2 {
		t.Fatalf("restart reuse wrote a row: count=%d", n)
	}

	// A new id continues after the highest index in its bucket.
	res3, err := svc2.Reserve(ctx, batchID, []Item{{Addr: addr(0, 3), ID: i32(3)}})
	if err != nil {
		t.Fatalf("svc2 new: %v", err)
	}
	if res3[0].Reused || res3[0].Index != 2 || res3[0].Seq != 3 {
		t.Fatalf("post-restart new item: %+v want idx 2 seq 3", res3[0])
	}
}

// (h) stale state: a row written behind the service's back is accounted for.
func TestReserveStaleStateBehindBack(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(6)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{})
	ctx := context.Background()

	if _, err := svc.Reserve(ctx, batchID, []Item{{Addr: addr(0, 1), ID: i32(1)}}); err != nil {
		t.Fatalf("prime: %v", err)
	}

	// Behind the service's back: seq 2, a fresh id in bucket 0, slot idx 1.
	insertItemRow(t, db, batchID, 2, i32(999), addr(0, 9), 0, 1)

	// The next reservation must see max(seq)=2 and count[0]=2.
	res, err := svc.Reserve(ctx, batchID, []Item{{Addr: addr(0, 2), ID: i32(2)}})
	if err != nil {
		t.Fatalf("reserve after stale write: %v", err)
	}
	if res[0].Index != 2 || res[0].Seq != 3 {
		t.Fatalf("stale state not accounted for: %+v want idx 2 seq 3", res[0])
	}
	if n := countRows(t, db, batchID); n != 3 {
		t.Fatalf("row count = %d, want 3", n)
	}
}

// (i) lazy load of a large pre-filled batch and reload after idle eviction.
func TestReserveLazyLoadAndEviction(t *testing.T) {
	db, _ := newIssuerTestDBAt(t)
	const prefill = 5000
	batchA := i32(7)
	insertBatchRow(t, db, batchA, 17, nil) // buckets 0..4999 hold idx 0
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.Prepare(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx) values (?, ?, ?, ?, ?, 0)`)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= prefill; i++ {
		a := addr(uint16(i-1), 0)
		id := i32(i)
		if _, err := stmt.Exec(batchA[:], i, id[:], a[:], i-1); err != nil {
			t.Fatalf("prefill %d: %v", i, err)
		}
	}
	_ = stmt.Close()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	clock := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	svc := NewService(db, Options{
		Now:       func() time.Time { return clock },
		IdleEvict: time.Minute,
		KeepWarm:  -1, // pin the pre-keep-warm idle behaviour this test checks
	})
	ctx := context.Background()

	// Lazy load derives byID and counts: the prefilled row for i=1 (stored with
	// addr(0,0)) is reused, presenting exactly that address.
	r, err := svc.Reserve(ctx, batchA, []Item{{Addr: addr(0, 0), ID: i32(1)}})
	if err != nil {
		t.Fatalf("reuse prefilled: %v", err)
	}
	if !r[0].Reused || r[0].Bucket != 0 || r[0].Index != 0 {
		t.Fatalf("prefilled reuse: %+v", r[0])
	}
	// A prefilled bucket has count 1, so the next slot is idx 1.
	r, err = svc.Reserve(ctx, batchA, []Item{{Addr: addr(0, 78), ID: i32(10001)}})
	if err != nil {
		t.Fatalf("new in prefilled bucket: %v", err)
	}
	if r[0].Index != 1 {
		t.Fatalf("prefilled bucket count wrong: idx=%d want 1", r[0].Index)
	}
	// An untouched bucket starts at 0.
	r, err = svc.Reserve(ctx, batchA, []Item{{Addr: addr(5000, 1), ID: i32(10002)}})
	if err != nil {
		t.Fatalf("new untouched bucket: %v", err)
	}
	if r[0].Bucket != 5000 || r[0].Index != 0 || r[0].Seq != prefill+2 {
		t.Fatalf("untouched bucket: %+v", r[0])
	}

	// Advance the clock and reserve on another batch: batchA is swept out.
	clock = clock.Add(2 * time.Minute)
	batchB := i32(8)
	insertBatchRow(t, db, batchB, 20, nil)
	if _, err := svc.Reserve(ctx, batchB, []Item{{Addr: addr(1, 1), ID: i32(1)}}); err != nil {
		t.Fatalf("batchB: %v", err)
	}
	if hasState(svc, batchA) {
		t.Fatal("idle batchA was not evicted")
	}

	// Reload gives the same answers.
	again, err := svc.Reserve(ctx, batchA, []Item{{Addr: addr(0, 0), ID: i32(1)}})
	if err != nil {
		t.Fatalf("reload reuse: %v", err)
	}
	if !again[0].Reused || again[0].Index != 0 {
		t.Fatalf("reload prefilled reuse: %+v", again[0])
	}
	next, err := svc.Reserve(ctx, batchA, []Item{{Addr: addr(5000, 2), ID: i32(10003)}})
	if err != nil {
		t.Fatalf("reload new: %v", err)
	}
	if next[0].Bucket != 5000 || next[0].Index != 1 || next[0].Seq != prefill+3 {
		t.Fatalf("reload continuation: %+v want bucket 5000 idx 1 seq %d", next[0], prefill+3)
	}
}

// (j) unknown/expired/unparsable batches, item-count limits, zero items and an
// already-cancelled context.
func TestReserveBatchErrorsAndLimits(t *testing.T) {
	db := newIssuerTestDB(t)
	ctx := context.Background()

	t.Run("unknown", func(t *testing.T) {
		svc := NewService(db, Options{})
		_, err := svc.Reserve(ctx, i32(50), []Item{cac(addr(1, 1))})
		if !errors.Is(err, ErrBatchUnknown) {
			t.Fatalf("got %v, want ErrBatchUnknown", err)
		}
	})

	t.Run("expired", func(t *testing.T) {
		batchID := i32(51)
		past := time.Now().Add(-time.Hour)
		insertBatchRow(t, db, batchID, 20, &past)
		svc := NewService(db, Options{})
		_, err := svc.Reserve(ctx, batchID, []Item{cac(addr(1, 1))})
		if !errors.Is(err, ErrBatchExpired) {
			t.Fatalf("got %v, want ErrBatchExpired", err)
		}
	})

	t.Run("future", func(t *testing.T) {
		batchID := i32(52)
		future := time.Now().Add(time.Hour)
		insertBatchRow(t, db, batchID, 20, &future)
		svc := NewService(db, Options{})
		if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(2, 1))}); err != nil {
			t.Fatalf("far-future expiry rejected: %v", err)
		}
	})

	t.Run("garbage-expiry", func(t *testing.T) {
		batchID := i32(53)
		if _, err := db.Exec(`insert into stamp_batches
			(batch_id, registry_id, depth, bucket_depth, immutable, expires_at, created_at)
			values (?, 1, 20, 16, 1, 'not-a-timestamp', '2026-01-01T00:00:00Z')`, batchID[:]); err != nil {
			t.Fatal(err)
		}
		svc := NewService(db, Options{})
		_, err := svc.Reserve(ctx, batchID, []Item{cac(addr(1, 1))})
		if err == nil {
			t.Fatal("unparsable expires_at must fail closed")
		}
		if errors.Is(err, ErrBatchExpired) || errors.Is(err, ErrBatchUnknown) {
			t.Fatalf("garbage expiry must be neither expired nor unknown: %v", err)
		}
		if n := countRows(t, db, batchID); n != 0 {
			t.Fatalf("garbage expiry wrote %d rows", n)
		}
	})

	t.Run("too-many-items", func(t *testing.T) {
		svc := NewService(db, Options{})
		items := make([]Item, MaxItemsPerRequest+1)
		if _, err := svc.Reserve(ctx, i32(54), items); !errors.Is(err, ErrTooManyItems) {
			t.Fatalf("got %v, want ErrTooManyItems", err)
		}
	})

	t.Run("zero-items", func(t *testing.T) {
		svc := NewService(db, Options{})
		res, err := svc.Reserve(ctx, i32(55), nil)
		if err != nil {
			t.Fatalf("zero items: %v", err)
		}
		if res == nil || len(res) != 0 {
			t.Fatalf("zero items: got %#v, want empty non-nil slice", res)
		}
	})

	t.Run("cancelled-ctx", func(t *testing.T) {
		batchID := i32(56)
		insertBatchRow(t, db, batchID, 20, nil)
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		svc := NewService(db, Options{})
		_, err := svc.Reserve(cctx, batchID, []Item{cac(addr(1, 1))})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want context.Canceled", err)
		}
		if n := countRows(t, db, batchID); n != 0 {
			t.Fatalf("cancelled ctx wrote %d rows", n)
		}
	})
}

// (k) busy retry: a brief external write lock delays but does not fail Reserve;
// a context deadline shorter than the hold returns a ctx error and writes nothing.
func TestReserveBusyRetry(t *testing.T) {
	db, dsn := newIssuerTestDBAt(t)
	batchID := i32(60)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{})

	t.Run("waits-and-succeeds", func(t *testing.T) {
		holderDB := openRawDB(t, dsn)
		conn, err := holderDB.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.ExecContext(context.Background(), `begin immediate`); err != nil {
			t.Fatal(err)
		}
		time.AfterFunc(100*time.Millisecond, func() {
			_, _ = conn.ExecContext(context.Background(), `rollback`)
			_ = conn.Close()
		})
		res, err := svc.Reserve(context.Background(), batchID, []Item{cac(addr(3, 1))})
		if err != nil {
			t.Fatalf("Reserve should wait out the lock: %v", err)
		}
		if res[0].Bucket != 3 {
			t.Fatalf("unexpected reservation: %+v", res[0])
		}
	})

	// Deterministic contract: BEGIN IMMEDIATE blocks in the driver's busy
	// handler until the external lock is released and returns SUCCESS even
	// though the 50ms deadline already passed. The ctx check after BEGIN must
	// still make Reserve return DeadlineExceeded and write nothing on EVERY
	// run, not just when the driver happens to interrupt the wait.
	t.Run("deadline-shorter-than-hold", func(t *testing.T) {
		holderDB := openRawDB(t, dsn)
		conn, err := holderDB.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.ExecContext(context.Background(), `begin immediate`); err != nil {
			t.Fatal(err)
		}
		cctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		// Release the lock only after the deadline has passed, so the order
		// does not depend on timer scheduling.
		go func() {
			<-cctx.Done()
			time.Sleep(50 * time.Millisecond)
			_, _ = conn.ExecContext(context.Background(), `rollback`)
			_ = conn.Close()
		}()
		start := time.Now()
		type result struct{ err error }
		resCh := make(chan result, 1)
		go func() {
			_, err := svc.Reserve(cctx, batchID, []Item{cac(addr(4, 1))})
			resCh <- result{err}
		}()
		select {
		case r := <-resCh:
			err = r.err
		case <-time.After(20 * time.Second):
			t.Fatal("Reserve did not return within 20s (hang regression)")
		}
		elapsed := time.Since(start)
		// Errorf, not Fatalf, so a wrong result still reports the durable-write
		// violation below: on the old code a successful BEGIN after the deadline
		// both returned nil and persisted the row.
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got %v, want context.DeadlineExceeded", err)
		}
		// The busy wait may run until the external lock is released; the
		// important property is that the call returns a ctx error and writes
		// nothing, not that it preempts the SQLite busy handler.
		if elapsed > 2*time.Second {
			t.Errorf("Reserve did not honour the deadline: took %v", elapsed)
		}
		var n int
		if err := db.QueryRow(`select count(*) from stamp_items where batch_id = ? and bucket = 4`, batchID[:]).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Errorf("deadline case wrote %d rows", n)
		}
	})
}

// ctx-boundary (b): cancelling (not merely expiring) the context while BEGIN
// IMMEDIATE is blocked on an external lock must make the call return
// context.Canceled once the lock is released, and write nothing. The
// cancellation lands during the driver's busy wait, so it is the post-BEGIN
// ctx check that observes it.
func TestReserveCancelWhileBeginBlocked(t *testing.T) {
	db, dsn := newIssuerTestDBAt(t)
	batchID := i32(61)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{})

	holderDB := openRawDB(t, dsn)
	defer holderDB.Close()
	conn, err := holderDB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(context.Background(), `begin immediate`); err != nil {
		t.Fatal(err)
	}

	cctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := svc.Reserve(cctx, batchID, []Item{cac(addr(5, 1))})
		done <- err
	}()

	// The lock is held, so Reserve must pin a conn and block in BEGIN.
	select {
	case err := <-done:
		t.Fatalf("Reserve returned before the lock was released: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	cancel()
	time.Sleep(50 * time.Millisecond) // let cancellation land in the busy wait
	_, _ = conn.ExecContext(context.Background(), `rollback`)

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Reserve did not return after the lock was released")
	}
	if n := countRows(t, db, batchID); n != 0 {
		t.Fatalf("cancelled-while-BEGIN-blocked wrote %d rows", n)
	}
}

// ctx-boundary (c): the ctx expires DURING the transaction body. The body
// itself runs uncancellable, so it completes; the pre-COMMIT ctx check then
// returns the ctx error and the deferred cleanup rolls back. Nothing durable,
// the cache is reset, and the next Reserve gives the clean-run indexes.
func TestReserveCtxCancelledDuringFn(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(62)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{})

	cctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc.reserveHook = func() { cancel() } // fires after BEGIN, inside the body

	items := []Item{
		{Addr: addr(0, 1), ID: i32(1)},
		{Addr: addr(0, 2), ID: i32(2)},
		{Addr: addr(1, 1), ID: i32(3)},
	}
	_, err := svc.Reserve(cctx, batchID, items)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	if n := countRows(t, db, batchID); n != 0 {
		t.Fatalf("cancelled-during-fn wrote %d rows", n)
	}
	if hasState(svc, batchID) {
		t.Fatal("cancelled-during-fn did not reset cached state")
	}
	svc.reserveHook = nil

	res, err := svc.Reserve(context.Background(), batchID, items)
	if err != nil {
		t.Fatalf("clean rerun: %v", err)
	}
	if res[0].Index != 0 || res[1].Index != 1 || res[2].Index != 0 {
		t.Fatalf("clean rerun indexes %d,%d,%d want 0,1,0", res[0].Index, res[1].Index, res[2].Index)
	}
	if res[0].Seq != 1 || res[1].Seq != 2 || res[2].Seq != 3 {
		t.Fatalf("clean rerun seqs %d,%d,%d want 1,2,3", res[0].Seq, res[1].Seq, res[2].Seq)
	}
}

// ctx-boundary (d): once the body has started it is unaffected by cancellation.
// The hook cancels the ctx at the START of the body; the queries after the
// cancel still work, as commitHook proves by reading the rows the body inserted
// on the same pinned connection before the pre-COMMIT ctx check rolls them
// back. Nothing is durable afterwards.
func TestReserveBodyUncancellableAfterStart(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(63)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{})

	cctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc.reserveHook = func() { cancel() }

	items := []Item{
		{Addr: addr(0, 1), ID: i32(11)},
		{Addr: addr(0, 2), ID: i32(12)},
	}
	var rowsInTx int
	var afterCancelErr error
	svc.commitHook = func(c *sql.Conn) error {
		afterCancelErr = c.QueryRowContext(context.Background(),
			`select count(*) from stamp_items where batch_id = ?`, batchID[:]).Scan(&rowsInTx)
		return nil
	}

	_, err := svc.Reserve(cctx, batchID, items)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled at the pre-COMMIT check", err)
	}
	if afterCancelErr != nil {
		t.Fatalf("query after cancel in the same transaction: %v", afterCancelErr)
	}
	if rowsInTx != len(items) {
		t.Fatalf("body wrote %d rows after the cancel, want %d (body was interrupted)", rowsInTx, len(items))
	}
	if n := countRows(t, db, batchID); n != 0 {
		t.Fatalf("cancelled call durably wrote %d rows", n)
	}
	if hasState(svc, batchID) {
		t.Fatal("cancelled call did not reset cached state")
	}
}

// runWithin runs fn in a goroutine and fails the test if it does not return
// within d; it guards tests that would otherwise hang for ever on a stuck lock.
func runWithin(t *testing.T, d time.Duration, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("operation did not return within %v", d)
	}
}

// FIX1: reuse is keyed on the exact address, not merely the bucket. A reused ID
// presented with a different address (even one that hashes to the SAME bucket)
// is a conflict, so two chunk addresses can never share one index.
func TestReserveExactAddrReuse(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(200)
	insertBatchRow(t, db, batchID, 20, nil)
	ctx := context.Background()
	svc := NewService(db, Options{})

	// (c) the identical Addr still reuses across calls.
	first, err := svc.Reserve(ctx, batchID, []Item{{Addr: addr(0, 1), ID: i32(9001)}})
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	if first[0].Reused || first[0].Bucket != 0 || first[0].Index != 0 {
		t.Fatalf("first: %+v", first[0])
	}
	again, err := svc.Reserve(ctx, batchID, []Item{{Addr: addr(0, 1), ID: i32(9001)}})
	if err != nil {
		t.Fatalf("identical-addr reuse: %v", err)
	}
	if !again[0].Reused || again[0].Bucket != 0 || again[0].Index != 0 {
		t.Fatalf("identical-addr reuse: %+v", again[0])
	}
	if n := countRows(t, db, batchID); n != 1 {
		t.Fatalf("identical-addr reuse wrote a row: count=%d", n)
	}

	// (a) same ID, different Addr, SAME bucket (both 00 00...): conflict, and the
	// call reserves nothing while the first reservation stays intact.
	_, err = svc.Reserve(ctx, batchID, []Item{{Addr: addr(0, 2), ID: i32(9001)}})
	if !errors.Is(err, ErrIDConflict) {
		t.Fatalf("same-bucket different-addr reuse: got %v, want ErrIDConflict", err)
	}
	if n := countRows(t, db, batchID); n != 1 {
		t.Fatalf("conflicted reuse wrote a row: count=%d", n)
	}
	kept, err := svc.Reserve(ctx, batchID, []Item{{Addr: addr(0, 1), ID: i32(9001)}})
	if err != nil || !kept[0].Reused || kept[0].Bucket != 0 || kept[0].Index != 0 {
		t.Fatalf("original reservation damaged: %+v err=%v", kept, err)
	}

	// (b) the same conflict within ONE call must reserve nothing.
	_, err = svc.Reserve(ctx, batchID, []Item{
		{Addr: addr(0, 3), ID: i32(9002)},
		{Addr: addr(0, 4), ID: i32(9002)},
	})
	if !errors.Is(err, ErrIDConflict) {
		t.Fatalf("within-call same-bucket conflict: got %v, want ErrIDConflict", err)
	}
	if n := countRows(t, db, batchID); n != 1 {
		t.Fatalf("within-call conflict wrote a row: count=%d", n)
	}

	// (d) after a reload the stored address (read back from the addr column)
	// still triggers the conflict.
	batchID2 := i32(201)
	insertBatchRow(t, db, batchID2, 20, nil)
	svc2 := NewService(db, Options{})
	if _, err := svc2.Reserve(ctx, batchID2, []Item{{Addr: addr(0, 5), ID: i32(9003)}}); err != nil {
		t.Fatalf("svc2 first reserve: %v", err)
	}
	svc3 := NewService(db, Options{}) // fresh cache: the addr must come from the DB
	_, err = svc3.Reserve(ctx, batchID2, []Item{{Addr: addr(0, 6), ID: i32(9003)}})
	if !errors.Is(err, ErrIDConflict) {
		t.Fatalf("reload same-bucket conflict: got %v, want ErrIDConflict", err)
	}
}

// FIX2: expiry is evaluated with a clock sampled inside the transaction attempt,
// not one taken before the idle sweep and the batch-mutex wait. Synchronisation
// is explicit rather than a sleep: the test advances the clock only after the
// goroutine under test has made its FIRST clock sample. On the OLD code (a
// single sample at the top of Reserve, before the mutex wait) that first sample
// is the pre-advance time, so the reserve wrongly SUCCEEDS; on the fixed code
// the in-attempt sample sees the advanced time and the call returns
// ErrBatchExpired.
func TestReserveExpirySampledInAttempt(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(202)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	expires := base.Add(time.Minute)
	insertBatchRow(t, db, batchID, 20, &expires)

	var mu sync.Mutex
	clk := base
	firstSample := make(chan struct{})
	var once sync.Once
	svc := NewService(db, Options{Now: func() time.Time {
		once.Do(func() { close(firstSample) })
		mu.Lock()
		defer mu.Unlock()
		return clk
	}})

	// Hold the batch mutex so Reserve blocks after its first (outer) clock
	// sample; release it only once that sample is known to have happened.
	st := svc.acquire(batchID, base)
	done := make(chan error, 1)
	go func() {
		_, err := svc.Reserve(context.Background(), batchID, []Item{cac(addr(0, 1))})
		done <- err
	}()

	select {
	case <-firstSample:
	case <-time.After(5 * time.Second):
		st.mu.Unlock()
		t.Fatal("Reserve never sampled the clock")
	}
	mu.Lock()
	clk = base.Add(2 * time.Minute) // now past expires_at
	mu.Unlock()
	st.mu.Unlock()

	select {
	case err := <-done:
		if !errors.Is(err, ErrBatchExpired) {
			t.Fatalf("expiry sampled before the mutex wait: got %v, want ErrBatchExpired", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Reserve did not return after the batch mutex was released")
	}

	// The same call with a clock still before expiry succeeds.
	batchID2 := i32(203)
	insertBatchRow(t, db, batchID2, 20, &expires)
	svc2 := NewService(db, Options{Now: func() time.Time { return base }})
	if _, err := svc2.Reserve(context.Background(), batchID2, []Item{cac(addr(0, 1))}); err != nil {
		t.Fatalf("unexpired batch rejected: %v", err)
	}
}

// FIX3 (panics): a panic anywhere in the attempt (test hook, reserve closure,
// after-commit hook or the post-commit fold) must roll the transaction back /
// release the connection before the ORIGINAL value propagates, leaving no stuck
// write lock and no leaked pool connection. A panic AFTER COMMIT must still
// leave its rows durable.
func TestReservePanicCleanup(t *testing.T) {
	db, dsn := newIssuerTestDBAt(t)
	ctx := context.Background()
	svc := NewService(db, Options{})

	checkPanic := func(name string, want any, arm func()) {
		t.Helper()
		got := make(chan any, 1)
		go func() {
			var r any
			func() {
				defer func() { r = recover() }()
				arm()
			}()
			got <- r
		}()
		select {
		case r := <-got:
			if r != want {
				t.Fatalf("%s: recovered %v (%T), want the original value %v", name, r, r, want)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("%s: Reserve hung after panic", name)
		}
	}

	// (1) panic before COMMIT: nothing durable, cache reset.
	batchHook := i32(204)
	insertBatchRow(t, db, batchHook, 20, nil)
	sentinelHook := errors.New("boom-hook")
	svc.commitHook = func(*sql.Conn) error { panic(sentinelHook) }
	checkPanic("commit-hook", sentinelHook, func() { _, _ = svc.Reserve(ctx, batchHook, []Item{cac(addr(0, 1))}) })
	svc.commitHook = nil
	if n := countRows(t, db, batchHook); n != 0 {
		t.Fatalf("commit-hook panic left %d rows durable", n)
	}
	if hasState(svc, batchHook) {
		t.Fatal("commit-hook panic did not reset cached state")
	}

	// (2) panic in the reserve closure: nothing durable, cache reset.
	batchFn := i32(205)
	insertBatchRow(t, db, batchFn, 20, nil)
	svc.reserveHook = func() { panic("boom-fn") }
	checkPanic("reserve-closure", "boom-fn", func() { _, _ = svc.Reserve(ctx, batchFn, []Item{cac(addr(0, 1))}) })
	svc.reserveHook = nil
	if n := countRows(t, db, batchFn); n != 0 {
		t.Fatalf("reserve-closure panic left %d rows durable", n)
	}
	if hasState(svc, batchFn) {
		t.Fatal("reserve-closure panic did not reset cached state")
	}

	// (3) panic in the after-COMMIT hook: the commit is already durable, but the
	// panic must still reset the cache and release the connection.
	batchAfter := i32(206)
	insertBatchRow(t, db, batchAfter, 20, nil)
	sentinelAfter := errors.New("boom-after-commit")
	svc.afterCommitHook = func(*sql.Conn) error { panic(sentinelAfter) }
	checkPanic("after-commit", sentinelAfter, func() { _, _ = svc.Reserve(ctx, batchAfter, []Item{cac(addr(0, 1))}) })
	svc.afterCommitHook = nil
	if n := countRows(t, db, batchAfter); n != 1 {
		t.Fatalf("after-commit panic made %d rows durable, want 1", n)
	}
	if hasState(svc, batchAfter) {
		t.Fatal("after-commit panic did not reset cached state")
	}
	reAfter, err := svc.Reserve(ctx, batchAfter, []Item{cac(addr(0, 1))})
	if err != nil {
		t.Fatalf("reserve after after-commit panic: %v", err)
	}
	if !reAfter[0].Reused || reAfter[0].Bucket != 0 || reAfter[0].Index != 0 {
		t.Fatalf("after-commit reuse: %+v", reAfter[0])
	}

	// (4) panic in the post-COMMIT fold: rows are durable but the in-memory fold
	// never completed; the cache must be reset and the same IDs reused.
	batchFold := i32(207)
	insertBatchRow(t, db, batchFold, 20, nil)
	sentinelFold := errors.New("boom-fold")
	svc.foldHook = func() { panic(sentinelFold) }
	checkPanic("post-commit-fold", sentinelFold, func() { _, _ = svc.Reserve(ctx, batchFold, []Item{cac(addr(0, 2))}) })
	svc.foldHook = nil
	if n := countRows(t, db, batchFold); n != 1 {
		t.Fatalf("fold panic made %d rows durable, want 1", n)
	}
	if hasState(svc, batchFold) {
		t.Fatal("fold panic did not reset cached state")
	}
	reFold, err := svc.Reserve(ctx, batchFold, []Item{cac(addr(0, 2))})
	if err != nil {
		t.Fatalf("reserve after fold panic: %v", err)
	}
	if !reFold[0].Reused || reFold[0].Bucket != 0 || reFold[0].Index != 0 {
		t.Fatalf("fold-panic reuse: %+v", reFold[0])
	}

	// No stuck write lock: a second connection's BEGIN IMMEDIATE is not busy.
	hdb := openRawDB(t, dsn)
	defer hdb.Close()
	hconn, err := hdb.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer hconn.Close()
	cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	runWithin(t, 4*time.Second, func() {
		if _, err := hconn.ExecContext(cctx, `begin immediate`); err != nil {
			t.Errorf("write lock still held after panic: %v", err)
		}
		_, _ = hconn.ExecContext(context.WithoutCancel(cctx), `rollback`)
	})

	// Prime one physical connection, then hammer panics: the pool must not grow.
	batchPrime := i32(208)
	insertBatchRow(t, db, batchPrime, 20, nil)
	if _, err := svc.Reserve(ctx, batchPrime, []Item{cac(addr(9, 1))}); err != nil {
		t.Fatalf("priming reserve: %v", err)
	}
	primed := db.Stats().OpenConnections
	for i := 0; i < 8; i++ {
		func() {
			defer func() { _ = recover() }()
			svc.commitHook = func(*sql.Conn) error { panic("boom") }
			_, _ = svc.Reserve(ctx, batchPrime, []Item{cac(addr(0, 1))})
		}()
	}
	svc.commitHook = nil
	if got := db.Stats().OpenConnections; got > primed {
		t.Fatalf("pool connections grew across panics: %d -> %d", primed, got)
	}
	if _, err := svc.Reserve(ctx, batchPrime, []Item{cac(addr(1, 1))}); err != nil {
		t.Fatalf("Reserve after panics: %v", err)
	}
}

// FIX4 (ambiguous commit): the transaction really commits but the client is told
// it failed. The rows must be durable, the cache reset, and the next Reserve of
// the same IDs must reuse the SAME slots with new IDs continuing after them.
func TestReserveAmbiguousCommitDurable(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(205)
	insertBatchRow(t, db, batchID, 20, nil)
	ctx := context.Background()
	svc := NewService(db, Options{})

	items := []Item{
		{Addr: addr(0, 1), ID: i32(1)},
		{Addr: addr(0, 2), ID: i32(2)},
		{Addr: addr(1, 1), ID: i32(3)},
	}
	svc.afterCommitHook = func(*sql.Conn) error { return errors.New("ambiguous commit failure") }
	if _, err := svc.Reserve(ctx, batchID, items); err == nil {
		t.Fatal("expected the ambiguous commit error to surface")
	}
	if n := countRows(t, db, batchID); n != 3 {
		t.Fatalf("rows after ambiguous commit = %d, want 3 (durable)", n)
	}
	if hasState(svc, batchID) {
		t.Fatal("cached state was not reset after an ambiguous commit")
	}
	svc.afterCommitHook = nil

	again, err := svc.Reserve(ctx, batchID, items)
	if err != nil {
		t.Fatalf("reuse after ambiguous commit: %v", err)
	}
	for i, r := range again {
		if !r.Reused {
			t.Fatalf("item %d not reused after ambiguous commit: %+v", i, r)
		}
	}
	if again[0].Bucket != 0 || again[0].Index != 0 ||
		again[1].Bucket != 0 || again[1].Index != 1 ||
		again[2].Bucket != 1 || again[2].Index != 0 {
		t.Fatalf("reused slots changed: %+v", again)
	}
	if n := countRows(t, db, batchID); n != 3 {
		t.Fatalf("reuse after ambiguous commit wrote %d rows", n)
	}

	next, err := svc.Reserve(ctx, batchID, []Item{{Addr: addr(0, 3), ID: i32(4)}})
	if err != nil {
		t.Fatalf("new id after ambiguous commit: %v", err)
	}
	if next[0].Reused || next[0].Bucket != 0 || next[0].Index != 2 || next[0].Seq != 4 {
		t.Fatalf("new id after ambiguous commit: %+v want bucket 0 idx 2 seq 4", next[0])
	}
}

// FIX4 (busy commit branch): a busy error from the REAL commit branch cannot be
// injected through commitHook, which runs BEFORE the COMMIT. It comes from the
// commitExec seam, which stands in for the COMMIT ExecContext. A busy COMMIT
// leaves the transaction uncommitted, so the whole closure must rerun on a
// fresh connection with a rebuilt overlay; the aborted attempt's deferred
// rollback discards it, and the final indexes equal a clean run.
func TestReserveCommitBranchBusyRetries(t *testing.T) {
	db := newIssuerTestDB(t)
	batchA := i32(206)
	batchB := i32(207)
	insertBatchRow(t, db, batchA, 20, nil)
	insertBatchRow(t, db, batchB, 20, nil)
	ctx := context.Background()

	items := []Item{
		{Addr: addr(0, 1), ID: i32(1)},
		{Addr: addr(0, 2), ID: i32(2)},
		{Addr: addr(1, 1), ID: i32(3)},
	}
	clean := NewService(db, Options{})
	cleanRes, err := clean.Reserve(ctx, batchB, items)
	if err != nil {
		t.Fatalf("clean run: %v", err)
	}

	svc := NewService(db, Options{})
	var mu sync.Mutex
	var commitAttempts, closures int
	var conns []*sql.Conn
	svc.reserveHook = func() {
		mu.Lock()
		closures++
		mu.Unlock()
	}
	svc.commitExec = func(_ context.Context, conn *sql.Conn) error {
		mu.Lock()
		commitAttempts++
		n := commitAttempts
		conns = append(conns, conn)
		mu.Unlock()
		if n == 1 {
			// Classify as busy and return WITHOUT committing.
			return errors.New("database is locked")
		}
		// Delegate to the real commit on the retry.
		_, err := conn.ExecContext(context.Background(), `commit`)
		return err
	}

	res, err := svc.Reserve(ctx, batchA, items)
	if err != nil {
		t.Fatalf("busy commit retry: %v", err)
	}
	if closures != 2 {
		t.Fatalf("closure ran %d times, want 2 (whole attempt retried)", closures)
	}
	if len(conns) != 2 {
		t.Fatalf("commit reached %d times, want 2", len(conns))
	}
	if conns[0] == conns[1] {
		t.Fatal("retry reused the connection from the aborted attempt")
	}
	// The aborted attempt was rolled back (its deferred cleanup ran), so the
	// store holds exactly the clean run's rows, with the clean run's indexes.
	if n := countRows(t, db, batchA); n != 3 {
		t.Fatalf("busy commit retry rows = %d, want 3 (aborted attempt discarded)", n)
	}
	for i := range items {
		if res[i].Reused {
			t.Fatalf("item %d reused after a busy retry", i)
		}
		if res[i].Bucket != cleanRes[i].Bucket || res[i].Index != cleanRes[i].Index || res[i].Seq != cleanRes[i].Seq {
			t.Fatalf("item %d busy retry %+v != clean %+v", i, res[i], cleanRes[i])
		}
	}

	// A non-busy commit error is terminal: it surfaces as *commitError, resets
	// the cache, and leaves nothing durable because the deferred cleanup rolled
	// the transaction back. The next Reserve gives the clean-run indexes.
	batchC := i32(209)
	insertBatchRow(t, db, batchC, 20, nil)
	batchCleanC := i32(210)
	insertBatchRow(t, db, batchCleanC, 20, nil)
	cleanC := NewService(db, Options{})
	cleanCRes, err := cleanC.Reserve(ctx, batchCleanC, items)
	if err != nil {
		t.Fatalf("clean run C: %v", err)
	}

	svc2 := NewService(db, Options{})
	svc2.commitExec = func(context.Context, *sql.Conn) error { return errors.New("commit exploded") }
	_, err = svc2.Reserve(ctx, batchC, items)
	var ce *commitError
	if !errors.As(err, &ce) {
		t.Fatalf("got %v (%T), want *commitError", err, err)
	}
	if n := countRows(t, db, batchC); n != 0 {
		t.Fatalf("non-busy commit error left %d rows durable", n)
	}
	if hasState(svc2, batchC) {
		t.Fatal("non-busy commit error did not reset the cache")
	}
	again, err := NewService(db, Options{}).Reserve(ctx, batchC, items)
	if err != nil {
		t.Fatalf("reserve after a hard commit error: %v", err)
	}
	for i := range items {
		if again[i].Bucket != cleanCRes[i].Bucket || again[i].Index != cleanCRes[i].Index || again[i].Seq != cleanCRes[i].Seq {
			t.Fatalf("item %d after hard commit error %+v != clean %+v", i, again[i], cleanCRes[i])
		}
	}
}

// FIX5 (MaxWait): a long external lock hold with a short MaxWait returns
// ErrBusyTimeout instead of retrying for ever.
func TestReserveBusyTimeout(t *testing.T) {
	db, dsn := openIssuerTestDB(t, 25)
	batchID := i32(208)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{MaxWait: 300 * time.Millisecond})

	holderDB := openRawDB(t, dsn)
	defer holderDB.Close()
	hconn, err := holderDB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer hconn.Close()
	if _, err := hconn.ExecContext(context.Background(), `begin immediate`); err != nil {
		t.Fatal(err)
	}
	defer hconn.ExecContext(context.Background(), `rollback`)

	start := time.Now()
	_, err = svc.Reserve(context.Background(), batchID, []Item{cac(addr(0, 1))})
	elapsed := time.Since(start)
	if !errors.Is(err, ErrBusyTimeout) {
		t.Fatalf("got %v, want ErrBusyTimeout", err)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("ErrBusyTimeout took %v, over the 5s sanity bound", elapsed)
	}
}

// FIX5 (soft MaxWait): this test DOCUMENTS the soft bound. MaxWait is only a
// between-attempts retry budget: with the production busy_timeout(5000) and an
// external write lock held ~1.5s, a single BEGIN IMMEDIATE blocks inside the
// driver until the lock is released, so the call may return SUCCESS after ~1.5s
// even though MaxWait is 300ms. Either ErrBusyTimeout or success is therefore
// consistent; the elapsed time stays well below MaxWait + one busy_timeout +
// one backoff (about 6.3s).
func TestReserveMaxWaitIsSoft(t *testing.T) {
	db, dsn := openIssuerTestDB(t, 5000)
	batchID := i32(210)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{MaxWait: 300 * time.Millisecond})

	holderDB := openRawDB(t, dsn)
	defer holderDB.Close()
	hconn, err := holderDB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer hconn.Close()
	if _, err := hconn.ExecContext(context.Background(), `begin immediate`); err != nil {
		t.Fatal(err)
	}
	release := time.AfterFunc(1500*time.Millisecond, func() {
		_, _ = hconn.ExecContext(context.Background(), `rollback`)
		_ = hconn.Close()
	})
	defer release.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := time.Now()
	_, err = svc.Reserve(ctx, batchID, []Item{cac(addr(0, 1))})
	elapsed := time.Since(start)
	if err != nil && !errors.Is(err, ErrBusyTimeout) {
		t.Fatalf("got %v, want ErrBusyTimeout or success (soft MaxWait)", err)
	}
	if bound := 300*time.Millisecond + 5*time.Second + time.Second; elapsed >= bound {
		t.Fatalf("elapsed %v exceeded the soft bound %v", elapsed, bound)
	}
}

// FIX5 (rollback after a failed BEGIN): with a one-connection pool, a failed
// BEGIN must return its physical connection cleanly so the next attempt on the
// same pool works once the external lock is released.
func TestReserveFailedBeginReusesSingleConn(t *testing.T) {
	db, dsn := openIssuerTestDB(t, 20)
	db.SetMaxOpenConns(1)
	batchID := i32(209)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{})

	holderDB := openRawDB(t, dsn)
	defer holderDB.Close()
	hconn, err := holderDB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := hconn.ExecContext(context.Background(), `begin immediate`); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(150 * time.Millisecond)
		_, _ = hconn.ExecContext(context.Background(), `rollback`)
		_ = hconn.Close()
	}()

	res, err := svc.Reserve(context.Background(), batchID, []Item{cac(addr(0, 1))})
	if err != nil {
		t.Fatalf("Reserve after a failed BEGIN: %v", err)
	}
	if res[0].Bucket != 0 {
		t.Fatalf("unexpected reservation: %+v", res[0])
	}
	// The single-connection pool must still serve the next Reserve.
	if _, err := svc.Reserve(context.Background(), batchID, []Item{cac(addr(0, 2))}); err != nil {
		t.Fatalf("second Reserve on a single-conn pool: %v", err)
	}
}

// FIX5 (WriteGate): Services sharing one gate never run a transaction
// concurrently, and a panic releases the gate. The overlap detector is
// deterministic: each transaction enters a rendezvous and waits up to 200ms for
// a second transaction to be in flight. With the gate the count never exceeds
// 1; without it at least two transactions must be observed in flight at once.
func TestReserveWriteGate(t *testing.T) {
	t.Run("serializes", func(t *testing.T) {
		const N = 4
		ctx := context.Background()
		var gate sync.Mutex
		var inFlight, maxInFlight int32
		enter := func() {
			n := atomic.AddInt32(&inFlight, 1)
			for {
				old := atomic.LoadInt32(&maxInFlight)
				if n <= old || atomic.CompareAndSwapInt32(&maxInFlight, old, n) {
					break
				}
			}
			deadline := time.Now().Add(200 * time.Millisecond)
			for atomic.LoadInt32(&inFlight) < 2 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			atomic.AddInt32(&inFlight, -1)
		}

		var wg sync.WaitGroup
		for i := 0; i < N; i++ {
			// One DB per service so SQLite's own writer lock cannot mask a
			// missing gate; the shared gate must be the only serialiser.
			db := newIssuerTestDB(t)
			batchID := i32(210 + i)
			insertBatchRow(t, db, batchID, 20, nil)
			svc := NewService(db, Options{WriteGate: &gate})
			svc.reserveHook = enter
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = svc.Reserve(ctx, batchID, []Item{cac(addr(0, 1))})
			}()
		}
		wg.Wait()
		if got := atomic.LoadInt32(&maxInFlight); got > 1 {
			t.Fatalf("WriteGate did not serialise writers: max in-flight = %d, want 1", got)
		}
	})

	t.Run("panic-releases", func(t *testing.T) {
		db := newIssuerTestDB(t)
		batchA := i32(212)
		batchB := i32(213)
		insertBatchRow(t, db, batchA, 20, nil)
		insertBatchRow(t, db, batchB, 20, nil)
		ctx := context.Background()

		var gate sync.Mutex
		svcA := NewService(db, Options{WriteGate: &gate})
		svcB := NewService(db, Options{WriteGate: &gate})
		svcA.reserveHook = func() { panic("boom") }

		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("expected the reserve panic to propagate")
				}
			}()
			_, _ = svcA.Reserve(ctx, batchA, []Item{cac(addr(0, 1))})
		}()

		runWithin(t, 5*time.Second, func() {
			if _, err := svcB.Reserve(ctx, batchB, []Item{cac(addr(0, 1))}); err != nil {
				t.Errorf("Reserve through the released gate: %v", err)
			}
		})
	})
}

// (l) a single Reserve of 2048 new items commits well under the sanity bound.
func TestReserve2048Items(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(70)
	insertBatchRow(t, db, batchID, 24, nil)
	svc := NewService(db, Options{})

	rng := rand.New(rand.NewSource(2048))
	items := make([]Item, MaxItemsPerRequest)
	for i := range items {
		var a [32]byte
		if _, err := rng.Read(a[:]); err != nil {
			t.Fatal(err)
		}
		items[i] = cac(a)
	}
	start := time.Now()
	res, err := svc.Reserve(context.Background(), batchID, items)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Reserve 2048: %v", err)
	}
	if len(res) != MaxItemsPerRequest {
		t.Fatalf("got %d reservations, want %d", len(res), MaxItemsPerRequest)
	}
	t.Logf("Reserve of %d items took %v", MaxItemsPerRequest, elapsed)
	if elapsed > 60*time.Second {
		t.Fatalf("Reserve of %d items took %v, over the 60s sanity bound", MaxItemsPerRequest, elapsed)
	}
}
