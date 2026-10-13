package stamper

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// restoredRow is one stamp_items row as the tests read it back.
type restoredRow struct {
	seq    int64
	id     [32]byte
	addr   [32]byte
	bucket uint32
	idx    uint32
}

func readRestoreRows(t *testing.T, db *sql.DB, batchID [32]byte) []restoredRow {
	t.Helper()
	rows, err := db.Query(`select seq, id_addr, addr, bucket, idx from stamp_items where batch_id = ? order by seq`, batchID[:])
	if err != nil {
		t.Fatalf("read rows: %v", err)
	}
	defer rows.Close()
	var out []restoredRow
	for rows.Next() {
		var r restoredRow
		var id, a []byte
		if err := rows.Scan(&r.seq, &id, &a, &r.bucket, &r.idx); err != nil {
			t.Fatal(err)
		}
		copy(r.id[:], id)
		copy(r.addr[:], a)
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// restoreBucketCounts returns max(idx)+1 per bucket, the true counter before any
// wipe.
func restoreBucketCounts(t *testing.T, db *sql.DB, batchID [32]byte) map[uint32]uint32 {
	t.Helper()
	rows, err := db.Query(`select bucket, max(idx) + 1 from stamp_items where batch_id = ? group by bucket`, batchID[:])
	if err != nil {
		t.Fatalf("read counts: %v", err)
	}
	defer rows.Close()
	out := map[uint32]uint32{}
	for rows.Next() {
		var bucket, count int64
		if err := rows.Scan(&bucket, &count); err != nil {
			t.Fatal(err)
		}
		out[uint32(bucket)] = uint32(count)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func restoreFloorCount(t *testing.T, db *sql.DB, batchID [32]byte) int {
	t.Helper()
	var n int
	if err := db.QueryRow(`select count(*) from stamp_floors where batch_id = ?`, batchID[:]).Scan(&n); err != nil {
		t.Fatalf("count floors: %v", err)
	}
	return n
}

// restoreEffectiveCounts folds the persisted floors into the row-derived counts:
// it is the counter a Reserve would see.
func restoreEffectiveCounts(t *testing.T, db *sql.DB, batchID [32]byte) map[uint32]uint32 {
	t.Helper()
	counts := restoreBucketCounts(t, db, batchID)
	rows, err := db.Query(`select floors from stamp_floors where batch_id = ? order by epoch`, batchID[:])
	if err != nil {
		t.Fatalf("read floors: %v", err)
	}
	defer rows.Close()
	wantLen := 4 * (1 << 16)
	for rows.Next() {
		var blob []byte
		if err := rows.Scan(&blob); err != nil {
			t.Fatal(err)
		}
		if len(blob) != wantLen {
			t.Fatalf("floor blob length %d, want %d", len(blob), wantLen)
		}
		for b := 0; b < 1<<16; b++ {
			v := binary.LittleEndian.Uint32(blob[b*4:])
			if v > counts[uint32(b)] {
				counts[uint32(b)] = v
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return counts
}

// buildRestoreItems returns CACs plus a handful of SOC revisions of earlier
// addresses (same addr, distinct real id).
func buildRestoreItems(rng *rand.Rand, n, revisions int) []Item {
	out := make([]Item, 0, n+revisions)
	for i := 0; i < n; i++ {
		var a [32]byte
		rng.Read(a[:])
		out = append(out, Item{Addr: a, ID: a})
	}
	for i := 0; i < revisions; i++ {
		base := out[rng.Intn(n)].Addr
		var id [32]byte
		rng.Read(id[:])
		out = append(out, Item{Addr: base, ID: id})
	}
	return out
}

// snapshotInto reserves items on a throwaway DB and snapshots them into a
// MemorySink, returning the sink. It builds a fresh DB each call.
func snapshotInto(t *testing.T, batchID [32]byte, depth uint8, items []Item) *MemorySink {
	t.Helper()
	ctx := context.Background()
	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, depth, nil)
	svc := NewService(db, Options{})
	if _, err := svc.Reserve(ctx, batchID, items); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	sink := &MemorySink{}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	return sink
}

// insertBatchRowBucketDepth bypasses the table CHECK so a test can install a
// batch row whose bucket_depth disagrees with the root segment (the restore
// must refuse the mismatch defensively).
func insertBatchRowBucketDepth(t *testing.T, db *sql.DB, batchID [32]byte, depth, bucketDepth uint8) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `PRAGMA ignore_check_constraints = ON`); err != nil {
		t.Fatalf("pragma: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `insert into stamp_batches
		(batch_id, registry_id, depth, bucket_depth, immutable, expires_at, created_at)
		values (?, 1, ?, ?, 1, NULL, '2026-01-01T00:00:00Z')`, batchID[:], depth, bucketDepth); err != nil {
		t.Fatalf("insert batch: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `PRAGMA ignore_check_constraints = OFF`); err != nil {
		t.Fatalf("pragma off: %v", err)
	}
}

func putRestoreSegment(t *testing.T, sink *MemorySink, batchID [32]byte, seg Segment) swarm.Address {
	t.Helper()
	data, err := EncodeSegment(seg)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	ref, err := sink.PutSegment(context.Background(), batchID, data)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	return ref
}

// chainSink writes a chain of segments for addrs directly into a MemorySink,
// without the cost of reserving them first.
func chainSink(t *testing.T, batchID [32]byte, depth uint8, addrs [][32]byte, segLen int) *MemorySink {
	t.Helper()
	ctx := context.Background()
	sink := &MemorySink{}
	var prev [32]byte
	var head swarm.Address
	for start := 0; start < len(addrs); start += segLen {
		end := start + segLen
		if end > len(addrs) {
			end = len(addrs)
		}
		seg := Segment{FirstSeq: uint64(start) + 1, BatchID: batchID, Entries: addrs[start:end]}
		if start == 0 {
			seg.Root = &BatchParams{Depth: depth, BucketDepth: 16, Immutable: true}
		} else {
			seg.Previous = prev
		}
		head = putRestoreSegment(t, sink, batchID, seg)
		prev = prevOf(head)
	}
	if err := sink.PublishHead(ctx, batchID, head); err != nil {
		t.Fatalf("publish head: %v", err)
	}
	return sink
}

// 1. Round trip.
func TestRestoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	batchID := i32(8001)
	const depth = 20

	db1, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db1, batchID, depth, nil)
	rng := rand.New(rand.NewSource(42))
	items := buildRestoreItems(rng, 2000, 30)
	svc1 := NewService(db1, Options{})
	if _, err := svc1.Reserve(ctx, batchID, items); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	sink := &MemorySink{}
	sn := NewSnapshotter(svc1, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	orig := readRestoreRows(t, db1, batchID)
	if len(orig) != len(items) {
		t.Fatalf("original rows = %d, want %d", len(orig), len(items))
	}

	db2, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db2, batchID, depth, nil)
	svc2 := NewService(db2, Options{})
	res, err := svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if res.Rows != len(orig) || res.LastSeq != uint64(len(orig)) || res.Margin != 3 {
		t.Fatalf("result = %+v, want rows %d lastSeq %d margin 3", res, len(orig), len(orig))
	}
	restored := readRestoreRows(t, db2, batchID)
	if len(restored) != len(orig) {
		t.Fatalf("restored rows = %d, want %d", len(restored), len(orig))
	}
	firstSeen := map[[32]byte]bool{}
	for i := range orig {
		o, r := orig[i], restored[i]
		if o.seq != r.seq || o.addr != r.addr || o.bucket != r.bucket || o.idx != r.idx {
			t.Fatalf("row %d: restored %+v, original %+v", i, r, o)
		}
		if !firstSeen[o.addr] {
			firstSeen[o.addr] = true
			if r.id != o.addr {
				t.Fatalf("row %d: first-per-addr id = %x, want addr %x", i, r.id, o.addr)
			}
			if o.id == o.addr && r.id != o.id {
				t.Fatalf("row %d: CAC id changed", i)
			}
			continue
		}
		if r.id != replayTestID(batchID, uint64(o.seq)) {
			t.Fatalf("row %d: survivor id = %x, want surrogate", i, r.id)
		}
	}
	seq, ref := snapState(t, db2, batchID)
	if seq != int64(len(orig)) || !swarm.NewAddress(ref).Equal(swarm.NewAddress(res.Head[:])) {
		t.Fatalf("snapshot state = (%d, %x), want (%d, marker)", seq, ref, len(orig))
	}
}

// 2. Margin applied and durable across a restart.
func TestRestoreMarginAndDurability(t *testing.T) {
	ctx := context.Background()
	batchID := i32(8002)
	const depth = 20

	db1, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db1, batchID, depth, nil)
	rng := rand.New(rand.NewSource(7))
	items := buildRestoreItems(rng, 1500, 0)
	svc1 := NewService(db1, Options{})
	if _, err := svc1.Reserve(ctx, batchID, items); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	sink := &MemorySink{}
	sn := NewSnapshotter(svc1, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	origCounts := restoreBucketCounts(t, db1, batchID)

	db2, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db2, batchID, depth, nil)
	svc2 := NewService(db2, Options{})
	if _, err := svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err != nil {
		t.Fatalf("restore: %v", err)
	}
	for bucket, want := range origCounts {
		a := addr(uint16(bucket), uint16(60000+int(bucket)%1000))
		r, err := svc2.Reserve(ctx, batchID, []Item{cac(a)})
		if err != nil {
			t.Fatalf("reserve bucket %d: %v", bucket, err)
		}
		if r[0].Index != want+3 {
			t.Fatalf("bucket %d idx = %d, want %d", bucket, r[0].Index, want+3)
		}
	}
	// A cold Service on the same DB sees the persisted floor.
	svcCold := NewService(db2, Options{})
	for bucket, want := range origCounts {
		a := addr(uint16(bucket), uint16(61000+int(bucket)%1000))
		r, err := svcCold.Reserve(ctx, batchID, []Item{cac(a)})
		if err != nil {
			t.Fatalf("cold reserve bucket %d: %v", bucket, err)
		}
		if r[0].Index != want+4 {
			t.Fatalf("cold bucket %d idx = %d, want %d", bucket, r[0].Index, want+4)
		}
	}
}

// 3. Unsnapshotted tail: margin 3 covers a 50-reservation tail.
func TestRestoreUnsnapshottedTail(t *testing.T) {
	ctx := context.Background()
	batchID := i32(8003)
	const depth = 20

	db1, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db1, batchID, depth, nil)
	rng := rand.New(rand.NewSource(11))
	items := buildRestoreItems(rng, 2000, 0)
	svc1 := NewService(db1, Options{})
	if _, err := svc1.Reserve(ctx, batchID, items); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	sink := &MemorySink{}
	sn := NewSnapshotter(svc1, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	// 50 more reservations, each in a distinct bucket, after the snapshot.
	tail := make([]Item, 50)
	for i := range tail {
		tail[i] = cac(addr(uint16(40000+i), 1))
	}
	if _, err := svc1.Reserve(ctx, batchID, tail); err != nil {
		t.Fatalf("tail reserve: %v", err)
	}
	trueCounts := restoreBucketCounts(t, db1, batchID)

	db2, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db2, batchID, depth, nil)
	svc2 := NewService(db2, Options{})
	if _, err := svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err != nil {
		t.Fatalf("restore: %v", err)
	}
	restoredCounts := restoreEffectiveCounts(t, db2, batchID)
	for bucket, trueCount := range trueCounts {
		if restoredCounts[bucket] < trueCount {
			t.Fatalf("bucket %d restored %d below true %d", bucket, restoredCounts[bucket], trueCount)
		}
	}
}

// 4. A second restore from the new head (marker included) reproduces the first
// restore's rows and adds the margin once more.
func TestRestoreSecondGeneration(t *testing.T) {
	ctx := context.Background()
	batchID := i32(8004)
	const depth = 20

	db1, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db1, batchID, depth, nil)
	rng := rand.New(rand.NewSource(13))
	items := buildRestoreItems(rng, 1200, 15)
	svc1 := NewService(db1, Options{})
	if _, err := svc1.Reserve(ctx, batchID, items); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	sink := &MemorySink{}
	sn := NewSnapshotter(svc1, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	db2, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db2, batchID, depth, nil)
	svc2 := NewService(db2, Options{})
	if _, err := svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err != nil {
		t.Fatalf("first restore: %v", err)
	}
	rows1 := readRestoreRows(t, db2, batchID)
	counts1 := restoreEffectiveCounts(t, db2, batchID)

	db3, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db3, batchID, depth, nil)
	svc3 := NewService(db3, Options{})
	if _, err := svc3.RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err != nil {
		t.Fatalf("second restore: %v", err)
	}
	rows2 := readRestoreRows(t, db3, batchID)
	if len(rows1) != len(rows2) {
		t.Fatalf("row counts differ: %d vs %d", len(rows1), len(rows2))
	}
	for i := range rows1 {
		if rows1[i] != rows2[i] {
			t.Fatalf("row %d differs: %+v vs %+v", i, rows1[i], rows2[i])
		}
	}
	counts2 := restoreEffectiveCounts(t, db3, batchID)
	for bucket, c := range counts1 {
		if counts2[bucket] != c+3 {
			t.Fatalf("bucket %d count = %d, want %d", bucket, counts2[bucket], c+3)
		}
	}
}

// 5. Crash during the commit, after the marker segment is put but before it is
// published: the head is unchanged and the database stays empty. A retry
// restores with ONE margin, because the abandoned marker was never reachable.
func TestRestoreCrashBetweenPublishAndCommit(t *testing.T) {
	ctx := context.Background()
	batchID := i32(8005)
	const depth = 20

	db1, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db1, batchID, depth, nil)
	rng := rand.New(rand.NewSource(17))
	items := buildRestoreItems(rng, 800, 0)
	svc1 := NewService(db1, Options{})
	if _, err := svc1.Reserve(ctx, batchID, items); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	sink := &MemorySink{}
	sn := NewSnapshotter(svc1, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	origHead, _, _ := sink.ReadHead(ctx, batchID)

	db2, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db2, batchID, depth, nil)
	svc2 := NewService(db2, Options{})
	svc2.commitHook = func(*sql.Conn) error { return errors.New("simulated crash") }
	if _, err := svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err == nil {
		t.Fatal("want crash")
	}
	svc2.commitHook = nil
	if countRows(t, db2, batchID) != 0 || restoreFloorCount(t, db2, batchID) != 0 {
		t.Fatal("crash left rows or floors")
	}
	if seq, ref := snapState(t, db2, batchID); seq != 0 || ref != nil {
		t.Fatalf("crash changed snapshot state: %d %x", seq, ref)
	}
	newHead, ok, _ := sink.ReadHead(ctx, batchID)
	if !ok || !newHead.Equal(origHead) {
		t.Fatal("head changed on a failed commit")
	}

	// Retry: the head still names the original chain, so counters are the
	// original plus exactly one margin.
	origCounts := restoreBucketCounts(t, db1, batchID)
	if _, err := svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err != nil {
		t.Fatalf("retry: %v", err)
	}
	for bucket, want := range origCounts {
		a := addr(uint16(bucket), uint16(62000+int(bucket)%1000))
		r, err := svc2.Reserve(ctx, batchID, []Item{cac(a)})
		if err != nil {
			t.Fatalf("reserve bucket %d: %v", bucket, err)
		}
		if r[0].Index != want+3 {
			t.Fatalf("bucket %d idx = %d, want %d", bucket, r[0].Index, want+3)
		}
	}
}

// 5b. PublishHead fails after a successful commit: RestoreBatch returns the
// RestoreResult and ErrRestoreHeadStale (also ErrRestore), the database is
// fully restored, and a later Reserve + SnapshotBatch heals the head by
// chaining on the committed snapshot_ref (the marker), so the chain walk
// replays to exactly the database rows.
func TestRestorePublishHeadStaleAfterCommit(t *testing.T) {
	ctx := context.Background()
	batchID := i32(8015)
	const depth = 20
	rng := rand.New(rand.NewSource(19))
	items := buildRestoreItems(rng, 600, 10)
	sink := snapshotInto(t, batchID, depth, items)
	origHead, _, _ := sink.ReadHead(ctx, batchID)

	failPublish := true
	sink.BeforePublish = func(context.Context) error {
		if failPublish {
			return errors.New("publish down")
		}
		return nil
	}

	db2, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db2, batchID, depth, nil)
	svc2 := NewService(db2, Options{})
	res, err := svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{})
	if err == nil {
		t.Fatal("want publish error")
	}
	if !errors.Is(err, ErrRestoreHeadStale) || !errors.Is(err, ErrRestore) {
		t.Fatalf("want ErrRestoreHeadStale + ErrRestore, got %v", err)
	}
	if res.Rows != len(items) || res.Margin != 3 {
		t.Fatalf("result = %+v, want rows %d margin 3", res, len(items))
	}
	// The database is fully restored.
	if got := len(readRestoreRows(t, db2, batchID)); got != len(items) {
		t.Fatalf("restored rows = %d, want %d", got, len(items))
	}
	if restoreFloorCount(t, db2, batchID) != 1 {
		t.Fatal("floor not written")
	}
	if seq, ref := snapState(t, db2, batchID); seq != int64(res.LastSeq) ||
		!swarm.NewAddress(ref).Equal(swarm.NewAddress(res.Head[:])) {
		t.Fatalf("snapshot state = (%d, %x), want (%d, marker)", seq, ref, res.LastSeq)
	}
	// But the head is stale: unchanged from before the restore.
	head, ok, _ := sink.ReadHead(ctx, batchID)
	if !ok || !head.Equal(origHead) {
		t.Fatal("head changed despite a failed publish")
	}

	// Heal: a fresh reservation, then a snapshot. The new segment chains on the
	// committed marker, so the whole chain replays to the database rows.
	failPublish = false
	if _, err := svc2.Reserve(ctx, batchID, []Item{cac(addr(55555, 9))}); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	sn := NewSnapshotter(svc2, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	segs := chainSegments(t, ctx, sink, batchID)
	if len(segs) < 2 || !segs[len(segs)-2].Restore {
		t.Fatalf("chain does not pass through the marker: %d segments", len(segs))
	}
	replay, err := ReplayChain(segs, 16, depth)
	if err != nil {
		t.Fatalf("replay healed chain: %v", err)
	}
	dbRows := readRestoreRows(t, db2, batchID)
	if len(replay.Rows) != len(dbRows) {
		t.Fatalf("replay rows = %d, db rows = %d", len(replay.Rows), len(dbRows))
	}
	for i := range dbRows {
		r, d := replay.Rows[i], dbRows[i]
		if r.Seq != uint64(d.seq) || r.Addr != d.addr || r.ID != d.id || r.Bucket != d.bucket || r.Idx != d.idx {
			t.Fatalf("row %d: replay %+v, db %+v", i, r, d)
		}
	}
}

// 3b. The floor a restore persists is the first replay's counters plus the
// margin (saturating), which is exactly ReplayChain(chain+marker).Counts. The
// equality is asserted here only, so production never replays twice.
func TestRestoreFloorMatchesMarkerReplay(t *testing.T) {
	batchID := i32(8016)
	const depth = 20
	rng := rand.New(rand.NewSource(37))
	addrs := make([][32]byte, 1000)
	for i := range addrs {
		rng.Read(addrs[i][:])
	}
	var segs []Segment
	const segLen = 137
	for start := 0; start < len(addrs); start += segLen {
		end := start + segLen
		if end > len(addrs) {
			end = len(addrs)
		}
		seg := Segment{FirstSeq: uint64(start) + 1, BatchID: batchID, Entries: addrs[start:end]}
		if start == 0 {
			seg.Root = &BatchParams{Depth: depth, BucketDepth: 16, Immutable: true}
		} else {
			seg.Previous = i32(start)
		}
		segs = append(segs, seg)
	}
	res, err := ReplayChain(segs, 16, depth)
	if err != nil {
		t.Fatalf("replay chain: %v", err)
	}
	margin := uint16(rng.Intn(5000) + 1)
	marker := Segment{
		Previous: i32(1),
		FirstSeq: res.LastSeq + 1,
		Restore:  true,
		Advance:  margin,
		BatchID:  batchID,
	}
	withMarker := append(append([]Segment{}, segs...), marker)
	want, err := ReplayChain(withMarker, 16, depth)
	if err != nil {
		t.Fatalf("replay with marker: %v", err)
	}
	for b, c := range res.Counts {
		if got := addSaturating(c, uint32(margin)); got != want.Counts[b] {
			t.Fatalf("bucket %d: direct floor %d, marker replay %d", b, got, want.Counts[b])
		}
	}
}

// 6. Refusals, with no rows, no floor and no sink write.
func TestRestoreRefusals(t *testing.T) {
	ctx := context.Background()
	const depth = 20
	rng := rand.New(rand.NewSource(23))
	items := buildRestoreItems(rng, 300, 5)

	assertRefused := func(t *testing.T, svc *Service, db *sql.DB, cs *countingSink, batchID [32]byte, want error) error {
		t.Helper()
		rowsBefore := countRows(t, db, batchID)
		floorsBefore := restoreFloorCount(t, db, batchID)
		_, err := svc.RestoreBatch(ctx, cs, batchID, RestoreOptions{})
		if err == nil {
			t.Fatal("want refusal")
		}
		if !errors.Is(err, ErrRestore) {
			t.Fatalf("want ErrRestore, got %v", err)
		}
		if want != nil && !errors.Is(err, want) {
			t.Fatalf("want %v, got %v", want, err)
		}
		if countRows(t, db, batchID) != rowsBefore {
			t.Fatal("rows written")
		}
		if restoreFloorCount(t, db, batchID) != floorsBefore {
			t.Fatal("floor written")
		}
		if atomic.LoadInt32(&cs.puts) != 0 || atomic.LoadInt32(&cs.publishes) != 0 {
			t.Fatal("sink written")
		}
		return err
	}

	newTarget := func(t *testing.T, batchID [32]byte, d uint8) (*sql.DB, *Service) {
		t.Helper()
		db, _ := newIssuerTestDBAt(t)
		insertBatchRow(t, db, batchID, d, nil)
		return db, NewService(db, Options{})
	}

	t.Run("unknown batch", func(t *testing.T) {
		sink := snapshotInto(t, i32(8100), depth, items)
		db, _ := newIssuerTestDBAt(t)
		svc := NewService(db, Options{})
		cs := &countingSink{MemorySink: sink}
		assertRefused(t, svc, db, cs, i32(8199), ErrBatchUnknown)
	})

	t.Run("no head", func(t *testing.T) {
		batchID := i32(8101)
		db, svc := newTarget(t, batchID, depth)
		cs := &countingSink{MemorySink: &MemorySink{}}
		assertRefused(t, svc, db, cs, batchID, nil)
	})

	t.Run("depth mismatch", func(t *testing.T) {
		batchID := i32(8102)
		sink := snapshotInto(t, batchID, depth, items)
		db, svc := newTarget(t, batchID, depth-1)
		cs := &countingSink{MemorySink: sink}
		assertRefused(t, svc, db, cs, batchID, nil)
	})

	t.Run("bucket depth mismatch", func(t *testing.T) {
		batchID := i32(8103)
		sink := snapshotInto(t, batchID, depth, items)
		db, _ := newIssuerTestDBAt(t)
		insertBatchRowBucketDepth(t, db, batchID, depth, 20)
		svc := NewService(db, Options{})
		cs := &countingSink{MemorySink: sink}
		assertRefused(t, svc, db, cs, batchID, nil)
	})

	t.Run("non-empty rows", func(t *testing.T) {
		batchID := i32(8104)
		sink := snapshotInto(t, batchID, depth, items)
		db, svc := newTarget(t, batchID, depth)
		insertItemRow(t, db, batchID, 1, i32(9999), addr(1, 1), 1, 0)
		cs := &countingSink{MemorySink: sink}
		assertRefused(t, svc, db, cs, batchID, nil)
	})

	t.Run("non-empty floor only", func(t *testing.T) {
		batchID := i32(8105)
		sink := snapshotInto(t, batchID, depth, items)
		db, svc := newTarget(t, batchID, depth)
		insertFloor(t, db, batchID, 1, floorsBlob(t, map[uint32]uint32{1: 5}))
		cs := &countingSink{MemorySink: sink}
		assertRefused(t, svc, db, cs, batchID, nil)
	})

	t.Run("snapshot_seq nonzero", func(t *testing.T) {
		batchID := i32(8106)
		sink := snapshotInto(t, batchID, depth, items)
		db, svc := newTarget(t, batchID, depth)
		if _, err := db.Exec(`update stamp_batches set snapshot_seq = 5, snapshot_ref = ? where batch_id = ?`,
			make([]byte, 32), batchID[:]); err != nil {
			t.Fatalf("set snapshot state: %v", err)
		}
		cs := &countingSink{MemorySink: sink}
		assertRefused(t, svc, db, cs, batchID, nil)
	})

	t.Run("empty chain", func(t *testing.T) {
		batchID := i32(8107)
		sink := &MemorySink{}
		root := Segment{FirstSeq: 1, BatchID: batchID,
			Root: &BatchParams{Depth: depth, BucketDepth: 16, Immutable: true}}
		ref := putRestoreSegment(t, sink, batchID, root)
		if err := sink.PublishHead(ctx, batchID, ref); err != nil {
			t.Fatal(err)
		}
		db, svc := newTarget(t, batchID, depth)
		cs := &countingSink{MemorySink: sink}
		assertRefused(t, svc, db, cs, batchID, nil)
	})

	t.Run("missing middle segment", func(t *testing.T) {
		batchID := i32(8108)
		sink := &MemorySink{}
		root := Segment{FirstSeq: 1, BatchID: batchID,
			Root:    &BatchParams{Depth: depth, BucketDepth: 16, Immutable: true},
			Entries: testEntries(2, 1)}
		rootRef := putRestoreSegment(t, sink, batchID, root)
		mid := Segment{Previous: prevOf(rootRef), FirstSeq: 3, BatchID: batchID, Entries: testEntries(2, 2)}
		midRef := putRestoreSegment(t, sink, batchID, mid)
		top := Segment{Previous: prevOf(midRef), FirstSeq: 5, BatchID: batchID, Entries: testEntries(2, 3)}
		topRef := putRestoreSegment(t, sink, batchID, top)
		if err := sink.PublishHead(ctx, batchID, topRef); err != nil {
			t.Fatal(err)
		}
		// Remove the middle segment from the sink.
		sink.mu.Lock()
		delete(sink.segments, string(midRef.Bytes()))
		sink.mu.Unlock()

		db, svc := newTarget(t, batchID, depth)
		cs := &countingSink{MemorySink: sink}
		err := assertRefused(t, svc, db, cs, batchID, nil)
		if !strings.Contains(err.Error(), midRef.String()) {
			t.Fatalf("error %q does not name %s", err, midRef)
		}
		head, _, _ := sink.ReadHead(ctx, batchID)
		if !head.Equal(topRef) {
			t.Fatal("head changed on a failed walk")
		}
	})
}

// 7. CAC re-stamp hits; SOC revision with a new id takes a fresh slot.
func TestRestoreReStampSemantics(t *testing.T) {
	ctx := context.Background()
	batchID := i32(8007)
	const depth = 20
	rng := rand.New(rand.NewSource(29))
	items := buildRestoreItems(rng, 200, 0)
	sink := snapshotInto(t, batchID, depth, items)

	db2, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db2, batchID, depth, nil)
	svc2 := NewService(db2, Options{})
	if _, err := svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err != nil {
		t.Fatalf("restore: %v", err)
	}
	rows := readRestoreRows(t, db2, batchID)
	target := rows[0]

	reuse, err := svc2.Reserve(ctx, batchID, []Item{{Addr: target.addr, ID: target.addr}})
	if err != nil {
		t.Fatalf("CAC reserve: %v", err)
	}
	if !reuse[0].Reused || reuse[0].Index != target.idx {
		t.Fatalf("CAC re-stamp = %+v, want reuse idx %d", reuse[0], target.idx)
	}

	var newID [32]byte
	newID[0] = 0xEE
	fresh, err := svc2.Reserve(ctx, batchID, []Item{{Addr: target.addr, ID: newID}})
	if err != nil {
		t.Fatalf("SOC reserve: %v", err)
	}
	counts := restoreBucketCounts(t, db2, batchID)
	if fresh[0].Reused {
		t.Fatal("SOC revision reused a slot")
	}
	if fresh[0].Index != counts[target.bucket]-1 {
		t.Fatalf("SOC revision idx = %d, want %d", fresh[0].Index, counts[target.bucket]-1)
	}
}

// 8. On ONE Service the per-batch mutex serialises a Reserve against a
// RestoreBatch, so they never interleave and exactly one clean outcome holds.
// This does not exercise two Services racing for the same batch.
func TestRestoreConcurrentReserve(t *testing.T) {
	ctx := context.Background()
	batchID := i32(8008)
	const depth = 20
	rng := rand.New(rand.NewSource(31))
	items := buildRestoreItems(rng, 700, 0)
	sink := snapshotInto(t, batchID, depth, items)

	db2, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db2, batchID, depth, nil)
	svc2 := NewService(db2, Options{})

	var wg sync.WaitGroup
	var restoreErr, reserveErr error
	start := make(chan struct{})
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		_, restoreErr = svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{})
	}()
	go func() {
		defer wg.Done()
		<-start
		_, reserveErr = svc2.Reserve(ctx, batchID, []Item{cac(addr(4242, 1))})
	}()
	close(start)
	wg.Wait()

	if reserveErr != nil {
		t.Fatalf("reserve: %v", reserveErr)
	}
	rows := countRows(t, db2, batchID)
	if restoreErr == nil {
		if rows != len(items)+1 {
			t.Fatalf("restore won: rows = %d, want %d", rows, len(items)+1)
		}
	} else {
		if !errors.Is(restoreErr, ErrRestore) {
			t.Fatalf("want ErrRestore, got %v", restoreErr)
		}
		if rows != 1 {
			t.Fatalf("reserve won: rows = %d, want 1", rows)
		}
		if restoreFloorCount(t, db2, batchID) != 0 {
			t.Fatal("reserve won but a floor exists")
		}
	}
}

// 9. A restore spanning more than one insert statement, that fails before
// commit, leaves nothing.
func TestRestoreLargeTransactionRollsBack(t *testing.T) {
	if testing.Short() {
		t.Skip("large restore rollback test")
	}
	ctx := context.Background()
	batchID := i32(8009)
	const depth = 20
	const total = 1001

	addrs := make([][32]byte, total)
	for i := range addrs {
		addrs[i] = addr(uint16(i%65536), uint16(i/65536))
	}
	sink := chainSink(t, batchID, depth, addrs, 500)

	db2, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db2, batchID, depth, nil)
	svc2 := NewService(db2, Options{})
	svc2.commitHook = func(*sql.Conn) error { return errors.New("boom") }
	if _, err := svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err == nil {
		t.Fatal("want failure")
	}
	if countRows(t, db2, batchID) != 0 || restoreFloorCount(t, db2, batchID) != 0 {
		t.Fatal("failed large restore left state")
	}
	if seq, ref := snapState(t, db2, batchID); seq != 0 || ref != nil {
		t.Fatalf("snapshot state changed: %d %x", seq, ref)
	}
}

// After a restore whose head publish failed, a snapshot with NOTHING pending
// must still publish snapshot_ref: otherwise the head stays on the old chain and
// a second wipe would restore without the first margin.
func TestRestoreStaleHeadHealsWithNothingPending(t *testing.T) {
	ctx := context.Background()
	batchID := i32(8016)
	const depth = 20
	rng := rand.New(rand.NewSource(23))
	items := buildRestoreItems(rng, 300, 5)
	sink := snapshotInto(t, batchID, depth, items)
	origHead, _, _ := sink.ReadHead(ctx, batchID)

	failPublish := true
	sink.BeforePublish = func(context.Context) error {
		if failPublish {
			return errors.New("publish down")
		}
		return nil
	}
	db2, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db2, batchID, depth, nil)
	svc2 := NewService(db2, Options{})
	res, err := svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{})
	if !errors.Is(err, ErrRestoreHeadStale) {
		t.Fatalf("want ErrRestoreHeadStale, got %v", err)
	}
	if head, _, _ := sink.ReadHead(ctx, batchID); !head.Equal(origHead) {
		t.Fatal("head moved despite the failed publish")
	}

	failPublish = false
	sn := NewSnapshotter(svc2, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("snapshot with nothing pending: %v", err)
	}
	head, _, _ := sink.ReadHead(ctx, batchID)
	if !head.Equal(swarm.NewAddress(res.Head[:])) {
		t.Fatalf("head %x was not healed to the marker %x", head.Bytes(), res.Head)
	}
	// And a second restore from that head keeps the first restore's margin.
	db3, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db3, batchID, depth, nil)
	if _, err := NewService(db3, Options{}).RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err != nil {
		t.Fatalf("second restore: %v", err)
	}
	c2, c1 := restoreEffectiveCounts(t, db3, batchID), restoreEffectiveCounts(t, db2, batchID)
	for b, v := range c1 {
		if c2[b] < v+3 {
			t.Fatalf("bucket %d: second restore %d lost the first margin (live %d)", b, c2[b], v)
		}
	}
}

// A commit that becomes durable but reports an error must not be mistaken for a
// failed restore: the state is read back and the head is still published.
func TestRestoreAmbiguousCommitStillPublishes(t *testing.T) {
	ctx := context.Background()
	batchID := i32(8017)
	const depth = 20
	rng := rand.New(rand.NewSource(29))
	items := buildRestoreItems(rng, 200, 3)
	sink := snapshotInto(t, batchID, depth, items)

	db2, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db2, batchID, depth, nil)
	svc2 := NewService(db2, Options{})
	svc2.afterCommitHook = func(*sql.Conn) error { return errors.New("ambiguous commit failure") }
	res, err := svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if got := len(readRestoreRows(t, db2, batchID)); got != len(items) {
		t.Fatalf("rows = %d, want %d", got, len(items))
	}
	head, _, _ := sink.ReadHead(ctx, batchID)
	if !head.Equal(swarm.NewAddress(res.Head[:])) {
		t.Fatalf("head %x is not the marker %x after an ambiguous commit", head.Bytes(), res.Head)
	}
}
