package controlplane

import (
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"os"
	"runtime"
	"sort"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/stamper"
)

// Measurement only (Task 2.6a). Skipped unless UNCLOUD_MEASURE=1 so it never
// runs in the normal suite:
//
//	UNCLOUD_MEASURE=1 go test ./internal/controlplane -run TestMeasureStamper -v -count=1 -timeout 60m
//
// Add -race to see the race-detector cost; real numbers need it OFF.

// seedItems bulk-inserts n reservations spread evenly over the 65536 buckets
// (bucket = i % 65536, idx = i / 65536), directly in the schema's own shape.
func seedItems(t *testing.T, db *sql.DB, batchID [32]byte, n int) {
	t.Helper()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.Prepare(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx) values (?,?,?,?,?,?)`)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		bucket := i % 65536
		idx := i / 65536
		var a [32]byte
		binary.BigEndian.PutUint16(a[0:], uint16(bucket))
		binary.BigEndian.PutUint32(a[2:], uint32(idx))
		binary.BigEndian.PutUint64(a[8:], uint64(i)+1)
		if _, err := stmt.Exec(batchID[:], int64(i+1), a[:], a[:], bucket, idx); err != nil {
			t.Fatal(err)
		}
	}
	if err := stmt.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// freshItems returns n addresses in distinct buckets that no seeded row uses
// (tag distinguishes calls).
func freshItems(n int, tag uint64) []stamper.Item {
	items := make([]stamper.Item, n)
	for i := range items {
		var a [32]byte
		binary.BigEndian.PutUint16(a[0:], uint16((i*31+int(tag)*7)%65536))
		binary.BigEndian.PutUint64(a[16:], tag<<32|uint64(i)|1<<63)
		items[i] = stamper.Item{Addr: a, ID: a}
	}
	return items
}

func heapMB() float64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return float64(m.HeapAlloc) / (1 << 20)
}

func pct(d []time.Duration, p float64) time.Duration {
	s := append([]time.Duration(nil), d...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s[int(float64(len(s)-1)*p)]
}

func TestMeasureStamper(t *testing.T) {
	if os.Getenv("UNCLOUD_MEASURE") != "1" {
		t.Skip("set UNCLOUD_MEASURE=1 to run the stamper measurements")
	}
	ctx := context.Background()
	t.Logf("GOMAXPROCS=%d race=%v", runtime.GOMAXPROCS(0), raceEnabled)

	for _, n := range []int{0, 100_000, 500_000, 900_000, 2_500_000} {
		n := n
		t.Run(fmt.Sprintf("rows=%d", n), func(t *testing.T) {
			w := newStampWorld(t)
			batchID := e32(1000 + n/1000)
			depth := uint8(20)
			if n > 1_000_000 {
				depth = 22 // 2^22 = 4.2M slots; 2.5M rows is about 60% full
			}
			insertStampBatch(t, w.store.DB, batchID, w.registry.ID, depth, nil)
			t0 := time.Now()
			seedItems(t, w.store.DB, batchID, n)
			t.Logf("seed %d rows: %v", n, time.Since(t0).Round(time.Millisecond))

			newSvc := func() *stamper.Service {
				return stamper.NewService(w.store.DB, stamper.Options{
					Keys: &FeedKeySource{Service: w.service}, WriteGate: w.gate})
			}

			// A: cold load = first Reserve of one item on a fresh Service.
			before := heapMB()
			svc := newSvc()
			t0 = time.Now()
			if _, err := svc.Reserve(ctx, batchID, freshItems(1, 1)); err != nil {
				t.Fatalf("cold reserve: %v", err)
			}
			cold := time.Since(t0)
			after := heapMB()
			t.Logf("A cold load (1-item Reserve, fresh Service): %v, heap +%.1f MB", cold.Round(time.Millisecond), after-before)

			// B: warm full page, reserve only and with signing.
			t0 = time.Now()
			if _, err := svc.Reserve(ctx, batchID, freshItems(2048, 2)); err != nil {
				t.Fatalf("warm reserve: %v", err)
			}
			t.Logf("B1 warm 2048-item Reserve (no signing): %v", time.Since(t0).Round(time.Millisecond))
			var stampDur []time.Duration
			var last [][]byte
			var lastItems []stamper.Item
			for p := 0; p < 5; p++ {
				items := freshItems(2048, uint64(10+p))
				t0 = time.Now()
				st, err := svc.StampMany(ctx, w.registry.ID, batchID, items)
				if err != nil {
					t.Fatalf("warm stamp: %v", err)
				}
				stampDur = append(stampDur, time.Since(t0))
				last, lastItems = st, items
			}
			t.Logf("B2 warm 2048-item StampMany (reserve+sign) x5: p50 %v max %v", pct(stampDur, .5).Round(time.Millisecond), pct(stampDur, 1).Round(time.Millisecond))

			var d512 []time.Duration
			for p := 0; p < 5; p++ {
				t0 = time.Now()
				if _, err := svc.StampMany(ctx, w.registry.ID, batchID, freshItems(512, uint64(50+p))); err != nil {
					t.Fatalf("512 stamp: %v", err)
				}
				d512 = append(d512, time.Since(t0))
			}
			t.Logf("B3 warm 512-item StampMany x5: p50 %v max %v", pct(d512, .5).Round(time.Millisecond), pct(d512, 1).Round(time.Millisecond))

			// D: client-side verification cost for one full page.
			t0 = time.Now()
			for i := range last {
				var s postage.Stamp
				if err := s.UnmarshalBinary(last[i]); err != nil {
					t.Fatal(err)
				}
				if _, err := postage.RecoverBatchOwner(swarm.NewAddress(lastItems[i].Addr[:]), &s); err != nil {
					t.Fatal(err)
				}
			}
			t.Logf("D client RecoverBatchOwner x2048: %v", time.Since(t0).Round(time.Millisecond))

			// C: how long does an ordinary gated write wait behind a 2048-item
			// StampMany? cold = fresh Service (includes the load), warm = same.
			probe := func() time.Duration {
				t1 := time.Now()
				err := w.store.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
					_, err := c.ExecContext(ctx, `select 1`)
					return err
				})
				if err != nil {
					t.Errorf("probe: %v", err)
				}
				return time.Since(t1)
			}
			base := probe()
			// cold: a fresh Service (its first call includes the state load);
			// warm: the SAME Service again, so its cache is current.
			coldSvc := newSvc()
			for i, mode := range []string{"cold", "warm"} {
				started := make(chan struct{})
				done := make(chan time.Duration, 1)
				go func(tag uint64) {
					close(started)
					t1 := time.Now()
					if _, err := coldSvc.StampMany(ctx, w.registry.ID, batchID, freshItems(2048, tag)); err != nil {
						t.Errorf("bg stamp: %v", err)
					}
					done <- time.Since(t1)
				}(uint64(100 + i))
				<-started
				// Let the call reach its reservation (key lookup first). A probe
				// that wins the gate measures nothing, so flag it instead of
				// reporting a bogus 0.
				time.Sleep(50 * time.Millisecond)
				wait := probe()
				bg := <-done
				if wait < 5*time.Millisecond && bg > 500*time.Millisecond {
					t.Logf("C %s: probe did not contend (waited %v while StampMany took %v): discard", mode, wait, bg)
				}
				t.Logf("C %s: StampMany took %v; a gated write issued 2ms after it started waited %v (uncontended write: %v)",
					mode, bg.Round(time.Millisecond), wait.Round(time.Millisecond), base.Round(time.Microsecond))
			}
			{
				started := make(chan struct{})
				done := make(chan time.Duration, 1)
				go func() {
					close(started)
					t1 := time.Now()
					if _, err := coldSvc.StampMany(ctx, w.registry.ID, batchID, freshItems(512, 200)); err != nil {
						t.Errorf("bg stamp512: %v", err)
					}
					done <- time.Since(t1)
				}()
				<-started
				time.Sleep(2 * time.Millisecond)
				wait := probe()
				bg := <-done
				t.Logf("C512 warm: StampMany(512) took %v; a gated write issued 2ms after it started waited %v", bg.Round(time.Millisecond), wait.Round(time.Millisecond))
			}
		})
	}
}
