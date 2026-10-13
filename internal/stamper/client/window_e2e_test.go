package client

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/chunkstore"
)

// validatingStore checks every uploaded chunk's stamp against the registry
// owner and configured batch, records its (bucket,index), and stores the chunk
// in memory for a later Join.
type validatingStore struct {
	*chunkstore.Memory
	owner   []byte
	batchID []byte

	mu    sync.Mutex
	slots map[[2]uint32]bool
	n     int
}

func (v *validatingStore) Put(ctx context.Context, ch swarm.Chunk) error {
	st := ch.Stamp()
	if st == nil {
		return fmt.Errorf("chunk %s has no stamp", ch.Address())
	}
	raw, err := st.MarshalBinary()
	if err != nil {
		return fmt.Errorf("marshal stamp: %w", err)
	}
	var ps postage.Stamp
	if err := ps.UnmarshalBinary(raw); err != nil {
		return fmt.Errorf("unmarshal stamp: %w", err)
	}
	if !bytes.Equal(ps.BatchID(), v.batchID) {
		return fmt.Errorf("chunk %s: wrong batch id", ch.Address())
	}
	rec, err := postage.RecoverBatchOwner(ch.Address(), &ps)
	if err != nil {
		return fmt.Errorf("chunk %s: recover owner: %w", ch.Address(), err)
	}
	if !bytes.Equal(rec, v.owner) {
		return fmt.Errorf("chunk %s: recovered owner %x != %x", ch.Address(), rec, v.owner)
	}
	b, idx := postage.BucketIndexFromBytes(ps.Index())
	slot := [2]uint32{b, idx}

	v.mu.Lock()
	if v.slots[slot] {
		v.mu.Unlock()
		return fmt.Errorf("duplicate (bucket,index) %v", slot)
	}
	v.slots[slot] = true
	v.n++
	v.mu.Unlock()

	return v.Memory.Put(ctx, ch)
}

func (v *validatingStore) count() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.n
}

func (v *validatingStore) slotCount() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.slots)
}

// TestWindowedPutterEndToEnd stamps and uploads real chunks through a real
// control-plane handler, verifies every stamp with Bee's postage oracle, checks
// exactly ceil(n/512) HTTP requests, no duplicate (bucket,index), and a
// byte-exact Join.
func TestWindowedPutterEndToEnd(t *testing.T) {
	const window = 512
	const size = 2000 * swarm.ChunkSize
	data := make([]byte, size)
	if _, err := rand.New(rand.NewSource(1)).Read(data); err != nil {
		t.Fatalf("seed data: %v", err)
	}

	h := newHarness(t)
	batchID := e32(30)
	h.insertBatch(t, batchID, 20)

	store := &validatingStore{
		Memory:  chunkstore.NewMemory(),
		owner:   append([]byte(nil), h.owner...),
		batchID: append([]byte(nil), batchID[:]...),
		slots:   make(map[[2]uint32]bool),
	}

	var reqs int64
	ts := httptest.NewServer(countMiddleware(&reqs, h.srv))
	defer ts.Close()
	c := h.newClient(t, ts.URL, batchID, Config{})

	w := chunkstore.NewWindowedPutter(store, c.BatchStamper(), window, 8)
	root, err := chunkstore.Split(context.Background(), w, bytes.NewReader(data), redundancy.NONE)
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	if err := w.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}

	n := store.count()
	if n < 2000 {
		t.Fatalf("uploaded %d chunks, want at least 2000", n)
	}
	if got := store.slotCount(); got != n {
		t.Fatalf("distinct (bucket,index) = %d, want %d (duplicate slots!)", got, n)
	}
	wantReqs := int64((n + window - 1) / window)
	if got := atomic.LoadInt64(&reqs); got != wantReqs {
		t.Fatalf("HTTP requests = %d, want ceil(%d/%d) = %d", got, n, window, wantReqs)
	}

	rc, gotSize, err := chunkstore.Join(context.Background(), store, root, redundancy.NONE)
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	defer rc.Close()
	if gotSize != int64(size) {
		t.Fatalf("join size = %d, want %d", gotSize, size)
	}
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("joined bytes differ from the input")
	}
}

// TestBatchStamperAdapterWire observes the adapter's item translation on the
// wire: a zero ID and an ID equal to the address send no "id"; a distinct ID is
// sent.
func TestBatchStamperAdapterWire(t *testing.T) {
	h := newHarness(t)
	batchID := e32(31)
	h.insertBatch(t, batchID, 20)

	var mu sync.Mutex
	var lastBody []byte
	capture := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		lastBody = b
		mu.Unlock()
		r.Body = io.NopCloser(bytes.NewReader(b))
		h.srv.ServeHTTP(w, r)
	})
	ts := httptest.NewServer(capture)
	defer ts.Close()
	c := h.newClient(t, ts.URL, batchID, Config{})
	bs := c.BatchStamper()

	idSent := func() *string {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		var req struct {
			Items []struct {
				Addr string  `json:"addr"`
				ID   *string `json:"id"`
			} `json:"items"`
		}
		if err := json.Unmarshal(lastBody, &req); err != nil {
			t.Fatalf("decode captured body: %v", err)
		}
		if len(req.Items) != 1 {
			t.Fatalf("captured %d items, want 1", len(req.Items))
		}
		return req.Items[0].ID
	}

	addr := slotAddr(1)

	if _, err := bs.StampMany(context.Background(), []chunkstore.Item{{Addr: addr, ID: swarm.ZeroAddress}}); err != nil {
		t.Fatalf("zero id: %v", err)
	}
	if id := idSent(); id != nil {
		t.Fatalf("zero id must be omitted, got %q", *id)
	}

	if _, err := bs.StampMany(context.Background(), []chunkstore.Item{{Addr: addr, ID: addr}}); err != nil {
		t.Fatalf("id == addr: %v", err)
	}
	if id := idSent(); id != nil {
		t.Fatalf("id == addr must be omitted, got %q", *id)
	}

	distinct := slotAddr(99)
	if _, err := bs.StampMany(context.Background(), []chunkstore.Item{{Addr: addr, ID: distinct}}); err != nil {
		t.Fatalf("distinct id: %v", err)
	}
	if id := idSent(); id == nil || *id != hex.EncodeToString(distinct.Bytes()) {
		t.Fatalf("distinct id not sent correctly: %v", id)
	}
}
