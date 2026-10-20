package client

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/controlplane"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// ---------------------------------------------------------------------------
// Local harness over the REAL control-plane service. The _test.go helpers in
// internal/controlplane cannot be imported, so this rebuilds the same fixture
// through the public API (mirrors cmd/controlplane TestPreparedStamper...).
// ---------------------------------------------------------------------------

const clientTestSecret = "client-stamper-secret-0123456789abcdef"

// testOwner is a fixed non-zero owner for fake-server tests that never reach the
// owner check.
var testOwner = common.HexToAddress("0x1111111111111111111111111111111111111111")

type harness struct {
	store      *controlplane.Store
	svc        *stamper.Service
	srv        *controlplane.InternalFeedServer
	registryID int64
	owner      []byte
	key        *ecdsa.PrivateKey
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "cp.sqlite")
	store, err := controlplane.OpenSQLite(path)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = store.DB.Close() })

	cipher, err := controlplane.NewFeedKeyCipher(map[int][]byte{1: bytes.Repeat([]byte{0x42}, 32)}, 1)
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	user, err := store.CreateUser(ctx, "client-owner@example.test", "hash")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	raw, err := crypto.EncodeSecp256k1PrivateKey(key)
	if err != nil {
		t.Fatalf("encode key: %v", err)
	}
	addr, err := crypto.NewEthereumAddress(key.PublicKey)
	if err != nil {
		t.Fatalf("ethereum address: %v", err)
	}
	reg, err := store.CreateRegistry(ctx, controlplane.Registry{
		Slug: "clientreg", Host: "clientreg.test", ENSName: "clientreg.eth",
		OwnerUserID: user.ID, FeedOwnerAddress: "0x" + hex.EncodeToString(addr),
		DefaultStampBatchID: "batch-1", AnonymousPull: true,
	}, cipher, raw)
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	gate := &sync.Mutex{}
	store.WriteGate = gate
	service := &controlplane.Service{Store: store, FeedKeys: cipher}
	st := stamper.NewService(store.DB, stamper.Options{
		Keys:      &controlplane.FeedKeySource{Service: service},
		WriteGate: gate,
	})
	srv, err := controlplane.NewInternalFeedServer(&controlplane.FeedSigner{}, &controlplane.PublicationBinder{}, []byte(clientTestSecret), nil)
	if err != nil {
		t.Fatalf("new internal server: %v", err)
	}
	srv.Stamps = st
	return &harness{store: store, svc: st, srv: srv, registryID: reg.ID, owner: addr, key: key}
}

func (h *harness) insertBatch(t *testing.T, batchID [32]byte, depth uint8) {
	t.Helper()
	if _, err := h.store.DB.Exec(`insert into stamp_batches
		(batch_id, registry_id, depth, bucket_depth, immutable, expires_at, created_at)
		values (?, ?, ?, 16, 1, null, '2026-01-01T00:00:00Z')`, batchID[:], h.registryID, depth); err != nil {
		t.Fatalf("insert batch: %v", err)
	}
}

func (h *harness) stampItems(t *testing.T, batchID [32]byte) int {
	t.Helper()
	var n int
	if err := h.store.DB.QueryRow(`select count(*) from stamp_items where batch_id = ?`, batchID[:]).Scan(&n); err != nil {
		t.Fatalf("count stamp_items: %v", err)
	}
	return n
}

// realStamps signs genuine stamps for addrs through the real stamper service.
func (h *harness) realStamps(t *testing.T, batchID [32]byte, addrs ...swarm.Address) [][]byte {
	t.Helper()
	items := make([]stamper.Item, len(addrs))
	for i, a := range addrs {
		var b [32]byte
		copy(b[:], a.Bytes())
		items[i] = stamper.Item{Addr: b, ID: b}
	}
	raw, err := h.svc.StampMany(context.Background(), h.registryID, batchID, items)
	if err != nil {
		t.Fatalf("real stamps: %v", err)
	}
	return raw
}

func (h *harness) newClient(t *testing.T, baseURL string, batchID [32]byte, cfg Config) *Client {
	t.Helper()
	cfg.BaseURL = baseURL
	cfg.Secret = []byte(clientTestSecret)
	cfg.RegistryID = h.registryID
	cfg.BatchID = swarm.NewAddress(batchID[:])
	cfg.Owner = common.BytesToAddress(h.owner)
	if cfg.Backoff == nil {
		cfg.Backoff = func(int) time.Duration { return time.Millisecond }
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return c
}

func e32(v int) [32]byte {
	var a [32]byte
	binary.BigEndian.PutUint64(a[24:], uint64(v))
	return a
}

// slotAddr spreads i across distinct buckets so a page never fills one.
func slotAddr(i int) swarm.Address {
	var a [32]byte
	binary.BigEndian.PutUint16(a[0:], uint16(i%65536))
	binary.BigEndian.PutUint32(a[2:], uint32(i))
	return swarm.NewAddress(a[:])
}

// bucketAddr builds an address in a fixed 16-bit bucket.
func bucketAddr(bucket, tag uint16) swarm.Address {
	var a [32]byte
	binary.BigEndian.PutUint16(a[0:], bucket)
	binary.BigEndian.PutUint16(a[2:], tag)
	return swarm.NewAddress(a[:])
}

func stampSlot(t *testing.T, s swarm.Stamp) [2]uint32 {
	t.Helper()
	b, idx := postage.BucketIndexFromBytes(s.Index())
	return [2]uint32{b, idx}
}

// ---------------------------------------------------------------------------
// Test (a): ordering + Bee oracle over the real service.
// ---------------------------------------------------------------------------

func TestStampManyOracleAndOrder(t *testing.T) {
	h := newHarness(t)
	batchID := e32(1)
	const depth = uint8(20)
	h.insertBatch(t, batchID, depth)
	ts := httptest.NewServer(h.srv)
	defer ts.Close()
	c := h.newClient(t, ts.URL, batchID, Config{})

	const n = 500
	items := make([]Item, n)
	for i := range items {
		items[i] = Item{Addr: slotAddr(i)}
	}
	stamps, err := c.StampMany(context.Background(), items)
	if err != nil {
		t.Fatalf("StampMany: %v", err)
	}
	if len(stamps) != n {
		t.Fatalf("got %d stamps want %d", len(stamps), n)
	}
	for i, s := range stamps {
		raw, err := s.MarshalBinary()
		if err != nil {
			t.Fatalf("stamp %d marshal: %v", i, err)
		}
		if len(raw) != postage.StampSize {
			t.Fatalf("stamp %d length %d", i, len(raw))
		}
		var ps postage.Stamp
		if err := ps.UnmarshalBinary(raw); err != nil {
			t.Fatalf("stamp %d unmarshal: %v", i, err)
		}
		addr := items[i].Addr
		rec, err := postage.RecoverBatchOwner(addr, &ps)
		if err != nil {
			t.Fatalf("stamp %d recover: %v", i, err)
		}
		if !bytes.Equal(rec, h.owner) {
			t.Fatalf("stamp %d owner mismatch", i)
		}
		if err := ps.Valid(addr, h.owner, depth, 16, true); err != nil {
			t.Fatalf("stamp %d not valid for its own address: %v", i, err)
		}
		if !bytes.Equal(ps.BatchID(), batchID[:]) {
			t.Fatalf("stamp %d wrong batch", i)
		}
	}
	if got := h.stampItems(t, batchID); got != n {
		t.Fatalf("stamp_items = %d want %d", got, n)
	}
}

// ---------------------------------------------------------------------------
// Test (b): paging into exactly three requests.
// ---------------------------------------------------------------------------

func TestStampManyPaging(t *testing.T) {
	h := newHarness(t)
	batchID := e32(2)
	h.insertBatch(t, batchID, 20)
	var reqs int64
	ts := httptest.NewServer(countMiddleware(&reqs, h.srv))
	defer ts.Close()
	// This test exercises paging, not the production 30-second retry policy.
	// Signing 5,000 real stamps under the race detector can exceed that timeout
	// when the full repository suite contends for CPU, causing valid retries and
	// making the exact request-count assertion environment-dependent.
	c := h.newClient(t, ts.URL, batchID, Config{PageSize: 2048, Timeout: 10 * time.Minute})

	const n = 5000
	items := make([]Item, n)
	for i := range items {
		items[i] = Item{Addr: slotAddr(i)}
	}
	stamps, err := c.StampMany(context.Background(), items)
	if err != nil {
		t.Fatalf("StampMany: %v", err)
	}
	if len(stamps) != n {
		t.Fatalf("got %d stamps want %d", len(stamps), n)
	}
	if got := atomic.LoadInt64(&reqs); got != 3 {
		t.Fatalf("got %d requests want 3", got)
	}
	// Order: every stamp must be valid for its own address, in order.
	for i, s := range stamps {
		var ps postage.Stamp
		raw, _ := s.MarshalBinary()
		if err := ps.UnmarshalBinary(raw); err != nil {
			t.Fatalf("stamp %d: %v", i, err)
		}
		if err := ps.Valid(items[i].Addr, h.owner, 20, 16, true); err != nil {
			t.Fatalf("stamp %d order: %v", i, err)
		}
	}
	if got := h.stampItems(t, batchID); got != n {
		t.Fatalf("stamp_items = %d want %d", got, n)
	}
}

// ---------------------------------------------------------------------------
// Test (c): bucket_full on page 2 => PartialError, no retry.
// ---------------------------------------------------------------------------

func TestStampManyBucketFullOnPageTwo(t *testing.T) {
	h := newHarness(t)
	batchID := e32(3)
	// depth 17 with bucketDepth 16 => 1<<(17-16) == 2 slots per bucket.
	h.insertBatch(t, batchID, 17)
	var reqs int64
	ts := httptest.NewServer(countMiddleware(&reqs, h.srv))
	defer ts.Close()
	const page = 2
	c := h.newClient(t, ts.URL, batchID, Config{PageSize: page})

	items := []Item{
		{Addr: bucketAddr(500, 1)},
		{Addr: bucketAddr(500, 2)}, // fills the 2-slot bucket
		{Addr: bucketAddr(500, 3)}, // page 2: bucket already full
	}
	stamps, err := c.StampMany(context.Background(), items)
	if err == nil {
		t.Fatal("expected bucket_full error")
	}
	if !errors.Is(err, ErrBucketFull) {
		t.Fatalf("got %v want ErrBucketFull", err)
	}
	if !errors.Is(err, chunkstore.ErrPermanent) {
		t.Fatalf("ErrBucketFull must wrap chunkstore.ErrPermanent, got %v", err)
	}
	var pe *PartialError
	if !errors.As(err, &pe) {
		t.Fatalf("got %T want *PartialError", err)
	}
	if pe.Stamped != page {
		t.Fatalf("Stamped = %d want %d", pe.Stamped, page)
	}
	if len(stamps) != page {
		t.Fatalf("got %d stamps want %d", len(stamps), page)
	}
	if got := atomic.LoadInt64(&reqs); got != 2 {
		t.Fatalf("got %d requests want 2 (no retry)", got)
	}
	if got := h.stampItems(t, batchID); got != page {
		t.Fatalf("reserved rows = %d want %d", got, page)
	}
}

// ---------------------------------------------------------------------------
// Test (d): dropped response then retry reuses indexes.
// ---------------------------------------------------------------------------

func TestStampManyRetryAfterDroppedResponseReusesIndexes(t *testing.T) {
	h := newHarness(t)
	batchID := e32(4)
	h.insertBatch(t, batchID, 20)
	var reqs int64
	dropper := &hijackDropper{next: h.srv}
	ts := httptest.NewServer(countMiddleware(&reqs, dropper))
	defer ts.Close()
	c := h.newClient(t, ts.URL, batchID, Config{})

	const n = 8
	items := make([]Item, n)
	for i := range items {
		items[i] = Item{Addr: slotAddr(i)}
	}
	stamps, err := c.StampMany(context.Background(), items)
	if err != nil {
		t.Fatalf("StampMany after dropped response: %v", err)
	}
	if len(stamps) != n {
		t.Fatalf("got %d stamps want %d", len(stamps), n)
	}
	if got := atomic.LoadInt64(&reqs); got != 2 {
		t.Fatalf("got %d requests want 2 (one dropped, one retry)", got)
	}
	if got := h.stampItems(t, batchID); got != n {
		t.Fatalf("stamp_items = %d want %d (nothing double-reserved)", got, n)
	}

	// A direct second call on the same service must report the SAME slots.
	direct, err := h.svc.StampMany(context.Background(), h.registryID, batchID, toStamperItems(items))
	if err != nil {
		t.Fatalf("direct StampMany: %v", err)
	}
	for i := range direct {
		var ps postage.Stamp
		if err := ps.UnmarshalBinary(direct[i]); err != nil {
			t.Fatalf("direct %d: %v", i, err)
		}
		got := stampSlot(t, stamps[i])
		b, idx := postage.BucketIndexFromBytes(ps.Index())
		want := [2]uint32{b, idx}
		if got != want {
			t.Fatalf("item %d slot = %v want %v (retry must reuse indexes)", i, got, want)
		}
	}
}

func toStamperItems(items []Item) []stamper.Item {
	out := make([]stamper.Item, len(items))
	for i, it := range items {
		var id [32]byte
		if !it.ID.IsZero() {
			copy(id[:], it.ID.Bytes())
		}
		var a [32]byte
		copy(a[:], it.Addr.Bytes())
		if it.ID.IsZero() {
			id = a
		}
		out[i] = stamper.Item{Addr: a, ID: id}
	}
	return out
}

// ---------------------------------------------------------------------------
// Test (e): retry policy.
// ---------------------------------------------------------------------------

func TestStampManyRetryPolicy(t *testing.T) {
	batchID := e32(5)
	item := []Item{{Addr: slotAddr(1)}}

	t.Run("503 three attempts then ErrUnavailable", func(t *testing.T) {
		var reqs int64
		ts := httptest.NewServer(countMiddleware(&reqs, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeErr(w, http.StatusServiceUnavailable, "unavailable")
		})))
		defer ts.Close()
		c := mustClient(t, ts.URL, batchID, Config{})
		_, err := c.StampMany(context.Background(), item)
		if !errors.Is(err, ErrUnavailable) {
			t.Fatalf("got %v want ErrUnavailable", err)
		}
		if got := atomic.LoadInt64(&reqs); got != 3 {
			t.Fatalf("got %d attempts want 3", got)
		}
	})

	t.Run("503 then 200 succeeds", func(t *testing.T) {
		var reqs int64
		var attempt int64
		h := newHarness(t)
		h.insertBatch(t, batchID, 20)
		real := h.srv
		ts := httptest.NewServer(countMiddleware(&reqs, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// The attempt counter must be distinct from the middleware's request
			// counter: sharing one variable made the first request increment
			// twice and skip the 503, so the test never exercised a retry.
			if atomic.AddInt64(&attempt, 1) == 1 {
				writeErr(w, http.StatusServiceUnavailable, "unavailable")
				return
			}
			real.ServeHTTP(w, r)
		})))
		defer ts.Close()
		c := h.newClient(t, ts.URL, batchID, Config{})
		stamps, err := c.StampMany(context.Background(), item)
		if err != nil {
			t.Fatalf("StampMany: %v", err)
		}
		if len(stamps) != 1 {
			t.Fatalf("got %d stamps want 1", len(stamps))
		}
		if got := atomic.LoadInt64(&reqs); got != 2 {
			t.Fatalf("got %d attempts want 2", got)
		}
	})

	t.Run("4xx never retried", func(t *testing.T) {
		var reqs int64
		ts := httptest.NewServer(countMiddleware(&reqs, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeErr(w, http.StatusForbidden, "forbidden")
		})))
		defer ts.Close()
		c := mustClient(t, ts.URL, batchID, Config{})
		_, err := c.StampMany(context.Background(), item)
		if !errors.Is(err, ErrForbidden) {
			t.Fatalf("got %v want ErrForbidden", err)
		}
		if got := atomic.LoadInt64(&reqs); got != 1 {
			t.Fatalf("got %d attempts want 1", got)
		}
	})
}

// ---------------------------------------------------------------------------
// Test (f): context cancellation.
// ---------------------------------------------------------------------------

func TestStampManyContextCancel(t *testing.T) {
	batchID := e32(6)
	item := []Item{{Addr: slotAddr(1)}}

	t.Run("cancelled before call", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Error("request must not be sent")
		}))
		defer ts.Close()
		c := mustClient(t, ts.URL, batchID, Config{})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := c.StampMany(ctx, item)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v want context.Canceled", err)
		}
	})

	t.Run("cancelled during retry wait", func(t *testing.T) {
		first := make(chan struct{})
		var once sync.Once
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			once.Do(func() { close(first) })
			writeErr(w, http.StatusServiceUnavailable, "unavailable")
		}))
		defer ts.Close()
		c := mustClient(t, ts.URL, batchID, Config{Backoff: func(int) time.Duration { return time.Hour }})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := c.StampMany(ctx, item)
			done <- err
		}()
		<-first
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("got %v want context.Canceled", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("did not return promptly after cancel")
		}
	})
}

// ---------------------------------------------------------------------------
// Test (g): response hardening.
// ---------------------------------------------------------------------------

func TestStampManyBadResponse(t *testing.T) {
	batchID := e32(7)
	other := e32(8)
	good := makeStamp(batchID[:], 0)
	good2 := makeStamp(batchID[:], 1)
	items := []Item{{Addr: slotAddr(1)}, {Addr: slotAddr(2)}}

	body := func(stamps ...string) string {
		b, _ := json.Marshal(map[string]any{"stamps": stamps})
		return string(b)
	}
	cases := map[string]string{
		"one short":        body(b64(good)),
		"one extra":        body(b64(good), b64(good2), b64(makeStamp(batchID[:], 2))),
		"112 bytes":        body(b64(make([]byte, 112)), b64(good2)),
		"114 bytes":        body(b64(make([]byte, 114)), b64(good2)),
		"bad base64":       body("!!!not-base64!!!", b64(good2)),
		"wrong batch":      body(b64(makeStamp(other[:], 0)), b64(good2)),
		"unknown field":    `{"stamps":[` + quote(b64(good)) + `,` + quote(b64(good2)) + `],"extra":1}`,
		"duplicate stamps": `{"stamps":[` + quote(b64(good)) + `],"stamps":[` + quote(b64(good)) + `,` + quote(b64(good2)) + `]}`,
		"trailing data":    body(b64(good), b64(good2)) + `{}`,
		"oversize":         strings.Repeat("a", maxResponseBytes+1),
	}
	for name, resp := range cases {
		t.Run(name, func(t *testing.T) {
			var reqs int64
			ts := httptest.NewServer(countMiddleware(&reqs, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, resp)
			})))
			defer ts.Close()
			c := mustClient(t, ts.URL, batchID, Config{PageSize: 2})
			stamps, err := c.StampMany(context.Background(), items)
			if !errors.Is(err, ErrBadResponse) {
				t.Fatalf("got %v want ErrBadResponse", err)
			}
			if len(stamps) != 0 {
				t.Fatalf("got %d stamps from a bad page, want 0", len(stamps))
			}
			if got := atomic.LoadInt64(&reqs); got != 1 {
				t.Fatalf("got %d requests want 1 (bad body must not retry)", got)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Test (h): 3xx redirect never followed.
// ---------------------------------------------------------------------------

func TestStampManyRedirectNotFollowed(t *testing.T) {
	batchID := e32(9)
	var hits int64
	target := httptest.NewServer(countMiddleware(&hits, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))
	defer target.Close()
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+publish.InternalStampsPath, http.StatusFound)
	}))
	defer redirector.Close()
	c := mustClient(t, redirector.URL, batchID, Config{})
	_, err := c.StampMany(context.Background(), []Item{{Addr: slotAddr(1)}})
	if !errors.Is(err, ErrBadResponse) {
		t.Fatalf("got %v want ErrBadResponse", err)
	}
	if got := atomic.LoadInt64(&hits); got != 0 {
		t.Fatalf("redirect target served %d requests, want 0", got)
	}
}

// ---------------------------------------------------------------------------
// Owner verification: every stamp must recover to the configured batch owner
// for its requested chunk address.
// ---------------------------------------------------------------------------

func TestStampManyOwnerVerification(t *testing.T) {
	h := newHarness(t)
	batchID := e32(20)
	h.insertBatch(t, batchID, 20)
	addrA, addrB := slotAddr(1), slotAddr(2)
	raw := h.realStamps(t, batchID, addrA, addrB)
	sA, sB := raw[0], raw[1]
	items := []Item{{Addr: addrA}, {Addr: addrB}}

	serve := func(t *testing.T, stamps ...[]byte) *httptest.Server {
		t.Helper()
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			enc := make([]string, len(stamps))
			for i, s := range stamps {
				enc[i] = base64.StdEncoding.EncodeToString(s)
			}
			b, err := json.Marshal(map[string]any{"stamps": enc})
			if err != nil {
				t.Errorf("marshal stamps: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(b)
		}))
		t.Cleanup(ts.Close)
		return ts
	}

	t.Run("swapped order", func(t *testing.T) {
		ts := serve(t, sB, sA)
		c := h.newClient(t, ts.URL, batchID, Config{PageSize: 2})
		_, err := c.StampMany(context.Background(), items)
		if !errors.Is(err, ErrBadResponse) {
			t.Fatalf("got %v want ErrBadResponse", err)
		}
	})

	t.Run("signed for a different address", func(t *testing.T) {
		other := h.realStamps(t, batchID, slotAddr(77))[0]
		ts := serve(t, other, sB)
		c := h.newClient(t, ts.URL, batchID, Config{PageSize: 2})
		_, err := c.StampMany(context.Background(), items)
		if !errors.Is(err, ErrBadResponse) {
			t.Fatalf("got %v want ErrBadResponse", err)
		}
	})

	t.Run("signed by a different key", func(t *testing.T) {
		var ps postage.Stamp
		if err := ps.UnmarshalBinary(sA); err != nil {
			t.Fatalf("unmarshal stamp: %v", err)
		}
		key2, err := crypto.GenerateSecp256k1Key()
		if err != nil {
			t.Fatalf("generate key: %v", err)
		}
		digest, err := postage.ToSignDigest(addrA.Bytes(), batchID[:], ps.Index(), ps.Timestamp())
		if err != nil {
			t.Fatalf("digest: %v", err)
		}
		sig, err := crypto.NewDefaultSigner(key2).Sign(digest)
		if err != nil {
			t.Fatalf("sign: %v", err)
		}
		forged, err := postage.NewStamp(batchID[:], ps.Index(), ps.Timestamp(), sig).MarshalBinary()
		if err != nil {
			t.Fatalf("marshal forged: %v", err)
		}
		ts := serve(t, forged, sB)
		c := h.newClient(t, ts.URL, batchID, Config{PageSize: 2})
		_, err = c.StampMany(context.Background(), items)
		if !errors.Is(err, ErrBadResponse) {
			t.Fatalf("got %v want ErrBadResponse", err)
		}
	})

	t.Run("tampered signature byte", func(t *testing.T) {
		tampered := append([]byte(nil), sA...)
		tampered[len(tampered)-1] ^= 0x01
		ts := serve(t, tampered, sB)
		c := h.newClient(t, ts.URL, batchID, Config{PageSize: 2})
		_, err := c.StampMany(context.Background(), items)
		if !errors.Is(err, ErrBadResponse) {
			t.Fatalf("got %v want ErrBadResponse", err)
		}
	})
}

// ---------------------------------------------------------------------------
// Test: non-positive backoff retries immediately but still honours ctx.
// ---------------------------------------------------------------------------

func TestStampManyNonPositiveBackoff(t *testing.T) {
	item := []Item{{Addr: slotAddr(1)}}

	t.Run("zero and negative retry immediately", func(t *testing.T) {
		for _, d := range []time.Duration{0, -time.Second} {
			h := newHarness(t)
			batchID := e32(21)
			h.insertBatch(t, batchID, 20)
			var total, attempt int64
			ts := httptest.NewServer(countMiddleware(&total, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if atomic.AddInt64(&attempt, 1) == 1 {
					writeErr(w, http.StatusServiceUnavailable, "unavailable")
					return
				}
				h.srv.ServeHTTP(w, r)
			})))
			c := h.newClient(t, ts.URL, batchID, Config{Backoff: func(int) time.Duration { return d }})
			stamps, err := c.StampMany(context.Background(), item)
			ts.Close()
			if err != nil {
				t.Fatalf("backoff %s: StampMany: %v", d, err)
			}
			if len(stamps) != 1 {
				t.Fatalf("backoff %s: got %d stamps want 1", d, len(stamps))
			}
			if got := atomic.LoadInt64(&total); got != 2 {
				t.Fatalf("backoff %s: got %d requests want 2", d, got)
			}
		}
	})

	t.Run("cancelled context with zero backoff", func(t *testing.T) {
		batchID := e32(22)
		ctx, cancel := context.WithCancel(context.Background())
		rt := funcRoundTripper(func(r *http.Request) (*http.Response, error) {
			cancel()
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"error":"unavailable"}`)),
				Request:    r,
			}, nil
		})
		c := mustClient(t, "http://127.0.0.1:1", batchID, Config{HTTPClient: &http.Client{Transport: rt}, Backoff: func(int) time.Duration { return 0 }})
		_, err := c.StampMany(ctx, item)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v want context.Canceled", err)
		}
	})
}

// A parent cancel that lands while the FINAL attempt's error body is read must
// surface as a context error, not ErrUnavailable.
func TestCancelDuringFinalErrorBody(t *testing.T) {
	batchID := e32(24)
	item := []Item{{Addr: swarm.NewAddress(bytes.Repeat([]byte{7}, 32))}}
	ctx, cancel := context.WithCancel(context.Background())
	var calls int64
	rt := funcRoundTripper(func(r *http.Request) (*http.Response, error) {
		n := atomic.AddInt64(&calls, 1)
		var body io.ReadCloser = io.NopCloser(strings.NewReader(`{"error":"unavailable"}`))
		if n == maxAttempts {
			body = &cancelOnRead{cancel: cancel, r: strings.NewReader(`{"error":"unavailable"}`)}
		}
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: body, Request: r}, nil
	})
	c := mustClient(t, "http://127.0.0.1:1", batchID, Config{HTTPClient: &http.Client{Transport: rt}, Backoff: func(int) time.Duration { return 0 }})
	_, err := c.StampMany(ctx, item)
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrUnavailable) {
		t.Fatalf("got %v want context.Canceled and not ErrUnavailable", err)
	}
	if got := atomic.LoadInt64(&calls); got != maxAttempts {
		t.Fatalf("got %d attempts want %d", got, maxAttempts)
	}
}

type cancelOnRead struct {
	cancel func()
	r      io.Reader
}

func (c *cancelOnRead) Read(p []byte) (int, error) { c.cancel(); return c.r.Read(p) }
func (c *cancelOnRead) Close() error               { return nil }

// ---------------------------------------------------------------------------
// Test: a bounded error body is drained before Close so a normal error response
// keeps the connection reusable. The Go 1.27 HTTP/1 transport also drains up to
// 256 KiB after Close, so a ConnState/connection-count test cannot distinguish
// the client's own drain; this instead counts bytes read directly.
// ---------------------------------------------------------------------------

func TestErrorBodyDrain(t *testing.T) {
	batchID := e32(23)
	body := []byte(`{"error":"` + strings.Repeat("x", errorBodyMax+1024) + `"}`)
	var bodyRead int64
	rt := funcRoundTripper(func(r *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode:    http.StatusBadRequest,
			Header:        http.Header{"Content-Type": []string{"application/json"}},
			Body:          &countingReadCloser{r: bytes.NewReader(body), n: &bodyRead},
			ContentLength: int64(len(body)),
			Request:       r,
		}, nil
	})
	c := mustClient(t, "http://127.0.0.1:1", batchID, Config{HTTPClient: &http.Client{Transport: rt}})
	if _, err := c.StampMany(context.Background(), []Item{{Addr: slotAddr(1)}}); err == nil {
		t.Fatal("expected an error")
	}
	if got := atomic.LoadInt64(&bodyRead); got != int64(len(body)) {
		t.Fatalf("read %d of %d error-body bytes; remainder not drained", got, len(body))
	}
}

// ---------------------------------------------------------------------------
// Test (i): secret hygiene.
// ---------------------------------------------------------------------------

func TestNoSecretLeak(t *testing.T) {
	batchID := e32(10)
	addr := slotAddr(1)
	batchHex := hex.EncodeToString(batchID[:])
	addrHex := hex.EncodeToString(addr.Bytes())
	leaks := []string{clientTestSecret, batchHex, addrHex}

	t.Run("all failure classes", func(t *testing.T) {
		statuses := []int{400, 401, 403, 404, 409, 410, 413, 418, 500, 503}
		for _, status := range statuses {
			var buf bytes.Buffer
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				code := "unknown"
				switch status {
				case 409:
					code = "bucket_full"
				case 413:
					code = "too_many_items"
				}
				writeErr(w, status, code)
			}))
			c := mustClient(t, ts.URL, batchID, Config{Logger: slog.New(slog.NewTextHandler(&buf, nil))})
			_, err := c.StampMany(context.Background(), []Item{{Addr: addr}})
			if err == nil {
				t.Fatalf("status %d: expected error", status)
			}
			assertNoLeak(t, status, fmt.Sprintf("err=%v log=%s", err, buf.String()), leaks)
			ts.Close()
		}
	})

	t.Run("bad response body", func(t *testing.T) {
		var buf bytes.Buffer
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, `{"stamps":["`+b64(makeStamp(batchID[:], 0))+`"]}`)
		}))
		defer ts.Close()
		c := mustClient(t, ts.URL, batchID, Config{Logger: slog.New(slog.NewTextHandler(&buf, nil))})
		_, err := c.StampMany(context.Background(), []Item{{Addr: addr}, {Addr: slotAddr(2)}})
		if err == nil {
			t.Fatal("expected error")
		}
		assertNoLeak(t, 0, fmt.Sprintf("err=%v log=%s", err, buf.String()), leaks)
	})

	t.Run("base url userinfo and path", func(t *testing.T) {
		for _, bad := range []string{
			"http://secretuser:secretpass@127.0.0.1:9/secretpath",
			"http://127.0.0.1:9/secretpath",
		} {
			_, err := New(Config{BaseURL: bad, Secret: []byte(clientTestSecret), RegistryID: 1, BatchID: swarm.NewAddress(batchID[:]), Owner: testOwner})
			if err == nil {
				t.Fatalf("%s: expected error", bad)
			}
			msg := err.Error()
			for _, secret := range []string{"secretpass", "secretuser", "secretpath", clientTestSecret} {
				if strings.Contains(msg, secret) {
					t.Fatalf("error leaked %q: %s", secret, msg)
				}
			}
		}
	})
}

func assertNoLeak(t *testing.T, id int, text string, leaks []string) {
	t.Helper()
	for _, leak := range leaks {
		if leak == "" {
			continue
		}
		if strings.Contains(text, leak) {
			t.Fatalf("failure %d leaked %q in %q", id, leak, text)
		}
	}
}

// ---------------------------------------------------------------------------
// Test (j): status mapping table.
// ---------------------------------------------------------------------------

func TestStatusMapping(t *testing.T) {
	batchID := e32(11)
	item := []Item{{Addr: slotAddr(1)}}
	cases := []struct {
		status int
		code   string
		html   bool
		want   error
		reqs   int64
	}{
		{400, "bad_request", false, ErrBadRequest, 1},
		{400, "", false, ErrBadResponse, 1},
		{400, "other", false, ErrBadResponse, 1},
		{400, "", true, ErrBadResponse, 1},
		{401, "", false, ErrUnauthorized, 1},
		{402, "", false, ErrPaymentRequired, 1},
		{402, "payment_required", false, ErrPaymentRequired, 1},
		{402, "", true, ErrPaymentRequired, 1},
		{403, "forbidden", false, ErrForbidden, 1},
		{403, "", false, ErrBadResponse, 1},
		{403, "other", false, ErrBadResponse, 1},
		{404, "batch_unknown", false, ErrBatchUnknown, 1},
		{404, "", false, ErrBadResponse, 1},
		{404, "other", false, ErrBadResponse, 1},
		{404, "", true, ErrBadResponse, 1},
		{409, "bucket_full", false, ErrBucketFull, 1},
		{409, "id_conflict", false, ErrIDConflict, 1},
		{409, "weird", false, ErrBadResponse, 1},
		{410, "batch_expired", false, ErrBatchExpired, 1},
		{410, "", false, ErrBadResponse, 1},
		{410, "other", false, ErrBadResponse, 1},
		{413, "too_many_items", false, ErrTooManyItems, 1},
		{413, "body_too_large", false, ErrTooManyItems, 1},
		{413, "", false, ErrBadResponse, 1},
		{413, "other", false, ErrBadResponse, 1},
		{418, "teapot", false, ErrBadResponse, 1},
		{422, "unprocessable", false, ErrBadResponse, 1},
		{429, "too_many_requests", false, ErrBadResponse, 1},
		{500, "unavailable", false, ErrUnavailable, 3},
		{502, "unavailable", false, ErrUnavailable, 3},
		{503, "unavailable", false, ErrUnavailable, 3},
		{504, "unavailable", false, ErrUnavailable, 3},
	}
	for _, tc := range cases {
		name := fmt.Sprintf("%d/%s/html=%v", tc.status, tc.code, tc.html)
		t.Run(name, func(t *testing.T) {
			var reqs int64
			ts := httptest.NewServer(countMiddleware(&reqs, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.html {
					w.Header().Set("Content-Type", "text/html")
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, "<html><body>not found</body></html>")
					return
				}
				writeErr(w, tc.status, tc.code)
			})))
			defer ts.Close()
			c := mustClient(t, ts.URL, batchID, Config{})
			_, err := c.StampMany(context.Background(), item)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v want %v", err, tc.want)
			}
			if got := atomic.LoadInt64(&reqs); got != tc.reqs {
				t.Fatalf("got %d requests want %d", got, tc.reqs)
			}
		})
	}
}

// TestStampManyUnwiredStampsRoute proves a generic NON-JSON 404 (the stamps
// route not wired: Stamps == nil) is a protocol mismatch, not a permanent batch
// failure, and is not retried.
func TestStampManyUnwiredStampsRoute(t *testing.T) {
	batchID := e32(15)
	srv, err := controlplane.NewInternalFeedServer(&controlplane.FeedSigner{}, &controlplane.PublicationBinder{}, []byte(clientTestSecret), nil)
	if err != nil {
		t.Fatalf("new internal server: %v", err)
	}
	var reqs int64
	ts := httptest.NewServer(countMiddleware(&reqs, srv))
	defer ts.Close()
	c := mustClient(t, ts.URL, batchID, Config{})
	_, err = c.StampMany(context.Background(), []Item{{Addr: slotAddr(1)}})
	if !errors.Is(err, ErrBadResponse) {
		t.Fatalf("got %v want ErrBadResponse", err)
	}
	if got := atomic.LoadInt64(&reqs); got != 1 {
		t.Fatalf("got %d requests want 1", got)
	}
}

// ---------------------------------------------------------------------------
// Test (k): New validation.
// ---------------------------------------------------------------------------

func TestNewValidation(t *testing.T) {
	batchID := e32(12)
	ok := Config{BaseURL: "http://127.0.0.1:1", Secret: []byte("s"), RegistryID: 1, BatchID: swarm.NewAddress(batchID[:]), Owner: testOwner}
	if _, err := New(ok); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	bad := []struct {
		name string
		cfg  Config
	}{
		{"userinfo", Config{BaseURL: "http://u:p@127.0.0.1:1", Secret: []byte("s"), RegistryID: 1, BatchID: swarm.NewAddress(batchID[:]), Owner: testOwner}},
		{"path", Config{BaseURL: "http://127.0.0.1:1/x", Secret: []byte("s"), RegistryID: 1, BatchID: swarm.NewAddress(batchID[:]), Owner: testOwner}},
		{"query", Config{BaseURL: "http://127.0.0.1:1?x=1", Secret: []byte("s"), RegistryID: 1, BatchID: swarm.NewAddress(batchID[:]), Owner: testOwner}},
		{"fragment", Config{BaseURL: "http://127.0.0.1:1#x", Secret: []byte("s"), RegistryID: 1, BatchID: swarm.NewAddress(batchID[:]), Owner: testOwner}},
		{"ftp", Config{BaseURL: "ftp://127.0.0.1:1", Secret: []byte("s"), RegistryID: 1, BatchID: swarm.NewAddress(batchID[:]), Owner: testOwner}},
		{"empty url", Config{BaseURL: "", Secret: []byte("s"), RegistryID: 1, BatchID: swarm.NewAddress(batchID[:]), Owner: testOwner}},
		{"empty secret", Config{BaseURL: "http://127.0.0.1:1", Secret: nil, RegistryID: 1, BatchID: swarm.NewAddress(batchID[:]), Owner: testOwner}},
		{"registry 0", Config{BaseURL: "http://127.0.0.1:1", Secret: []byte("s"), RegistryID: 0, BatchID: swarm.NewAddress(batchID[:]), Owner: testOwner}},
		{"zero batch", Config{BaseURL: "http://127.0.0.1:1", Secret: []byte("s"), RegistryID: 1, BatchID: swarm.ZeroAddress, Owner: testOwner}},
		{"zero-valued batch", Config{BaseURL: "http://127.0.0.1:1", Secret: []byte("s"), RegistryID: 1, BatchID: swarm.NewAddress(make([]byte, 32)), Owner: testOwner}},
		{"zero owner", Config{BaseURL: "http://127.0.0.1:1", Secret: []byte("s"), RegistryID: 1, BatchID: swarm.NewAddress(batchID[:])}},
		{"page 2049", Config{BaseURL: "http://127.0.0.1:1", Secret: []byte("s"), RegistryID: 1, BatchID: swarm.NewAddress(batchID[:]), Owner: testOwner, PageSize: 2049}},
		{"page -1", Config{BaseURL: "http://127.0.0.1:1", Secret: []byte("s"), RegistryID: 1, BatchID: swarm.NewAddress(batchID[:]), Owner: testOwner, PageSize: -1}},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.cfg); err == nil {
				t.Fatalf("expected error")
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Test (l): Stamp() single-chunk semantics.
// ---------------------------------------------------------------------------

func TestStampSingle(t *testing.T) {
	var _ chunkstore.Stamper = (*Client)(nil)
	h := newHarness(t)
	batchID := e32(13)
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

	addr := slotAddr(1)
	idSent := func() *string {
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
			t.Fatalf("captured %d items want 1", len(req.Items))
		}
		return req.Items[0].ID
	}

	t.Run("zero id sends no id", func(t *testing.T) {
		if _, err := c.Stamp(context.Background(), addr, swarm.ZeroAddress); err != nil {
			t.Fatalf("Stamp: %v", err)
		}
		if id := idSent(); id != nil {
			t.Fatalf("zero id must be omitted, got %q", *id)
		}
	})

	t.Run("id == addr sends no id", func(t *testing.T) {
		if _, err := c.Stamp(context.Background(), addr, addr); err != nil {
			t.Fatalf("Stamp: %v", err)
		}
		if id := idSent(); id != nil {
			t.Fatalf("id == addr must be omitted, got %q", *id)
		}
	})

	t.Run("distinct id is sent and gets a different slot", func(t *testing.T) {
		omitted, err := c.Stamp(context.Background(), addr, swarm.ZeroAddress)
		if err != nil {
			t.Fatalf("omitted: %v", err)
		}
		distinct := slotAddr(99)
		withID, err := c.Stamp(context.Background(), addr, distinct)
		if err != nil {
			t.Fatalf("distinct: %v", err)
		}
		if id := idSent(); id == nil || *id != hex.EncodeToString(distinct.Bytes()) {
			t.Fatalf("distinct id not sent correctly: %v", id)
		}
		s0, s1 := stampSlot(t, omitted), stampSlot(t, withID)
		if s0[0] != s1[0] {
			t.Fatalf("same addr must share a bucket: %v vs %v", s0, s1)
		}
		if s0[1] == s1[1] {
			t.Fatalf("distinct id must get a distinct index: %v", s0)
		}
	})
}

func TestStampManyEmpty(t *testing.T) {
	batchID := e32(14)
	var reqs int64
	ts := httptest.NewServer(countMiddleware(&reqs, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("empty input must not send a request")
	})))
	defer ts.Close()
	c := mustClient(t, ts.URL, batchID, Config{})
	stamps, err := c.StampMany(context.Background(), nil)
	if err != nil {
		t.Fatalf("StampMany(nil): %v", err)
	}
	if len(stamps) != 0 {
		t.Fatalf("got %d stamps want 0", len(stamps))
	}
	if got := atomic.LoadInt64(&reqs); got != 0 {
		t.Fatalf("got %d requests want 0", got)
	}
}

// ---------------------------------------------------------------------------
// Helpers.
// ---------------------------------------------------------------------------

func mustClient(t *testing.T, baseURL string, batchID [32]byte, cfg Config) *Client {
	t.Helper()
	cfg.BaseURL = baseURL
	cfg.Secret = []byte(clientTestSecret)
	cfg.RegistryID = 1
	cfg.BatchID = swarm.NewAddress(batchID[:])
	if cfg.Owner == (common.Address{}) {
		cfg.Owner = testOwner
	}
	if cfg.Backoff == nil {
		cfg.Backoff = func(int) time.Duration { return time.Millisecond }
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return c
}

func makeStamp(batch []byte, index uint64) []byte {
	b := make([]byte, postage.StampSize)
	copy(b[:32], batch)
	binary.BigEndian.PutUint64(b[32:40], index)
	return b
}

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

func quote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func writeErr(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if code == "" {
		return
	}
	_, _ = io.WriteString(w, `{"error":`+quote(code)+`}`)
}

func countMiddleware(counter *int64, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(counter, 1)
		next.ServeHTTP(w, r)
	})
}

// funcRoundTripper adapts a function to http.RoundTripper for tests that need a
// synthetic response.
type funcRoundTripper func(*http.Request) (*http.Response, error)

func (f funcRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// countingReadCloser counts bytes read from an in-memory body.
type countingReadCloser struct {
	r io.Reader
	n *int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	atomic.AddInt64(c.n, int64(n))
	return n, err
}

func (c *countingReadCloser) Close() error { return nil }

// hijackDropper forwards the first request to the real handler (which commits
// reservations) but then closes the connection without sending the response.
type hijackDropper struct {
	next http.Handler
	seen int32
}

func (h *hijackDropper) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if atomic.AddInt32(&h.seen, 1) == 1 {
		dw := &bufferingWriter{ResponseWriter: w}
		h.next.ServeHTTP(dw, r)
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
			}
		}
		return
	}
	h.next.ServeHTTP(w, r)
}

type bufferingWriter struct {
	http.ResponseWriter
}

func (b *bufferingWriter) WriteHeader(int) {}
func (b *bufferingWriter) Write(p []byte) (int, error) {
	return len(p), nil
}
