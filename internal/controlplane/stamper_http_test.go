package controlplane

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// stampWorld is a real SQLite-backed fixture: an encrypted feed key on a
// provisioned registry, a real stamper.Service sharing the store's write gate,
// and the internal HTTP server with Stamps wired.
type stampWorld struct {
	store    *Store
	service  *Service
	stamper  *stamper.Service
	srv      *InternalFeedServer
	registry Registry
	key      *ecdsa.PrivateKey
	owner    []byte
	gate     *sync.Mutex
}

func newStampWorld(t *testing.T) *stampWorld {
	t.Helper()
	ctx := context.Background()
	store := newFileBackedProvisioningStore(t)
	user := seedProvisioningOwner(t, store)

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
	ownerHex := "0x" + hex.EncodeToString(addr)
	cipher := newTestFeedKeyCipherForStore(t)
	reg, err := store.CreateRegistry(ctx, Registry{
		Slug: "stampreg", Host: "stampreg.test", ENSName: "stampreg.eth",
		OwnerUserID: user.ID, FeedOwnerAddress: ownerHex, DefaultStampBatchID: "batch-1",
		AnonymousPull: true,
	}, cipher, raw)
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	service := &Service{Store: store, FeedKeys: cipher}
	gate := &sync.Mutex{}
	store.WriteGate = gate
	st := stamper.NewService(store.DB, stamper.Options{
		Keys:      &FeedKeySource{Service: service},
		WriteGate: gate,
	})
	srv, err := NewInternalFeedServer(&FeedSigner{}, &PublicationBinder{}, []byte(testInternalSecret), nil)
	if err != nil {
		t.Fatalf("new internal server: %v", err)
	}
	srv.Stamps = st
	return &stampWorld{
		store: store, service: service, stamper: st, srv: srv,
		registry: reg, key: key, owner: addr, gate: gate,
	}
}

// insertStampBatch inserts a stamp_batches row directly (test fixture).
func insertStampBatch(t *testing.T, db *sql.DB, batchID [32]byte, registryID int64, depth uint8, expires *time.Time) {
	t.Helper()
	var exp any
	if expires != nil {
		exp = expires.UTC().Format(time.RFC3339)
	}
	if _, err := db.Exec(`insert into stamp_batches
		(batch_id, registry_id, depth, bucket_depth, immutable, expires_at, created_at)
		values (?, ?, ?, 16, 1, ?, '2026-01-01T00:00:00Z')`, batchID[:], registryID, depth, exp); err != nil {
		t.Fatalf("insert batch: %v", err)
	}
}

func countStampItems(t *testing.T, db *sql.DB, batchID [32]byte) int {
	t.Helper()
	var n int
	if err := db.QueryRow(`select count(*) from stamp_items where batch_id = ?`, batchID[:]).Scan(&n); err != nil {
		t.Fatalf("count stamp_items: %v", err)
	}
	return n
}

// bucketAddr builds an address whose 16-bit bucket is bucket (toBucket(16,x)
// == bucket) and whose tag differentiates addresses in one bucket.
func bucketAddr(bucket, tag uint16) [32]byte {
	var a [32]byte
	binary.BigEndian.PutUint16(a[0:], bucket)
	binary.BigEndian.PutUint16(a[2:], tag)
	return a
}

func hexAddr(a [32]byte) string { return hex.EncodeToString(a[:]) }

type stampItemJSON struct {
	Addr string `json:"addr"`
	ID   string `json:"id,omitempty"`
}

type stampReqJSON struct {
	RegistryID int64           `json:"registry_id"`
	BatchID    string          `json:"batch_id"`
	Items      []stampItemJSON `json:"items"`
}

func mustStampBody(t *testing.T, req stampReqJSON) string {
	t.Helper()
	b, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return string(b)
}

func postStamps(t *testing.T, srv http.Handler, secret, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, publish.InternalStampsPath, strings.NewReader(body))
	if secret != "" {
		req.Header.Set(publish.InternalAuthHeader, secret)
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func decodeStampBody(t *testing.T, rec *httptest.ResponseRecorder) [][]byte {
	t.Helper()
	var resp stampResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response %q: %v", rec.Body.String(), err)
	}
	out := make([][]byte, len(resp.Stamps))
	for i, s := range resp.Stamps {
		raw, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			t.Fatalf("stamp %d base64: %v", i, err)
		}
		out[i] = raw
	}
	return out
}

// stampSlot decodes (bucket, within-bucket index) from a serialised stamp.
func stampSlot(t *testing.T, raw []byte) [2]uint32 {
	t.Helper()
	var s postage.Stamp
	if err := s.UnmarshalBinary(raw); err != nil {
		t.Fatalf("unmarshal stamp: %v", err)
	}
	b, idx := postage.BucketIndexFromBytes(s.Index())
	return [2]uint32{b, idx}
}

// oracleValidate stamp uses Bee's own postage package as the oracle.
func oracleValidateStamp(t *testing.T, raw []byte, addr [32]byte, owner, batchID []byte, depth, bucketDepth uint8) {
	t.Helper()
	if len(raw) != postage.StampSize {
		t.Fatalf("stamp length %d, want %d", len(raw), postage.StampSize)
	}
	var s postage.Stamp
	if err := s.UnmarshalBinary(raw); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !bytes.Equal(s.BatchID(), batchID) {
		t.Fatal("batch ID mismatch")
	}
	rec, err := postage.RecoverBatchOwner(swarm.NewAddress(addr[:]), &s)
	if err != nil {
		t.Fatalf("recover owner: %v", err)
	}
	if !bytes.Equal(rec, owner) {
		t.Fatal("recovered owner mismatch")
	}
	if err := s.Valid(swarm.NewAddress(addr[:]), owner, depth, bucketDepth, true); err != nil {
		t.Fatalf("stamp.Valid: %v", err)
	}
}

func TestStampHTTPHappyPathOracleAndOrder(t *testing.T) {
	w := newStampWorld(t)
	batchID := e32(1)
	const depth = uint8(20)
	insertStampBatch(t, w.store.DB, batchID, w.registry.ID, depth, nil)

	// Distinct buckets so a reordering would fail Bee's bucket check.
	addrs := [][32]byte{bucketAddr(0, 1), bucketAddr(1, 2), bucketAddr(2, 3), bucketAddr(3, 4), bucketAddr(4, 5)}
	items := make([]stampItemJSON, len(addrs))
	for i, a := range addrs {
		items[i] = stampItemJSON{Addr: hexAddr(a)}
	}
	body := mustStampBody(t, stampReqJSON{RegistryID: w.registry.ID, BatchID: hexAddr(batchID), Items: items})
	rec := postStamps(t, w.srv, testInternalSecret, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d want 200: %s", rec.Code, rec.Body.String())
	}
	stamps := decodeStampBody(t, rec)
	if len(stamps) != len(addrs) {
		t.Fatalf("got %d stamps want %d", len(stamps), len(addrs))
	}
	for i := range stamps {
		oracleValidateStamp(t, stamps[i], addrs[i], w.owner, batchID[:], depth, 16)
	}
	if n := countStampItems(t, w.store.DB, batchID); n != len(addrs) {
		t.Fatalf("stamp_items count = %d, want %d", n, len(addrs))
	}
}

func TestStampHTTPErrorStatuses(t *testing.T) {
	w := newStampWorld(t)
	ctx := context.Background()

	batchOK := e32(10)
	insertStampBatch(t, w.store.DB, batchOK, w.registry.ID, 20, nil)
	a1 := bucketAddr(100, 1)

	t.Run("forbidden", func(t *testing.T) {
		body := mustStampBody(t, stampReqJSON{RegistryID: w.registry.ID + 7777, BatchID: hexAddr(batchOK),
			Items: []stampItemJSON{{Addr: hexAddr(a1)}}})
		rec := postStamps(t, w.srv, testInternalSecret, body)
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "forbidden") {
			t.Fatalf("got %d %s want 403 forbidden", rec.Code, rec.Body.String())
		}
	})

	t.Run("batch_unknown", func(t *testing.T) {
		body := mustStampBody(t, stampReqJSON{RegistryID: w.registry.ID, BatchID: hexAddr(e32(9999)),
			Items: []stampItemJSON{{Addr: hexAddr(a1)}}})
		rec := postStamps(t, w.srv, testInternalSecret, body)
		if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "batch_unknown") {
			t.Fatalf("got %d %s want 404 batch_unknown", rec.Code, rec.Body.String())
		}
	})

	t.Run("batch_expired", func(t *testing.T) {
		expired := e32(11)
		past := time.Now().Add(-time.Hour)
		insertStampBatch(t, w.store.DB, expired, w.registry.ID, 20, &past)
		body := mustStampBody(t, stampReqJSON{RegistryID: w.registry.ID, BatchID: hexAddr(expired),
			Items: []stampItemJSON{{Addr: hexAddr(a1)}}})
		rec := postStamps(t, w.srv, testInternalSecret, body)
		if rec.Code != http.StatusGone || !strings.Contains(rec.Body.String(), "batch_expired") {
			t.Fatalf("got %d %s want 410 batch_expired", rec.Code, rec.Body.String())
		}
	})

	t.Run("bucket_full reserves nothing", func(t *testing.T) {
		full := e32(12)
		insertStampBatch(t, w.store.DB, full, w.registry.ID, 17, nil) // upper bound 2 per bucket
		before := countStampItems(t, w.store.DB, full)
		items := []stampItemJSON{
			{Addr: hexAddr(bucketAddr(500, 1))},
			{Addr: hexAddr(bucketAddr(500, 2))},
			{Addr: hexAddr(bucketAddr(500, 3))}, // third in a 2-slot bucket
		}
		body := mustStampBody(t, stampReqJSON{RegistryID: w.registry.ID, BatchID: hexAddr(full), Items: items})
		rec := postStamps(t, w.srv, testInternalSecret, body)
		if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "bucket_full") {
			t.Fatalf("got %d %s want 409 bucket_full", rec.Code, rec.Body.String())
		}
		if after := countStampItems(t, w.store.DB, full); after != before {
			t.Fatalf("failed bucket_full reserved rows: before=%d after=%d", before, after)
		}
	})

	t.Run("id_conflict", func(t *testing.T) {
		conflict := e32(13)
		insertStampBatch(t, w.store.DB, conflict, w.registry.ID, 20, nil)
		addrA := bucketAddr(600, 1)
		addrB := bucketAddr(601, 1)
		id := bucketAddr(700, 7)
		first := mustStampBody(t, stampReqJSON{RegistryID: w.registry.ID, BatchID: hexAddr(conflict),
			Items: []stampItemJSON{{Addr: hexAddr(addrA), ID: hexAddr(id)}}})
		if rec := postStamps(t, w.srv, testInternalSecret, first); rec.Code != http.StatusOK {
			t.Fatalf("seed stamp: got %d %s", rec.Code, rec.Body.String())
		}
		second := mustStampBody(t, stampReqJSON{RegistryID: w.registry.ID, BatchID: hexAddr(conflict),
			Items: []stampItemJSON{{Addr: hexAddr(addrB), ID: hexAddr(id)}}})
		rec := postStamps(t, w.srv, testInternalSecret, second)
		if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "id_conflict") {
			t.Fatalf("got %d %s want 409 id_conflict", rec.Code, rec.Body.String())
		}
	})

	t.Run("too_many_items", func(t *testing.T) {
		items := make([]stampItemJSON, stamper.MaxItemsPerRequest+1)
		for i := range items {
			items[i] = stampItemJSON{Addr: hexAddr(bucketAddr(uint16(i%65535), 1))}
		}
		body := mustStampBody(t, stampReqJSON{RegistryID: w.registry.ID, BatchID: hexAddr(batchOK), Items: items})
		rec := postStamps(t, w.srv, testInternalSecret, body)
		if rec.Code != http.StatusRequestEntityTooLarge || !strings.Contains(rec.Body.String(), "too_many_items") {
			t.Fatalf("got %d %s want 413 too_many_items", rec.Code, rec.Body.String())
		}
	})

	t.Run("unavailable key source (no feed key)", func(t *testing.T) {
		nokey, err := w.store.CreateRegistry(ctx, Registry{
			Slug: "nokey", Host: "nokey.test", ENSName: "", OwnerUserID: w.registry.OwnerUserID,
			FeedOwnerAddress: "0x" + strings.Repeat("ab", 20), DefaultStampBatchID: "batch-1",
		}, nil, nil)
		if err != nil {
			t.Fatalf("create keyless registry: %v", err)
		}
		nb := e32(14)
		insertStampBatch(t, w.store.DB, nb, nokey.ID, 20, nil)
		body := mustStampBody(t, stampReqJSON{RegistryID: nokey.ID, BatchID: hexAddr(nb),
			Items: []stampItemJSON{{Addr: hexAddr(a1)}}})
		rec := postStamps(t, w.srv, testInternalSecret, body)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("got %d %s want 503", rec.Code, rec.Body.String())
		}
		if rec.Body.String() != "{\"error\":\"unavailable\"}\n" {
			t.Fatalf("503 body must be only the code, got %q", rec.Body.String())
		}
	})

	t.Run("unavailable closed DB", func(t *testing.T) {
		closed := newStampWorld(t)
		cb := e32(15)
		insertStampBatch(t, closed.store.DB, cb, closed.registry.ID, 20, nil)
		body := mustStampBody(t, stampReqJSON{RegistryID: closed.registry.ID, BatchID: hexAddr(cb),
			Items: []stampItemJSON{{Addr: hexAddr(a1)}}})
		if err := closed.store.DB.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		rec := postStamps(t, closed.srv, testInternalSecret, body)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("got %d %s want 503", rec.Code, rec.Body.String())
		}
		if rec.Body.String() != "{\"error\":\"unavailable\"}\n" {
			t.Fatalf("503 body must be only the code, got %q", rec.Body.String())
		}
	})
}

func TestStampHTTPBadRequest(t *testing.T) {
	w := newStampWorld(t)
	batchID := e32(20)
	insertStampBatch(t, w.store.DB, batchID, w.registry.ID, 20, nil)
	good := hexAddr(bucketAddr(1, 1))
	bid := hexAddr(batchID)

	cases := map[string]string{
		"bad json":        `not json`,
		"duplicate key":   fmt.Sprintf(`{"registry_id":%d,"batch_id":"%s","items":[],"registry_id":%d}`, w.registry.ID, bid, w.registry.ID),
		"unknown field":   fmt.Sprintf(`{"registry_id":%d,"batch_id":"%s","items":[],"extra":true}`, w.registry.ID, bid),
		"short addr":      fmt.Sprintf(`{"registry_id":%d,"batch_id":"%s","items":[{"addr":"abcd"}]}`, w.registry.ID, bid),
		"long addr":       fmt.Sprintf(`{"registry_id":%d,"batch_id":"%s","items":[{"addr":"%s00"}]}`, w.registry.ID, bid, good),
		"non-hex addr":    fmt.Sprintf(`{"registry_id":%d,"batch_id":"%s","items":[{"addr":"%s"}]}`, w.registry.ID, bid, strings.Repeat("z", 64)),
		"bad batch_id":    fmt.Sprintf(`{"registry_id":%d,"batch_id":"zz","items":[{"addr":"%s"}]}`, w.registry.ID, good),
		"registry_id 0":   fmt.Sprintf(`{"registry_id":0,"batch_id":"%s","items":[{"addr":"%s"}]}`, bid, good),
		"registry_id neg": fmt.Sprintf(`{"registry_id":-1,"batch_id":"%s","items":[{"addr":"%s"}]}`, bid, good),
		"missing items":   fmt.Sprintf(`{"registry_id":%d,"batch_id":"%s"}`, w.registry.ID, bid),
	}
	for name, body := range cases {
		rec := postStamps(t, w.srv, testInternalSecret, body)
		if rec.Code != http.StatusBadRequest || rec.Body.String() != "{\"error\":\"bad_request\"}\n" {
			t.Fatalf("%s: got %d %q want 400 bad_request", name, rec.Code, rec.Body.String())
		}
	}
}

func TestStampHTTPBodyTooLargeDoesNotInvokeStamper(t *testing.T) {
	w := newStampWorld(t)
	batchID := e32(30)
	insertStampBatch(t, w.store.DB, batchID, w.registry.ID, 20, nil)
	// Close the DB so any stamper invocation would be a 503; a 413 proves the
	// body bound rejected the request before the stamper ran.
	if err := w.store.DB.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	huge := strings.Repeat("a", internalStampsBodyLimit+1)
	rec := postStamps(t, w.srv, testInternalSecret, huge)
	if rec.Code != http.StatusRequestEntityTooLarge || rec.Body.String() != "{\"error\":\"body_too_large\"}\n" {
		t.Fatalf("got %d %q want 413 body_too_large", rec.Code, rec.Body.String())
	}
}

func TestStampHTTPCredentialsGenericBare401(t *testing.T) {
	w := newStampWorld(t)
	batchID := e32(40)
	insertStampBatch(t, w.store.DB, batchID, w.registry.ID, 20, nil)
	body := mustStampBody(t, stampReqJSON{RegistryID: w.registry.ID, BatchID: hexAddr(batchID),
		Items: []stampItemJSON{{Addr: hexAddr(bucketAddr(2, 1))}}})

	check := func(name string, rec *httptest.ResponseRecorder) {
		t.Helper()
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s: got %d want 401", name, rec.Code)
		}
		if rec.Body.Len() != 0 {
			t.Fatalf("%s: 401 body must be empty, got %q", name, rec.Body.String())
		}
	}

	check("missing", postStamps(t, w.srv, "", body))
	check("wrong", postStamps(t, w.srv, "wrong-secret", body))
	check("whitespace-padded", postStamps(t, w.srv, " "+testInternalSecret, body))

	dup := httptest.NewRequest(http.MethodPost, publish.InternalStampsPath, strings.NewReader(body))
	dup.Header.Add(publish.InternalAuthHeader, testInternalSecret)
	dup.Header.Add(publish.InternalAuthHeader, testInternalSecret)
	dupRec := httptest.NewRecorder()
	w.srv.ServeHTTP(dupRec, dup)
	check("duplicate", dupRec)
}

func TestStampHTTPIDSemantics(t *testing.T) {
	w := newStampWorld(t)
	a := bucketAddr(900, 1)

	t.Run("id omitted reuses slot", func(t *testing.T) {
		b := e32(50)
		insertStampBatch(t, w.store.DB, b, w.registry.ID, 20, nil)
		one := mustStampBody(t, stampReqJSON{RegistryID: w.registry.ID, BatchID: hexAddr(b),
			Items: []stampItemJSON{{Addr: hexAddr(a)}}})
		two := one
		first := postStamps(t, w.srv, testInternalSecret, one)
		second := postStamps(t, w.srv, testInternalSecret, two)
		if first.Code != 200 || second.Code != 200 {
			t.Fatalf("codes %d %d", first.Code, second.Code)
		}
		s1 := stampSlot(t, decodeStampBody(t, first)[0])
		s2 := stampSlot(t, decodeStampBody(t, second)[0])
		if s1 != s2 {
			t.Fatalf("omitted id must reuse the slot: %v vs %v", s1, s2)
		}
		if n := countStampItems(t, w.store.DB, b); n != 1 {
			t.Fatalf("reuse wrote a new row: count=%d", n)
		}
	})

	t.Run("explicit id == addr equals omitted", func(t *testing.T) {
		omittedBatch := e32(51)
		explicitBatch := e32(52)
		insertStampBatch(t, w.store.DB, omittedBatch, w.registry.ID, 20, nil)
		insertStampBatch(t, w.store.DB, explicitBatch, w.registry.ID, 20, nil)
		omitted := postStamps(t, w.srv, testInternalSecret, mustStampBody(t, stampReqJSON{
			RegistryID: w.registry.ID, BatchID: hexAddr(omittedBatch), Items: []stampItemJSON{{Addr: hexAddr(a)}}}))
		explicit := postStamps(t, w.srv, testInternalSecret, mustStampBody(t, stampReqJSON{
			RegistryID: w.registry.ID, BatchID: hexAddr(explicitBatch), Items: []stampItemJSON{{Addr: hexAddr(a), ID: hexAddr(a)}}}))
		if omitted.Code != 200 || explicit.Code != 200 {
			t.Fatalf("codes %d %d", omitted.Code, explicit.Code)
		}
		if stampSlot(t, decodeStampBody(t, omitted)[0]) != stampSlot(t, decodeStampBody(t, explicit)[0]) {
			t.Fatal("explicit id == addr must equal omitted")
		}
	})

	t.Run("soc pair distinct indexes same bucket", func(t *testing.T) {
		b := e32(53)
		insertStampBatch(t, w.store.DB, b, w.registry.ID, 20, nil)
		id2 := bucketAddr(901, 2)
		rec := postStamps(t, w.srv, testInternalSecret, mustStampBody(t, stampReqJSON{
			RegistryID: w.registry.ID, BatchID: hexAddr(b),
			Items: []stampItemJSON{{Addr: hexAddr(a), ID: hexAddr(a)}, {Addr: hexAddr(a), ID: hexAddr(id2)}}}))
		if rec.Code != 200 {
			t.Fatalf("got %d %s", rec.Code, rec.Body.String())
		}
		stamps := decodeStampBody(t, rec)
		s0, s1 := stampSlot(t, stamps[0]), stampSlot(t, stamps[1])
		if s0[0] != s1[0] {
			t.Fatalf("same addr must share a bucket: %v vs %v", s0, s1)
		}
		if s0[1] == s1[1] {
			t.Fatalf("distinct SOC ids must get distinct indexes: %v", s0)
		}
	})
}

func TestStampHTTPPagingAndEmpty(t *testing.T) {
	w := newStampWorld(t)
	batchID := e32(60)
	insertStampBatch(t, w.store.DB, batchID, w.registry.ID, 20, nil)

	items := make([]stampItemJSON, stamper.MaxItemsPerRequest)
	for i := range items {
		items[i] = stampItemJSON{Addr: hexAddr(bucketAddr(uint16(i), 1))}
	}
	rec := postStamps(t, w.srv, testInternalSecret, mustStampBody(t, stampReqJSON{
		RegistryID: w.registry.ID, BatchID: hexAddr(batchID), Items: items}))
	if rec.Code != 200 {
		t.Fatalf("2048 items: got %d %s", rec.Code, rec.Body.String())
	}
	if got := len(decodeStampBody(t, rec)); got != stamper.MaxItemsPerRequest {
		t.Fatalf("got %d stamps want %d", got, stamper.MaxItemsPerRequest)
	}

	over := postStamps(t, w.srv, testInternalSecret, mustStampBody(t, stampReqJSON{
		RegistryID: w.registry.ID, BatchID: hexAddr(batchID),
		Items: append(items, stampItemJSON{Addr: hexAddr(bucketAddr(65534, 1))})}))
	if over.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("2049 items: got %d want 413", over.Code)
	}

	empty := postStamps(t, w.srv, testInternalSecret, mustStampBody(t, stampReqJSON{
		RegistryID: w.registry.ID, BatchID: hexAddr(batchID), Items: []stampItemJSON{}}))
	if empty.Code != 200 {
		t.Fatalf("empty items: got %d %s", empty.Code, empty.Body.String())
	}
	if empty.Body.String() != "{\"stamps\":[]}\n" {
		t.Fatalf("empty items body = %q", empty.Body.String())
	}
}

// A full page of SOC-style items (explicit id) is about 148 bytes of JSON each,
// so 2048 of them must fit the body limit: the client pages at 2048.
func TestStampHTTPFullPageWithExplicitIDs(t *testing.T) {
	w := newStampWorld(t)
	batchID := e32(61)
	insertStampBatch(t, w.store.DB, batchID, w.registry.ID, 20, nil)

	items := make([]stampItemJSON, stamper.MaxItemsPerRequest)
	for i := range items {
		a := bucketAddr(uint16(i), 1)
		id := bucketAddr(uint16(i), 2)
		items[i] = stampItemJSON{Addr: hexAddr(a), ID: hexAddr(id)}
	}
	body := mustStampBody(t, stampReqJSON{RegistryID: w.registry.ID, BatchID: hexAddr(batchID), Items: items})
	if len(body) <= 256*1024 {
		t.Fatalf("test body is only %d bytes: it no longer exercises the old 256 KiB limit", len(body))
	}
	rec := postStamps(t, w.srv, testInternalSecret, body)
	if rec.Code != 200 {
		t.Fatalf("2048 items with explicit ids (%d bytes): got %d %s", len(body), rec.Code, rec.Body.String())
	}
	if got := len(decodeStampBody(t, rec)); got != stamper.MaxItemsPerRequest {
		t.Fatalf("got %d stamps want %d", got, stamper.MaxItemsPerRequest)
	}
}

func TestStampHTTPNoLeakAndMethodRestrictions(t *testing.T) {
	w := newStampWorld(t)
	batchID := e32(70)
	insertStampBatch(t, w.store.DB, batchID, w.registry.ID, 20, nil)
	a := bucketAddr(1234, 5)

	var buf bytes.Buffer
	w.srv.Logger = slog.New(slog.NewTextHandler(&buf, nil))
	body := mustStampBody(t, stampReqJSON{RegistryID: w.registry.ID, BatchID: hexAddr(batchID),
		Items: []stampItemJSON{{Addr: hexAddr(a)}}})
	if err := w.store.DB.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	rec := postStamps(t, w.srv, testInternalSecret, body)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("got %d %s want 503", rec.Code, rec.Body.String())
	}
	logs := buf.String()
	for _, secret := range []string{hexAddr(a), hexAddr(batchID), testInternalSecret} {
		if strings.Contains(logs, secret) {
			t.Fatalf("logs leaked %q: %s", secret, logs)
		}
	}
	if strings.Contains(rec.Body.String(), hexAddr(a)) || strings.Contains(rec.Body.String(), hexAddr(batchID)) {
		t.Fatalf("response leaked request material: %s", rec.Body.String())
	}

	// A configured stamps route rejects non-POST with 405 and Allow: POST.
	getReq := httptest.NewRequest(http.MethodGet, publish.InternalStampsPath, nil)
	getReq.Header.Set(publish.InternalAuthHeader, testInternalSecret)
	getRec := httptest.NewRecorder()
	w.srv.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusMethodNotAllowed || getRec.Header().Get("Allow") != "POST" {
		t.Fatalf("GET stamps: got %d Allow=%q want 405 POST", getRec.Code, getRec.Header().Get("Allow"))
	}
}

func TestStampsRouteNilStampsIs404AndOthersWork(t *testing.T) {
	srv, err := newTestInternalServer(&FeedSigner{})
	if err != nil {
		t.Fatal(err)
	}
	// Stamps nil: the route is unknown for every method.
	for _, m := range []string{http.MethodPost, http.MethodGet, http.MethodPut} {
		req := httptest.NewRequest(m, publish.InternalStampsPath, strings.NewReader(`{}`))
		req.Header.Set(publish.InternalAuthHeader, testInternalSecret)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s stamps with nil Stamps: got %d want 404", m, rec.Code)
		}
	}
	// The existing routes are unchanged: missing credential -> 401; GET -> 405.
	if rec := postFeedUpdate(t, srv, publish.InternalFeedUpdatePathV2, "", `{}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("feed-updates missing credential: got %d want 401", rec.Code)
	}
	getReq := httptest.NewRequest(http.MethodGet, publish.InternalFeedUpdatePathV2, nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, getReq)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("feed-updates GET: got %d want 405", rec.Code)
	}
}

// e32 builds a distinct 32-byte value from a small integer (tail bytes).
func e32(v int) [32]byte {
	var a [32]byte
	binary.BigEndian.PutUint64(a[24:], uint64(v))
	return a
}
