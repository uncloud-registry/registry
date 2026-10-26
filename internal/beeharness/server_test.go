package beeharness

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// testSignerWith derives a deterministic secp256k1 signer from a repeated byte.
// The small scalar is comfortably inside the group order, so decoding never
// fails, and the same fill always yields the same owner address.
func testSignerWith(t *testing.T, fill byte) (*ecdsa.PrivateKey, crypto.Signer) {
	t.Helper()
	key, err := crypto.DecodeSecp256k1PrivateKey(bytes.Repeat([]byte{fill}, 32))
	if err != nil {
		t.Fatalf("decode secp256k1 key: %v", err)
	}
	return key, crypto.NewDefaultSigner(key)
}

func testSigner(t *testing.T) (*ecdsa.PrivateKey, crypto.Signer) {
	t.Helper()
	return testSignerWith(t, 0x11)
}

// testOptions builds a batch contract owned by key's address.
func testOptions(t *testing.T, key *ecdsa.PrivateKey) Options {
	t.Helper()
	owner, err := crypto.NewEthereumAddress(key.PublicKey)
	if err != nil {
		t.Fatalf("owner address: %v", err)
	}
	var opts Options
	for i := range opts.BatchID {
		opts.BatchID[i] = byte(i + 1)
	}
	opts.BatchOwner = common.BytesToAddress(owner)
	return opts
}

func newHarness(t *testing.T) (*Server, crypto.Signer, Options) {
	t.Helper()
	key, signer := testSigner(t)
	opts := testOptions(t, key)
	s := New(opts)
	t.Cleanup(s.Close)
	return s, signer, opts
}

// stampFor signs a stamp over addr under batch with signer.
func stampFor(t *testing.T, signer crypto.Signer, batch [32]byte, addr swarm.Address) *postage.Stamp {
	t.Helper()
	index := make([]byte, 8)
	ts := make([]byte, 8)
	digest, err := postage.ToSignDigest(addr.Bytes(), batch[:], index, ts)
	if err != nil {
		t.Fatalf("sign digest: %v", err)
	}
	sig, err := signer.Sign(digest)
	if err != nil {
		t.Fatalf("sign stamp: %v", err)
	}
	return postage.NewStamp(batch[:], index, ts, sig)
}

func stampHeaderValue(t *testing.T, st *postage.Stamp) string {
	t.Helper()
	raw, err := st.MarshalBinary()
	if err != nil {
		t.Fatalf("marshal stamp: %v", err)
	}
	return hex.EncodeToString(raw)
}

func newRequest(t *testing.T, method, url string, body []byte) *http.Request {
	t.Helper()
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	return req
}

func doRequest(t *testing.T, req *http.Request) *http.Response {
	t.Helper()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", req.Method, req.URL, err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// storedCount reads the chunk map under its lock so the race detector sees a
// synchronised access even when a test checks it while a server might be idle.
func storedCount(s *Server) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.chunks)
}

func mustCAC(t *testing.T, payload []byte) swarm.Chunk {
	t.Helper()
	ch, err := cac.New(payload)
	if err != nil {
		t.Fatalf("build CAC: %v", err)
	}
	return ch
}

func TestCACRoundTrip(t *testing.T) {
	s, signer, opts := newHarness(t)
	ch := mustCAC(t, []byte("harness cac round trip"))
	st := stampFor(t, signer, opts.BatchID, ch.Address())

	req := newRequest(t, http.MethodPost, s.URL()+"/chunks", ch.Data())
	req.Header.Set("Swarm-Postage-Stamp", stampHeaderValue(t, st))
	req.Header.Set("Swarm-Deferred-Upload", "false")
	if resp := doRequest(t, req); resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /chunks status = %d, want 201", resp.StatusCode)
	}
	if n := storedCount(s); n != 1 {
		t.Fatalf("stored chunks = %d, want 1", n)
	}

	s.mu.Lock()
	stored, ok := s.chunks[ch.Address().String()]
	s.mu.Unlock()
	if !ok {
		t.Fatalf("chunk %s not stored under its address", ch.Address())
	}
	rec, err := postage.RecoverBatchOwner(stored.Address(), stored.Stamp())
	if err != nil {
		t.Fatalf("recover stored stamp owner: %v", err)
	}
	if common.BytesToAddress(rec) != opts.BatchOwner {
		t.Fatalf("stored stamp owner = %x, want %s", rec, opts.BatchOwner)
	}

	getResp := doRequest(t, newRequest(t, http.MethodGet, s.URL()+"/chunks/"+ch.Address().String(), nil))
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("GET status = %d, want 200", getResp.StatusCode)
	}
	got, err := io.ReadAll(getResp.Body)
	if err != nil {
		t.Fatalf("read GET body: %v", err)
	}
	if !bytes.Equal(got, ch.Data()) {
		t.Fatalf("GET body = %x, want %x", got, ch.Data())
	}
}

func TestCACGetAbsentNotFound(t *testing.T) {
	s, _, _ := newHarness(t)
	absent := make([]byte, swarm.HashSize)
	absent[0] = 0xab
	resp := doRequest(t, newRequest(t, http.MethodGet, s.URL()+"/chunks/"+hex.EncodeToString(absent), nil))
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET absent status = %d, want 404", resp.StatusCode)
	}
	if n := storedCount(s); n != 0 {
		t.Fatalf("stored chunks = %d, want 0", n)
	}
}

func TestCACStampRejected(t *testing.T) {
	s, signer, opts := newHarness(t)
	otherKey, otherSigner := testSignerWith(t, 0x22)
	_ = otherKey

	var otherBatch [32]byte
	for i := range otherBatch {
		otherBatch[i] = 0xee
	}

	cases := []struct {
		name   string
		stamp  func(ch swarm.Chunk) string
		expect int
	}{
		{
			name:  "missing",
			stamp: func(swarm.Chunk) string { return "" },
		},
		{
			name:  "malformed",
			stamp: func(swarm.Chunk) string { return "not-hex" },
		},
		{
			name: "short",
			stamp: func(swarm.Chunk) string {
				return hex.EncodeToString(bytes.Repeat([]byte{0x01}, postage.StampSize-1))
			},
		},
		{
			name: "wrong owner",
			stamp: func(ch swarm.Chunk) string {
				return stampHeaderValue(t, stampFor(t, otherSigner, opts.BatchID, ch.Address()))
			},
		},
		{
			name: "wrong batch",
			stamp: func(ch swarm.Chunk) string {
				return stampHeaderValue(t, stampFor(t, signer, otherBatch, ch.Address()))
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ch := mustCAC(t, []byte("reject "+tc.name))
			req := newRequest(t, http.MethodPost, s.URL()+"/chunks", ch.Data())
			req.Header.Set("Swarm-Deferred-Upload", "false")
			if v := tc.stamp(ch); v != "" {
				req.Header.Set("Swarm-Postage-Stamp", v)
			}
			resp := doRequest(t, req)
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", resp.StatusCode)
			}
		})
	}
	if n := storedCount(s); n != 0 {
		t.Fatalf("stored chunks = %d, want 0 after all rejections", n)
	}
}

func TestCACDirectUploadRejected(t *testing.T) {
	s, signer, opts := newHarness(t)
	cases := []struct {
		name string
		set  func(*http.Request)
	}{
		{name: "absent", set: func(*http.Request) {}},
		{name: "true", set: func(r *http.Request) { r.Header.Set("Swarm-Deferred-Upload", "true") }},
		{name: "repeated", set: func(r *http.Request) {
			r.Header.Add("Swarm-Deferred-Upload", "false")
			r.Header.Add("Swarm-Deferred-Upload", "false")
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ch := mustCAC(t, []byte("direct "+tc.name))
			st := stampFor(t, signer, opts.BatchID, ch.Address())
			req := newRequest(t, http.MethodPost, s.URL()+"/chunks", ch.Data())
			req.Header.Set("Swarm-Postage-Stamp", stampHeaderValue(t, st))
			tc.set(req)
			if resp := doRequest(t, req); resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", resp.StatusCode)
			}
		})
	}
	if n := storedCount(s); n != 0 {
		t.Fatalf("stored chunks = %d, want 0", n)
	}
}

func TestStampHeaderValidation(t *testing.T) {
	s, signer, opts := newHarness(t)
	ch := mustCAC(t, []byte("stamp length checks"))
	valid := stampHeaderValue(t, stampFor(t, signer, opts.BatchID, ch.Address()))
	raw, err := hex.DecodeString(valid)
	if err != nil {
		t.Fatalf("decode valid stamp: %v", err)
	}
	if len(raw) != postage.StampSize {
		t.Fatalf("precondition: stamp size = %d, want %d", len(raw), postage.StampSize)
	}
	cases := map[string]string{
		"too short": hex.EncodeToString(raw[:len(raw)-1]),
		"too long":  hex.EncodeToString(append(append([]byte(nil), raw...), 0x00)),
	}
	for name, val := range cases {
		t.Run(name, func(t *testing.T) {
			req := newRequest(t, http.MethodPost, s.URL()+"/chunks", ch.Data())
			req.Header.Set("Swarm-Postage-Stamp", val)
			req.Header.Set("Swarm-Deferred-Upload", "false")
			if resp := doRequest(t, req); resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", resp.StatusCode)
			}
		})
	}
}

// signedSOC builds a client-side signed single-owner chunk, the shape
// Gateway.putTarget turns into POST /soc/{owner}/{id}?sig=...
func signedSOC(t *testing.T, signer crypto.Signer, id, payload []byte) swarm.Chunk {
	t.Helper()
	wrapped := mustCAC(t, payload)
	sch, err := soc.New(soc.ID(id), wrapped).Sign(signer)
	if err != nil {
		t.Fatalf("sign SOC: %v", err)
	}
	if !soc.Valid(sch) {
		t.Fatal("precondition: signed SOC is not valid")
	}
	return sch
}

// socRequestParts returns the path suffix and body the gateway client sends for
// a signed SOC.
func socRequestParts(t *testing.T, sch swarm.Chunk) (string, []byte) {
	t.Helper()
	so, err := soc.FromChunk(sch)
	if err != nil {
		t.Fatalf("soc.FromChunk: %v", err)
	}
	path := "/soc/" + hex.EncodeToString(so.OwnerAddress()) + "/" + hex.EncodeToString(so.ID()) +
		"?sig=" + hex.EncodeToString(so.Signature())
	return path, so.WrappedChunk().Data()
}

func postSOC(t *testing.T, s *Server, path string, body []byte, stamp string) *http.Response {
	t.Helper()
	req := newRequest(t, http.MethodPost, s.URL()+path, body)
	req.Header.Set("Swarm-Deferred-Upload", "false")
	if stamp != "" {
		req.Header.Set("Swarm-Postage-Stamp", stamp)
	}
	return doRequest(t, req)
}

func TestSOCRoundTrip(t *testing.T) {
	s, signer, opts := newHarness(t)
	id := bytes.Repeat([]byte{0x07}, swarm.HashSize)
	sch := signedSOC(t, signer, id, []byte("soc round trip payload"))
	path, body := socRequestParts(t, sch)

	st := stampFor(t, signer, opts.BatchID, sch.Address())
	if resp := postSOC(t, s, path, body, stampHeaderValue(t, st)); resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /soc status = %d, want 201", resp.StatusCode)
	}
	if n := storedCount(s); n != 1 {
		t.Fatalf("stored chunks = %d, want 1", n)
	}

	so, err := soc.FromChunk(sch)
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	_, storedUnderSOC := s.chunks[sch.Address().String()]
	_, storedUnderWrapped := s.chunks[so.WrappedChunk().Address().String()]
	s.mu.Unlock()
	if !storedUnderSOC {
		t.Fatalf("SOC not stored under its SOC address %s", sch.Address())
	}
	if storedUnderWrapped {
		t.Fatal("SOC stored under the wrapped CAC address")
	}

	getResp := doRequest(t, newRequest(t, http.MethodGet, s.URL()+"/chunks/"+sch.Address().String(), nil))
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("GET SOC status = %d, want 200", getResp.StatusCode)
	}
	got, err := io.ReadAll(getResp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, sch.Data()) {
		t.Fatalf("GET body = %x, want %x", got, sch.Data())
	}
	rebuilt := swarm.NewChunk(sch.Address(), got)
	if !soc.Valid(rebuilt) {
		t.Fatal("GET returned a chunk that is not a valid SOC")
	}

	// The wrapped CAC address must not resolve.
	missing := doRequest(t, newRequest(t, http.MethodGet, s.URL()+"/chunks/"+so.WrappedChunk().Address().String(), nil))
	if missing.StatusCode != http.StatusNotFound {
		t.Fatalf("GET wrapped CAC status = %d, want 404", missing.StatusCode)
	}
}

func TestSOCStampValidatedAgainstSOCAddress(t *testing.T) {
	s, signer, opts := newHarness(t)
	id := bytes.Repeat([]byte{0x08}, swarm.HashSize)
	sch := signedSOC(t, signer, id, []byte("soc stamp address"))
	path, body := socRequestParts(t, sch)
	so, err := soc.FromChunk(sch)
	if err != nil {
		t.Fatal(err)
	}

	// A stamp over the wrapped CAC address must fail: the harness validates
	// against the reconstructed SOC address.
	wrong := stampFor(t, signer, opts.BatchID, so.WrappedChunk().Address())
	if resp := postSOC(t, s, path, body, stampHeaderValue(t, wrong)); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("stamp over wrapped address: status = %d, want 400", resp.StatusCode)
	}
	if n := storedCount(s); n != 0 {
		t.Fatalf("stored chunks = %d, want 0", n)
	}
}

// uppercaseHex returns s with every letter upper-cased, failing if s has no
// lowercase letter (which would make the uppercase rejection test vacuous).
func uppercaseHex(t *testing.T, name, s string) string {
	t.Helper()
	u := strings.ToUpper(s)
	if u == s {
		t.Fatalf("precondition: %s %q has no lowercase letter to upper-case", name, s)
	}
	return u
}

func TestSOCRouteRejected(t *testing.T) {
	s, signer, opts := newHarness(t)
	id := bytes.Repeat([]byte{0xab}, swarm.HashSize)
	sch := signedSOC(t, signer, id, []byte("soc malformed route"))
	validPath, body := socRequestParts(t, sch)
	stamp := stampHeaderValue(t, stampFor(t, signer, opts.BatchID, sch.Address()))

	base := "/soc/" + hex.EncodeToString(func() []byte { o, _ := soc.FromChunk(sch); return o.OwnerAddress() }())
	ownerHex := hex.EncodeToString(func() []byte { o, _ := soc.FromChunk(sch); return o.OwnerAddress() }())
	idHex := hex.EncodeToString(id)
	sigHex := hex.EncodeToString(func() []byte { o, _ := soc.FromChunk(sch); return o.Signature() }())

	cases := map[string]string{
		"missing id":            base + "?sig=" + sigHex,
		"extra segment":         base + "/" + idHex + "/extra?sig=" + sigHex,
		"short owner":           "/soc/" + ownerHex[:38] + "/" + idHex + "?sig=" + sigHex,
		"short id":              base + "/" + idHex[:62] + "?sig=" + sigHex,
		"short signature":       "/soc/" + ownerHex + "/" + idHex + "?sig=" + sigHex[:128],
		"missing signature":     "/soc/" + ownerHex + "/" + idHex,
		"repeated sig":          "/soc/" + ownerHex + "/" + idHex + "?sig=" + sigHex + "&sig=" + sigHex,
		"uppercase owner":       "/soc/" + uppercaseHex(t, "owner", ownerHex) + "/" + idHex + "?sig=" + sigHex,
		"uppercase id":          "/soc/" + ownerHex + "/" + uppercaseHex(t, "id", idHex) + "?sig=" + sigHex,
		"uppercase signature":   "/soc/" + ownerHex + "/" + idHex + "?sig=" + uppercaseHex(t, "signature", sigHex),
		"extra query parameter": "/soc/" + ownerHex + "/" + idHex + "?sig=" + sigHex + "&extra=1",
	}
	for name, path := range cases {
		t.Run(name, func(t *testing.T) {
			if resp := postSOC(t, s, path, body, stamp); resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", resp.StatusCode)
			}
		})
	}
	if n := storedCount(s); n != 0 {
		t.Fatalf("stored chunks = %d, want 0", n)
	}
	_ = validPath
}

func TestSOCBodyRejected(t *testing.T) {
	s, signer, opts := newHarness(t)
	id := bytes.Repeat([]byte{0x0a}, swarm.HashSize)
	sch := signedSOC(t, signer, id, []byte("soc bad body"))
	path, _ := socRequestParts(t, sch)
	stamp := stampHeaderValue(t, stampFor(t, signer, opts.BatchID, sch.Address()))

	for name, body := range map[string][]byte{
		"empty":     {},
		"truncated": {0x01},
		"garbage":   bytes.Repeat([]byte{0xff}, 64),
	} {
		t.Run(name, func(t *testing.T) {
			if resp := postSOC(t, s, path, body, stamp); resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", resp.StatusCode)
			}
		})
	}
	if n := storedCount(s); n != 0 {
		t.Fatalf("stored chunks = %d, want 0", n)
	}
}

func TestNewStartsNoServer(t *testing.T) {
	s := New(Options{})
	t.Cleanup(s.Close)
	if s.srv != nil {
		t.Fatal("New started an httptest server")
	}
	if s.Handler() == nil {
		t.Fatal("Handler returned nil")
	}
	if s.srv != nil {
		t.Fatal("Handler started an httptest server")
	}
}

func TestRequestRecording(t *testing.T) {
	s, signer, opts := newHarness(t)
	ch := mustCAC(t, []byte("record me"))
	st := stampFor(t, signer, opts.BatchID, ch.Address())

	req := newRequest(t, http.MethodPost, s.URL()+"/chunks", ch.Data())
	req.Header.Set("Swarm-Postage-Stamp", stampHeaderValue(t, st))
	req.Header.Set("Swarm-Deferred-Upload", "false")
	if resp := doRequest(t, req); resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST status = %d", resp.StatusCode)
	}
	_ = doRequest(t, newRequest(t, http.MethodGet, s.URL()+"/chunks/"+ch.Address().String(), nil))

	got := s.Requests()
	if len(got) != 2 {
		t.Fatalf("recorded %d requests, want 2", len(got))
	}
	first := got[0]
	if first.Method != http.MethodPost || first.Path != "/chunks" {
		t.Fatalf("first request = %s %s, want POST /chunks", first.Method, first.Path)
	}
	if first.DeferredUpload != "false" {
		t.Fatalf("DeferredUpload = %q, want false", first.DeferredUpload)
	}
	if first.StampHeader != stampHeaderValue(t, st) {
		t.Fatal("StampHeader not recorded")
	}
	if first.BodyLength != len(ch.Data()) {
		t.Fatalf("BodyLength = %d, want %d", first.BodyLength, len(ch.Data()))
	}
	if first.Status != http.StatusCreated {
		t.Fatalf("first Status = %d, want 201", first.Status)
	}
	second := got[1]
	if second.Method != http.MethodGet || second.Path != "/chunks/"+ch.Address().String() {
		t.Fatalf("second request = %s %s", second.Method, second.Path)
	}
	if second.Status != http.StatusOK {
		t.Fatalf("second Status = %d, want 200", second.Status)
	}

	// Requests returns a copy: mutating it must not change the server's history.
	got[0].Path = "mutated"
	if again := s.Requests(); again[0].Path != "/chunks" {
		t.Fatal("Requests returned an aliased slice")
	}
}

// waitForRequests polls until at least n requests are visible or d elapses.
func waitForRequests(s *Server, n int, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for len(s.Requests()) < n {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
	return true
}

// TestRequestRecordingArrivalOrder proves Requests is ordered by arrival, not
// completion: a slow first request reserves its slot on entry, well before the
// slot's delay elapses, so it precedes a fast second request that finishes
// first. Waiting for the reservation (not completion) makes the test fail when
// recording happens only after handling.
func TestRequestRecordingArrivalOrder(t *testing.T) {
	s, signer, opts := newHarness(t)
	s.SetFault(Fault{
		Method:     http.MethodPost,
		PathPrefix: "/chunks",
		After:      0,
		Delay:      2 * time.Second,
		Status:     http.StatusServiceUnavailable,
	})

	ch := mustCAC(t, []byte("slow first"))
	st := stampFor(t, signer, opts.BatchID, ch.Address())
	slow := newRequest(t, http.MethodPost, s.URL()+"/chunks", ch.Data())
	slow.Header.Set("Swarm-Postage-Stamp", stampHeaderValue(t, st))
	slow.Header.Set("Swarm-Deferred-Upload", "false")

	slowStatus := make(chan int, 1)
	go func() {
		resp, err := http.DefaultClient.Do(slow)
		if err != nil {
			slowStatus <- -1
			return
		}
		resp.Body.Close()
		slowStatus <- resp.StatusCode
	}()

	// The slow handler must reserve its arrival slot long before its 2s delay
	// ends; 500ms is far above handler-entry latency and far below the delay.
	if !waitForRequests(s, 1, 500*time.Millisecond) {
		t.Fatal("in-flight request did not reserve a request-log slot on entry")
	}

	fastAddr := hex.EncodeToString(bytes.Repeat([]byte{0x0c}, swarm.HashSize))
	fast := doRequest(t, newRequest(t, http.MethodGet, s.URL()+"/chunks/"+fastAddr, nil))
	if fast.StatusCode != http.StatusNotFound {
		t.Fatalf("fast GET status = %d, want 404", fast.StatusCode)
	}
	if got := <-slowStatus; got != http.StatusServiceUnavailable {
		t.Fatalf("slow POST status = %d, want 503", got)
	}

	reqs := s.Requests()
	if len(reqs) != 2 {
		t.Fatalf("recorded %d requests, want 2", len(reqs))
	}
	if reqs[0].Method != http.MethodPost || reqs[0].Path != "/chunks" {
		t.Fatalf("request 0 = %s %s, want the slow POST first (arrival order)", reqs[0].Method, reqs[0].Path)
	}
	if reqs[1].Method != http.MethodGet {
		t.Fatalf("request 1 = %s %s, want the fast GET second", reqs[1].Method, reqs[1].Path)
	}
}

func TestForbiddenLegacyPaths(t *testing.T) {
	s, _, _ := newHarness(t)
	paths := []string{"/bytes", "/bytes/abc", "/bzz", "/feeds", "/stamps", "/stamps/x"}
	for _, p := range paths {
		t.Run(p, func(t *testing.T) {
			resp := doRequest(t, newRequest(t, http.MethodGet, s.URL()+p, nil))
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("GET %s status = %d, want 404", p, resp.StatusCode)
			}
		})
	}
	got := s.Requests()
	if len(got) != len(paths) {
		t.Fatalf("recorded %d requests, want %d", len(got), len(paths))
	}
	for i, p := range paths {
		if got[i].Path != p || got[i].Status != http.StatusNotFound {
			t.Fatalf("request %d = %s status %d, want %s 404", i, got[i].Path, got[i].Status, p)
		}
	}
}

func TestGETAddressValidation(t *testing.T) {
	s, _, _ := newHarness(t)
	valid := hex.EncodeToString(bytes.Repeat([]byte{0x0f}, swarm.HashSize))
	bad := map[string]string{
		"too short": valid[:62],
		"too long":  valid + "00",
		"uppercase": strings.ToUpper(valid),
		"non hex":   "zz" + valid[2:],
		"empty":     "",
	}
	for name, addr := range bad {
		t.Run(name, func(t *testing.T) {
			resp := doRequest(t, newRequest(t, http.MethodGet, s.URL()+"/chunks/"+addr, nil))
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", resp.StatusCode)
			}
		})
	}
}

func TestFaultInjectsBeforeStorage(t *testing.T) {
	s, signer, opts := newHarness(t)
	s.SetFault(Fault{Method: http.MethodPost, PathPrefix: "/chunks", After: 0, Status: http.StatusServiceUnavailable})

	ch := mustCAC(t, []byte("faulted"))
	st := stampFor(t, signer, opts.BatchID, ch.Address())
	req := newRequest(t, http.MethodPost, s.URL()+"/chunks", ch.Data())
	req.Header.Set("Swarm-Postage-Stamp", stampHeaderValue(t, st))
	req.Header.Set("Swarm-Deferred-Upload", "false")
	if resp := doRequest(t, req); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}
	if n := storedCount(s); n != 0 {
		t.Fatalf("stored chunks = %d, want 0 after fault", n)
	}
	got := s.Requests()
	if len(got) != 1 || got[0].Status != http.StatusServiceUnavailable {
		t.Fatalf("recorded = %+v, want one 503", got)
	}
}

func TestSetFaultEmptyIsWildcardAndClearFaultRestoresNormalBehavior(t *testing.T) {
	s, signer, opts := newHarness(t)

	post := func(payload string) int {
		ch := mustCAC(t, []byte(payload))
		st := stampFor(t, signer, opts.BatchID, ch.Address())
		req := newRequest(t, http.MethodPost, s.URL()+"/chunks", ch.Data())
		req.Header.Set("Swarm-Postage-Stamp", stampHeaderValue(t, st))
		req.Header.Set("Swarm-Deferred-Upload", "false")
		return doRequest(t, req).StatusCode
	}

	s.SetFault(Fault{})
	if got := post("empty fault"); got != http.StatusInternalServerError {
		t.Fatalf("empty SetFault status = %d, want 500", got)
	}
	if n := storedCount(s); n != 0 {
		t.Fatalf("stored chunks = %d, want 0 after wildcard fault", n)
	}

	s.ClearFault()
	if got := post("cleared fault"); got != http.StatusCreated {
		t.Fatalf("after ClearFault status = %d, want 201", got)
	}
}

func TestFaultAfterCount(t *testing.T) {
	s, signer, opts := newHarness(t)
	s.SetFault(Fault{Method: http.MethodPost, PathPrefix: "/chunks", After: 1, Status: http.StatusServiceUnavailable})

	post := func(payload string) int {
		ch := mustCAC(t, []byte(payload))
		st := stampFor(t, signer, opts.BatchID, ch.Address())
		req := newRequest(t, http.MethodPost, s.URL()+"/chunks", ch.Data())
		req.Header.Set("Swarm-Postage-Stamp", stampHeaderValue(t, st))
		req.Header.Set("Swarm-Deferred-Upload", "false")
		return doRequest(t, req).StatusCode
	}
	if got := post("first"); got != http.StatusCreated {
		t.Fatalf("first status = %d, want 201", got)
	}
	if got := post("second"); got != http.StatusServiceUnavailable {
		t.Fatalf("second status = %d, want 503", got)
	}
	if n := storedCount(s); n != 1 {
		t.Fatalf("stored chunks = %d, want 1", n)
	}
}

func TestFaultScoping(t *testing.T) {
	s, signer, opts := newHarness(t)
	s.SetFault(Fault{Method: http.MethodPost, PathPrefix: "/soc/", After: 0, Status: http.StatusServiceUnavailable})

	ch := mustCAC(t, []byte("scoped fault"))
	st := stampFor(t, signer, opts.BatchID, ch.Address())
	req := newRequest(t, http.MethodPost, s.URL()+"/chunks", ch.Data())
	req.Header.Set("Swarm-Postage-Stamp", stampHeaderValue(t, st))
	req.Header.Set("Swarm-Deferred-Upload", "false")
	if resp := doRequest(t, req); resp.StatusCode != http.StatusCreated {
		t.Fatalf("status = %d, want 201 for a non-matching fault", resp.StatusCode)
	}
}

func TestFaultOnGET(t *testing.T) {
	s, signer, opts := newHarness(t)
	ch := mustCAC(t, []byte("get fault"))
	st := stampFor(t, signer, opts.BatchID, ch.Address())
	req := newRequest(t, http.MethodPost, s.URL()+"/chunks", ch.Data())
	req.Header.Set("Swarm-Postage-Stamp", stampHeaderValue(t, st))
	req.Header.Set("Swarm-Deferred-Upload", "false")
	_ = doRequest(t, req)

	s.SetFault(Fault{Method: http.MethodGet, PathPrefix: "/chunks/", After: 0, Status: http.StatusServiceUnavailable})
	resp := doRequest(t, newRequest(t, http.MethodGet, s.URL()+"/chunks/"+ch.Address().String(), nil))
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("GET status = %d, want 503", resp.StatusCode)
	}
}

func TestFaultDelayHonorsCancellation(t *testing.T) {
	s, signer, opts := newHarness(t)
	s.SetFault(Fault{Method: http.MethodPost, PathPrefix: "/chunks", Delay: 2 * time.Second, Status: http.StatusServiceUnavailable})

	ch := mustCAC(t, []byte("slow fault"))
	st := stampFor(t, signer, opts.BatchID, ch.Address())
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Millisecond)
	defer cancel()
	req := newRequest(t, http.MethodPost, s.URL()+"/chunks", ch.Data()).WithContext(ctx)
	req.Header.Set("Swarm-Postage-Stamp", stampHeaderValue(t, st))
	req.Header.Set("Swarm-Deferred-Upload", "false")

	start := time.Now()
	_, err := http.DefaultClient.Do(req)
	if err == nil {
		t.Fatal("expected the canceled request to fail")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("request waited %s; delay did not honor cancellation", elapsed)
	}
	if n := storedCount(s); n != 0 {
		t.Fatalf("stored chunks = %d, want 0", n)
	}
}
