package beeharness

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/api/pb"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/gorilla/websocket"
)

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

func mustStampBytes(t *testing.T, st *postage.Stamp) []byte {
	t.Helper()
	raw, err := st.MarshalBinary()
	if err != nil {
		t.Fatalf("marshal stamp: %v", err)
	}
	return raw
}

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

func dialStream(t *testing.T, s *Server) *websocket.Conn {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(s.URL(), "http") + streamPath
	dialer := websocket.Dialer{Subprotocols: []string{chunkStreamSubprotocol}}
	conn, resp, err := dialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial %s: %v", wsURL, err)
	}
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if conn.Subprotocol() != chunkStreamSubprotocol {
		t.Fatalf("subprotocol = %q, want %q", conn.Subprotocol(), chunkStreamSubprotocol)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func sendReq(t *testing.T, conn *websocket.Conn, req *pb.Request) {
	t.Helper()
	b, err := req.Marshal()
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, b); err != nil {
		t.Fatalf("write request: %v", err)
	}
}

func readResp(t *testing.T, conn *websocket.Conn) *pb.Response {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	mt, msg, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if mt != websocket.BinaryMessage {
		t.Fatalf("message type = %d, want binary", mt)
	}
	resp := &pb.Response{}
	if err := resp.Unmarshal(msg); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	return resp
}

func putChunk(t *testing.T, conn *websocket.Conn, addr, data, stamp []byte) *pb.PutResponse {
	t.Helper()
	sendReq(t, conn, &pb.Request{Body: &pb.Request_Put{Put: &pb.PutRequest{
		Address: addr,
		Data:    data,
		Stamp:   stamp,
	}}})
	resp := readResp(t, conn)
	p := resp.GetPut()
	if p == nil {
		t.Fatalf("expected PutResponse, got %T", resp.GetBody())
	}
	return p
}

func getChunk(t *testing.T, conn *websocket.Conn, addr []byte) *pb.GetResponse {
	t.Helper()
	sendReq(t, conn, &pb.Request{Body: &pb.Request_Get{Get: &pb.GetRequest{
		Address: addr,
	}}})
	resp := readResp(t, conn)
	g := resp.GetGet()
	if g == nil {
		t.Fatalf("expected GetResponse, got %T", resp.GetBody())
	}
	return g
}

func TestStreamUpgradeValidation(t *testing.T) {
	s, _, _ := newHarness(t)

	resp, err := http.Get(s.URL() + streamPath)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("non-ws GET /chunks/stream status = %d, want 400", resp.StatusCode)
	}

	for _, p := range []string{"/chunks", "/bytes", "/bzz", "/feeds", "/stamps"} {
		r, err := http.Get(s.URL() + p)
		if err != nil {
			t.Fatal(err)
		}
		_ = r.Body.Close()
		if r.StatusCode != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404", p, r.StatusCode)
		}
	}
}

func TestCACRoundTrip(t *testing.T) {
	s, signer, opts := newHarness(t)
	conn := dialStream(t, s)

	ch := mustCAC(t, []byte("harness cac round trip"))
	st := mustStampBytes(t, stampFor(t, signer, opts.BatchID, ch.Address()))

	if p := putChunk(t, conn, ch.Address().Bytes(), ch.Data(), st); p.Status != pb.Status_STATUS_OK {
		t.Fatalf("Put status = %v (%s), want STATUS_OK", p.Status, p.Error)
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

	g := getChunk(t, conn, ch.Address().Bytes())
	if g.Status != pb.Status_STATUS_OK {
		t.Fatalf("Get status = %v (%s), want STATUS_OK", g.Status, g.Error)
	}
	if !bytes.Equal(g.Data, ch.Data()) {
		t.Fatalf("Get data = %x, want %x", g.Data, ch.Data())
	}
}

func TestCACGetAbsentAndZeroAddress(t *testing.T) {
	s, _, _ := newHarness(t)
	conn := dialStream(t, s)

	absent := make([]byte, swarm.HashSize)
	absent[0] = 0xab
	if g := getChunk(t, conn, absent); g.Status != pb.Status_STATUS_NOT_FOUND {
		t.Fatalf("Get absent status = %v, want STATUS_NOT_FOUND", g.Status)
	}

	zero := make([]byte, swarm.HashSize)
	if g := getChunk(t, conn, zero); g.Status != pb.Status_STATUS_BAD_REQUEST {
		t.Fatalf("Get zero status = %v, want STATUS_BAD_REQUEST", g.Status)
	}

	if g := getChunk(t, conn, []byte{0x01, 0x02}); g.Status != pb.Status_STATUS_BAD_REQUEST {
		t.Fatalf("Get short address status = %v, want STATUS_BAD_REQUEST", g.Status)
	}

	if n := storedCount(s); n != 0 {
		t.Fatalf("stored chunks = %d, want 0", n)
	}
}

func TestCACStampRejected(t *testing.T) {
	s, signer, opts := newHarness(t)
	conn := dialStream(t, s)
	_, otherSigner := testSignerWith(t, 0x22)
	otherBatch := [32]byte{0xee}

	cases := []struct {
		name  string
		stamp func(ch swarm.Chunk) []byte
	}{
		{"missing", func(swarm.Chunk) []byte { return nil }},
		{"short", func(swarm.Chunk) []byte { return bytes.Repeat([]byte{0x01}, postage.StampSize-1) }},
		{"long", func(ch swarm.Chunk) []byte {
			return append(mustStampBytes(t, stampFor(t, signer, opts.BatchID, ch.Address())), 0x00)
		}},
		{"wrong owner", func(ch swarm.Chunk) []byte {
			return mustStampBytes(t, stampFor(t, otherSigner, opts.BatchID, ch.Address()))
		}},
		{"wrong batch", func(ch swarm.Chunk) []byte { return mustStampBytes(t, stampFor(t, signer, otherBatch, ch.Address())) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ch := mustCAC(t, []byte("reject "+tc.name))
			p := putChunk(t, conn, ch.Address().Bytes(), ch.Data(), tc.stamp(ch))
			if p.Status != pb.Status_STATUS_BAD_REQUEST {
				t.Fatalf("status = %v, want STATUS_BAD_REQUEST", p.Status)
			}
		})
	}
	if n := storedCount(s); n != 0 {
		t.Fatalf("stored chunks = %d, want 0 after all rejections", n)
	}
}

func TestSOCRoundTripAndStampValidation(t *testing.T) {
	s, signer, opts := newHarness(t)
	conn := dialStream(t, s)

	id := bytes.Repeat([]byte{0x07}, swarm.HashSize)
	sch := signedSOC(t, signer, id, []byte("soc round trip payload"))
	so, err := soc.FromChunk(sch)
	if err != nil {
		t.Fatal(err)
	}

	// Stamp over wrapped CAC address must be rejected.
	wrongStamp := mustStampBytes(t, stampFor(t, signer, opts.BatchID, so.WrappedChunk().Address()))
	if p := putChunk(t, conn, sch.Address().Bytes(), sch.Data(), wrongStamp); p.Status != pb.Status_STATUS_BAD_REQUEST {
		t.Fatalf("stamp over wrapped address: status = %v, want STATUS_BAD_REQUEST", p.Status)
	}

	// Mismatched address must be rejected.
	st := mustStampBytes(t, stampFor(t, signer, opts.BatchID, sch.Address()))
	if p := putChunk(t, conn, so.WrappedChunk().Address().Bytes(), sch.Data(), st); p.Status != pb.Status_STATUS_BAD_REQUEST {
		t.Fatalf("wrong address for SOC data: status = %v, want STATUS_BAD_REQUEST", p.Status)
	}

	// Valid SOC put succeeds and is stored under SOC address only.
	if p := putChunk(t, conn, sch.Address().Bytes(), sch.Data(), st); p.Status != pb.Status_STATUS_OK {
		t.Fatalf("valid SOC Put status = %v (%s), want STATUS_OK", p.Status, p.Error)
	}
	g := getChunk(t, conn, sch.Address().Bytes())
	if g.Status != pb.Status_STATUS_OK || !bytes.Equal(g.Data, sch.Data()) {
		t.Fatalf("Get SOC status=%v len=%d, want STATUS_OK len=%d", g.Status, len(g.Data), len(sch.Data()))
	}
	if missing := getChunk(t, conn, so.WrappedChunk().Address().Bytes()); missing.Status != pb.Status_STATUS_NOT_FOUND {
		t.Fatalf("Get wrapped CAC status = %v, want STATUS_NOT_FOUND", missing.Status)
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

func TestRequestRecordingAndArrivalOrder(t *testing.T) {
	s, signer, opts := newHarness(t)
	conn := dialStream(t, s)

	s.SetFault(Fault{
		Method:     http.MethodPost,
		PathPrefix: "/chunks",
		After:      0,
		Delay:      300 * time.Millisecond,
		Status:     http.StatusServiceUnavailable,
	})

	ch := mustCAC(t, []byte("slow first"))
	st := mustStampBytes(t, stampFor(t, signer, opts.BatchID, ch.Address()))
	sendReq(t, conn, &pb.Request{Body: &pb.Request_Put{Put: &pb.PutRequest{
		Address: ch.Address().Bytes(),
		Data:    ch.Data(),
		Stamp:   st,
	}}})

	deadline := time.Now().Add(500 * time.Millisecond)
	for len(s.Requests()) < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if len(s.Requests()) < 1 {
		t.Fatal("in-flight request did not reserve a request-log slot on entry")
	}

	fastAddr := bytes.Repeat([]byte{0x0c}, swarm.HashSize)
	sendReq(t, conn, &pb.Request{Body: &pb.Request_Get{Get: &pb.GetRequest{Address: fastAddr}}})

	// Read both replies (order may be Get then Put).
	r1 := readResp(t, conn)
	r2 := readResp(t, conn)
	var getR *pb.GetResponse
	var putR *pb.PutResponse
	for _, r := range []*pb.Response{r1, r2} {
		if g := r.GetGet(); g != nil {
			getR = g
		}
		if p := r.GetPut(); p != nil {
			putR = p
		}
	}
	if getR == nil || getR.Status != pb.Status_STATUS_NOT_FOUND {
		t.Fatalf("fast GET = %+v, want STATUS_NOT_FOUND", getR)
	}
	if putR == nil || putR.Status != pb.Status_STATUS_UNAVAILABLE {
		t.Fatalf("slow PUT = %+v, want STATUS_UNAVAILABLE", putR)
	}

	reqs := s.Requests()
	if len(reqs) != 2 {
		t.Fatalf("recorded %d requests, want 2", len(reqs))
	}
	if reqs[0].Method != http.MethodPost || reqs[0].Path != "/chunks" || reqs[0].Status != http.StatusServiceUnavailable {
		t.Fatalf("request 0 = %+v, want POST /chunks 503", reqs[0])
	}
	if reqs[1].Method != http.MethodGet || reqs[1].Status != http.StatusNotFound {
		t.Fatalf("request 1 = %+v, want GET 404", reqs[1])
	}

	// Requests returns a copy.
	reqs[0].Path = "mutated"
	if again := s.Requests(); again[0].Path != "/chunks" {
		t.Fatal("Requests returned an aliased slice")
	}
}

func TestFaultScopingAndClear(t *testing.T) {
	s, signer, opts := newHarness(t)
	conn := dialStream(t, s)

	// Empty Fault is wildcard.
	s.SetFault(Fault{})
	ch1 := mustCAC(t, []byte("empty fault"))
	if p := putChunk(t, conn, ch1.Address().Bytes(), ch1.Data(), mustStampBytes(t, stampFor(t, signer, opts.BatchID, ch1.Address()))); p.Status != pb.Status_STATUS_ERROR {
		t.Fatalf("wildcard fault status = %v, want STATUS_ERROR", p.Status)
	}

	// ClearFault restores normal behavior.
	s.ClearFault()
	if p := putChunk(t, conn, ch1.Address().Bytes(), ch1.Data(), mustStampBytes(t, stampFor(t, signer, opts.BatchID, ch1.Address()))); p.Status != pb.Status_STATUS_OK {
		t.Fatalf("after ClearFault status = %v, want STATUS_OK", p.Status)
	}

	// Fault scoped to /soc/ does not match CAC /chunks.
	s.SetFault(Fault{Method: http.MethodPost, PathPrefix: "/soc/", Status: http.StatusServiceUnavailable})
	ch2 := mustCAC(t, []byte("scoped cac"))
	if p := putChunk(t, conn, ch2.Address().Bytes(), ch2.Data(), mustStampBytes(t, stampFor(t, signer, opts.BatchID, ch2.Address()))); p.Status != pb.Status_STATUS_OK {
		t.Fatalf("non-matching /soc/ fault on CAC = %v, want STATUS_OK", p.Status)
	}

	// After=1 allows first matching request and faults second.
	s.SetFault(Fault{Method: http.MethodPost, PathPrefix: "/chunks", After: 1, Status: http.StatusServiceUnavailable})
	ch3 := mustCAC(t, []byte("after-1-first"))
	if p := putChunk(t, conn, ch3.Address().Bytes(), ch3.Data(), mustStampBytes(t, stampFor(t, signer, opts.BatchID, ch3.Address()))); p.Status != pb.Status_STATUS_OK {
		t.Fatalf("After=1 first = %v, want STATUS_OK", p.Status)
	}
	ch4 := mustCAC(t, []byte("after-1-second"))
	if p := putChunk(t, conn, ch4.Address().Bytes(), ch4.Data(), mustStampBytes(t, stampFor(t, signer, opts.BatchID, ch4.Address()))); p.Status != pb.Status_STATUS_UNAVAILABLE {
		t.Fatalf("After=1 second = %v, want STATUS_UNAVAILABLE", p.Status)
	}

	// Fault on GET.
	s.SetFault(Fault{Method: http.MethodGet, PathPrefix: "/chunks/", Status: http.StatusServiceUnavailable})
	if g := getChunk(t, conn, ch3.Address().Bytes()); g.Status != pb.Status_STATUS_UNAVAILABLE {
		t.Fatalf("faulted GET status = %v, want STATUS_UNAVAILABLE", g.Status)
	}

	// Context cancellation stops Delay in applyFault.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	s.SetFault(Fault{Method: http.MethodPost, PathPrefix: "/chunks", Delay: 2 * time.Second, Status: http.StatusServiceUnavailable})
	start := time.Now()
	status, faulted := s.applyFault(ctx, http.MethodPost, "/chunks")
	if !faulted || status != http.StatusServiceUnavailable {
		t.Fatalf("applyFault = (%d, %v), want (503, true)", status, faulted)
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("applyFault waited %s; delay did not honor cancellation", elapsed)
	}
}
